"""Paired deterministic SignalBook, non-network demo protocol, and A/B statistics."""

from __future__ import annotations

import json
import logging
import math
from copy import replace
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional, Protocol, Sequence

from core.types import BE_EXIT_REASONS, OUTCOME_POLICY_ID, Candle, SignalPlan, course_exit_policy
from snapshot.store import TIMEFRAME_MS
from strategies.course import min_target_net_r
from strategies.fsm import pending_deadline_ms

MINUTE_MS = TIMEFRAME_MS["1m"]
PLAN_TIMEFRAME_MS = TIMEFRAME_MS["15m"]
TRADE_TTL_MS = 12 * PLAN_TIMEFRAME_MS

TRADE_TTL_BY_TF = {
    "15m": 48 * TIMEFRAME_MS["15m"],  # 12 hours
    "1h": 48 * TIMEFRAME_MS["1h"],    # 48 hours
    "4h": 42 * TIMEFRAME_MS["4h"],    # 7 days
}


def _activation_ms(row: dict[str, Any]) -> int:
    if row.get("admitted_at_ms") is not None:
        return int(row["admitted_at_ms"])
    stamp = max(row["formed_at_ms"], row["triggered_at_ms"] or 0)
    ref = row.get("snapshot_ref") or ""
    raw = ref.removeprefix("as_of_ms:")
    return max(stamp, int(raw)) if ref.startswith("as_of_ms:") and raw.isdecimal() else stamp


def _setup(row: dict[str, Any]) -> dict[str, Any]:
    return json.loads(row.get("setup_json") or "{}")


_PLAN_SETUP_FIELDS = {
    "setup_kind", "structure_tf", "trigger_tf", "entry_mode", "invalidation_low", "invalidation_high",
    "structure_atr", "counter_trend",
}


def _plan_setup(row: dict[str, Any]) -> dict[str, Any]:
    setup = _setup(row)
    fields = {key: value for key, value in setup.items() if key in _PLAN_SETUP_FIELDS}
    if fields.get("structure_atr") is None:
        context = setup.get("context_snapshot") or {}
        atr = (context.get("geometry") or {}).get("structure_atr")
        if isinstance(atr, (int, float)) and math.isfinite(atr) and atr > 0:
            fields["structure_atr"] = atr
    policy = (setup.get("geometry") or {}).get("exit_policy")
    if isinstance(policy, dict) and policy.get("mode") in {"tp1_full", "split_50_50"}:
        fields["exit_policy"] = course_exit_policy(policy["mode"] == "tp1_full")
    if "counter_trend" not in fields:
        context = setup.get("context_snapshot") or {}
        fields["counter_trend"] = bool((context.get("geometry") or {}).get("counter_trend", False))
    else:
        fields["counter_trend"] = bool(fields["counter_trend"])
    return fields


def _replay_limits(row: dict[str, Any]) -> tuple[int, int]:
    meta = _setup(row)
    if not meta:
        return pending_deadline_ms(_activation_ms(row), timeframe_ms=PLAN_TIMEFRAME_MS), TRADE_TTL_MS
    active_from = (_activation_ms(row) + MINUTE_MS - 1) // MINUTE_MS * MINUTE_MS
    tf_name = meta["structure_tf"]
    tf = TIMEFRAME_MS[tf_name]
    if meta["entry_mode"] == "next_open":
        expiry = active_from + 3 * MINUTE_MS
    else:
        expiry = active_from + min(4 * tf, 12 * TIMEFRAME_MS["1h"])
    ttl = TRADE_TTL_BY_TF.get(tf_name, 48 * tf)
    return expiry, ttl



def _entered_at_open(row):
    recorded = row.get("model_entry_at_open")
    if recorded is not None:
        return bool(recorded)
    return _setup(row).get("entry_mode") == "next_open"

def _entry_candle_start(entered: int, *, at_open: bool) -> int:
    # Legacy limit rows are stamped at the minute close. Actual intraminute
    # fills carry a sub-minute stamp and belong to that same minute.
    return entered if at_open else (entered - 1) // MINUTE_MS * MINUTE_MS


def signal_pending_deadline(row: dict[str, Any]) -> int:
    return _replay_limits(row)[0]


def funding_carry(direction_sign, entry_ms, exit_ms, legs, settlements):
    if not settlements:
        return None
    rates = {stamp: rate for stamp, rate in settlements
             if entry_ms < stamp <= exit_ms and math.isfinite(rate)}
    return math.fsum(-direction_sign * rate * max(0.0, 1.0 - sum(
        weight for closed, weight in legs if closed < stamp
    )) for stamp, rate in rates.items())


def course_markouts(direction, entry_ms, fill, candles):
    by_open = {bar.ts_ms: bar.close for bar in candles}
    sign = 1 if direction == "LONG" else -1
    result = {}
    for minutes in (1, 5, 15):
        target = entry_ms + minutes * MINUTE_MS
        # The candle must have closed by the horizon, even for an intraminute fill.
        opened = target // MINUTE_MS * MINUTE_MS - MINUTE_MS
        close = by_open.get(opened)
        result[f"markout_{minutes}m_bps"] = (
            sign * (close / fill - 1) * 10_000 if close is not None and math.isfinite(close) else None
        )
    return result


async def expire_pending_data_gap(repository, signal_id: str, as_of_ms: int) -> None:
    row = await repository.get_signal(signal_id)
    if row is not None and row["state"] == "PENDING":
        deadline = signal_pending_deadline(row)
        if as_of_ms >= deadline:
            await repository.update_signal_state(
                signal_id, "EXPIRED", closed_at_ms=deadline, reject_reason="UNVERIFIABLE_DATA_GAP",
            )


def signal_replay_window(row: dict[str, Any], as_of_ms: int) -> tuple[int, int]:
    """Return the bounded interval of minute opens needed to reconstruct this signal."""
    expiry, trade_ttl = _replay_limits(row)
    if row["state"] == "IN_TRADE":
        entered = row["entered_at_ms"]
        start = _entry_candle_start(entered, at_open=_entered_at_open(row))
        deadline = (entered + trade_ttl + MINUTE_MS - 1) // MINUTE_MS * MINUTE_MS
    else:
        activated = _activation_ms(row)
        start = (activated + MINUTE_MS - 1) // MINUTE_MS * MINUTE_MS
        deadline = expiry + trade_ttl
    return start, min(as_of_ms, deadline) // MINUTE_MS * MINUTE_MS


@dataclass(frozen=True, slots=True)
class TrackOutcome:
    track_type: str
    exit_ts_ms: int
    exit_price: float
    exit_reason: str
    pnl_pct_net: float
    pnl_r_net: float
    mfe_r: float
    mae_r: float

    def as_repository_dict(self) -> dict[str, Any]:
        return {
            "exit_ts_ms": self.exit_ts_ms,
            "exit_price": self.exit_price,
            "exit_reason": self.exit_reason,
            "pnl_pct_net": self.pnl_pct_net,
            "pnl_r_net": self.pnl_r_net,
            "mfe_r": self.mfe_r,
            "mae_r": self.mae_r,
        }


@dataclass(slots=True)
class _Track:
    track_type: str
    remaining: float = 1.0
    tp1_seen: bool = False
    be_armed: bool = False
    ambiguous: bool = False
    realized_pnl_pct: float = 0.0
    realized_r: float = 0.0
    exit_price_weighted: float = 0.0
    outcome: Optional[TrackOutcome] = None
    exit_legs: list[tuple[int, float]] = field(default_factory=list)


@dataclass(slots=True)
class _Trade:
    plan: SignalPlan
    entry_ms: int
    entry: float
    direction_sign: int
    cost_pct: float
    risk_pct: float
    be_price: float
    deadline_ms: int
    timeframe_ms: int
    tracks: dict[str, _Track]
    mfe_r: float = 0.0
    mae_r: float = 0.0
    last_bar_end_ms: int = 0
    origin_open: float | None = None
    adverse_bodies: int = 0
    invalidated_at_ms: int | None = None
    risk_scale: float = 1.0
    trap_adverse_closes: int = 0
    trap_breakeven: bool = False
    trap_armed_at_ms: int | None = None
    touched_targets: set[str] = field(default_factory=set)
    policy_id: str | None = None
    funding_history: Any = None


def touch_only_fill(direction: str, entry: float, candle: Candle) -> bool:
    if not candle.low <= entry <= candle.high or entry <= 0:
        return False
    if direction == "LONG":
        return candle.low >= entry * (1 - .0002)
    return direction == "SHORT" and candle.high <= entry * (1 + .0002)



class SignalJournal(Protocol):
    """The writes the model needs from SQLite and offline replay alike."""

    async def update_signal_state(
        self, signal_id: str, new_state: str, *, triggered_at_ms: int | None = None,
        entered_at_ms: int | None = None, closed_at_ms: int | None = None,
        entry_fill_px: float | None = None, reject_reason: str | None = None,
        event_details: dict[str, Any] | None = None,
    ) -> None: ...

    async def record_first_touch(self, signal_id: str, stamp: int, *, exchange: str, source: str) -> None: ...

    async def record_trade_events(self, signal_id: str, events: Iterable[dict[str, Any]]) -> None: ...

    async def record_ab_outcomes(
        self, *, signal_id: str, track_a: dict[str, Any] | None, track_b: dict[str, Any] | None,
        track_c: dict[str, Any] | None = None, close_signal: bool = False,
        events: Iterable[dict[str, Any]] = (), data_watermark_ms: int | None = None,
    ) -> None: ...


class SignalBook:
    """Track A (partial + cost-adjusted BE) and B (hold) on the same closed bars."""

    def __init__(self, repository: SignalJournal | None = None) -> None:
        self.repository: Any = repository
        self._trades: dict[str, _Trade] = {}

    async def replay_active(
        self, row: dict[str, Any], candles: Sequence[Candle], *, as_of_ms: int,
        trade_paths=None, entry_flow=None, funding_history=None, tick_size=None,
    ) -> None:
        """Reconstruct an active signal from a contiguous, causal sequence of closed bars."""
        policy_id = row.get("model_outcome_policy_id")
        if policy_id not in (OUTCOME_POLICY_ID, None):
            logging.getLogger(__name__).error("Unknown outcome policy %s for %s", policy_id, row["signal_id"])
            return
        plan = SignalPlan(
            row["signal_id"], row["symbol"], row["strategy_id"], row["direction"], row["state"],
            row["formed_at_ms"], row["triggered_at_ms"], row["entry_price"], row["sl_price"],
            row["tp1_price"], row["tp2_price"], row["cost_pct"], row["rr_net"],
            row["zone_id"], row["reject_reason"], **_plan_setup(row),
        )
        if plan.entry is None or plan.sl is None or plan.tp1 is None:
            raise ValueError(f"Неполный план: {plan.signal_id}")
        start, end = signal_replay_window(row, as_of_ms)
        if end <= start:
            return
        expires, ttl = _replay_limits(row)
        entered = row["entered_at_ms"]
        entry_at_open = _entered_at_open(row)
        activation = _activation_ms(row)
        fill = row.get("entry_fill_px") or plan.entry
        cursor = start
        long_side = plan.direction == "LONG"
        sign = 1 if long_side else -1
        min_gap = None
        existing_touch_ms = row.get("first_touch_ms")
        touch_to_record = (
            row.get("admitted_at_ms")
            if existing_touch_ms is None or row.get("first_touch_source") == "candle_close_bound" else None
        )
        try:
            for candle in candles:
                if candle.ts_ms < cursor:
                    continue
                if candle.ts_ms != cursor or cursor >= end:
                    break
                close = cursor + MINUTE_MS
                lower = activation if entered is None else min(activation, entered)
                path = tuple((stamp, px) for stamp, px in (trade_paths or {}).get(cursor, ())
                             if max(cursor, lower) <= stamp < close)
                if (touch_to_record is not None and (existing_touch_ms is None or cursor < existing_touch_ms)
                        and sign * ((candle.low if long_side else candle.high) - plan.entry) <= 0):
                    touch_stamp = next((stamp for stamp, price in path
                                        if stamp >= touch_to_record and sign * (price - plan.entry) <= 0), None)
                    source = "agg_trade"
                    if (touch_stamp is None and existing_touch_ms is None and not path
                            and cursor >= touch_to_record):
                        touch_stamp, source = close, "candle_close_bound"
                    if touch_stamp is not None:
                        await self.repository.record_first_touch(
                            plan.signal_id, touch_stamp, exchange="binanceusdm", source=source,
                        )
                        touch_to_record = None
                entry_touch = None
                if entered is None:
                    if close > expires:
                        break
                    hit_entry = candle.low <= plan.entry <= candle.high
                    hit_stop = candle.low <= plan.sl if long_side else candle.high >= plan.sl
                    hit_target = candle.high >= plan.tp1 if long_side else candle.low <= plan.tp1
                    at_open = plan.setup_kind is not None and (
                        plan.entry_mode == "next_open" or sign * (candle.open - plan.entry) <= 0
                    )
                    reason = None
                    if sign * (candle.open - plan.sl) <= 0:
                        reason = "MISSED_OPEN_PAST_SL"
                    elif sign * (candle.open - plan.tp1) >= 0:
                        reason = "MISSED_OPEN_PAST_TP1"
                    elif not at_open and not hit_entry:
                        if hit_stop:
                            reason = "MISSED_SL_BEFORE_ENTRY"
                        elif hit_target:
                            reason = "MISSED_TP1_BEFORE_ENTRY"
                    if at_open and reason is None:
                        if candle.open <= 0 or plan.cost_pct is None:
                            return
                        risk = sign * (candle.open - plan.sl) / candle.open + plan.cost_pct
                        target_px = plan.tp1 if plan.tp1_full else plan.tp2
                        if target_px is None:
                            return
                        reward = sign * (target_px - candle.open) / candle.open - plan.cost_pct
                        required_rr = min_target_net_r(
                            counter_trend=plan.tp1_full,
                            setup_kind=plan.setup_kind,
                        )
                        if risk <= 0 or reward / risk < required_rr:
                            reason = "MISSED_OPEN_RR_BELOW_3"
                        else:
                            hit_entry, fill = True, candle.open
                    if path and reason is None and not at_open and hit_entry:
                        index = next((i for i, (_, price) in enumerate(path) if sign * (price - plan.entry) <= 0), None)
                        before_entry = path[:index] if index is not None else path
                        if any(sign * (price - plan.tp1) >= 0 for _, price in before_entry):
                            reason = "MISSED_TP1_BEFORE_ENTRY"
                        else:
                            if index is not None:
                                entry_touch = path[index][0]
                            path = path[index:] if index is not None else ()
                    if plan.entry_mode == "limit":
                        if reason and reason.startswith("MISSED_OPEN_"):
                            closest = candle.open
                        else:
                            closest = candle.low if long_side else candle.high
                        gap = sign * (closest - plan.entry)
                        min_gap = gap if min_gap is None else min(min_gap, gap)
                    if reason:
                        details = None
                        if min_gap is not None:
                            details = {
                                "min_gap_to_entry_pct": 100 * min_gap / plan.entry if plan.entry > 0 else None,
                                "min_gap_to_entry_atr": min_gap / plan.structure_atr if plan.structure_atr else None,
                            }
                        await self.repository.update_signal_state(
                            plan.signal_id, "MISSED", closed_at_ms=close, reject_reason=reason, event_details=details,
                        )
                        return
                    if hit_entry:
                        if entry_at_open or at_open:
                            entered = candle.ts_ms
                        elif entry_touch is not None and cursor <= entry_touch < close:
                            entered = entry_touch
                        else:
                            entered = close
                        entry_at_open = at_open or entry_at_open or entered == cursor
                        self._open_replayed_trade(
                            plan, entered, fill, ttl,
                            policy_id=policy_id,
                            funding_history=funding_history,
                        )
                        kwargs = {"entry_fill_px": fill} if plan.setup_kind else {}
                        entry_reference = "agg_trade" if entry_touch is not None else "minute_range"
                        if at_open:
                            entry_reference = "minute_open"
                        details = {
                            "entry_reference": entry_reference,
                            "entry_plan_age_ms": entered - _activation_ms(row),
                            "entry_context": "price_only",
                            "entry_at_open": entry_at_open,
                        }
                        if entry_flow is not None:
                            details["entry_context"] = entry_flow(plan.symbol, as_of_ms=entered)
                        if entry_touch is not None and entry_touch != entered:
                            details["entry_touch_ms"] = entry_touch
                        if plan.entry_mode == "limit":
                            if entry_touch is not None or (at_open and path and sign * (path[0][1] - plan.entry) <= 0):
                                evidence = "agg_trade_confirmed"
                            elif (tick_size is not None and math.isfinite(tick_size) and tick_size > 0
                                  and sign * (plan.entry - (candle.low if long_side else candle.high))
                                  >= 2 * tick_size - 1e-12):
                                evidence = "trade_through_2ticks"
                            else:
                                evidence = "touch_only_ohlc"
                            details.update(fill_evidence=evidence, touch_only_fill=evidence == "touch_only_ohlc")
                        if details:
                            kwargs["event_details"] = details
                        await self.repository.update_signal_state(plan.signal_id, "IN_TRADE", entered_at_ms=entered, **kwargs)  # type: ignore[arg-type]
                elif plan.signal_id not in self._trades:
                    self._open_replayed_trade(
                        plan, entered, fill, ttl,
                        policy_id=policy_id,
                        funding_history=funding_history,
                    )
                if entered is not None:
                    entry_bar = candle.ts_ms == _entry_candle_start(entered, at_open=entry_at_open)
                    if entry_bar and path and plan.entry_mode == "limit":
                        index = next((i for i, (stamp, price) in enumerate(path)
                                      if sign * (price - plan.entry) <= 0
                                      and (entered == close or stamp >= entered)), None)
                        path = path[index:] if index is not None else ()
                    if entry_bar and not path and (not plan.setup_kind or (
                        plan.entry_mode == "limit" and (
                            candle.open > plan.entry if long_side else candle.open < plan.entry
                        )
                    )):
                        # A favorable excursion could have occurred before an intrabar limit fill.
                        favorable_hit = candle.high >= plan.tp1 if long_side else candle.low <= plan.tp1
                        if plan.setup_kind and favorable_hit:
                            for track in self._trades[plan.signal_id].tracks.values():
                                track.ambiguous = True
                        candle = replace(
                            candle, open=fill, close=fill,
                            high=fill if long_side else candle.high,
                            low=candle.low if long_side else fill,
                        )
                    outcome = await self.on_closed_candle(
                        plan.signal_id, candle, as_of_ms=as_of_ms, close_signal=True,
                        entry_bar=entry_bar, trade_path=path,
                    )
                    if outcome is not None:
                        return
                cursor = close
            if entered is None and as_of_ms >= expires:
                reason = None if cursor >= expires // MINUTE_MS * MINUTE_MS else "UNVERIFIABLE_DATA_GAP"
                await self.repository.update_signal_state(
                    plan.signal_id, "EXPIRED", closed_at_ms=expires, reject_reason=reason,
                )
            elif entered is not None and as_of_ms >= entered + ttl and cursor < end:
                await self.repository.update_signal_state(
                    plan.signal_id, "CENSORED_AFTER_ENTRY", closed_at_ms=entered + ttl,
                    reject_reason="CENSORED_AFTER_ENTRY",
                )
        finally:
            self._trades.pop(plan.signal_id, None)

    def _open_replayed_trade(
        self, plan: SignalPlan, entered: int, fill: float, ttl: int, *,
        policy_id=None, funding_history=None,
    ) -> None:
        self.open_trade(
            replace(plan, state="IN_TRADE"), entry_ms=entered,
            entry_price=fill, deadline_ms=entered + ttl, timeframe_ms=MINUTE_MS,
        )
        trade = self._trades[plan.signal_id]
        trade.policy_id = policy_id
        trade.funding_history = funding_history

    def open_trade(
        self,
        plan: SignalPlan,
        *,
        entry_ms: int,
        entry_price: Optional[float] = None,
        deadline_ms: int,
        timeframe_ms: int = 900_000,
    ) -> None:
        if plan.state != "IN_TRADE" or plan.entry is None or plan.sl is None or plan.tp1 is None or plan.tp2 is None:
            raise ValueError("SignalBook требует IN_TRADE с entry, sl, tp1 и tp2")
        entry = entry_price if entry_price is not None else plan.entry
        if not math.isfinite(entry) or entry <= 0 or timeframe_ms <= 0 or deadline_ms <= entry_ms:
            raise ValueError("Некорректные параметры входа или TIME_STOP")
        if plan.direction.upper() not in {"LONG", "BUY", "SHORT", "SELL"}:
            raise ValueError("Направление сделки должно быть LONG или SHORT")
        sign = 1 if plan.direction.upper() in {"LONG", "BUY"} else -1
        if plan.cost_pct is None or not math.isfinite(plan.cost_pct):
            raise ValueError("Для парного учёта необходима измеренная оценка издержек")
        cost = plan.cost_pct
        risk = abs(entry - plan.sl) / entry + cost
        if risk <= 0:
            raise ValueError("NetRisk должен быть положительным")
        be_price = entry + sign * cost * entry
        if plan.signal_id in self._trades:
            raise ValueError(f"Сделка уже есть в SignalBook: {plan.signal_id}")
        risk_scale = 0.5 if plan.counter_trend or plan.structure_tf == "15m" else 1.0
        self._trades[plan.signal_id] = _Trade(
            plan, entry_ms, entry, sign, cost, risk, be_price,
            deadline_ms, timeframe_ms,
            {
                "TRACK_A_BE": _Track("TRACK_A_BE"),
                "TRACK_B_HOLD": _Track("TRACK_B_HOLD"),
                "TRACK_C_BE_1R": _Track("TRACK_C_BE_1R"),
            },
            risk_scale=risk_scale,
        )

    async def on_closed_candle(
        self, signal_id: str, candle: Candle, *, as_of_ms: int,
        close_signal: bool = False, entry_bar: bool = False, trade_path=(),
    ) -> Optional[dict[str, Any]]:
        trade = self._trades.get(signal_id)
        if trade is None:
            raise KeyError(f"Активная сделка не найдена: {signal_id}")
        close_ts = candle.ts_ms + trade.timeframe_ms
        if close_ts > as_of_ms:
            raise ValueError("Незакрытая свеча не может обновлять SignalBook")
        if close_ts <= trade.last_bar_end_ms or (
            candle.ts_ms < trade.entry_ms and not (entry_bar and close_ts >= trade.entry_ms)
        ):
            raise ValueError("Свечи должны поступать строго по времени после входа")
        trade.last_bar_end_ms = close_ts
        if not trade_path:
            sl = trade.plan.sl
            sign = trade.direction_sign
            stop_hit = sl is not None and (candle.low <= sl if sign > 0 else candle.high >= sl)
            open_past_tp1 = sign * (candle.open - trade.plan.tp1) >= 0 if trade.plan.tp1 is not None else False
            if stop_hit and not open_past_tp1:
                capped = replace(
                    candle,
                    high=min(candle.high, max(candle.open, trade.entry)) if sign > 0 else candle.high,
                    low=max(candle.low, min(candle.open, trade.entry)) if sign < 0 else candle.low,
                )
                self._update_excursions(trade, capped)
            else:
                self._update_excursions(trade, candle)
        if trade.plan.setup_kind:
            self._update_structure(trade, candle, close_ts)
        events = []
        sign = trade.direction_sign
        extreme = candle.high if sign > 0 else candle.low
        first_tp1 = None
        saw_tp1_a = trade.tracks["TRACK_A_BE"].tp1_seen
        if trade_path:
            sl = trade.plan.sl
            sl_hit = False
            was_open = {t.track_type for t in trade.tracks.values() if t.outcome is None}
            for instant, price in trade_path:
                open_tracks = [t for t in trade.tracks.values() if t.outcome is None]
                if not open_tracks:
                    break
                tick = Candle(instant, price, price, price, price, 0.0)
                if not sl_hit:
                    if sl is not None and sign * (price - sl) <= 0:
                        sl_hit = True
                        self._update_excursions(trade, Candle(instant, sl, sl, sl, sl, 0.0))
                    else:
                        self._update_excursions(trade, tick)
                for track in open_tracks:
                    self._advance_track(trade, track, tick, instant, ordered=True)
                    if track.track_type == "TRACK_A_BE" and not saw_tp1_a and track.tp1_seen and first_tp1 is None:
                        first_tp1 = instant
            open_tracks = [t for t in trade.tracks.values() if t.outcome is None]
            if open_tracks:
                close_tick = Candle(close_ts, candle.close, candle.close, candle.close, candle.close, 0.0)
                if not sl_hit:
                    if sl is not None and sign * (candle.close - sl) <= 0:
                        sl_hit = True
                        self._update_excursions(trade, Candle(close_ts, sl, sl, sl, sl, 0.0))
                    else:
                        self._update_excursions(trade, close_tick)
                for track in open_tracks:
                    self._advance_track(trade, track, close_tick, close_ts, ordered=True)
            for track in trade.tracks.values():
                if track.track_type not in was_open:
                    continue
                if track.track_type == "TRACK_A_BE" and not saw_tp1_a and track.tp1_seen:
                    events.append({"kind": "TP1_PARTIAL", "track": track.track_type,
                                   "event_ts_ms": first_tp1 if first_tp1 is not None else close_ts,
                                   "price": trade.plan.tp1, "details": {"fraction": 0.5, "ambiguous": track.ambiguous}})
                if track.outcome is not None:
                    outcome = track.outcome
                    events.append({"kind": "TRACK_CLOSED", "track": track.track_type, "event_ts_ms": outcome.exit_ts_ms,
                                   "price": outcome.exit_price, "reason": outcome.exit_reason,
                                   "details": {"pnl_r": outcome.pnl_r_net, "mfe_r": outcome.mfe_r, "mae_r": outcome.mae_r}})
        else:
            for track in trade.tracks.values():
                if track.outcome is not None:
                    continue
                saw_tp1 = track.tp1_seen
                self._advance_track(trade, track, candle, close_ts)
                if track.track_type == "TRACK_A_BE" and not saw_tp1 and track.tp1_seen:
                    events.append({"kind": "TP1_PARTIAL", "track": track.track_type,
                                   "event_ts_ms": close_ts,
                                   "price": trade.plan.tp1, "details": {"fraction": 0.5, "ambiguous": track.ambiguous}})
                if track.outcome is not None:
                    outcome = track.outcome
                    events.append({"kind": "TRACK_CLOSED", "track": track.track_type, "event_ts_ms": outcome.exit_ts_ms,
                                   "price": outcome.exit_price, "reason": outcome.exit_reason,
                                   "details": {"pnl_r": outcome.pnl_r_net, "mfe_r": outcome.mfe_r, "mae_r": outcome.mae_r}})
        closed = all(track.outcome is not None for track in trade.tracks.values())
        stopped_all_on_bar = (
            not trade_path and closed
            and all(
                t.outcome is not None and t.outcome.exit_ts_ms == close_ts and "SL" in t.outcome.exit_reason
                for t in trade.tracks.values()
            )
        )
        active_end = (max(track.outcome.exit_ts_ms for track in trade.tracks.values() if track.outcome is not None) if closed else close_ts)
        targets = [("TP1", trade.plan.tp1)]
        if trade.plan.tp1 != trade.plan.tp2 and not (trade.plan.setup_kind and trade.plan.tp1_full):
            targets.append(("TP2", trade.plan.tp2))
        for target, price in targets:
            if target in trade.touched_targets or stopped_all_on_bar or price is None:
                continue
            if trade_path:
                first = next((instant for instant, touch in trade_path
                              if instant <= active_end and sign * (touch - price) >= 0), None)
            else:
                first = close_ts if sign * (extreme - price) >= 0 else None
            if first is not None:
                trade.touched_targets.add(target)
                events.append({"kind": "TP_TOUCHED", "track": target, "event_ts_ms": first, "price": price})
        if closed:
            a = trade.tracks["TRACK_A_BE"].outcome
            b = trade.tracks["TRACK_B_HOLD"].outcome
            c = trade.tracks["TRACK_C_BE_1R"].outcome
            if a is None or b is None:
                raise RuntimeError('Closed model trade is missing an A or B outcome')
            result = {
                "signal_id": signal_id,
                "track_a": a,
                "track_b": b,
                "track_c": c,
                "delta_r": b.pnl_r_net - a.pnl_r_net,
                "be_whipsaw_flag": a.exit_reason == "BE" and b.exit_reason == "TP2",
            }
            if self.repository is not None:
                outcomes = await self._repository_outcomes(trade, trade.tracks)
                await self.repository.record_ab_outcomes(
                    signal_id=signal_id,
                    track_a=outcomes["TRACK_A_BE"], track_b=outcomes["TRACK_B_HOLD"],
                    track_c=outcomes["TRACK_C_BE_1R"],
                    events=events, data_watermark_ms=close_ts,
                    **({"close_signal": True} if close_signal else {}),
                )
            del self._trades[signal_id]
            return result
        if events and self.repository is not None:
            just_closed = {event["track"] for event in events if event["kind"] == "TRACK_CLOSED"}
            if just_closed:
                outcomes = await self._repository_outcomes(trade, just_closed)
                await self.repository.record_ab_outcomes(
                    signal_id=signal_id, track_a=outcomes["TRACK_A_BE"],
                    track_b=outcomes["TRACK_B_HOLD"], track_c=outcomes["TRACK_C_BE_1R"], events=events, data_watermark_ms=close_ts,
                )
            else:
                await self.repository.record_trade_events(signal_id, events)
        return None

    async def _repository_outcomes(self, trade: _Trade, selected):
        outcomes = {key: track.outcome if key in selected else None for key, track in trade.tracks.items()}
        ends = [outcome.exit_ts_ms for outcome in outcomes.values() if outcome is not None]
        rates = None
        if ends and trade.funding_history is not None and trade.plan.structure_tf in {"1h", "4h"}:
            rates = await trade.funding_history(trade.plan.symbol, trade.entry_ms, max(ends))
        result = {}
        for key, outcome in outcomes.items():
            if outcome is None:
                result[key] = None
                continue
            carry = funding_carry(trade.direction_sign, trade.entry_ms, outcome.exit_ts_ms,
                                  trade.tracks[key].exit_legs, rates)
            carry_r = carry / trade.risk_pct * trade.risk_scale if carry is not None else None
            result[key] = {
                **outcome.as_repository_dict(), "outcome_policy_id": trade.policy_id,
                "risk_scale": trade.risk_scale, "funding_carry_pct": carry, "funding_carry_r": carry_r,
                "pnl_r_net_with_carry": outcome.pnl_r_net + carry_r if carry_r is not None else None,
            }
        return result

    def _update_excursions(self, trade: _Trade, candle: Candle) -> None:
        sign = trade.direction_sign
        sl = trade.plan.sl
        favorable = (
            (candle.high - trade.entry) if sign > 0
            else (trade.entry - candle.low)
        )
        adverse_px = candle.low if sign > 0 else candle.high
        sl_crossed = sl is not None and sign * (adverse_px - sl) <= 0
        if sl_crossed and sl is not None:
            adverse_px = sl if sign * (candle.open - sl) > 0 else candle.open
        adverse = (trade.entry - adverse_px) if sign > 0 else (adverse_px - trade.entry)
        mae_candidate = -adverse / trade.entry / trade.risk_pct
        if sl_crossed and sl is not None and sign * (candle.open - sl) > 0:
            mae_candidate = max(-1.0, mae_candidate)
        trade.mfe_r = max(trade.mfe_r, favorable / trade.entry / trade.risk_pct)
        trade.mae_r = min(trade.mae_r, mae_candidate)

    @staticmethod
    def _update_structure(trade: _Trade, candle: Candle, close_ts: int) -> None:
        if trade.plan.structure_tf is None:
            return
        width = TIMEFRAME_MS[trade.plan.structure_tf]
        if candle.ts_ms % width == 0 and candle.ts_ms >= trade.entry_ms:
            trade.origin_open = candle.open
        if close_ts % width != 0 or trade.origin_open is None:
            return
        if trade.invalidated_at_ms is None:
            SignalBook._check_structure_invalidation(trade, candle.close, close_ts)
        if not trade.trap_breakeven:
            SignalBook._update_trap_arm(trade, candle.close, close_ts)
        trade.origin_open = None

    @staticmethod
    def _check_structure_invalidation(trade: _Trade, close: float, close_ts: int) -> None:
        plan, sign, opened = trade.plan, trade.direction_sign, trade.origin_open
        boundary = plan.invalidation_low if sign > 0 else plan.invalidation_high
        if opened is None or boundary is None:
            return
        outside = max(opened, close) < boundary if sign > 0 else min(opened, close) > boundary
        trade.adverse_bodies = trade.adverse_bodies + 1 if outside else 0
        if trade.adverse_bodies >= 2:
            trade.invalidated_at_ms = close_ts

    @staticmethod
    def _update_trap_arm(trade: _Trade, close: float, close_ts: int) -> None:
        plan, sign = trade.plan, trade.direction_sign
        protected = trade.entry
        if plan.setup_kind == "RANGE":
            boundary = plan.invalidation_low if sign > 0 else plan.invalidation_high
            if boundary is not None:
                protected = boundary
        if sign * (close - protected) < 0:
            trade.trap_adverse_closes += 1
            if trade.trap_adverse_closes >= 2:
                trade.trap_breakeven = True
                trade.trap_armed_at_ms = close_ts
        else:
            trade.trap_adverse_closes = 0

    def _advance_track(self, trade: _Trade, track: _Track, candle: Candle, ts_ms: int, *, ordered: bool = False) -> None:
        plan, sign = trade.plan, trade.direction_sign
        sl, tp1, tp2 = plan.sl, plan.tp1, plan.tp2
        if sl is None or tp1 is None or tp2 is None:
            raise RuntimeError('Model trade is missing its stop or target prices')
        stop_touched = candle.low <= sl if sign > 0 else candle.high >= sl
        tp1_touched = candle.high >= tp1 if sign > 0 else candle.low <= tp1
        tp2_touched = candle.high >= tp2 if sign > 0 else candle.low <= tp2

        if plan.tp1_full and plan.setup_kind:
            one_r_distance = abs(trade.entry - sl) if track.track_type == "TRACK_C_BE_1R" else trade.risk_pct * trade.entry
            one_r_price = trade.entry + sign * one_r_distance
            one_r_touched = candle.high >= one_r_price if sign > 0 else candle.low <= one_r_price
            uses_be = track.track_type in {"TRACK_A_BE", "TRACK_C_BE_1R"}
            active_stop = trade.be_price if uses_be and track.be_armed else sl
            if sign * (candle.open - active_stop) <= 0:
                reason = "BE" if active_stop == trade.be_price else "SL"
                self._finish_leg(trade, track, track.remaining, candle.open, reason, ts_ms)
                return
            if sign * (candle.open - tp1) >= 0:
                self._finish_leg(trade, track, track.remaining, tp1, "TP1", ts_ms)
                return
            if sign * ((candle.low if sign > 0 else candle.high) - active_stop) <= 0 and tp1_touched:
                track.ambiguous = True
            if trade.trap_breakeven and trade.trap_armed_at_ms is not None and trade.trap_armed_at_ms < ts_ms:
                retest_be = candle.high >= trade.be_price if sign > 0 else candle.low <= trade.be_price
                if not stop_touched and retest_be and not track.be_armed:
                    self._finish_leg(trade, track, track.remaining, trade.be_price, "TRAP_BE_EXIT", ts_ms)
                    return
            if uses_be and not track.be_armed:
                if stop_touched:
                    self._finish_leg(trade, track, track.remaining, sl, "SL", ts_ms)
                    return
                if one_r_touched:
                    track.be_armed = True
                    if (not ordered
                            and sign * ((candle.low if sign > 0 else candle.high) - trade.be_price) <= 0):
                        track.ambiguous |= tp1_touched or (
                            sign * (candle.open - one_r_price) < 0 and sign * (candle.close - trade.be_price) > 0
                        )
                        self._finish_leg(trade, track, track.remaining, trade.be_price, "BE", ts_ms)
                        return
                    if tp1_touched:
                        self._finish_leg(trade, track, track.remaining, tp1, "TP1", ts_ms)
                        return
                elif tp1_touched:
                    self._finish_leg(trade, track, track.remaining, tp1, "TP1", ts_ms)
                    return
            elif uses_be and track.be_armed:
                be_touched = candle.low <= trade.be_price if sign > 0 else candle.high >= trade.be_price
                if be_touched:
                    self._finish_leg(trade, track, track.remaining, trade.be_price, "BE", ts_ms)
                    return
                if tp1_touched:
                    self._finish_leg(trade, track, track.remaining, tp1, "TP1", ts_ms)
                    return
            else:
                if stop_touched:
                    self._finish_leg(trade, track, track.remaining, sl, "SL", ts_ms)
                    return
                if tp1_touched:
                    self._finish_leg(trade, track, track.remaining, tp1, "TP1", ts_ms)
                    return
            if ts_ms >= trade.deadline_ms:
                self._finish_leg(trade, track, track.remaining, candle.close, "TIME_STOP", ts_ms)
            return

        if plan.setup_kind:
            active_stop = trade.be_price if track.track_type in {"TRACK_A_BE", "TRACK_C_BE_1R"} and track.tp1_seen else sl
            target = tp1 if track.track_type == "TRACK_A_BE" and not track.tp1_seen else tp2
            if sign * (candle.open - active_stop) <= 0:
                reason = "BE" if active_stop == trade.be_price else "SL"
                self._finish_leg(trade, track, track.remaining, candle.open, reason, ts_ms)
                return
            open_through_target = sign * (candle.open - target) >= 0
            if sign * ((candle.low if sign > 0 else candle.high) - active_stop) <= 0 and (
                sign * ((candle.high if sign > 0 else candle.low) - target) >= 0
            ) and not open_through_target:
                track.ambiguous = True
            if open_through_target and target == tp2:
                self._finish_leg(trade, track, track.remaining, tp2, "TP2", ts_ms)
                return
            if plan.setup_kind == "RANGE" and trade.invalidated_at_ms is not None and trade.invalidated_at_ms < ts_ms:
                if not stop_touched and candle.low <= trade.be_price <= candle.high and not tp1_touched:
                    self._finish_leg(trade, track, track.remaining, trade.be_price, "STRUCTURE_BE", ts_ms)
                    return
            if trade.trap_breakeven and trade.trap_armed_at_ms is not None and trade.trap_armed_at_ms < ts_ms:
                retest_be = candle.high >= trade.be_price if sign > 0 else candle.low <= trade.be_price
                if not stop_touched and retest_be and not track.tp1_seen:
                    self._finish_leg(trade, track, track.remaining, trade.be_price, "TRAP_BE_EXIT", ts_ms)
                    return

        if track.track_type == "TRACK_C_BE_1R":
            one_r_price = trade.entry + sign * abs(trade.entry - sl)
            one_r_touched = candle.high >= one_r_price if sign > 0 else candle.low <= one_r_price
            if not track.tp1_seen:
                if stop_touched:
                    self._finish_leg(trade, track, 1.0, sl, "SL", ts_ms)
                    return
                if one_r_touched:
                    track.tp1_seen = True
                    be_touched = candle.low <= trade.be_price if sign > 0 else candle.high >= trade.be_price
                    if not ordered and be_touched:
                        track.ambiguous |= tp2_touched or (
                            sign * (candle.open - one_r_price) < 0 and sign * (candle.close - trade.be_price) > 0
                        )
                        self._finish_leg(trade, track, track.remaining, trade.be_price, "BE", ts_ms)
                        return
                    if tp2_touched:
                        self._finish_leg(trade, track, 1.0, tp2, "TP2", ts_ms)
                        return
                elif tp2_touched:
                    self._finish_leg(trade, track, 1.0, tp2, "TP2", ts_ms)
                    return
            else:
                be_touched = candle.low <= trade.be_price if sign > 0 else candle.high >= trade.be_price
                if be_touched:
                    self._finish_leg(trade, track, 1.0, trade.be_price, "BE", ts_ms)
                    return
                if tp2_touched:
                    self._finish_leg(trade, track, 1.0, tp2, "TP2", ts_ms)
                    return
            if ts_ms >= trade.deadline_ms:
                self._finish_leg(trade, track, track.remaining, candle.close, "TIME_STOP", ts_ms)
            return

        if not track.tp1_seen:
            if stop_touched and not (plan.setup_kind and track.track_type == "TRACK_A_BE" and open_through_target):
                self._finish_leg(trade, track, 1.0, sl, "SL", ts_ms)
                return
            if tp1_touched:
                if plan.setup_kind and tp1 == tp2:
                    self._finish_leg(trade, track, 1.0, tp2, "TP2", ts_ms)
                    return
                track.tp1_seen = True
                if track.track_type == "TRACK_A_BE":
                    self._finish_leg(trade, track, 0.5, tp1, "TP1", ts_ms, terminal=False)
                    track.remaining = 0.5
                    be_touched = candle.low <= trade.be_price if sign > 0 else candle.high >= trade.be_price
                    if be_touched:
                        if plan.setup_kind and not open_through_target:
                            track.ambiguous = True
                        self._finish_leg(trade, track, track.remaining, trade.be_price, "BE", ts_ms)
                        return
                    if tp2_touched:
                        self._finish_leg(trade, track, track.remaining, tp2, "TP2", ts_ms)
                        return
                elif tp2_touched:
                    self._finish_leg(trade, track, 1.0, tp2, "TP2", ts_ms)
                    return
        else:
            if track.track_type == "TRACK_A_BE":
                be_touched = candle.low <= trade.be_price if sign > 0 else candle.high >= trade.be_price
                if be_touched:
                    self._finish_leg(trade, track, track.remaining, trade.be_price, "BE", ts_ms)
                    return
                if tp2_touched:
                    self._finish_leg(trade, track, track.remaining, tp2, "TP2", ts_ms)
                    return
            else:
                if stop_touched:
                    self._finish_leg(trade, track, 1.0, sl, "SL", ts_ms)
                    return
                if tp2_touched:
                    self._finish_leg(trade, track, 1.0, tp2, "TP2", ts_ms)
                    return

        if ts_ms >= trade.deadline_ms:
            self._finish_leg(trade, track, track.remaining, candle.close, "TIME_STOP", ts_ms)

    def _finish_leg(
        self,
        trade: _Trade,
        track: _Track,
        fraction: float,
        price: float,
        reason: str,
        ts_ms: int,
        *,
        terminal: bool = True,
    ) -> None:
        sign = trade.direction_sign
        exact_be = reason in BE_EXIT_REASONS and price == trade.be_price
        gross_pct = sign * (price - trade.entry) / trade.entry
        net_pct = 0.0 if exact_be else gross_pct - trade.cost_pct
        leg_r = net_pct / trade.risk_pct
        track.realized_pnl_pct += fraction * net_pct
        track.realized_r += fraction * leg_r * trade.risk_scale
        track.exit_price_weighted += fraction * price
        track.exit_legs.append((ts_ms, fraction))
        track.remaining = max(0.0, track.remaining - fraction)
        if terminal:
            # The modeled exit belongs to this track even when the OHLC path was clipped at the stop.
            mae_r = min(trade.mae_r, gross_pct / trade.risk_pct) if trade.plan.setup_kind else trade.mae_r
            track.outcome = TrackOutcome(
                track.track_type,
                ts_ms,
                track.exit_price_weighted / (1.0 - track.remaining),
                f"AMBIGUOUS_{reason}" if track.ambiguous else reason,
                track.realized_pnl_pct,
                track.realized_r,
                trade.mfe_r,
                mae_r,
            )
