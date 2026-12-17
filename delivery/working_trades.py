"""Read models for the trade timeline and cohort statistics."""

import json
from collections import Counter, defaultdict
from statistics import mean

from core.types import BE_EXIT_REASONS, FLAT_R_EPS
from strategies.course import DECISION_POLICY_ID, SIGNAL_LOGIC_VERSION
from strategies.fsm import REJECT_REASONS_RU

ADMITTED = """COALESCE(s.admitted_at_ms, MAX(s.formed_at_ms, COALESCE(s.triggered_at_ms,0),
              COALESCE(CAST(SUBSTR(s.snapshot_ref,10) AS INTEGER),0)))"""
LIFECYCLE_FIELDS = """s.structural_candle_close_ms,s.evaluation_started_at_ms,
    (SELECT MIN(d.created_at_ms) FROM delivery_outbox d WHERE d.dedup_key='course:'||s.signal_id)
        AS root_outbox_created_at_ms,s.admitted_at_ms,s.tg_ack_ms,s.first_touch_ms,
    s.first_touch_exchange,s.first_touch_source,s.vst_attempt_ms,s.vst_mark_price,s.vst_touched_before_submit,
    s.vst_response_ms,s.vst_first_fill_ms,s.vst_full_fill_ms,s.vst_avg_fill_price,s.terminal_reason"""
TIMELINESS_COUNTS = ("proven_before_touch", "proven_late", "no_touch_observed", "unknown")
LIFECYCLE_COUNTS = ("admitted", *TIMELINESS_COUNTS, "model_filled", "vst_accepted", "vst_filled")
ENTRY_EVIDENCE = ("agg_trade_confirmed", "trade_through_2ticks", "touch_only_ohlc", "next_open_model", "unknown")
ENTRY_EVIDENCE_SQL = """CASE
    WHEN s.fill_evidence IN ('agg_trade_confirmed','trade_through_2ticks','touch_only_ohlc')
        THEN s.fill_evidence
    WHEN json_extract(s.setup_json,'$.entry_mode')='next_open' THEN 'next_open_model'
    ELSE 'unknown' END"""
SIGNALS = f"""
    SELECT s.signal_id,s.symbol,s.strategy_id,s.direction,
           CASE WHEN s.terminal_reason='CENSORED_AFTER_ENTRY' THEN s.terminal_reason ELSE s.state END AS state,s.logic_version,
           s.decision_policy_id,s.fill_evidence,s.markouts_json,
           json_extract(s.setup_json,'$.structure_tf') AS structure_tf,
           json_extract(s.setup_json,'$.setup_kind') AS setup_kind,
           json_extract(s.setup_json,'$.entry_mode') AS entry_mode,
           s.formed_at_ms,{ADMITTED} AS admitted_at_ms,s.entered_at_ms,s.closed_at_ms,s.reject_reason,
           s.entry_price,s.sl_price,s.tp1_price,s.tp2_price,s.entry_fill_px,s.cost_pct,s.rr_net,
           (SELECT json_extract(e.details_json,'$.touch_only_fill')
            FROM trade_events e WHERE e.signal_id=s.signal_id AND e.source='candle_simulation'
              AND e.kind='ENTRY_FILLED' AND json_type(e.details_json,'$.touch_only_fill') IN ('true','false')
            ORDER BY e.event_ts_ms,e.id LIMIT 1) AS touch_only_fill,
           s.tg_published_at_ms,(s.tg_root_msg_id IS NOT NULL) AS published
    ,{LIFECYCLE_FIELDS.replace("s.admitted_at_ms,", "", 1)}
    FROM signals s
"""  # nosec B608 # Fixed clauses and evidence labels; request values are bound.


def cohort_filter(*, since_ms=None, strategy_id=None, tf=None, symbol=None,
                  direction=None, profile_method=None, entry_mode=None):
    fields = {
        ADMITTED: (">=", since_ms),
        "s.logic_version": ("=", SIGNAL_LOGIC_VERSION),
        "s.decision_policy_id": ("=", DECISION_POLICY_ID),
        "s.strategy_id": ("=", strategy_id),
        "json_extract(s.setup_json,'$.structure_tf')": ("=", tf),
        "s.symbol": ("=", symbol),
        "s.direction": ("=", direction),
        "json_extract(s.setup_json,'$.profile_method')": ("=", profile_method),
        "json_extract(s.setup_json,'$.entry_mode')": ("=", entry_mode),
    }
    choices = [(f"{field}{op}?", value) for field, (op, value) in fields.items() if value is not None]
    return (" AND ".join(clause for clause, _ in choices) or "1=1", tuple(value for _, value in choices))


def outcome_cohort(where, params, policy):
    params = (*params, policy)
    return f"""
        WITH selected_signals AS (SELECT s.* FROM signals s WHERE {where}),
        selected_outcomes AS (
            SELECT o.* FROM trades_outcomes o JOIN selected_signals USING(signal_id)
            WHERE o.outcome_policy_id=?
        )
    """, params  # nosec B608 # Fixed clauses and evidence labels; request values are bound.


async def lifecycle_summary(pool, where, params):
    evidence_columns = ", ".join(
        f"COUNT(DISTINCT CASE WHEN s.entered_at_ms IS NOT NULL AND ({ENTRY_EVIDENCE_SQL})='{name}' "
        f"THEN s.signal_id END) AS model_{name}"
        for name in ENTRY_EVIDENCE
    )
    rows = await pool.fetch_all(f"""
        SELECT s.logic_version,s.strategy_id,json_extract(s.setup_json,'$.structure_tf') AS tf,
               json_extract(s.setup_json,'$.profile_method') AS profile_method,
               json_extract(s.setup_json,'$.entry_mode') AS entry_mode,
               COUNT(DISTINCT s.signal_id) AS admitted,
               COUNT(DISTINCT CASE WHEN s.tg_ack_ms < s.timing_ms AND (
                   s.timing_source IS NOT 'candle_close_bound' OR s.tg_ack_ms < s.timing_ms-60000
               ) THEN s.signal_id END) AS proven_before_touch,
               COUNT(DISTINCT CASE WHEN s.tg_ack_ms >= s.timing_ms THEN s.signal_id END) AS proven_late,
               COUNT(DISTINCT CASE WHEN s.tg_ack_ms IS NOT NULL AND s.timing_ms IS NULL
                    THEN s.signal_id END) AS no_touch_observed,
               COUNT(DISTINCT CASE WHEN s.tg_ack_ms IS NULL OR (
                   s.timing_source='candle_close_bound'
                   AND s.tg_ack_ms >= s.timing_ms-60000 AND s.tg_ack_ms < s.timing_ms
               ) THEN s.signal_id END) AS unknown,
               COUNT(DISTINCT CASE WHEN s.entered_at_ms IS NOT NULL THEN s.signal_id END) AS model_filled,
               {evidence_columns},
               COUNT(DISTINCT CASE WHEN vo.exchange_order_id IS NOT NULL THEN s.signal_id END) AS vst_accepted,
               COUNT(DISTINCT CASE WHEN (vo.filled_qty>0 AND vo.avg_fill_price>0)
                    OR vo.state IN ('FILLED','CLOSED','EMERGENCY_CLOSED')
                    OR EXISTS (SELECT 1 FROM vst_fills_v2 f WHERE f.intent_id=vo.intent_id AND f.qty>0)
                    THEN s.signal_id END) AS vst_filled
        FROM (
            SELECT *, CASE WHEN json_extract(setup_json,'$.entry_mode')='next_open'
                           THEN entered_at_ms ELSE first_touch_ms END AS timing_ms,
                      CASE WHEN json_extract(setup_json,'$.entry_mode')='next_open'
                           THEN 'model_open' ELSE first_touch_source END AS timing_source
            FROM signals
        ) s LEFT JOIN vst_orders vo ON vo.signal_id=s.signal_id
        WHERE {where}
        GROUP BY s.logic_version,s.strategy_id,tf,profile_method,entry_mode
        ORDER BY s.logic_version DESC,s.strategy_id,tf,profile_method,entry_mode
    """, params)  # nosec B608 # Fixed clauses and evidence labels; request values are bound.
    counts = {name: sum(row[name] for row in rows) for name in LIFECYCLE_COUNTS}
    timely = {name: counts[name] for name in TIMELINESS_COUNTS}
    compared = timely["proven_before_touch"] + timely["proven_late"]
    evidence = {name: sum(row[f"model_{name}"] for row in rows) for name in ENTRY_EVIDENCE}
    return {"lifecycle_counts": {**counts, "tg_timely": timely["proven_before_touch"],
                                 "model_entries_by_evidence": evidence, "telegram_touch_timing": timely},
            "lifecycle_cohorts": [{**row, "tg_timely": row["proven_before_touch"]} for row in rows],
            "timely": {**timely, "admitted_denominator": counts["admitted"], "compared_denominator": compared,
                       "proven_before_touch_rate": timely["proven_before_touch"] / compared if compared else None}}



def geometry(row, *, fill=None):
    entry = row["entry_price"] if fill is None else fill
    sl = row["sl_price"]
    sign = 1 if row["direction"] == "LONG" else -1
    risk = sign * (entry - sl) if entry is not None and sl is not None else 0
    cost = row.get("cost_pct") or 0.0
    net_risk = risk / entry + cost if risk > 0 and entry > 0 else None
    return {"entry": entry, "risk_pct": 100 * risk / entry if risk > 0 and entry > 0 else None,
            "tp2_net_r": ((sign * (row["tp2_price"] - entry) / entry - cost) / net_risk
                          if net_risk and row["tp2_price"] is not None else None),
            **{key + "_r": sign * (row[key + "_price"] - entry) / risk
               if risk > 0 and row[key + "_price"] is not None else None for key in ("tp1", "tp2")}}


async def read_working_trades(pool, *, signal_id=None, source=None, limit=100, offset=0, since_ms=0):
    source_sql = " AND EXISTS(SELECT 1 FROM working_trades w WHERE w.signal_id=s.signal_id AND w.source=?)" if source else ""
    where = "s.logic_version=? AND " + ("s.signal_id=?" if signal_id else
             f"({ADMITTED}>=? OR s.state IN ('FORMING','PENDING','IN_TRADE'))")
    params = (SIGNAL_LOGIC_VERSION, signal_id if signal_id else since_ms) + ((source,) if source else ())
    plans = await pool.fetch_all(SIGNALS + f" WHERE {where}{source_sql} ORDER BY admitted_at_ms DESC,s.signal_id LIMIT ? OFFSET ?",
                                 (*params, limit, offset))
    if not plans:
        return []
    ids = json.dumps([plan["signal_id"] for plan in plans])
    rows = await pool.fetch_all("""
        SELECT * FROM working_trades WHERE signal_id IN (SELECT value FROM json_each(?))
        AND (? IS NULL OR source=?) ORDER BY source
    """, (ids, source, source))
    vst_orders = []
    if source in (None, "bingx_vst"):
        vst_orders = await pool.fetch_all("""
            SELECT vo.*, vp.qty AS live_position_qty, vp.unrealized_pnl_usdt, vp.has_exchange_sl
            FROM vst_orders vo
            LEFT JOIN vst_positions vp ON vp.intent_id = vo.intent_id
            WHERE vo.signal_id IN (SELECT value FROM json_each(?))
            ORDER BY vo.updated_at_ms DESC
        """, (ids,))
    events = await pool.fetch_all("""
        SELECT * FROM trade_events WHERE signal_id IN (SELECT value FROM json_each(?))
        AND (? IS NULL OR source=?) ORDER BY event_ts_ms,id
    """, (ids, source, source))
    outcomes = await pool.fetch_all("""
        SELECT signal_id,track_type,exit_reason,exit_ts_ms,pnl_r_net,outcome_policy_id,risk_scale,
               funding_carry_pct,funding_carry_r,pnl_r_net_with_carry
        FROM trades_outcomes WHERE signal_id IN (SELECT value FROM json_each(?))
          AND (? IS NULL OR ?='candle_simulation')
        ORDER BY track_type
    """, (ids, source, source))
    timeline, executions = _trade_timeline(rows, events, outcomes)
    for vo in vst_orders:
        executions[vo["signal_id"]]["bingx_vst"] = {
            "signal_id": vo["signal_id"],
            "source": "bingx_vst",
            "state": vo["state"],
            "reason": vo["reason"],
            "exchange_symbol": vo["exchange_symbol"],
            "client_order_id": vo["client_order_id"],
            "entry_order_id": vo["exchange_order_id"],
            "filled_qty": vo["filled_qty"],
            "vst_fill_px": vo["avg_fill_price"],
            "target_price": vo["target_price"] if vo["target_price"] is not None else vo["tp1_price"],
            "realized_pnl_usdt": vo["realized_pnl_usdt"],
            "unrealized_pnl_usdt": vo["unrealized_pnl_usdt"],
            "has_exchange_sl": bool(vo["has_exchange_sl"]) if vo["has_exchange_sl"] is not None else None,
            "updated_at_ms": vo["updated_at_ms"],
            "events": timeline[vo["signal_id"], "bingx_vst"],
        }
    for plan in plans:
        _enrich_trade_plan(plan, timeline, executions)
    return plans


def _trade_timeline(rows, events, outcomes):
    track_outcomes = defaultdict(list)
    for outcome in outcomes:
        track_outcomes[outcome["signal_id"]].append(outcome)
    timeline = defaultdict(list)
    for event in events:
        event["details"] = json.loads(event.pop("payload_json") or "null")
        event.pop("details_json", None)
        event["reason_ru"] = REJECT_REASONS_RU.get(event["reason"], event["reason"])
        timeline[event["signal_id"], event["source"]].append(event)
    executions = defaultdict(dict)
    for row in rows:
        row.pop("execution_json", None)
        row["events"] = timeline[row["signal_id"], row["source"]]
        if row["source"] == "candle_simulation":
            row["outcomes"] = track_outcomes[row["signal_id"]]
            if row.get("reason") == "CENSORED_AFTER_ENTRY":
                row["state"] = "CENSORED_AFTER_ENTRY"
        executions[row["signal_id"]][row["source"]] = row
    return timeline, executions


def _enrich_trade_plan(plan, timeline, executions):
    plan["markouts"] = json.loads(plan.pop("markouts_json") or "null")
    published, entered = plan["tg_published_at_ms"], plan["entered_at_ms"]
    if published is None or entered is None:
        plan["publish_vs_entry"] = "unknown"
    elif published < entered:
        plan["publish_vs_entry"] = "before_entry"
    else:
        plan["publish_vs_entry"] = "after_entry" if published > entered else "same_timestamp"
    plan["publish_vs_entry_ms"] = published - entered if published is not None and entered is not None else None
    plan["missed_reason"] = plan["reject_reason"] if plan["state"] == "MISSED" else None
    plan["missed_reason_ru"] = REJECT_REASONS_RU.get(plan["missed_reason"], plan["missed_reason"])
    missed_details = next((event["details"] or {}
                           for event in timeline[plan["signal_id"], "candle_simulation"]
                           if event["kind"] == "MISSED"), {})
    plan["min_gap_to_entry_pct"] = missed_details.get("min_gap_to_entry_pct")
    plan["min_gap_to_entry_atr"] = missed_details.get("min_gap_to_entry_atr")
    plan["plan_geometry"] = geometry(plan)
    plan["model_geometry"] = geometry(plan, fill=plan["entry_fill_px"] or plan["entry_price"]) if entered else None
    plan["sources"] = executions[plan["signal_id"]]



def _average(values):
    samples = [value for value in values if value is not None]
    return mean(samples) if samples else None


def _result_stats(samples):
    wins = [value for value in samples if value >= FLAT_R_EPS]
    losses = [value for value in samples if value <= -FLAT_R_EPS]
    decisive = len(wins) + len(losses)
    drawdown = peak = total = 0.0
    for value in samples:
        total += value
        peak = max(peak, total)
        drawdown = max(drawdown, peak - total)
    return {"win_count": len(wins), "loss_count": len(losses), "flat_count": len(samples) - decisive,
            "win_rate": len(wins) / decisive if decisive else None,
            "expectancy_r": _average(samples), "profit_factor": sum(wins) / -sum(losses) if losses else None,
            "max_drawdown_r": drawdown if samples else None}


def model_summary(plans, outcomes, hits):
    fills = [plan for plan in plans if plan["entered_at_ms"] is not None]
    missed = Counter(plan["reject_reason"] or "UNKNOWN" for plan in plans if plan["state"] == "MISSED")
    paired = {}
    for letter in ("a", "b"):
        reason_field, ts_field, r_field = (f"track_{letter}_{suffix}" for suffix in ("exit_reason", "exit_ts_ms", "r"))
        track_rows = sorted((row for row in outcomes if row[r_field] is not None), key=lambda row, field=ts_field: row[field] or 0)
        n = len(track_rows)
        reasons = Counter(row[reason_field] for row in track_rows)
        event_field = "tp1_partial" if letter == "a" else "tp1_touch"
        tp1_tracked = track_rows
        tp1 = sum(
            row[reason_field] in {"TP1", "AMBIGUOUS_TP1"}
            or (hits.get(row["signal_id"], {}).get(event_field) is not None
                and hits[row["signal_id"]][event_field] <= (row[ts_field] or 0))
            for row in tp1_tracked
        )
        paired[letter] = {
            "closed_count": n, "tp1_rate": tp1 / len(tp1_tracked) if tp1_tracked else None,
            **{key + "_rate": sum(reasons[item] for item in names) / n if n else None
               for key, names in (
                   ("tp2", ("TP2", "AMBIGUOUS_TP2")),
                   ("sl", ("SL", "AMBIGUOUS_SL")),
                   ("be", BE_EXIT_REASONS),
               )},
            **_result_stats([row[r_field] for row in track_rows]),
        }
    return {
        "plans_total": len(plans), "published_count": sum(plan["published"] for plan in plans),
        "entered_count": len(fills), "pending_count": sum(plan["state"] == "PENDING" for plan in plans),
        "no_fill_closed_count": sum(plan["closed_at_ms"] is not None and plan["entered_at_ms"] is None for plan in plans),
        "missed_by_reason": dict(missed), "fill_rate": len(fills) / len(plans) if plans else None,
        "avg_time_to_entry_ms": _average(max(0, plan["entered_at_ms"] - plan["admitted_at_ms"]) for plan in fills),
        "avg_risk_pct": _average(geometry(plan)["risk_pct"] for plan in plans),
        "mfe_r": _average(row["mfe_r"] for row in outcomes), "mae_r": _average(row["mae_r"] for row in outcomes),
        "tracks": paired, **{key: paired["b"][key] for key in ("win_count", "loss_count", "flat_count", "win_rate", "expectancy_r", "profit_factor", "max_drawdown_r")},
    }


def vst_summary(rows):
    closed = [row for row in rows if row["position_status"] == "CLOSED"]
    pnl = [row["realized_pnl_usdt"] for row in closed if row["realized_pnl_usdt"] is not None]
    return {"plans_total": len(rows), "entered_count": sum(row["entered_at_ms"] is not None for row in rows),
            "positions_closed": len(closed), "open_positions": sum(row["position_status"] == "OPEN" for row in rows),
            "entry_order_states": dict(Counter(row["entry_order_status"] or row["state"] for row in rows)),
            "realized_pnl_usdt": sum(pnl) if pnl else None,
            "win_rate": sum(value > 0 for value in pnl) / len(pnl) if pnl else None}
