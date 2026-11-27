"""Causal funnel transitions and user-facing Russian reason messages."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Optional, Protocol


class FunnelState(str, Enum):
    WATCHING = "WATCHING"
    FORMING = "FORMING"
    PENDING = "PENDING"
    IN_TRADE = "IN_TRADE"
    OUTCOME = "OUTCOME"
    MISSED = "MISSED"
    EXPIRED = "EXPIRED"
    INVALIDATED = "INVALIDATED"


class SignalRepository(Protocol):
    async def update_signal_state(
        self,
        signal_id: str,
        new_state: str,
        *,
        triggered_at_ms: Optional[int] = None,
        entered_at_ms: Optional[int] = None,
        closed_at_ms: Optional[int] = None,
    ) -> None: ...


REJECT_REASONS_RU: dict[str, str] = {
    "MICRO_TARGET_COST": "Микро-цель: полные издержки съедают более 25% пути до TP1",
    "NARROW_CORRIDOR": "Узкий коридор: сильная встречная зона слишком близко, Net R:R < 1.2",
    "STOP_TOO_WIDE": "Слишком широкий стоп (> 2.5 ATR): риск превышает лимит стратегии",
    "SIGNAL_ALREADY_EXISTS": "Сигнал по этой свече уже существует",
    "ZONE_ALREADY_TRADED": "Зона уже отработана, новый свинг ещё не подтверждён",
    "ACTIVE_DIRECTION_CONFLICT": "По паре уже активен сигнал противоположного направления",
    "SFP_NO_REJECTION": "Свеча не подтвердила отторжение проколотого уровня",
    "HTF_TREND_CONFLICT": "Контртрендовый SFP без подтверждённого слома структуры",
    "TP1_TOO_FAR": "Ближайшая структурная цель за пределами горизонта удержания",
    "TP2_TOO_FAR": "Вторая структурная цель за пределами горизонта удержания",
    "NO_SPOT_CONFIRM": "Нет подтверждения спота: пробой идёт только на деривативах",
    "NO_FUTURES_CONFIRM": "Нет подтверждения фьючерсов: фьючерсный CVD расходится с направлением",
    "OI_UNWIND_ONLY": "Движение на закрытии позиций (OI падает) — пробой не подтверждён",
    "DATA_DEGRADED": "Нет свежего фида (стакан/OI/неполная свеча) — сигнал заблокирован",
    "EXPIRED_1D_CLOSE": "Вход не дали до закрытия дневной свечи (00:00 UTC)",
    "MISSED_TP1_BEFORE_FILL": "Упущен: цена достигла TP1 без активации лимитного входа",
}

_ALLOWED: dict[FunnelState, frozenset[FunnelState]] = {
    FunnelState.WATCHING: frozenset({FunnelState.FORMING, FunnelState.EXPIRED, FunnelState.INVALIDATED}),
    FunnelState.FORMING: frozenset({FunnelState.PENDING, FunnelState.EXPIRED, FunnelState.INVALIDATED}),
    FunnelState.PENDING: frozenset(
        {FunnelState.IN_TRADE, FunnelState.MISSED, FunnelState.EXPIRED, FunnelState.INVALIDATED}
    ),
    FunnelState.IN_TRADE: frozenset({FunnelState.OUTCOME}),
    FunnelState.OUTCOME: frozenset(),
    FunnelState.MISSED: frozenset(),
    FunnelState.EXPIRED: frozenset(),
    FunnelState.INVALIDATED: frozenset(),
}


def validate_transition(current: str | FunnelState, target: str | FunnelState) -> None:
    """Raise ValueError for unknown or forward-invalid state changes."""
    try:
        source = FunnelState(current)
        destination = FunnelState(target)
    except ValueError as exc:
        raise ValueError(f"Неизвестное состояние воронки: {exc}") from exc
    if destination not in _ALLOWED[source]:
        raise ValueError(f"Недопустимый переход состояния: {source.value} → {destination.value}")


async def transition_signal(
    repository: SignalRepository,
    signal_id: str,
    current: str | FunnelState,
    target: str | FunnelState,
    *,
    as_of_ms: int,
    triggered_at_ms: Optional[int] = None,
    entered_at_ms: Optional[int] = None,
    closed_at_ms: Optional[int] = None,
) -> None:
    """Validate causality and delegate the atomic state update to SQLiteRepo."""
    validate_transition(current, target)
    timestamps = [value for value in (triggered_at_ms, entered_at_ms, closed_at_ms) if value is not None]
    if as_of_ms < 0 or any(value > as_of_ms for value in timestamps):
        raise ValueError("Временная метка перехода не может быть позже as_of_ms")
    await repository.update_signal_state(
        signal_id,
        FunnelState(target).value,
        triggered_at_ms=triggered_at_ms,
        entered_at_ms=entered_at_ms,
        closed_at_ms=closed_at_ms,
    )


def pending_deadline_ms(
    formed_at_ms: int,
    *,
    timeframe_ms: int,
    daily_swing: bool = False,
    retest_or_scalp: bool = False,
    ttl_bars: Optional[int] = None,
) -> int:
    """Return the causal pending expiry: UTC day close or a bounded candle TTL."""
    if formed_at_ms < 0 or timeframe_ms <= 0:
        raise ValueError("Время формирования и timeframe_ms должны быть положительными")
    if daily_swing:
        formed = datetime.fromtimestamp(formed_at_ms / 1000, tz=timezone.utc)
        next_day = (formed + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        return int(next_day.timestamp() * 1000)
    bars = ttl_bars if ttl_bars is not None else (4 if retest_or_scalp else 12)
    if bars < 1:
        raise ValueError("ttl_bars должен быть положительным")
    return formed_at_ms + bars * timeframe_ms
