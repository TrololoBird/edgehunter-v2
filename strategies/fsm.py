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
    "COURSE_PUMP_DUMP_REGIME": "Активная фаза пампа/дампа или перегретый фандинг",
    "COURSE_PHASE_CONTEXT_MISSING": "Нет актуального контекста фазы/фандинга — вход заблокирован (fail-closed)",
    "COURSE_DUPLICATE_LEVEL": "Похожий уровень по этому сетапу уже опубликован в текущем окне",
    "MISSED_OPEN_PAST_SL": "Открытие минутной свечи на стопе или за ним",
    "MISSED_OPEN_PAST_TP1": "Открытие минутной свечи на TP1 или за ним",
    "MISSED_SL_BEFORE_ENTRY": "Цена достигла стопа до входа",
    "MISSED_TP1_BEFORE_ENTRY": "Цена достигла TP1 до входа",
    "MISSED_OPEN_RR_BELOW_3": "Чистый R:R по цене открытия ниже порога сетапа",
    "COURSE_STALE_PRICE": "Нет актуальной цены: расчёт входа приостановлен",
    "COURSE_STALE_STRUCTURE": "Нет последней закрытой свечи исходного ТФ",
    "COURSE_ACTIVE_SYMBOL": "По паре уже есть активный сетап",
    "COURSE_HTF_TARGET_BLOCKED": "Встречная зона старшего ТФ не оставляет достаточной цели",
    "COURSE_HTF_CONFLICT": "Сетап против приоритета старшего ТФ",
    "COURSE_HTF_REJECTION": "На 1h или 4h недавно был встречный пробой с ретестом (S/R Flip)",
    "COURSE_ADVERSE_FLUSH": "Встречный импульс по монете, потоку или BTC",
    "COURSE_ENTRY_TOO_FAR": "Цена слишком далеко от точки входа (превышен лимит ATR)",
    "COURSE_PP_EARLY_4H_DISABLED": "PP_EARLY отключён на 4h (требуется полноценная база PP_TRUE/POC)",
    "COURSE_PP_EARLY_UNDER_STRONG_BASE": "Стоп PP_EARLY ложится над сильной базой (риск снятия ликвидности)",
    "COURSE_SL_INSIDE_HTF_ZONE": "Стоп попадает внутрь охватывающей старшей зоны (4h/1d)",
    "COURSE_SL_BEFORE_LIQ_MAGNET": "За стопом стоит крупный магнит ликвидаций (сдвиг ломает риск или R:R)",
    "COURSE_MACRO_EVENT_LIMIT_BLOCK": "Окно макро-новости: слепая лимитка запрещена",
    "COURSE_MACRO_WINDOW": "Окно важного макро-события USD (CPI/FOMC/NFP/Rate)",
    "COURSE_COST_UNAVAILABLE": "Нет котировок для расчёта издержек сделки",
    "COURSE_INVALID_TP1": "Некорректная цель TP1 относительно цены входа",
    "COURSE_NO_15M_ANCHOR": "Нет подтверждённого 15m якоря для входа",
    "COURSE_PP_EARLY_REQUIRES_CONFIRMATION": "PP_EARLY требует подтверждения реакции",
    "COURSE_RR_BELOW_MINIMUM": "Чистый R:R ниже минимального порога стратегии",
    "COURSE_SCORE_BELOW_THRESHOLD": "Интегральный скор сетапа ниже проходного порога",
    "COURSE_SCORE_WATCH": "Скор в зоне наблюдения (недостаточно для входа)",
    "COURSE_UNDER_STRONG_BASE": "Стоп ложится перед соседней однонаправленной базой",
    "COURSE_ZONE_NOT_COMPACT": "Зона слишком широкая (некомпактная база)",
    "COURSE_REGIME_FUNDING_8H": "Перегретый 8h фандинг против направления сделки",
    "COURSE_REGIME_FUNDING_24H": "Перегретый 24h фандинг против направления сделки",
    "COURSE_REGIME_FUNDING_INTERVAL": "Экстремальный фандинг на монете с 1h расчётом",
    "COURSE_REGIME_PHASE": "Активная фаза пампа/дампа блокирует вход",
    "COURSE_REGIME_MOVE_24H": "Экстремальное движение цены за 24ч",
    "COURSE_TOO_CLOSE_TO_TP1": "Текущая цена слишком близко к TP1 (мало остаточного хода)",
    "COURSE_PRE_LEVEL_CONSOLIDATION": "Прижатие/накопление перед уровнем: слепая лимитка запрещена",
    "COURSE_LEVEL_SAWED": "Уровень распилен (пила)",
    "COURSE_NO_LOCAL_SWING": "Для FLIP POC на 15m нужен подтверждённый локальный свинг слома",
    "COURSE_WALL_BLOCKS_TP1": "Между входом и TP1 стоит крупная встречная стенка в стакане",
    "COURSE_WAIT_RETEST": "Ожидается подтверждённый тест ПП с обратной стороны",
    "COURSE_USED_LEVEL": "Уровень отработан со снятием ближайшего экстремума",
    "COURSE_WATCH_CONFIRMATION": "Зона ослаблена. Вход только после подтверждённой реакции",
    "COURSE_WEAKENED_REQUIRES_CONFIRM": "Уровень ослаблен после 1-го касания: слепая лимитка запрещена, нужен слом на МТФ",
    "COURSE_RANGE_BB_SQUEEZE": "Флэт: сильное сжатие полос Боллинджера (риск пробоя базы)",
    "COURSE_RANGE_RSI_TRENDLINE_BREAK": "Флэт: пробита внутренняя трендовая линия RSI против отскока",
    "COURSE_COUNTER_TREND_NO_RSI_DIV": "Контртренд без классической дивергенции/конвергенции RSI(14)",
    "COURSE_COUNTER_TREND_RR_BELOW_1_8": "Контртренд: чистый R:R до TP1 меньше 1.8",
    "COURSE_RANGE_TOO_FAR": "Цена слишком далеко от входа относительно ширины диапазона",
    "COURSE_LEVEL_CROSSED": "Цена уже пересекла POC со стороны входа",
    "COURSE_NO_STRUCTURAL_TARGET": "Нет встречного уровня для структурной цели",
    "NO_VIABLE_TARGET": "Нет достижимой цели с достаточным R:R",
    "COURSE_INVALID_GEOMETRY": "Вход, стоп и цели не образуют допустимый сетап",
    "COURSE_RR_BELOW_3": "Чистый R:R с учётом издержек ниже порога",
    "COURSE_TP2_TOO_FAR": "TP2 дальше допустимого расстояния для таймфрейма",
    "MICRO_TARGET_COST": "Микро-цель: полные издержки съедают более 25% пути до TP1",
    "NARROW_CORRIDOR": "Узкий коридор: сильная встречная зона слишком близко, Net R:R < 1.2",
    "COURSE_STOP_TOO_TIGHT": "Стоп уже минимального расстояния для таймфрейма",
    "COURSE_SL_TOO_WIDE": "Стоп за экстремумом базы шире допустимого",
    "STOP_TOO_WIDE": "Стоп шире допустимого расстояния для таймфрейма",
    "SIGNAL_ALREADY_EXISTS": "Сигнал по этой свече уже существует",
    "ZONE_ALREADY_TRADED": "Зона уже отработана, новый свинг ещё не подтверждён",
    "ACTIVE_DIRECTION_CONFLICT": "По паре уже активен сигнал противоположного направления",
    "SFP_NO_REJECTION": "Свеча не подтвердила ретест пробитого уровня (S/R Flip)",
    "HTF_TREND_CONFLICT": "Контртрендовый пробой с ретестом без подтверждённого слома структуры",
    "BREAKOUT_HTF_CONFLICT": "Пробой против старшего тренда без подтверждённого слома структуры",
    "BREAKOUT_NO_DIRECTIONAL_CLOSE": "Тело закрытой свечи расходится с направлением пробоя",
    "TP1_TOO_FAR": "Ближайшая структурная цель за пределами горизонта удержания",
    "TP2_TOO_FAR": "Вторая структурная цель за пределами горизонта удержания",
    "NO_SPOT_CONFIRM": "Нет подтверждения спота: пробой идёт только на деривативах",
    "NO_FUTURES_CONFIRM": "Нет подтверждения фьючерсов: фьючерсный CVD расходится с направлением",
    "OI_UNWIND_ONLY": "Движение на закрытии позиций (OI падает) — пробой не подтверждён",
    "DATA_DEGRADED": "Нет свежего фида (стакан/OI/неполная свеча) — сигнал заблокирован",
    "EXPIRED_1D_CLOSE": "Вход не дали до закрытия дневной свечи (00:00 UTC)",
    "MISSED_TP1_BEFORE_FILL": "Упущен: цена достигла TP1 без активации лимитного входа",
    "TP1_ALREADY_REACHED": "Импульс замечен, вход пропущен: цена уже достигла TP1",
    "STOP_ALREADY_REACHED": "Импульс замечен, вход пропущен: цена уже за уровнем стопа",
    "CHASE_REJECTED": "Импульс замечен, вход пропущен: цена ушла от входа (остаточный R:R ниже порога)",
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
    bars = ttl_bars
    if bars is None:
        bars = 4 if retest_or_scalp else 12
    if bars < 1:
        raise ValueError("ttl_bars должен быть положительным")
    return formed_at_ms + bars * timeframe_ms
