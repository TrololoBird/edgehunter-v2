"""Safe SQLite JSON encoding."""

import json
import math
from decimal import Decimal
from typing import Any, Optional


def _json_value(value: Any, default: Optional[str]) -> Optional[str]:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    return json.dumps(_finite_json(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False)

def _finite_json(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {key: _finite_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_finite_json(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    return _finite_json(_json_default(value))

def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value) if value.is_finite() else None
    if hasattr(value, "__dataclass_fields__"):
        from dataclasses import asdict
        return asdict(value)
    raise TypeError(f"Не сериализуется в JSON: {type(value).__name__}")
