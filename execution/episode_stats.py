"""Report deterministic outcome bounds and overlapping market episodes."""

from statistics import fmean


def _bounds(row):
    result = row.get("track_b_r")
    if result is None:
        return None
    if not (row.get("track_b_exit_reason") or "").startswith("AMBIGUOUS_"):
        return result, result
    fill, stop = row.get("entry_fill_px") or row.get("entry_price"), row.get("sl_price")
    target = row.get("tp1_price") if row.get("tp1_full") else row.get("tp2_price")
    cost, scale = row.get("cost_pct"), row.get("risk_scale")
    if (fill is None or fill <= 0 or stop is None or target is None
            or cost is None or scale is None or scale <= 0):
        return result, result
    sign = 1 if row["direction"] == "LONG" else -1
    risk = abs(fill - stop) / fill + cost
    if risk <= 0:
        return result, result
    stop_r = (sign * (stop - fill) / fill - cost) / risk * scale
    target_r = (sign * (target - fill) / fill - cost) / risk * scale
    return min(result, stop_r), max(result, target_r)


def episode_statistics(rows):
    bounded = [(row, _bounds(row)) for row in rows]
    bounded = [(row, bounds) for row, bounds in bounded if bounds is not None]
    episodes = []
    episode_end = None
    for row, bounds in sorted(bounded, key=lambda item: item[0]["entered_at_ms"] or item[0]["closed_at_ms"] or 0):
        start = row["entered_at_ms"]
        end = row["closed_at_ms"] or row.get("track_b_exit_ts_ms")
        if start is None or end is None or end < start:
            continue
        if episode_end is None or start > episode_end:
            episodes.append([])
            episode_end = end
        else:
            episode_end = max(episode_end, end)
        episodes[-1].append(bounds)
    ambiguous = sum(any((row.get(key) or "").startswith("AMBIGUOUS_")
                        for key in ("track_b_exit_reason", "track_a_exit_reason")) for row in rows)
    return {
        "n": len(rows), "n_eff": len(episodes), "episode_count": len(episodes),
        "episodes": [{"trades": len(items), "expectancy_pess": fmean(low for low, _ in items),
                      "expectancy_opt": fmean(high for _, high in items)} for items in episodes],
        "ambiguous_rate": ambiguous / len(rows) if rows else None,
        "expectancy_pess": fmean(bounds[0] for _, bounds in bounded) if bounded else None,
        "expectancy_opt": fmean(bounds[1] for _, bounds in bounded) if bounded else None,
    }
