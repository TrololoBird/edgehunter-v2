"""Closed-candle time and quote-volume profile for Course targets."""

from collections.abc import Sequence

import numpy as np

from core.types import Candle


def hybrid_profile_nodes(bars: Sequence[Candle]) -> tuple[float, ...]:
    """Return HVN prices in descending order of prominence."""
    if not bars:
        return ()
    data = np.asarray([(b.low, b.high, b.quote_volume or 0.0) for b in bars[-180:]], dtype=float)
    valid = np.isfinite(data[:, :2]).all(axis=1) & (data[:, 0] > 0) & (data[:, 1] >= data[:, 0])
    data = data[valid]
    if not data.size:
        return ()
    lo, hi = data[:, 0].min(), data[:, 1].max()
    if hi <= lo:
        return ()
    edges = np.linspace(lo, hi, 65)
    overlaps = np.maximum(0, np.minimum(data[:, 1, None], edges[1:]) -
                          np.maximum(data[:, 0, None], edges[:-1]))
    mass = overlaps.sum(axis=1)
    flat = np.flatnonzero(mass == 0)
    overlaps[flat, np.clip(np.searchsorted(edges, data[flat, 0]) - 1, 0, 63)] = 1
    weights = overlaps / overlaps.sum(axis=1)[:, None]
    tap = weights.mean(axis=0)
    quote = np.where(np.isfinite(data[:, 2]), np.maximum(data[:, 2], 0.0), 0.0)
    vap = (weights * quote[:, None]).sum(axis=0)
    hybrid = .6 * tap + .4 * vap / vap.sum() if vap.sum() > 0 else tap
    density = np.convolve(hybrid, np.array([1, 4, 6, 4, 1]) / 16, mode="same")
    padded = np.r_[0.0, density, 0.0]
    nodes = []
    for i in range(1, 65):
        peak = padded[i]
        if peak <= padded[i - 1] or peak < padded[i + 1]:
            continue
        left = np.flatnonzero(padded[:i] > peak)
        right = np.flatnonzero(padded[i + 1:] > peak)
        start = int(left[-1]) + 1 if left.size else 0
        end = int(right[0]) + i + 1 if right.size else len(padded)
        prominence = peak - max(padded[start:i + 1].min(), padded[i:end].min())
        if prominence >= .15 * density.max():
            nodes.append((float(prominence), float((edges[i - 1] + edges[i]) / 2)))
    return tuple(price for _, price in sorted(nodes, reverse=True))
