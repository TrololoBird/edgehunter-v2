(() => {
  'use strict';
  const C = { bg: '#0B111B', card: '#131B29', border: '#1E293B', text: '#E6EDF7', muted: '#8A99B2', green: '#10B981', red: '#EF4444', amber: '#F59E0B', blue: '#3B82F6' };
  const $ = (id) => document.getElementById(id);
  const state = { symbol: 'BTCUSDT', tf: '15m', direction: 'LONG', tab: 'analytics', coin: null, charts: null, allZones: false };
  const esc = (value) => String(value ?? '—').replace(/[&<>"']/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]));
  const priceRR = (entry, stop, target) => {
    if (![entry, stop, target].every(p => Number.isFinite(p) && p > 0)) return null;
    return (target - entry) * (entry - stop) > 0 ? Math.abs(target - entry) / Math.abs(entry - stop) : null;
  };
  const fmt = (value, digits = 4) => value === null || value === undefined || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('ru-RU', { maximumFractionDigits: digits });
  const percent = (value, digits = 2) => {
    const result = fmt(value, digits);
    return result === '—' ? result : `${result === '-0' ? '0' : result}%`;
  };
  const dateTime = (stamp) => stamp == null ? '—' : new Date(stamp).toLocaleString('ru-RU');
  const fetchJson = async (url) => {
    const r = await fetch(url);
    if (!r.ok) {
      let detail = `${r.status} ${r.statusText}`;
      try {
        const body = await r.json();
        if (body?.detail) detail = typeof body.detail === 'string' ? body.detail : JSON.stringify(body.detail);
      } catch (_) {}
      throw new Error(detail);
    }
    return r.json();
  };
  const normalizeSymbolInput = (raw) => {
    const clean = String(raw || '').trim().toUpperCase().replace(/[\/\-\s]/g, '').replace(/:USDT$/, '');
    if (!clean) return '';
    return clean.endsWith('USDT') ? clean : `${clean}USDT`;
  };
  const api = (name) => fetchJson(`/api/${name}`);

  const fmtPrice = (value) => {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return '—';
    const n = Number(value), a = Math.abs(n);
    const digits = a >= 1000 ? 1 : a >= 10 ? 2 : a >= 1 ? 3 : a > 0 ? Math.max(4, Math.min(12, 2 - Math.floor(Math.log10(a)))) : 4;
    return n.toLocaleString('ru-RU', { maximumFractionDigits: digits });
  };
  const fmtUsd = (value) => {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return '—';
    const n = Number(value), a = Math.abs(n);
    if (a >= 1e9) return `$${(n / 1e9).toFixed(2)}B`;
    if (a >= 1e6) return `$${(n / 1e6).toFixed(2)}M`;
    if (a >= 1e3) return `$${(n / 1e3).toFixed(0)}K`;
    return `$${n.toFixed(0)}`;
  };
  const dedupSeries = (rows, field) => {
    const byTime = new Map();
    for (const x of rows) {
      const v = x[field];
      if (v === null || v === undefined || !Number.isFinite(Number(v))) continue;
      byTime.set(Math.floor(x.ts_ms / 1000), Number(v));
    }
    return Array.from(byTime.entries()).sort((a, b) => a[0] - b[0]).map(([time, value]) => ({ time, value }));
  };
  const fmtTickPrice = (value, tickSize) => {
    if (value == null || !Number.isFinite(value) || !Number.isFinite(tickSize) || tickSize <= 0) return fmtPrice(value);
    const [mantissa, exponent = '0'] = String(tickSize).split('e');
    const digits = Math.max(0, (mantissa.split('.')[1]?.length ?? 0) - Number(exponent));
    return (Math.round(value / tickSize) * tickSize).toFixed(Math.min(20, digits));
  };
  const stateLabels = {
    PENDING: 'Ожидает', IN_TRADE: 'В сделке', OUTCOME: 'Закрыта', MISSED: 'Пропущен',
    EXPIRED: 'Истёк', INVALIDATED: 'Отменён', FLAT: 'Нет позиции', OPEN: 'Открыта',
    NEW: 'Выставлен', FILLED: 'Исполнен', CANCELLED: 'Отменён', CLOSED: 'Закрыта',
    ORDER_OPEN: 'Ордер выставлен', NO_FILL_CLOSED: 'Закрыта без входа',
    PARTIALLYFILLED: 'Частично исполнен', FAILED: 'Ошибка', REJECTED: 'Отклонён',
    SUBMITTING: 'Отправляется', VERIFY: 'На проверке',
  };
  const tradeState = value => stateLabels[value] ?? value;
  const feedScope = 'Точка показывает общее здоровье фида: зелёная при покрытии от 90% рынка и живом потоке.';
  const zoneVisible = (zone, price) => {
    if (!zone.is_active) return false;
    if (!Number.isFinite(price)) return true;
    const structure = zone.structure;
    if (zone.side === 'support') return price >= (structure?.wick_low ?? structure?.base_low ?? zone.low);
    if (zone.side === 'resistance') return price <= (structure?.wick_high ?? structure?.base_high ?? zone.high);
    return true;
  };
  const zoneLinePrice = (zone, price) => {
    const midpoint = (zone.low + zone.high) / 2;
    if (!Number.isFinite(price)) return midpoint;
    if (zone.side === 'support' && midpoint > price) return zone.low;
    if (zone.side === 'resistance' && midpoint < price) return zone.high;
    return midpoint;
  };
  const formatZoneLabel = (zone) => {
    const side = zone.side === 'support' ? 'SUP' : zone.side === 'resistance' ? 'RES' : zone.side === 'pivot' ? 'PIVOT' : 'ZONE';
    const sources = zone.sources || [];
    const tf = zone.structure?.timeframe || ['1w','1d','4h','1h','15m','5m'].find(t => sources.some(s => s.endsWith(`_${t}`)))
      || (sources.some(s => s.includes('pdh') || s.includes('pdl')) ? 'PD'
        : sources.some(s => s.includes('profile_poc')) ? 'POC'
          : sources.some(s => s.includes('session_ny')) ? 'NY'
            : sources.some(s => s.includes('session_london')) ? 'LDN' : '');
    const fvg = sources.some(s => s.toLowerCase().includes('fvg')) ? 'FVG' : '';
    const score = Number.isFinite(Number(zone.score)) ? `★${Number(zone.score).toFixed(1)}` : '';
    return [side, tf, fvg, score].filter(Boolean).join(' ');
  };
  const openSymbol = (sym, signalId, direction) => {
    if (!sym) return;
    const norm = String(sym).toUpperCase().endsWith('USDT') ? String(sym).toUpperCase() : `${String(sym).toUpperCase()}USDT`;
    $('symbol-input').value = norm;
    state.symbol = norm;
    state.signalId = signalId || null;
    if (direction) {
      state.direction = direction;
      document.querySelectorAll('[data-direction]').forEach(button =>
        button.classList.toggle('selected', button.dataset.direction === direction));
    }
    activateTab('analytics');
  };
  const symBtn = (sym) => `<button type="button" class="sym-link" data-open-symbol="${esc(sym)}">${esc(sym)}</button>`;

  const timeWithSeconds = new Intl.DateTimeFormat('ru-RU', { timeZone: 'UTC', hour: '2-digit', minute: '2-digit', second: '2-digit' });

  function makeChart(node, height, showTime = true, usdAxis = false, showSeconds = false) {
    if (!window.LightweightCharts) return null;
    const opts = {
      height, autoSize: true, attributionLogo: true,
      layout: { background: { type: 'solid', color: C.card }, textColor: C.muted, fontFamily: 'Inter,system-ui,sans-serif' },
      grid: { vertLines: { color: C.border }, horzLines: { color: C.border } },
      rightPriceScale: { borderColor: C.border, minimumWidth: 74 },
      timeScale: { borderColor: C.border, visible: showTime, timeVisible: true, secondsVisible: showSeconds, fixLeftEdge: true, fixRightEdge: true,
        tickMarkFormatter: (time, type) => type === LightweightCharts.TickMarkType.TimeWithSeconds
          ? timeWithSeconds.format(time * 1000) : null },
      crosshair: { vertLine: { color: C.muted }, horzLine: { color: C.muted } },
    };
    if (usdAxis) opts.localization = { priceFormatter: (p) => fmtUsd(p) };
    const chart = LightweightCharts.createChart(node, opts);
    return chart;
  }

  function initializeCharts() {
    if (state.charts || !window.LightweightCharts) return;
    const price = makeChart($('price-chart'), 370, true, false);
    const oi = makeChart($('oi-chart'), 100, true, true);
    const cvd = makeChart($('cvd-chart'), 100, true, true, true);
    if (!price || !oi || !cvd) return;
    const main = price.addSeries(LightweightCharts.CandlestickSeries, {
      upColor: C.green, downColor: C.red, borderVisible: false, wickUpColor: C.green, wickDownColor: C.red,
    });
    const oiLine = oi.addSeries(LightweightCharts.LineSeries, { color: C.blue, lineWidth: 2, priceLineVisible: false });
    const spot = cvd.addSeries(LightweightCharts.LineSeries, { color: C.green, lineWidth: 2, priceLineVisible: false });
    const futures = cvd.addSeries(LightweightCharts.LineSeries, { color: C.blue, lineWidth: 2, priceLineVisible: false });
    state.charts = { price, oi, cvd, main, oiLine, spot, futures, zoneLines: [] };
    new ResizeObserver(() => { price.timeScale().fitContent(); oi.timeScale().fitContent(); cvd.timeScale().fitContent(); }).observe($('price-chart'));
  }

  let coinRequest = 0;
  async function loadCoin() {
    const request = ++coinRequest;
    const symbol = normalizeSymbolInput($('symbol-input').value) || state.symbol;
    if (symbol !== state.symbol) state.signalId = null;
    state.symbol = symbol;
    $('symbol-input').value = symbol;
    state.tf = $('timeframe').value;
    const symbols = $('symbol-list');
    symbols.value = [...symbols.options].some(option => option.value === state.symbol) ? state.symbol : '';
    $('coin-title').textContent = state.symbol;
    $('quote-meta').textContent = 'Запрос данных…';
    try {
      const data = await fetchJson(`/api/coin?symbol=${encodeURIComponent(state.symbol)}&tf=${encodeURIComponent(state.tf)}&direction=${state.direction}${state.signalId ? `&signal_id=${encodeURIComponent(state.signalId)}` : ''}`);
      if (request !== coinRequest) return;
      if (data.symbol) {
        state.symbol = data.symbol;
        $('symbol-input').value = data.symbol;
        $('coin-title').textContent = data.symbol;
      }
      drawCoin(data);
      state.coin = data;
      connectWs();
      renderQuote(data.price, data.as_of_ms, data.source_venue && data.source_venue !== 'binanceusdm' ? `срез ${data.source_venue}` : 'срез');
    } catch (error) {
      if (request !== coinRequest) return;
      state.coin = null;
      drawCoin({});
      $('quote-meta').textContent = `Нет данных: ${error.message}`;
    }
  }

  function renderQuote(price, stamp, label) {
    $('quote-meta').textContent = `${fmtPrice(price)} · ${label} ${new Date(stamp).toLocaleTimeString('ru-RU')} · ${state.tf}`;
  }

  function drawCoin(data) {
    initializeCharts();
    const ch = state.charts;
    if (ch) {
      const tick = Number(data.tick_size);
      const minMove = tick > 0 && Number.isFinite(tick) ? tick : 0.01;
      const [mantissa, exponent = '0'] = String(minMove).split('e');
      const precision = Math.max(0, (mantissa.split('.')[1]?.length || 0) - Number(exponent));
      ch.main.applyOptions({ priceFormat: { type: 'price', minMove, precision } });
      ch.price.priceScale('right').applyOptions({ autoScale: true });
      ch.oi.priceScale('right').applyOptions({ autoScale: true });
      ch.cvd.priceScale('right').applyOptions({ autoScale: true });
      const bars = (data.candles || []).map(b => ({ time: Math.floor(b.ts_ms / 1000), open: b.open, high: b.high, low: b.low, close: b.close }));
      ch.main.setData(bars);
      ch.lastBarTime = bars.at(-1)?.time ?? -Infinity;
      const width = { '1m': 60, '5m': 300, '15m': 900, '1h': 3600, '4h': 14400, '1d': 86400, '1w': 604800 }[data.timeframe];
      const markers = width ? (data.vst_events || []).filter(e =>
        ['ENTRY_FILLED', 'TP_FILLED', 'POSITION_CLOSED'].includes(e.kind)
      ).map(e => ({
        time: Math.floor(e.event_ts_ms / 1000 / width) * width,
        position: e.kind === 'ENTRY_FILLED' ? 'belowBar' : 'aboveBar',
        shape: e.kind === 'ENTRY_FILLED' ? 'arrowUp' : 'circle',
        color: e.kind === 'ENTRY_FILLED' ? C.blue : C.amber,
        text: `VST ${e.kind === 'ENTRY_FILLED' ? 'Вход' : e.track || 'Выход'} ${fmtPrice(e.price)}`,
      })).filter(marker => marker.time >= bars[0]?.time && marker.time <= ch.lastBarTime) : [];
      ch.markers ??= LightweightCharts.createSeriesMarkers(ch.main, []);
      ch.markers.setMarkers(markers.sort((a, b) => a.time - b.time));
      const flows = data.flows || [];
      const oi = dedupSeries(data.oi_history ?? flows, 'oi_usd');
      $('oi-empty').hidden = oi.length > 0;
      ch.oiLine.setData(oi);
      const spotPoints = dedupSeries(flows, 'spot_cvd');
      const futuresPoints = dedupSeries(flows, 'futures_cvd');
      const start = Math.max(spotPoints[0]?.time ?? -Infinity, futuresPoints[0]?.time ?? -Infinity);
      for (const [series, points] of [[ch.spot, spotPoints], [ch.futures, futuresPoints]]) {
        const visiblePoints = points.filter(point => point.time >= start);
        series.setData(visiblePoints.map(point => ({ ...point, value: point.value - visiblePoints[0].value })));
      }
      drawZoneLines(data);
      ch.price.timeScale().fitContent(); ch.oi.timeScale().fitContent(); ch.cvd.timeScale().fitContent();
    }
    const deriv = data.derivatives || {};
    const market = data.coin_state;
    const f8 = deriv.funding_8h !== null && deriv.funding_8h !== undefined ? `${fmt(Number(deriv.funding_8h) * 100, 3)}%` : '—';
    const spreadBps = data.spread_bps != null ? `${fmt(data.spread_bps, 2)} bps` : '—';
    $('coin-telemetry').innerHTML = [
      `<span class="tele-pill">OI <b>${fmtUsd(deriv.oi_usd)}</b> (${(deriv.oi_venues || []).length} бирж)</span>`,
      `<span class="tele-pill">Funding 8h <b>${f8}</b></span>`,
      `<span class="tele-pill">Spread <b>${spreadBps}</b></span>`,
      market?.phase ? `<span class="tele-pill">Фаза <b>${esc(market.phase)}</b></span>` : '',
      market?.data_complete === false
        ? `<span class="tele-pill amber-text" title="${esc(feedScope + ' Локальные пропуски: ' + (market.data_gaps || []).join(', '))}">Неполные потоки · эта пара</span>` : '',
      data.has_spot_market === false ? `<span class="tele-pill amber-text">PERP-ONLY</span>` : '',
    ].filter(Boolean).join('');
    drawTimeframeContext(data);
    drawZoneList(data);
    const hasSpotPts = (data.flows || []).some(x => x.spot_cvd !== null && x.spot_cvd !== undefined);
    const spotLeg = $('cvd-spot-legend');
    if (spotLeg) {
      const noSpot = data.has_spot_market === false || !hasSpotPts;
      spotLeg.innerHTML = `<i style="background:${noSpot ? C.muted : C.green}"></i>${noSpot ? 'Spot CVD (нет на Binance)' : 'Spot CVD'}`;
      spotLeg.classList.toggle('muted', noSpot);
    }
    drawScenario(data.scenario, data.checklist, data.scenario_direction, data.flow_anchor_issues, data.indicator_context, data.tick_size);
    drawLiquidation(data.liquidation, data.coin_state?.liquidation_empty_reason);
    const impulse = data.post_impulse;
    $('post-impulse').textContent = impulse
      ? `Импульс ${impulse.direction === 'UP' ? 'вверх' : 'вниз'} ${percent(impulse.impulse_return * 100)} (${dateTime(impulse.impulse_ts_ms)}) · аналогов: ${fmt(impulse.analog_count, 0)}${impulse.low_sample_warning ? ' (малая выборка)' : ''}`
      : 'Недостаточно данных для аналогов';
  }

  function drawTimeframeContext(data) {
    const daily = data.live_candle_1d;
    const contour = data.universe?.symbol_contour;
    $('timeframe-context').innerHTML = [
      contour ? `<span class="market-contour ${contour === 'COURSE_CORE' ? 'green' : 'blue'}">${esc(contour)}</span>` : '',
      ...['15m', '1h', '4h', '1d'].map(tf => {
        const trend = data.structure_trends?.[tf];
        return `<span>${tf} <b class="${trend === 1 ? 'green' : trend === -1 ? 'red' : 'muted'}">${trend === 1 ? '↑' : trend === -1 ? '↓' : '—'}</b></span>`;
      }),
      `<span>1d сейчас <b class="${daily?.close >= daily?.open ? 'green' : 'red'}">${daily ? percent(100 * (daily.close / daily.open - 1)) : '—'}</b></span>`,
      `<span>ΔCVD 15m · спот / перп <b>${fmtUsd(data.spot_cvd_15m)} / ${fmtUsd(data.futures_cvd_15m)}</b></span>`,
    ].join('');
  }

  function drawZoneList(data) {
    const lastPrice = data.price ?? NaN;
    const zones = (data.zones || []).filter(zone => zoneVisible(zone, lastPrice));
    $('zone-count').textContent = `${zones.length} зон`;
    const targetSide = state.direction === 'LONG' ? 'support' : 'resistance';
    $('zones-list').replaceChildren(...zones.map(zone => {
      const row = document.createElement('div'); row.className = 'zone-row';
      const sideBadge = zone.side === 'pivot' ? 'amber-text' : zone.side === targetSide ? (state.direction === 'LONG' ? 'green' : 'red') : 'muted';
      const inZone = Number.isFinite(lastPrice) && lastPrice >= zone.low && lastPrice <= zone.high;
      const distPct = Number.isFinite(lastPrice) && lastPrice > 0
        ? (inZone ? 'В ЗОНЕ' : `${fmt(Math.min(Math.abs(lastPrice - zone.low), Math.abs(lastPrice - zone.high)) / lastPrice * 100, 2)}%`)
        : '—';
      row.innerHTML = `<div><span class="tag ${sideBadge}">${esc(formatZoneLabel(zone))}</span> <span class="price-range">${fmtTickPrice(zone.low, data.tick_size)} – ${fmtTickPrice(zone.high, data.tick_size)}</span><span class="tag">${esc(distPct)}</span><span class="tag">${esc((zone.sources || []).join(', '))}</span><span class="tag">${esc((zone.tags || []).join(' · '))}</span></div><span class="zone-score">${fmt(zone.score, 2)}</span><span class="muted">×${esc(zone.touches)}</span>`;
      return row;
    }));
  }

  function drawZoneLines(data) {
    const ch = state.charts;
    if (!ch) return;
    ch.zoneLines.forEach(line => { ch.main.removePriceLine(line); });
    ch.zoneLines = [];
    const linked = data.scenario?.zone;
    const zones = (data.zones || []).filter(zone => zoneVisible(zone, data.price));
    const focused = new Map();
    for (const zone of zones) {
      const key = `${zone.structure?.timeframe}:${zone.side}`;
      if (!focused.has(key) || zone.zone_id === linked?.zone_id) focused.set(key, zone);
    }
    const primary = new Set(focused.values());
    const prices = [];
    const addLine = (price, color, title, style = 0, label = true, scale = false) => {
      if (!Number.isFinite(price)) return;
      if (scale) prices.push(price);
      ch.zoneLines.push(ch.main.createPriceLine({
        price, color, title, lineWidth: 1, lineStyle: style, axisLabelVisible: label,
      }));
    };
    const drawnLevels = new Set();
    for (const zone of zones) {
      const preferred = primary.has(zone);
      if (!state.allZones && !preferred) continue;
      const support = zone.side === 'support';
      const price = zoneLinePrice(zone, data.price);
      const title = preferred ? formatZoneLabel(zone) : '';
      const key = `${price}:${zone.side}`;
      if (drawnLevels.has(key) && !title) continue;
      drawnLevels.add(key);
      addLine(price, support ? C.green : C.red, title, 2, preferred);
    }
    const plan = data.scenario?.plan;
    if (plan) [[plan.entry_fill_px ?? plan.entry, C.blue, plan.entry_fill_px == null ? 'Вход' : 'Вход по свече'],
      [plan.sl, C.red, 'SL'], [plan.tp1, C.green, plan.tp1 === plan.tp2 ? 'TP' : 'TP1'],
      ...(plan.tp1 === plan.tp2 ? [] : [[plan.tp2, C.green, 'TP2']]),
      [(plan.geometry ?? plan.context_snapshot?.geometry)?.protective_boundary, C.muted, '2T Cancel']].forEach(([price, color, title]) => {
      addLine(price, color, title, 0, true, true);
    });
    ch.main.applyOptions({ autoscaleInfoProvider: (original) => {
      const info = original();
      if (!info?.priceRange || !prices.length) return info;
      return { ...info, priceRange: {
        minValue: Math.min(info.priceRange.minValue, ...prices),
        maxValue: Math.max(info.priceRange.maxValue, ...prices),
      }};
    }});
  }

  function drawScenario(scenario, checks, direction, anchorIssues, indicators, tickSize) {
    const plan = scenario?.plan;
    const context = [direction, plan?.setup_kind || plan?.strategy_id, plan?.structure_tf, tradeState(scenario?.state)].filter(Boolean);
    $('scenario-state').textContent = plan ? context.join(' · ') : 'Нет валидного плана';
    $('scenario-state').className = `badge ${plan ? 'blue' : 'amber'}`;
    if (!plan) {
      const reject = scenario?.reject_reason_ru || 'Нет подтверждённого сценария';
      const missing = (scenario?.missing_fields || []).length ? ` · нет: ${(scenario.missing_fields || []).join(', ')}` : '';
      const issues = (anchorIssues || []).length ? ` · поток: ${(anchorIssues || []).join(', ')}` : '';
      $('scenario-body').textContent = `${reject}${missing}${issues} · чеклист: ${Object.entries(checks || {}).map(([k,v]) => `${k} ${v ? '✓' : '—'}`).join(' / ')}`;
      showCourseIndicators(indicators);
      return;
    }
    const geometry = plan.geometry ?? plan.context_snapshot?.geometry ?? {};
    const tick = tickSize ?? plan.context_snapshot?.liquidity?.tick_size;
    const priceText = value => fmtTickPrice(value, tick);
    const tp1r = geometry.tp1_rr ?? priceRR(plan.entry, plan.sl, plan.tp1);
    const tp2r = geometry.rr ?? priceRR(plan.entry, plan.sl, plan.tp2);
    const riskText = geometry.risk_pct == null ? '' : `Риск <b>${percent(geometry.risk_pct)}${geometry.risk_atr == null ? '' : ' / ' + fmt(geometry.risk_atr, 2) + ' ATR'}</b> · `;
    const cancelText = geometry.protective_boundary == null ? '' : `<div>Отмена: 2 тела за <b>${priceText(geometry.protective_boundary)}</b></div>`;
    const zone = scenario.zone;
    const linkedZone = zone ? `<div class="muted">Зона сетапа ${priceText(zone.low)}–${priceText(zone.high)}${zone.is_active ? '' : ' · архивная'}</div>` : '';
    const entryLabel = plan.entry_fill_px != null ? 'Вход по свече' :
      plan.entry_mode === 'next_open' ? 'Ориентир на открытие' : 'Лимитный вход';
    const fields = [[entryLabel, plan.entry_fill_px ?? plan.entry], ['SL', plan.sl],
      ...(plan.tp1 === plan.tp2 ? [['TP', plan.tp2]] : [[`TP1 · ${fmt(tp1r, 2)}R`, plan.tp1], [`TP2 · ${fmt(tp2r, 2)}R`, plan.tp2]])];
    const observed = plan.context_snapshot;
    const liquidity = observed?.liquidity;
    const poolLabels = {
      squeeze_to_stop: 'Риск сквиза к SL',
      stop_sweep: 'Риск прокола стопа',
      near_entry: 'Пул у входа',
    };
    const liquidityText = [
      ...(liquidity?.walls || []).filter(wall => {
        const long = direction === 'LONG';
        const stopSide = long ? 'bid' : 'ask';
        const distance = (long ? 1 : -1) * (wall.price - plan.entry);
        return wall.side === stopSide ? distance < 0 : distance > 0;
      }).slice(0, 3).map(wall =>
        `${wall.side === (direction === 'LONG' ? 'bid' : 'ask') ? 'Защита' : 'Препятствие у цели'} · ${esc(wall.side.toUpperCase())} ${fmtUsd(wall.notional_usd)} на ${fmtPrice(wall.price)}`),
      ...(liquidity?.pools || []).slice(0, 3).map(pool =>
        `${poolLabels[pool.role] ?? 'Пул ликвидности'} · ${esc(pool.kind)} ${fmtPrice(pool.price)}`),
    ].join(' · ');
    const observedLabel = observed ? [
      observed.universe === 'HOT_RADAR' ? 'HOT_RADAR' : null,
      observed.phase ? `Фаза ${observed.phase}` : null,
      observed.oi_chg_15m != null ? `ΔOI 15m ${fmt(observed.oi_chg_15m, 2)}%` : null,
      observed.spot_cvd_15m != null || observed.futures_cvd_15m != null
        ? `ΔCVD 15m спот/перп ${fmtUsd(observed.spot_cvd_15m)} / ${fmtUsd(observed.futures_cvd_15m)}` : null,
      observed.top_magnet || observed.bottom_magnet
        ? `Магниты ${fmtPrice(observed.bottom_magnet?.price)} / ${fmtPrice(observed.top_magnet?.price)}` : null,
      ...(observed.minute_impulses || []).slice(0, 3).map(item => item.kind),
    ].filter(Boolean).map(esc).join(' · ') : '';
    $('scenario-body').innerHTML = `${linkedZone}${observedLabel ? `<div class="muted">${observedLabel}</div>` : ''}<div class="scenario-grid">${fields.map(([n,v]) => `<div class="scenario-item"><small>${n}</small><b class="price-range">${priceText(v)}</b></div>`).join('')}</div><div>${riskText}R:R <b class="blue">${fmt(tp2r, 2)}</b></div>${cancelText}${liquidityText ? `<div class="muted">${liquidityText}</div>` : ''}<div class="muted">${Object.entries(checks || {}).map(([k,v]) => `${esc(k)} ${v ? '✓' : '—'}`).join(' · ')}</div>`;
    showCourseIndicators(indicators);
    if (scenario.signal_id) $('scenario-body').insertAdjacentHTML('beforeend', timelineLink(scenario.signal_id));
  }

  const eventLabels = {
    PLAN_ADMITTED: 'План принят', ENTRY_FILLED: 'Вход исполнен', ENTRY_PARTIAL: 'Вход исполнен частично',
    TP_TOUCHED: 'Касание цели',
    TP1_PARTIAL: 'TP1 · фиксация 50%', TP_FILLED: 'Цель исполнена', TRACK_CLOSED: 'Трек закрыт',
    POSITION_CLOSED: 'Позиция закрыта', MISSED: 'Вход пропущен', EXPIRED: 'Срок входа истёк',
    INVALIDATED: 'План отменён', NO_FILL_CLOSED: 'План закрыт без входа',
    ORDER_CANCELLED: 'Ордер отменён', ORDER_OPEN: 'Ордер выставлен',
    ORDER_REJECTED: 'Ордер отклонён',
  };
  const timelineLink = id => `<details class="trade-timeline" data-trade-id="${esc(id)}"><summary>Ход сделки</summary><div class="timeline-body"></div></details>`;
  document.addEventListener('toggle', async event => {
    const detail = event.target;
    if (!detail.matches?.('details[data-trade-id]') || !detail.open) return;
    const body = detail.querySelector('.timeline-body');
    if (!body.textContent) body.textContent = 'Загрузка…';
    try {
      const trade = await api(`working-trades/${encodeURIComponent(detail.dataset.tradeId)}`);
      const publication = {before_entry:'до входа', after_entry:'после входа', same_timestamp:'в момент входа'};
      const published = trade.tg_published_at_ms == null ? '—' : `опубликован ${dateTime(trade.tg_published_at_ms)}`;
      const timing = publication[trade.publish_vs_entry] ?? (trade.state === 'PENDING' && trade.tg_published_at_ms != null ? 'ожидает входа' : '');
      const metrics = geometry => geometry ? `Риск ${percent(geometry.risk_pct)} · TP1 ${fmt(geometry.tp1_r, 2)}R · TP2 ${fmt(geometry.tp2_r, 2)}R` : '—';
      const columns = Object.entries(trade.sources || {}).map(([key, source]) => {
        const title = key === 'bingx_vst' ? 'BingX VST · демо' : 'Модель · 1m Binance';
        const status = key === 'bingx_vst' ? [source.entry_order_status, source.position_status].filter(Boolean).map(tradeState).join(' / ') : tradeState(source.state);
        return `<section><h4>${title} <span class="muted">${esc(status)}</span></h4><ol>${source.events.map(e =>
          `<li><time>${dateTime(e.event_ts_ms)}</time><div><b>${esc(eventLabels[e.kind] || e.kind)}</b>
          ${e.track ? ` · ${esc(e.track)}` : ''}${e.price != null ? ` · ${fmtPrice(e.price)}` : ''}
          ${e.reason_ru ? `<div class="muted">${esc(e.reason_ru)}</div>` : ''}</div></li>`
        ).join('')}</ol></section>`;
      });
      body.innerHTML = `<div class="timeline-meta"><span>План · ${metrics(trade.plan_geometry)}</span>
        <span>Модель · ${metrics(trade.model_geometry)}</span><span>Telegram · ${esc([published, timing].filter(Boolean).join(' · '))}</span></div>
        ${trade.missed_reason_ru ? `<p class="amber-text">${esc(trade.missed_reason_ru)}</p>` : ''}${columns.join('')}`;
    } catch (error) {
      body.textContent = `Журнал недоступен. ${error.message}`;
    }
  }, true);

  function showCourseIndicators(context) {
    if (!context) return;
    const factors = [`RSI14 ${fmt(context.rsi14, 1)}`];
    for (const [key, label] of [['rsi_divergence', 'RSI'], ['macd_line_divergence', 'MACD линия'], ['macd_hist_divergence', 'MACD гистограмма']]) {
      const value = context[key];
      if (!value) continue;
      const kind = value.endsWith('bullish') ? 'конвергенция' : 'дивергенция';
      factors.push(`${label}: ${value.startsWith('hidden_') ? 'скрытая ' : ''}${kind}`);
    }
    if (context.bb_squeeze != null) {
      factors.push(context.bb_squeeze ? `Сжатие BB (p${fmt(context.bb_width_percentile, 0)})` : 'BB без сжатия');
    }
    const anchor = context.anchor === 'entry' ? 'вход' : 'цена';
    for (const name of ['ema', 'sma']) {
      const distance = context[`${name}200_dist_atr`];
      if (distance != null) factors.push(`${name.toUpperCase()}200 (${anchor}) ${fmt(distance, 2)} ATR`);
      for (const label of ['tp1', 'tp2']) {
        const target = context[`${name}200_${label}_atr`];
        if (target != null) factors.push(`${name.toUpperCase()}200 (${label.toUpperCase()}) ${fmt(target, 2)} ATR`);
      }
    }
    const line = document.createElement('div');
    line.className = 'muted';
    line.textContent = `Факторы курса · ${context.timeframe} · ${factors.join(' · ')}`;
    $('scenario-body').append(line);
  }

  function drawLiquidation(liq, emptyReason) {
    const bins = liq?.bins || [];
    const max = Math.max(1, ...bins.map(x => Number(x.notional_usd) || 0));
    $('liq-bars').replaceChildren(...bins.slice(0, 12).map(bin => {
      const row = document.createElement('div'); row.className = 'liq-row';
      const side = bin.side === 'short' ? 'short' : 'long';
      const factWidth = 100 * (bin.hyperliquid_usd || 0) / max;
      const cexWidth = 100 * (bin.cex_est_usd || 0) / max;
      row.innerHTML = `<span class="price-range ${side === 'long' ? 'red' : 'green'}">${fmtPrice(bin.price)}</span><div class="liq-track"><i class="liq-layer fact ${side}" style="width:${factWidth}%"></i><i class="liq-layer cex ${side}" style="width:${cexWidth}%"></i></div><span class="liq-usd">${fmtUsd(bin.notional_usd)}</span>`;
      return row;
    }));
    if (!bins.length) $('liq-bars').textContent = emptyReason || 'Нет расчётных уровней';
    $('magnet-summary').textContent = `↑ ${fmtPrice(liq?.top_magnet?.price)} (${fmtUsd(liq?.top_magnet?.notional_usd)}) · ↓ ${fmtPrice(liq?.bottom_magnet?.price)} (${fmtUsd(liq?.bottom_magnet?.notional_usd)}) · Cascade ${fmtPrice(liq?.cascade_threshold)}`;
  }

  function table(headers, rows, htmlCols = new Set()) {
    if (!rows.length) return '<div class="empty">Пока нет данных</div>';
    return `<table><thead><tr>${headers.map(h => `<th>${esc(h[0])}</th>`).join('')}</tr></thead><tbody>${rows.map(row => `<tr>${headers.map(([label,key]) => `<td data-label="${esc(label)}">${htmlCols.has(key) ? (row[key] ?? '—') : esc(row[key])}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
  }

  async function loadFunnel() {
    try {
      const data = await api('funnel');
      const d = data.diagnostics || {};
      const topRej = (d.top_rejections || []).slice(0, 6).map(r => `<span class="reject-chip"><b>${esc(r.code)}</b>: ${fmt(r.count, 0)} — ${esc(r.reason_ru || '')}</span>`).join('');
      $('funnel-diagnostics').innerHTML = `<div class="panel-head"><h1>Воронка и диагностика сигналов</h1><span class="muted">Окно оценок: ${d.window_ms ? `${Math.round(d.window_ms/60000)} мин` : '—'}</span></div><div class="stats-grid"><div class="metric-card"><small>Оценок</small><strong>${fmt(d.evaluations, 0)}</strong></div><div class="metric-card"><small>Совпадений</small><strong>${fmt(d.matched, 0)}</strong></div><div class="metric-card"><small>Отклонено</small><strong>${fmt(d.rejected, 0)}</strong></div><div class="metric-card"><small>Активных в БД за всё время</small><strong>${fmt(['FORMING', 'PENDING', 'IN_TRADE'].reduce((count, stage) => count + (data.stage_counts?.[stage] || 0), 0), 0)}</strong></div></div>${topRej ? `<div class="reject-chips">${topRej}</div>` : ''}`;
      const totals = data.stage_counts || {};
      const expanded = new Set([...$('funnel-content').querySelectorAll('details[open]')].map(item => item.dataset.tradeId));
      $('funnel-content').replaceChildren(...Object.entries(data.stages || {}).map(([stage, rows]) => {
        const section = document.createElement('article'); section.className = 'stage';
        section.innerHTML = `<h2>${esc(stage)} <span class="badge">${fmt(totals[stage] || 0, 0)}</span></h2>${rows.length ? rows.slice(0, 20).map(x => `<div class="signal-card"><strong>${symBtn(x.symbol)} · ${esc([x.setup?.setup_kind || x.strategy_id, x.setup?.structure_tf].filter(Boolean).join(' · '))} <span class="${x.direction === 'LONG' ? 'green' : 'red'}">${esc(x.direction || '')}</span></strong><span class="price-range">${fmtPrice(x.entry_fill_px ?? x.entry_price)} / SL ${fmtPrice(x.sl_price)} / TP1 ${fmtPrice(x.tp1_price)} / TP2 ${fmtPrice(x.tp2_price)} (${fmt(priceRR(x.entry_price, x.sl_price, x.tp2_price), 2)}R)</span><span class="muted">${esc(x.reject_reason_ru || new Date(x.formed_at_ms).toLocaleTimeString('ru-RU'))}</span>${timelineLink(x.signal_id)}</div>`).join('') : '<div class="empty">Нет сигналов в выборке</div>'}${(totals[stage] || 0) > Math.min(20,rows.length) ? `<small class="muted">Показано ${Math.min(20,rows.length)} из ${totals[stage]}</small>` : ''}`;
        return section;
      }));
      for (const detail of $('funnel-content').querySelectorAll('details[data-trade-id]')) {
        if (expanded.has(detail.dataset.tradeId)) detail.open = true;
      }
    } catch (error) {
      $('funnel-content').innerHTML = `<div class="empty red">Не удалось загрузить воронку: ${esc(error.message)}</div>`;
    }
  }

  let anomalyRequest = 0;
  async function loadAnomalies() {
    const request = ++anomalyRequest;
    try {
      const data = await fetchJson(`/api/anomalies?filter=${$('anomaly-filter').value}`);
      if (request !== anomalyRequest) return;
      $('anomaly-content').innerHTML = table([['Время','ts_ms'],['Символ','symbol_link'],['Событие','kind'],['Z','z_score'],['Уровень','near_zone_label'],['Зона','zone_caption']], (data.items||[]).map(x => ({...x,zone_caption:x.near_zone_id ? `<span class="anomaly-zone" title="${esc(x.near_zone_id)}">${esc(x.near_zone_label || x.near_zone_id.slice(0, 24) + '…')}</span>` : '—',symbol_link:symBtn(x.symbol),ts_ms:dateTime(x.ts_ms),z_score:fmt(x.z_score,2),kind:x.legacy?'OI · прежняя методика':x.kind==='oi_qty_5m_z'?'OI Binance · 5m':x.kind})), new Set(['symbol_link','zone_caption']));
    } catch (error) {
      if (request !== anomalyRequest) return;
      $('anomaly-content').innerHTML = `<div class="empty red">Не удалось загрузить аномалии: ${esc(error.message)}</div>`;
    }
  }
  async function loadPumpDump() {
    try {
      const data = await api('pump-dump');
      const allPhases = data.phases || [];
      const activePhases = allPhases.filter(p => p.phase !== 'COMPRESSION');
      const compPhases = allPhases.filter(p => p.phase === 'COMPRESSION');
      $('pump-dump-meta').textContent = `Активных движений: ${activePhases.length} · Сжатие: ${compPhases.length} · Показано ${(data.signals||[]).length} из ${data.total_signals ?? (data.signals||[]).length}`;
      const cardsHtml = activePhases.length
        ? `<div class="stats-grid" style="margin-bottom:12px">${activePhases.map(p => `<div class="metric-card"><small>${symBtn(p.symbol)} · ${esc(p.phase)}</small><strong>${percent(p.pump_pct,1)}</strong><div class="muted">VWAP ≈ ${fmtPrice(p.imp_vwap)} · POC ≈ ${fmtPrice(p.imp_poc)}</div></div>`).join('')}</div>`
        : '';
      const compHtml = compPhases.length
        ? `<div class="comp-bar"><span>Сжатие (${compPhases.length}):</span>${compPhases.map(p => `<span class="comp-pill">${symBtn(p.symbol)} <span>${fmtPrice(p.range_low)}–${fmtPrice(p.range_high)}</span></span>`).join('')}</div>`
        : activePhases.length ? '' : '<div class="empty">Нет активных фаз вне NEUTRAL</div>';
      $('pump-dump-phases').className = '';
      const minute = data.minute_status || {};
      const stages = {WATCH: 'Всплеск оборота', BREAKOUT: 'Минутный пробой', FOLLOW_THROUGH: 'Удержание пробоя', CONTINUATION: 'Повторный пробой', CREEPING_DUMP: 'Плавное снижение', CREEPING_PUMP: 'Плавный рост'};
      const fast = (data.minute_events || []).map(x => ({
        time: new Date(x.ts_ms).toLocaleString('ru-RU'), symbol: symBtn(x.symbol),
        stage: (stages[x.kind] || x.kind) + ' · ' + x.direction, price: fmtPrice(x.price),
        vol: fmt(x.turnover, 0), rvol: fmt(x.rvol, 1), delta: percent(100*x.imbalance, 1),
        calculation: fmt((x.evaluated_ms-x.ts_ms)/1000, 2),
        delivery: x.delivered_ms ? fmt((x.delivered_ms-x.ts_ms)/1000, 2) : '—'
      }));
      const delivery = data.minute_delivery_1h;
      const deliverySummary = delivery ? '<p class="muted">Telegram за час · в очереди ' +
        fmt(delivery.pending, 0) + ' · окно истекло ' + fmt(delivery.expired, 0) +
        ' · доставлено через ≥180 с ' + fmt(delivery.delivered_late, 0) +
        ' · внутренних триггеров ' + fmt(delivery.internal, 0) + '</p>' : '';
      const breakoutStages = {RECLAIMED: 'Ложный пробой (SFP)', DISPLACED: 'Истинный пробой'};
      const followups = (data.breakout_updates || []).map(x => ({
        time: new Date(x.ts_ms).toLocaleString('ru-RU'), symbol: symBtn(x.symbol),
        stage: breakoutStages[x.kind] || x.kind,
        level: (x.evidence.side === 'support' ? 'Поддержка ' : 'Сопротивление ') +
          x.evidence.level_tf + ' ' + fmtPrice(x.evidence.support),
        extreme: fmtPrice(x.evidence.sweep_extreme), close: fmtPrice(x.evidence.price),
      }));
      $('pump-dump-phases').innerHTML = cardsHtml + compHtml + deliverySummary +
        '<h2>События структурных зон</h2><div class="table-wrap">' +
        table([['Время','time'],['Символ','symbol'],['Событие','stage'],['Уровень','level'],
          ['Экстремум прокола','extreme'],['Закрытие','close']],followups,new Set(['symbol'])) +
        '</div><h2>Минутные импульсы</h2><p>Свежая минутная база у ' + (minute.ready || 0) +
        ' из ' + (minute.subscribed || 0) + ' контрактов · CORE_HOT: ' + (minute.hot || 0) + '</p><div class="table-wrap">' +
        table([['Время','time'],['Символ','symbol'],['Стадия','stage'],['Цена','price'],['Оборот USDT','vol'],
          ['RVOL 1м','rvol'],['Дельта','delta'],['До расчёта, с','calculation'],['До Telegram, с','delivery']],fast,new Set(['symbol'])) + '</div>';
      const rows = (data.signals || []).map(x => {
        const tags = {
          TP1_FIRST: 'TP1 первым', SL_FIRST: 'SL первым', AMBIGUOUS_SL_TP1: 'SL и TP1 в одной свече',
          NO_EXIT_IN_WINDOW: 'Цели и стоп не достигнуты', NO_LEVELS: 'Движение от цены наблюдения',
          CLEAN_WIN: 'Порог роста пройден', NO_FOLLOW_THROUGH: 'Порог роста не пройден',
          EMPTY_BOOK_SLIPPAGE: 'Признаки тонкого стакана', FUNDING_WINDOW_TRAP: 'Убыток в окне funding',
          STOPPED_BY_SHORT_RELOAD: 'Глубокое движение против SHORT',
        };
        const outcomeStr = Object.entries(x.outcome_end_ms || {}).map(([label, endMs]) => {
          const item = x.outcomes?.[label];
          if (item) {
            const values = [item.mfe_pct, item.mae_pct, item.ret_close_pct].map(value => percent(value, 1));
            return `${label}: ${values[0]} MFE / ${values[1]} MAE / ${values[2]} к концу окна · ${tags[item.failure_tag] || item.failure_tag}`;
          }
          const now = data.as_of_ms || Date.now();
          const status = now < endMs ? 'окно наблюдения открыто' : 'результат ещё не рассчитан';
          return `${label}: ${status}`;
        }).map(line => `<div>${esc(line)}</div>`).join('');
        return {
          ts: new Date(x.ts_ms).toLocaleString('ru-RU'),
          symbol: symBtn(x.symbol),
          type: `${x.signal_type} (${x.direction})${x.legacy ? ' · прежняя методика' : ''}`,
          price: fmtPrice(x.price_last),
          plan: (x.observation_only || x.signal_type === 'PRE_PUMP_COMPRESSION') ? 'Наблюдение' : x.sl_price ? `${fmtPrice(x.entry_price)} / SL ${fmtPrice(x.sl_price)} / TP1 ${fmtPrice(x.tp1_price)} / TP2 ${fmtPrice(x.tp2_price)} (${fmt(priceRR(x.entry_price, x.sl_price, x.tp2_price), 2)}R)` : '—',
          pump: percent(x.pump_pct_from_base, 1),
          rvol: fmt(x.rvol_15m, 2),
          oi15: x.oi_chg_15m !== null && x.oi_chg_15m !== undefined ? `${fmt(x.oi_chg_15m, 2)}%` : '—',
          f8h: x.funding_8h_norm !== null && x.funding_8h_norm !== undefined ? `${fmt(x.funding_8h_norm * 100, 3)}%` : '—',
          score: x.soft_score,
          outcome: outcomeStr,
        };
      });
      $('pump-dump-content').innerHTML = table([['Время','ts'],['Символ','symbol'],['Сигнал','type'],['Цена','price'],['План','plan'],['Движение от базы','pump'],['RVOL','rvol'],['ΔOI 15m¹','oi15'],['Funding 8h','f8h'],['Правила','score'],['MFE / MAE / закрытие','outcome']], rows, new Set(['symbol','outcome'])) + '<p class="muted">¹ Binance для сигналов новой методики.</p>';
    } catch (error) {
      $('pump-dump-phases').replaceChildren();
      $('pump-dump-meta').textContent = 'Данные недоступны';
      $('pump-dump-content').innerHTML = `<div class="empty red">Не удалось загрузить детектор: ${esc(error.message)}</div>`;
    }
  }
  async function loadScalp() {
    const data = await api('scalp-map');
    const rows = (data.items||[]).map(item => ({
      ...item,
      symbol_link: item.setup
        ? `<button type="button" class="sym-link" data-open-symbol="${esc(item.symbol)}" data-signal-id="${esc(item.setup.signal_id)}" data-signal-direction="${esc(item.setup.direction)}">${esc(item.symbol)}</button>`
        : symBtn(item.symbol),
      setup_label: item.setup ? `${item.setup.direction} · ${item.setup.strategy_id}` : 'Нет активного сетапа',
      zone: item.setup ? `${formatZoneLabel(item.setup.zone)} · ${fmtPrice(item.setup.zone.low)}–${fmtPrice(item.setup.zone.high)}` : '—',
      next: ({FORMING:'Условия ещё формируются',PENDING:`Ожидает входа ${fmtPrice(item.setup?.plan.entry)}`,IN_TRADE:'Вход зафиксирован'})[item.stage] || '—',
      price: fmtPrice(item.price),
      zone_distance_atr: fmt(item.zone_distance_atr, 2),
      spot_cvd: fmtUsd(item.spot_cvd),
      futures_cvd: fmtUsd(item.futures_cvd),
      oi_delta: fmtUsd(item.oi_delta),
    }));
    $('scalp-content').innerHTML = table([['Пара','symbol_link'],['Цена','price'],['Сетап','setup_label'],['Зона сетапа','zone'],['Дистанция ATR','zone_distance_atr'],['Что дальше','next'],['ΔSpot CVD 15m','spot_cvd'],['ΔFutures CVD 15m','futures_cvd'],['ΔOI Binance 15m, USD','oi_delta'],['Стадия','stage']], rows, new Set(['symbol_link']));
    const list = $('symbol-list'); const old = state.symbol;
    list.replaceChildren(new Option('Пары', ''), ...(data.items || []).map(item => new Option(item.symbol, item.symbol)));
    list.value = [...list.options].some(option => option.value === old) ? old : '';
  }
  async function loadLiq() {
    try {
      const data = await fetchJson(`/api/liquidations?symbol=${encodeURIComponent(state.symbol)}`);
      $('liq-detail-title').textContent = data.symbol;
      $('liq-content').innerHTML = `<div class="stats-grid"><div class="metric-card"><small>Верхний магнит ↑</small><strong>${fmt(data.top_magnet?.price)}</strong></div><div class="metric-card"><small>Нижний магнит ↓</small><strong>${fmt(data.bottom_magnet?.price)}</strong></div><div class="metric-card"><small>Cascade Trigger</small><strong>${fmt(data.cascade_threshold)}</strong></div><div class="metric-card"><small>Корзины</small><strong>${(data.bins||[]).length}</strong></div></div>`;
      const levels = (data.bins || []).map(x => ({
        side: x.side, price: fmtPrice(x.price), notional: fmtUsd(x.notional_usd),
        fact: x.hyperliquid_usd > 0 ? fmtUsd(x.hyperliquid_usd) : '—',
        cex: x.cex_est_usd > 0 ? fmtUsd(x.cex_est_usd) : '—',
      }));
      const events = [...(data.observed_events || [])].sort((a, b) => b.ts_ms - a.ts_ms).map(x => ({
        time: dateTime(x.ts_ms), venue: x.venue, side: x.side,
        price: fmtPrice(x.price), notional: fmtUsd(x.notional_usd),
      }));
      const columns = [['Сторона', 'side'], ['Цена', 'price'], ['Объём, USD', 'notional']];
      $('liq-content').insertAdjacentHTML('beforeend',
        `<h3>Расчётные уровни</h3><div class="table-wrap">${table([...columns, ['Hyperliquid · позиции','fact'], ['CEX · оценка','cex']], levels)}</div>
         <h3>Наблюдаемые события · ${events.length}</h3><div class="table-wrap event-feed">${table([['Время','time'],['Биржа','venue'], ...columns], events)}</div>`);
    } catch (error) {
      $('liq-content').innerHTML = `<div class="empty red">Не удалось загрузить профиль ликвидаций: ${esc(error.message)}</div>`;
    }
  }
  const metricsGrid = entries => entries.map(([label, value]) => `<div class="metric-card"><small>${esc(label)}</small><strong>${esc(value)}</strong></div>`).join('');
  const rate = value => value == null ? '—' : percent(value * 100, 1);
  let statsRequest = 0;
  async function loadStats() {
    const request = ++statsRequest;
    const filters = new FormData($('stats-filters'));
    const params = new URLSearchParams();
    for (const [key, value] of filters) {
      if (key === 'period') {
        if (value === 'start') params.set('since_start', 'true');
        else if (value !== 'all') params.set('since_ms', Date.now() - Number(value) * 3600000);
      } else if (value.trim()) params.set(key, key === 'symbol' ? normalizeSymbolInput(value) : value);
    }
    const data = await api(`stats?${params}`);
    if (request !== statsRequest) return;
    const m = data.cohort_summary || {};
    $('cohort-stats').innerHTML = metricsGrid([
      ['Планы', m.plans_total], ['Публикации', m.published_count], ['Входы', m.entered_count],
      ['Ожидают входа', m.pending_count], ['Закрыты без входа', m.no_fill_closed_count], ['Доля входов', rate(m.fill_rate)],
      ['Время до входа, мин', fmt(m.avg_time_to_entry_ms == null ? null : m.avg_time_to_entry_ms / 60000, 1)],
      ['Средний риск', percent(m.avg_risk_pct)], ['Доля прибыльных · B', rate(m.win_rate)],
      ['Ожидание · B, R', fmt(m.expectancy_r, 2)], ['Profit factor · B', fmt(m.profit_factor, 2)],
      ['Просадка · B, R', fmt(m.max_drawdown_r, 2)], ['MFE / MAE, R', `${fmt(m.mfe_r, 2)} / ${fmt(m.mae_r, 2)}`],
    ]);
    $('cohort-tracks').innerHTML = table([['Трек','track'],['Закрыто','closed'],['TP1','tp1'],['TP2','tp2'],['SL','sl'],['BE','be']],
      Object.entries(m.tracks || {}).map(([track, x]) => ({
        track: track.toUpperCase(), closed: x.closed_count, tp1: rate(x.tp1_rate), tp2: rate(x.tp2_rate), sl: rate(x.sl_rate), be: rate(x.be_rate),
      }))) + Object.entries(m.missed_by_reason || {}).map(([code, n]) => `<span class="reject-chip">${esc(code)} · ${n}</span>`).join('');
    const v = data.bingx_vst || {};
    $('vst-stats').innerHTML = metricsGrid([
      ['Демо-планы', v.plans_total], ['Исполненные входы', v.entered_count],
      ['Открытые позиции', v.open_positions], ['Закрытые позиции', v.positions_closed],
      ['PnL, VST', fmt(v.realized_pnl_usdt, 2)], ['Доля прибыльных', rate(v.win_rate)],
    ]);
    const rows = Object.entries(data.strategies || {}).map(([strategy, x]) => ({
      strategy, n: x.n, a: fmt(x.track_a_mean_r, 3), b: fmt(x.track_b_mean_r, 3),
      ci: x.bca_95_ci?.length === 2 && x.bca_95_ci.every(v => v != null) ? x.bca_95_ci.map(v => fmt(v, 3)).join(' – ') : '—',
      p: x.p_value > 0 && x.p_value < 0.0001 ? '<0,0001' : fmt(x.p_value, 4),
      status: x.status, whip: x.be_whipsaw_rate == null ? '—' : percent(x.be_whipsaw_rate * 100, 1),
    }));
    const context = data.logic_version == null ? '' :
      `<p>Логика v${esc(data.logic_version)} · Неоднозначных исходов исключено: ${esc(data.excluded_ambiguous ?? 0)}</p>`;
    $('stats-content').innerHTML = context +
      table([['Стратегия','strategy'],['N','n'],['A mean R','a'],['B mean R','b'],['BCa 95%','ci'],['p-value','p'],['Вывод','status'],['BE Whipsaw','whip']], rows);
    const points = dedupSeries((data.equity_curve || []).filter(x => x.ts_ms != null), 'r_cumulative');
    $('equity-empty').hidden = points.length > 0;
    $('equity-chart').hidden = !points.length;
    if (points.length && window.LightweightCharts) {
      if (!state.equity) {
        const chart = makeChart($('equity-chart'), 180);
        const series = chart.addSeries(LightweightCharts.LineSeries, { color: C.blue });
        state.equity = { chart, series };
      }
      state.equity.series.setData(points);
      state.equity.chart.timeScale().fitContent();
    }
  }
  async function loadHealth() {
    const [data, exchangeData] = await Promise.all([api('health'), api('market-venues')]);
    $('health-dot').style.background = data.ok && data.data_quality_ok ? C.green : C.amber;
    const entries = [['API',data.status],['Данные',data.data_quality_ok == null?'нет фида':data.data_quality_ok?'OK':'проверить'],['RSS MiB',data.rss_bytes == null ? '—' : fmt(data.rss_bytes/1048576,1)],['Аптайм, ч',fmt(data.uptime_sec/3600,2)],['Свежие тикеры',`${data.fresh_tickers ?? 0} / ${data.symbols_loaded ?? 0}`],['Последняя сделка Binance, с',data.binance_trade_age_ms == null ? '—' : fmt(data.binance_trade_age_ms/1000,1)],['WS lag, ms',fmt(data.ws_lag_ms,0)],['WS decode errors',fmt(data.ws_decode_errors,0)],['SQLite WAL',data.sqlite_wal?.mode],['WAL bytes',fmt(data.sqlite_wal?.wal_bytes,0)],['Parquet files',fmt(data.parquet?.files,0)],['WS reconnects',fmt(data.ws_reconnects,0)]];
    $('health-content').innerHTML=entries.map(([label,value])=>`<div class="metric-card"><small>${esc(label)}</small><strong>${esc(value)}</strong></div>`).join('');
    const venues = Object.entries(exchangeData.venues || {}).map(([venue, entry]) => ({
      venue, markets: fmt(entry.markets, 0),
      data: Object.values(entry.received || {}).some(x => x > 0) ? 'Получены' : 'Ожидание',
      oi: fmt(entry.received?.oi, 0),
      liquidations: entry.liquidations_supported ? fmt(entry.received?.liquidation_events ?? 0, 0) : 'Не поддерживаются',
      limited: fmt(entry.http_429, 0),
    }));
    const integrations = data.integrations || {};
    const tg = integrations.telegram || {}, vst = integrations.bingx_vst || {};
    const macro = integrations.macro || {}, hl = integrations.hyperliquid || {};
    const runtime = Object.entries(data.runtime_errors || {}).map(([name, count]) => `${name}: ${count}`).join(' · ');
    $('integration-health').innerHTML = table([['Проверка','name'],['Состояние','status']], [
      {name:'Telegram',status:tg.enabled ? `Сопровождение ${tg.trade_followup_enabled ? 'включено' : 'выключено'} · ошибки опроса ${tg.poll_errors ?? 0}` : 'выключен'},
      {name:'BingX VST',status:vst.authenticated ? `Сверка ${dateTime(vst.last_reconcile_ms)} · позиции ${vst.open_positions_count ?? vst.open_positions ?? '—'} · открытые ордера ${vst.open_orders_count ?? vst.open_orders ?? '—'}` : vst.enabled ? 'Ожидание авторизации' : 'Ключи VST недоступны или интеграция выключена'},
      {name:'Universe',status:`Course ${data.universe?.course_core_count ?? 0} · Radar ${data.universe?.pump_dump_radar_count ?? 0} · Hot ${data.universe?.hot_tracked_count ?? 0}`},
      {name:'Макро',status:`Недоступно источников: ${(macro.unavailable_metrics || []).length} · ошибок: ${macro.feed_errors ?? 0}`},
      {name:'Hyperliquid',status:hl.public_info_available ? `Ошибки последней пачки кошельков: ${hl.last_batch_failed_wallets ?? 0}` : 'Данные недоступны'},
      {name:'Ошибки сервиса',status:runtime || 'Нет с запуска'},
    ]);
    $('venues-content').innerHTML = table([['Биржа','venue'],['Рынки','markets'],['Данные с запуска','data'],['Срезы OI','oi'],['События ликвидации','liquidations'],['HTTP 429','limited']], venues);
  }
  function renderGridPreset(p) {
    if(!p) return '—';
    const side = p.side || 'NEUTRAL';
    const slTp = side === 'LONG'
      ? `SL ${fmtPrice(p.grid_sl_lower)} · TP ${fmtPrice(p.grid_sl_upper)}`
      : side === 'SHORT'
        ? `SL ${fmtPrice(p.grid_sl_upper)} · TP ${fmtPrice(p.grid_sl_lower)}`
        : `SL ${fmtPrice(p.grid_sl_lower)}–${fmtPrice(p.grid_sl_upper)}`;
    const interval = Number(p.grid_interval_usdt);
    const intervalLabel = Number.isFinite(interval) && interval > 0
      ? ` · Интервал ${interval.toLocaleString('ru-RU', { maximumSignificantDigits: 8 })} USDT` : '';
    return `${esc(side)} · Lower–Upper ${fmtPrice(p.grid_lower)}–${fmtPrice(p.grid_upper)} · ${slTp}${intervalLabel} · Относительный шаг ${fmt(p.step_pct,2)}% · ${fmt(p.levels,0)} levels · Lev ${fmt(p.recommended_max_leverage,0)}x · Min ${fmt(p.grid_min_deposit_usdt,2)} USDT`;
  }
  function renderDcaPreset(p) {
    if(!p) return '—';
    const roi = p.tp_roi_pct ? ` (ROI ${fmt(p.tp_roi_pct,2)}%)` : '';
    const sl = p.sl_price ? ` · SL ${fmtPrice(p.sl_price)}` : '';
    return `${esc(p.side || 'LONG')} · Step ${fmt(p.step_pct,2)}% · TP ${fmt(p.tp_price_pct ?? p.tp_pct,2)}%${roi}${sl} · Mult ${fmt(p.multiplier,2)}x · Adds ${fmt(p.max_additions,0)} · Lev ${fmt(p.recommended_max_leverage,0)}x · Min ${fmt(p.dca_min_deposit_usdt,2)} USDT`;
  }
  let screenerRequest = 0;
  async function loadGridDca() {
    const mode=$('screener-mode').value;
    const request = ++screenerRequest;
    const data=await fetchJson(`/api/screener/grid-dca?mode=${encodeURIComponent(mode)}`);
    if (request !== screenerRequest) return;
    const expanded = new Set([...$('screener-content').querySelectorAll('details[open]')].map(x => x.dataset.symbol));
    const rows=data.items||[];
    $('screener-meta').textContent=`${data.count||0} пар · обновлено ${dateTime(rows[0]?.as_of_ms)}`;
    if(!rows.length){$('screener-content').innerHTML='<div class="empty">Нет срезов. Скринер выключен или цикл ещё не записывал результаты.</div>';return;}
    const headers = [['Symbol','symbol'],['Status','status'],['Direction','direction'],['Hours','hours'],['NATR','natr'],['ER','er'],['ADX','adx'],['OI 24h%','oi'],['Funding','funding'],['Range Pos%','range'],['Warnings / Data','warnings'],['Presets','preset']];
    const displayRows = rows.map(x => {
      const statusClass=x.data_status==='STALE'?'insufficient':({BOTH_READY:'ready',GRID_READY:'ready',DCA_READY:'ready',SKIP:'skip',DATA_INSUFFICIENT:'insufficient'})[x.classification]||'skip';
      const dir=x.direction||'NEUTRAL';
      const dirClass=({LONG:'long',SHORT:'short',NEUTRAL:'neutral'})[dir]||'neutral';
      const flags=[...(x.warning_flags||[]),...(x.data_status&&x.data_status!=='OK'?[x.data_status]:[])];
      const hasPresets=x.classification!=='SKIP'&&(x.grid_preset||x.dca_preset);
      const preset=hasPresets?`<details data-symbol="${esc(x.symbol)}"${expanded.has(x.symbol) ? ' open' : ''}><summary>Показать</summary><div class="preset-lines">${x.grid_preset?`<div><b>Grid</b> ${esc(renderGridPreset(x.grid_preset))}</div>`:''}${x.dca_preset?`<div><b>DCA</b> ${esc(renderDcaPreset(x.dca_preset))}</div>`:''}</div></details>`:'—';
      return {
        symbol: symBtn(x.symbol),
        status: `<span class="screener-status ${statusClass}">${esc(x.data_status==='STALE'?'STALE':x.classification)}</span>`,
        direction: `<span class="dir-badge ${dirClass}">${esc(dir)}</span>`,
        hours: fmt(x.hours_in_regime,1), natr: fmt(x.natr,2), er: fmt(x.er,3), adx: fmt(x.adx,1),
        oi: x.oi_change_24h_pct == null ? '—' : `${fmt(x.oi_change_24h_pct,2)}${x.oi_basis === 'legacy_notional' ? ' · USD' : ''}`, funding: x.funding_rate == null ? '—' : percent(x.funding_rate * 100, 3),
        range: fmt(x.range_pos_pct,1), preset,
        warnings: `${flags.length ? flags.map(flag => `<span class="warning-tag">${esc(flag)}</span>`).join(' ') : '—'}${x.reject_reasons?.length ? `<small class="reject-line">${esc(x.reject_reasons.join(', '))}</small>` : ''}`,
      };
    });
    $('screener-content').innerHTML = table(headers, displayRows, new Set(['symbol','status','direction','warnings','preset']));
  }
  async function loadGridDcaView() { await loadGridDca(); }
  async function loadMacro() {
    const data=await api('macro');const m=data.metrics||{};
    const metrics = ['US10Y', 'DXY', 'USDJPY', 'Gold', 'Oil', 'Nasdaq', 'VIX'];
    $('macro-line').innerHTML = metrics.map(key => `<span>${key} ${fmt(m[key], 2)}</span>`).join('')
      + `<span>${esc(data.calendar?.event_name || 'календарь —')}</span>`;
    $('macro-line').classList.toggle('amber-text',Boolean(data.macro_window));
  }

  async function activateTab(tab) {
    state.tab=tab;
    document.querySelectorAll('.tabs button').forEach(b=>b.classList.toggle('active',b.dataset.tab===tab));
    document.querySelectorAll('.view').forEach(v=>v.classList.toggle('active',v.id===`view-${tab}`));
    try {
      if(tab==='analytics') await loadCoin();
      if(tab==='funnel') await loadFunnel();
      if(tab==='anomalies') await loadAnomalies();
      if(tab==='pump-dump') await loadPumpDump();
      if(tab==='scalp-map') await loadScalp();
      if(tab==='liquidations') await loadLiq();
      if(tab==='grid-dca') await loadGridDcaView();
      if(tab==='stats') await loadStats();
      if(tab==='health') await loadHealth();
    } catch(error) { console.error(error); }
  }
  let marketWs = null;
  let marketSubscription = '';
  function connectWs() {
    const subscription = new URLSearchParams({symbol: state.symbol, tf: state.tf}).toString();
    if (marketWs && marketSubscription === subscription && marketWs.readyState < WebSocket.CLOSING) return;
    const previous = marketWs;
    const ws = new WebSocket(`${location.protocol==='https:'?'wss':'ws'}://${location.host}/ws/live?${subscription}`);
    marketWs = ws;
    marketSubscription = subscription;
    if (previous) previous.close();
    ws.onmessage = event => {
      if (marketWs !== ws) return;
      const data=JSON.parse(event.data);
      $('health-dot').style.background=data.market_data_ok ? C.green : C.amber;
      $('health-dot').title=`${feedScope} Поток: ${data.market_data_ok ? 'OK' : 'DEGRADED'}${data.ws_lag_ms != null ? ` · WS лаг ${Math.round(data.ws_lag_ms)} мс` : ''}`;
      if(data.type==='market_update' && state.charts && state.coin?.symbol === state.symbol && state.coin.source_venue === 'binanceusdm' && state.coin.timeframe === state.tf && data.candles) {
        const quote = (data.prices || []).find(x=>x.symbol===state.symbol);
        if (quote?.price != null && quote.price_ts_ms != null
            && data.as_of_ms - quote.price_ts_ms <= 120000) {
          renderQuote(quote.price, quote.price_ts_ms, 'котировка');
          const coin = state.coin;
          const oldPrice = coin.price;
          coin.price = quote.price;
          if ((coin.zones || []).some(zone =>
            zoneVisible(zone, oldPrice) !== zoneVisible(zone, coin.price) ||
            zoneLinePrice(zone, oldPrice) !== zoneLinePrice(zone, coin.price))) {
            drawZoneLines(coin);
            drawZoneList(coin);
          }
        }
        if (data.timeframe_context) drawTimeframeContext(data.timeframe_context);
        const candle=data.candles.find(x=>x.symbol===state.symbol && x.timeframe===state.tf);
        if (!candle) return;
        const time = Math.floor(candle.ts_ms / 1000);
        const main = state.charts.main;
        if (time >= state.charts.lastBarTime) {
          main.update({time,open:candle.open,high:candle.high,low:candle.low,close:candle.close});
          state.charts.lastBarTime = time;
        }
      }
    };
    ws.onclose = () => {
      if (marketWs !== ws) return;
      marketWs = null;
      $('health-dot').style.background = C.amber;
      setTimeout(connectWs, 3000);
    };
  }
  document.querySelectorAll('.tabs button').forEach(button=>button.addEventListener('click',()=>activateTab(button.dataset.tab)));
  $('load-symbol').addEventListener('click',loadCoin);
  $('symbol-input').addEventListener('keydown',event=>{if(event.key==='Enter'){event.preventDefault();loadCoin();}});
  $('symbol-list').addEventListener('change',event=>{
    if (!event.target.value) return;
    $('symbol-input').value=event.target.value;
    loadCoin();
  });
  $('timeframe').addEventListener('change',loadCoin);
  document.querySelectorAll('[data-direction]').forEach(button=>button.addEventListener('click',()=>{
    state.signalId=null;state.direction=button.dataset.direction;document.querySelectorAll('[data-direction]').forEach(x=>x.classList.toggle('selected',x===button));loadCoin();
  }));
  $('all-zones').addEventListener('change',event=>{state.allZones=event.target.checked;if(state.coin)drawZoneLines(state.coin);});
  $('events-toggle').addEventListener('click',()=>activateTab('anomalies'));
  $('anomaly-filter').addEventListener('change',loadAnomalies);
  $('stats-filters').addEventListener('submit', event => {
    event.preventDefault();
    loadStats().catch(error => { $('stats-content').textContent = error.message; });
  });
  $('screener-mode').addEventListener('change',()=>loadGridDca().catch(error=>console.error(error)));
  document.addEventListener('click', event => {
    const btn = event.target.closest('[data-open-symbol]');
    if (btn) openSymbol(btn.dataset.openSymbol, btn.dataset.signalId, btn.dataset.signalDirection);
  });
  connectWs();
  Promise.allSettled([loadCoin(),loadMacro(),loadHealth(),loadScalp()]);
  setInterval(()=>loadMacro().catch(()=>{}),60000);
  setInterval(()=>{
    if(state.tab==='grid-dca')loadGridDcaView().catch(()=>{});
    if(state.tab==='funnel')loadFunnel().catch(()=>{});
    if(state.tab==='pump-dump')loadPumpDump().catch(()=>{});
    if(state.tab==='scalp-map')loadScalp().catch(()=>{});
    if(state.tab==='health')loadHealth().catch(()=>{});
  },30000);
})();
