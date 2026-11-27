(() => {
  'use strict';
  const C = { bg: '#0B111B', card: '#131B29', border: '#1E293B', text: '#E6EDF7', muted: '#8A99B2', green: '#10B981', red: '#EF4444', amber: '#F59E0B', blue: '#3B82F6' };
  const $ = (id) => document.getElementById(id);
  const state = { symbol: 'BTCUSDT', tf: '15m', direction: 'LONG', tab: 'analytics', coin: null, charts: null, allZones: false };
  const esc = (value) => String(value ?? '—').replace(/[&<>"']/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]));
  const fmt = (value, digits = 4) => value === null || value === undefined || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('ru-RU', { maximumFractionDigits: digits });
  const percent = (value, digits = 2) => {
    const result = fmt(value, digits);
    return result === '—' ? result : `${result === '-0' ? '0' : result}%`;
  };
  const dateTime = (stamp) => stamp == null ? '—' : new Date(stamp).toLocaleString('ru-RU');
  const fetchJson = async (url) => { const r = await fetch(url); if (!r.ok) throw new Error(`${r.status} ${r.statusText}`); return r.json(); };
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
  const formatZoneLabel = (zone) => {
    const side = zone.side === 'support' ? 'SUP' : zone.side === 'resistance' ? 'RES' : zone.side === 'pivot' ? 'PIVOT' : 'ZONE';
    const sources = zone.sources || [];
    const tf = ['1w','1d','4h','1h','15m','5m'].find(t => sources.some(s => s.endsWith(`_${t}`)))
      || (sources.some(s => s.includes('pdh') || s.includes('pdl')) ? 'PD'
        : sources.some(s => s.includes('profile_poc')) ? 'POC'
          : sources.some(s => s.includes('session_ny')) ? 'NY'
            : sources.some(s => s.includes('session_london')) ? 'LDN' : '');
    const fvg = sources.some(s => s.toLowerCase().includes('fvg')) ? 'FVG' : '';
    const score = Number.isFinite(Number(zone.score)) ? `★${Number(zone.score).toFixed(1)}` : '';
    return [side, tf, fvg, score].filter(Boolean).join(' ');
  };
  const openSymbol = (sym) => {
    if (!sym) return;
    const norm = String(sym).toUpperCase().endsWith('USDT') ? String(sym).toUpperCase() : `${String(sym).toUpperCase()}USDT`;
    $('symbol-input').value = norm;
    state.symbol = norm;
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
    state.symbol = $('symbol-input').value.trim().toUpperCase() || state.symbol;
    state.tf = $('timeframe').value;
    const symbols = $('symbol-list');
    symbols.value = [...symbols.options].some(option => option.value === state.symbol) ? state.symbol : '';
    $('coin-title').textContent = state.symbol;
    $('quote-meta').textContent = 'Запрос данных…';
    try {
      const data = await fetchJson(`/api/coin?symbol=${encodeURIComponent(state.symbol)}&tf=${encodeURIComponent(state.tf)}&direction=${state.direction}`);
      if (request !== coinRequest) return;
      drawCoin(data);
      state.coin = data;
      $('quote-meta').textContent = `${fmtPrice(data.price)} · срез ${new Date(data.as_of_ms).toLocaleTimeString('ru-RU')} · ${data.timeframe}`;
    } catch (error) {
      if (request !== coinRequest) return;
      state.coin = null;
      drawCoin({});
      $('quote-meta').textContent = `Нет данных: ${error.message}`;
    }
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
    const lastPrice = data.price ?? NaN;
    const deriv = data.derivatives || {};
    const latestFlow = (data.flows || []).slice(-1)[0] || {};
    const f8 = deriv.funding_8h !== null && deriv.funding_8h !== undefined ? `${fmt(Number(deriv.funding_8h) * 100, 3)}%` : '—';
    const spreadBps = data.friction?.spread_pct !== null && data.friction?.spread_pct !== undefined ? `${fmt(Number(data.friction.spread_pct) * 10000, 2)} bps` : '—';
    $('coin-telemetry').innerHTML = [
      `<span class="tele-pill">OI <b>${fmtUsd(deriv.oi_usd)}</b> (${(deriv.oi_venues || []).length} бирж)</span>`,
      `<span class="tele-pill">Funding 8h <b>${f8}</b></span>`,
      `<span class="tele-pill">Spot CVD <b>${fmtUsd(latestFlow.spot_cvd)}</b></span>`,
      `<span class="tele-pill">Fut CVD <b>${fmtUsd(latestFlow.futures_cvd)}</b></span>`,
      `<span class="tele-pill">Spread <b>${spreadBps}</b></span>`,
      data.has_spot_market === false ? `<span class="tele-pill amber-text">PERP-ONLY</span>` : '',
    ].filter(Boolean).join('');
    $('zone-count').textContent = `${(data.zones || []).length} зон`;
    const targetSide = state.direction === 'LONG' ? 'support' : 'resistance';
    $('zones-list').replaceChildren(...(data.zones || []).map(zone => {
      const row = document.createElement('div'); row.className = 'zone-row';
      const sideBadge = zone.side === 'pivot' ? 'amber-text' : zone.side === targetSide ? (state.direction === 'LONG' ? 'green' : 'red') : 'muted';
      const inZone = Number.isFinite(lastPrice) && lastPrice >= zone.low && lastPrice <= zone.high;
      const distPct = Number.isFinite(lastPrice) && lastPrice > 0
        ? (inZone ? 'В ЗОНЕ' : `${fmt(Math.min(Math.abs(lastPrice - zone.low), Math.abs(lastPrice - zone.high)) / lastPrice * 100, 2)}%`)
        : '—';
      row.innerHTML = `<div><span class="tag ${sideBadge}">${esc(formatZoneLabel(zone))}</span> <span class="price-range">${fmtPrice(zone.low)} – ${fmtPrice(zone.high)}</span><span class="tag">${esc(distPct)}</span><span class="tag">${esc((zone.sources || []).join(', '))}</span><span class="tag">${esc((zone.tags || []).join(' · '))}</span></div><span class="zone-score">${fmt(zone.score, 2)}</span><span class="muted">×${esc(zone.touches)}</span>`;
      return row;
    }));
    const hasSpotPts = (data.flows || []).some(x => x.spot_cvd !== null && x.spot_cvd !== undefined);
    const spotLeg = $('cvd-spot-legend');
    if (spotLeg) {
      const noSpot = data.has_spot_market === false || !hasSpotPts;
      spotLeg.innerHTML = `<i style="background:${noSpot ? C.muted : C.green}"></i>${noSpot ? 'Spot CVD (нет на Binance)' : 'Spot CVD'}`;
      spotLeg.classList.toggle('muted', noSpot);
    }
    drawScenario(data.scenario, data.checklist, data.scenario_direction, data.flow_anchor_issues);
    drawLiquidation(data.liquidation);
    const impulse = data.post_impulse;
    $('post-impulse').textContent = impulse
      ? `Импульс ${impulse.direction === 'UP' ? 'вверх' : 'вниз'} ${percent(impulse.impulse_return * 100)} (${dateTime(impulse.impulse_ts_ms)}) · аналогов: ${fmt(impulse.analog_count, 0)}${impulse.low_sample_warning ? ' (малая выборка)' : ''}`
      : 'Недостаточно данных для аналогов';
  }

  function drawZoneLines(data) {
    const ch = state.charts;
    if (!ch) return;
    ch.zoneLines.forEach(line => { ch.main.removePriceLine(line); });
    ch.zoneLines = [];
    const zoneRows = data.zones || [];
    const targetSide = state.direction === 'LONG' ? 'support' : 'resistance';
    const sortedZones = [...zoneRows].sort((a, b) => {
      const rank = z => (z.side === targetSide ? 0 : z.side === 'pivot' ? 1 : 2);
      return rank(a) - rank(b);
    });
    const focusedZones = sortedZones.filter(z => z.side === targetSide || z.side === 'pivot').slice(0, 2);
    const activeZones = state.allZones ? sortedZones : focusedZones;
    activeZones.forEach((zone) => {
      const isTarget = zone.side === targetSide;
      const color = zone.side === 'pivot' ? C.amber : isTarget ? (state.direction === 'LONG' ? C.green : C.red) : C.muted;
      const label = formatZoneLabel(zone);
      if (Number.isFinite(zone.low) && Number.isFinite(zone.high)) {
        if (state.allZones) {
          const showLabel = focusedZones.includes(zone);
          const mid = (zone.low + zone.high) / 2;
          ch.zoneLines.push(ch.main.createPriceLine({ price: mid, color, lineWidth: isTarget ? 2 : 1, lineStyle: 2, axisLabelVisible: showLabel, title: showLabel ? label : '' }));
        } else {
          ch.zoneLines.push(ch.main.createPriceLine({ price: zone.high, color, lineWidth: isTarget ? 2 : 1, lineStyle: 2, axisLabelVisible: true, title: `${label} ↑` }));
          ch.zoneLines.push(ch.main.createPriceLine({ price: zone.low, color, lineWidth: isTarget ? 2 : 1, lineStyle: 2, axisLabelVisible: false, title: '' }));
        }
      }
    });
    const plan = data.scenario?.plan;
    if (plan) [[plan.entry, C.blue, 'Entry'], [plan.sl, C.red, 'SL'], [plan.tp1, C.green, 'TP1'], [plan.tp2, C.green, 'TP2']].forEach(([price, color, title]) => {
      if (price !== null && Number.isFinite(price)) ch.zoneLines.push(ch.main.createPriceLine({ price, color, lineWidth: 1, axisLabelVisible: true, title }));
    });
  }

  function drawScenario(scenario, checks, direction, anchorIssues) {
    const plan = scenario?.plan;
    $('scenario-state').textContent = plan ? `${direction} · ${plan.strategy_id}` : 'Нет валидного плана';
    $('scenario-state').className = `badge ${plan ? 'blue' : 'amber'}`;
    if (!plan) {
      const reject = scenario?.reject_reason_ru || 'Нет подтверждённого сценария';
      const missing = (scenario?.missing_fields || []).length ? ` · нет: ${(scenario.missing_fields || []).join(', ')}` : '';
      const issues = (anchorIssues || []).length ? ` · поток: ${(anchorIssues || []).join(', ')}` : '';
      $('scenario-body').textContent = `${reject}${missing}${issues} · чеклист: ${Object.entries(checks || {}).map(([k,v]) => `${k} ${v ? '✓' : '—'}`).join(' / ')}`;
      return;
    }
    $('scenario-body').innerHTML = `<div class="scenario-grid">${[['Entry', plan.entry], ['SL', plan.sl], ['TP1', plan.tp1], ['TP2', plan.tp2]].map(([n,v]) => `<div class="scenario-item"><small>${n}</small><b class="price-range">${fmt(v)}</b></div>`).join('')}</div><div>Net R:R <b class="blue">${fmt(plan.rr_net, 2)}</b> · издержки <b>${fmt(plan.cost_pct * 100, 3)}%</b></div><div class="muted">${Object.entries(checks || {}).map(([k,v]) => `${esc(k)} ${v ? '✓' : '—'}`).join(' · ')}</div>`;
  }

  function drawLiquidation(liq) {
    const factBins = liq?.hyperliquid_fact?.bins || [];
    const cexBins = liq?.cex_est?.bins || [];
    const factByPrice = new Map(factBins.map(x => [Number(x.price).toPrecision(8), Number(x.notional_usd) || 0]));
    const cexByPrice = new Map(cexBins.map(x => [Number(x.price).toPrecision(8), Number(x.notional_usd) || 0]));
    const bins = liq?.bins || [];
    const max = Math.max(1, ...bins.map(x => Number(x.notional_usd) || 0));
    $('liq-bars').replaceChildren(...bins.slice(0, 12).map(bin => {
      const row = document.createElement('div'); row.className = 'liq-row';
      const key = Number(bin.price).toPrecision(8);
      const side = bin.side === 'short' ? 'short' : 'long';
      const factWidth = 100 * (factByPrice.get(key) || 0) / max;
      const cexWidth = 100 * (cexByPrice.get(key) || 0) / max;
      row.innerHTML = `<span class="price-range ${side === 'long' ? 'red' : 'green'}">${fmtPrice(bin.price)}</span><div class="liq-track"><i class="liq-layer fact ${side}" style="width:${factWidth}%"></i><i class="liq-layer cex ${side}" style="width:${cexWidth}%"></i></div><span class="liq-usd">${fmtUsd(bin.notional_usd)}</span>`;
      return row;
    }));
    if (!bins.length) $('liq-bars').textContent = 'Нет расчётных уровней';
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
      $('funnel-diagnostics').innerHTML = `<div class="panel-head"><h1>Воронка и диагностика сигналов</h1><span class="muted">Окно: ${d.window_ms ? `${Math.round(d.window_ms/60000)} мин` : '—'}</span></div><div class="stats-grid"><div class="metric-card"><small>Оценок</small><strong>${fmt(d.evaluations, 0)}</strong></div><div class="metric-card"><small>Совпадений</small><strong>${fmt(d.matched, 0)}</strong></div><div class="metric-card"><small>Отклонено</small><strong>${fmt(d.rejected, 0)}</strong></div><div class="metric-card"><small>Активных в БД</small><strong>${fmt(['FORMING', 'PENDING', 'IN_TRADE'].reduce((count, stage) => count + (data.stages?.[stage]?.length || 0), 0), 0)}</strong></div></div>${topRej ? `<div class="reject-chips">${topRej}</div>` : ''}`;
      $('funnel-content').replaceChildren(...Object.entries(data.stages || {}).map(([stage, rows]) => {
        const section = document.createElement('article'); section.className = 'stage';
        section.innerHTML = `<h2>${esc(stage)} <span class="badge">${rows.length}</span></h2>${rows.length ? rows.slice(0, 20).map(x => `<div class="signal-card"><strong>${symBtn(x.symbol)} · ${esc(x.strategy_id)} <span class="${x.direction === 'LONG' ? 'green' : 'red'}">${esc(x.direction || '')}</span></strong><span class="price-range">${fmtPrice(x.entry_price)} / SL ${fmtPrice(x.sl_price)} / TP ${fmtPrice(x.tp1_price)} (${fmt(x.rr_net, 2)}R)</span><span class="muted">${esc(x.reject_reason_ru || new Date(x.formed_at_ms).toLocaleTimeString('ru-RU'))}</span></div>`).join('') : '<div class="empty">Нет сигналов</div>'}`;
        return section;
      }));
    } catch (error) {
      $('funnel-content').innerHTML = `<div class="empty red">Не удалось загрузить воронку: ${esc(error.message)}</div>`;
    }
  }

  async function loadAnomalies() {
    try {
      const data = await fetchJson(`/api/anomalies?filter=${$('anomaly-filter').value}`);
      $('anomaly-content').innerHTML = table([['Время','ts_ms'],['Символ','symbol_link'],['Событие','kind'],['Z','z_score'],['Уровень','near_zone_label'],['Зона','near_zone_id']], (data.items||[]).map(x => ({...x,symbol_link:symBtn(x.symbol),ts_ms:dateTime(x.ts_ms),z_score:fmt(x.z_score,2)})), new Set(['symbol_link']));
    } catch (error) {
      $('anomaly-content').innerHTML = `<div class="empty red">Не удалось загрузить аномалии: ${esc(error.message)}</div>`;
    }
  }
  async function loadPumpDump() {
    try {
      const data = await api('pump-dump');
      const allPhases = data.phases || [];
      const activePhases = allPhases.filter(p => p.phase !== 'COMPRESSION');
      const compPhases = allPhases.filter(p => p.phase === 'COMPRESSION');
      $('pump-dump-meta').textContent = `Импульсных фаз: ${activePhases.length} · Сжатие: ${compPhases.length} · Сигналов: ${(data.signals||[]).length} · cfg ${data.config_hash || '—'}`;
      const cardsHtml = activePhases.length
        ? `<div class="stats-grid" style="margin-bottom:12px">${activePhases.map(p => `<div class="metric-card"><small>${symBtn(p.symbol)} · ${esc(p.phase)}</small><strong>${fmt(p.pump_pct,1)}%</strong><div class="muted">VWAP ${fmtPrice(p.imp_vwap)} · POC ${fmtPrice(p.imp_poc)}</div></div>`).join('')}</div>`
        : '';
      const compHtml = compPhases.length
        ? `<div class="comp-bar"><span>Сжатие (${compPhases.length}):</span>${compPhases.map(p => `<span class="comp-pill">${symBtn(p.symbol)} <span>${fmtPrice(p.range_low)}–${fmtPrice(p.range_high)}</span></span>`).join('')}</div>`
        : activePhases.length ? '' : '<div class="empty">Нет активных фаз вне NEUTRAL</div>';
      $('pump-dump-phases').className = '';
      $('pump-dump-phases').innerHTML = cardsHtml + compHtml;
      const rows = (data.signals || []).map(x => {
        const o1h = x.outcomes?.['1h'];
        const o4h = x.outcomes?.['4h'];
        const outcome = o4h || o1h;
        const outcomeStr = outcome
          ? `${o4h ? '4h' : '1h'}: ${percent(outcome.mfe_pct, 1)} / ${percent(outcome.mae_pct, 1)}${outcome.failure_tag ? ` (${outcome.failure_tag})` : ''}`
          : 'Ожидание';
        return {
          ts: new Date(x.ts_ms).toLocaleString('ru-RU'),
          symbol: symBtn(x.symbol),
          type: `${x.signal_type} (${x.direction})`,
          price: fmtPrice(x.price_last),
          plan: x.sl_price ? `${fmtPrice(x.entry_price)} / SL ${fmtPrice(x.sl_price)} / TP ${fmtPrice(x.tp1_price)} (${fmt(x.rr_net, 2)}R)` : '—',
          pump: `${fmt(x.pump_pct_from_base, 1)}%`,
          rvol: fmt(x.rvol_15m, 2),
          oi15: x.oi_chg_15m !== null && x.oi_chg_15m !== undefined ? `${fmt(x.oi_chg_15m, 2)}%` : '—',
          f8h: x.funding_8h_norm !== null && x.funding_8h_norm !== undefined ? `${fmt(x.funding_8h_norm * 100, 3)}%` : '—',
          score: x.soft_score,
          outcome: outcomeStr,
        };
      });
      $('pump-dump-content').innerHTML = table([['Время','ts'],['Символ','symbol'],['Сигнал','type'],['Цена','price'],['План','plan'],['Памп%','pump'],['RVOL','rvol'],['ΔOI 15m','oi15'],['F 8h','f8h'],['Score','score'],['Исход MFE/MAE','outcome']], rows, new Set(['symbol']));
    } catch (error) {
      $('pump-dump-content').innerHTML = `<div class="empty red">Не удалось загрузить детектор: ${esc(error.message)}</div>`;
    }
  }
  async function loadScalp() {
    const data = await api('scalp-map');
    const rows = (data.items||[]).map(item => ({
      ...item,
      symbol_link: symBtn(item.symbol),
      price: fmtPrice(item.price),
      zone_distance_atr: fmt(item.zone_distance_atr, 2),
      spot_cvd: fmtUsd(item.spot_cvd),
      futures_cvd: fmtUsd(item.futures_cvd),
      oi_delta: fmtUsd(item.oi_delta),
    }));
    $('scalp-content').innerHTML = table([['Пара','symbol_link'],['Цена','price'],['Дистанция ATR','zone_distance_atr'],['Spot CVD','spot_cvd'],['Futures CVD','futures_cvd'],['ΔOI Binance','oi_delta'],['Стадия','stage']], rows, new Set(['symbol_link']));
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
      }));
      const events = [...(data.observed_events || [])].sort((a, b) => b.ts_ms - a.ts_ms).map(x => ({
        time: dateTime(x.ts_ms), venue: x.venue, side: x.side,
        price: fmtPrice(x.price), notional: fmtUsd(x.notional_usd),
      }));
      const columns = [['Сторона', 'side'], ['Цена', 'price'], ['Объём, USD', 'notional']];
      $('liq-content').insertAdjacentHTML('beforeend',
        `<h3>Расчётные уровни</h3><div class="table-wrap">${table(columns, levels)}</div>
         <h3>Наблюдаемые события · ${events.length}</h3><div class="table-wrap event-feed">${table([['Время','time'],['Биржа','venue'], ...columns], events)}</div>`);
    } catch (error) {
      $('liq-content').innerHTML = `<div class="empty red">Не удалось загрузить профиль ликвидаций: ${esc(error.message)}</div>`;
    }
  }
  async function loadStats() {
    const data = await api('stats');
    const rows = Object.entries(data.strategies || {}).map(([strategy, x]) => ({
      strategy, n: x.n, a: fmt(x.track_a_mean_r, 3), b: fmt(x.track_b_mean_r, 3),
      ci: x.bca_95_ci?.length === 2 && x.bca_95_ci.every(v => v != null) ? x.bca_95_ci.map(v => fmt(v, 3)).join(' – ') : '—',
      p: x.p_value > 0 && x.p_value < 0.0001 ? '<0,0001' : fmt(x.p_value, 4),
      status: x.status, whip: x.be_whipsaw_rate == null ? '—' : percent(x.be_whipsaw_rate * 100, 1),
    }));
    $('stats-content').innerHTML = table([['Стратегия','strategy'],['N','n'],['A mean R','a'],['B mean R','b'],['BCa 95%','ci'],['p-value','p'],['Вывод','status'],['BE Whipsaw','whip']], rows);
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
    $('health-dot').style.background = data.ok ? C.green : C.red;
    const entries = [['API',data.status],['Данные',data.data_quality_ok == null?'нет фида':data.data_quality_ok?'OK':'проверить'],['RSS MiB',data.rss_bytes == null ? '—' : fmt(data.rss_bytes/1048576,1)],['Аптайм, ч',fmt(data.uptime_sec/3600,2)],['WS lag, ms',fmt(data.ws_lag_ms,0)],['WS decode errors',fmt(data.ws_decode_errors,0)],['SQLite WAL',data.sqlite_wal?.mode],['WAL bytes',fmt(data.sqlite_wal?.wal_bytes,0)],['Parquet files',fmt(data.parquet?.files,0)],['WS reconnects',fmt(data.ws_reconnects,0)]];
    $('health-content').innerHTML=entries.map(([label,value])=>`<div class="metric-card"><small>${esc(label)}</small><strong>${esc(value)}</strong></div>`).join('');
    const venues = Object.entries(exchangeData.venues || {}).map(([venue, entry]) => ({
      venue, markets: fmt(entry.markets, 0),
      data: Object.values(entry.received || {}).some(x => x > 0) ? 'Получены' : 'Ожидание',
      oi: fmt(entry.received?.oi, 0),
      liquidations: entry.liquidations_supported ? fmt(entry.received?.liquidation_events ?? 0, 0) : 'Не поддерживаются',
      limited: fmt(entry.http_429, 0),
    }));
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
      const statusClass=({BOTH_READY:'ready',GRID_READY:'ready',DCA_READY:'ready',SKIP:'skip',DATA_INSUFFICIENT:'insufficient'})[x.classification]||'skip';
      const dir=x.direction||'NEUTRAL';
      const dirClass=({LONG:'long',SHORT:'short',NEUTRAL:'neutral'})[dir]||'neutral';
      const flags=[...(x.warning_flags||[]),...(x.data_status&&x.data_status!=='OK'?[x.data_status]:[])];
      const hasPresets=x.classification!=='SKIP'&&(x.grid_preset||x.dca_preset);
      const preset=hasPresets?`<details data-symbol="${esc(x.symbol)}"${expanded.has(x.symbol) ? ' open' : ''}><summary>Показать</summary><div class="preset-lines">${x.grid_preset?`<div><b>Grid</b> ${esc(renderGridPreset(x.grid_preset))}</div>`:''}${x.dca_preset?`<div><b>DCA</b> ${esc(renderDcaPreset(x.dca_preset))}</div>`:''}</div></details>`:'—';
      return {
        symbol: symBtn(x.symbol),
        status: `<span class="screener-status ${statusClass}">${esc(x.classification)}</span>`,
        direction: `<span class="dir-badge ${dirClass}">${esc(dir)}</span>`,
        hours: fmt(x.hours_in_regime,1), natr: fmt(x.natr,2), er: fmt(x.er,3), adx: fmt(x.adx,1),
        oi: fmt(x.oi_change_24h_pct,2), funding: x.funding_rate == null ? '—' : percent(x.funding_rate * 100, 3),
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
  function connectWs() {
    const ws = new WebSocket(`${location.protocol==='https:'?'wss':'ws'}://${location.host}/ws/live`);
    ws.onmessage = event => {
      const data=JSON.parse(event.data);
      $('health-dot').style.background=C.green;
      if(data.type==='market_update' && state.charts && state.coin?.symbol === state.symbol && state.coin.timeframe === state.tf && data.candles) {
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
    ws.onclose=()=>{ $('health-dot').style.background=C.amber; setTimeout(connectWs,3000); };
  }
  document.querySelectorAll('.tabs button').forEach(button=>button.addEventListener('click',()=>activateTab(button.dataset.tab)));
  $('load-symbol').addEventListener('click',loadCoin);
  $('symbol-list').addEventListener('change',event=>{
    if (!event.target.value) return;
    $('symbol-input').value=event.target.value;
    loadCoin();
  });
  $('timeframe').addEventListener('change',loadCoin);
  document.querySelectorAll('[data-direction]').forEach(button=>button.addEventListener('click',()=>{
    state.direction=button.dataset.direction;document.querySelectorAll('[data-direction]').forEach(x=>x.classList.toggle('selected',x===button));loadCoin();
  }));
  $('all-zones').addEventListener('change',event=>{state.allZones=event.target.checked;if(state.coin)drawZoneLines(state.coin);});
  $('events-toggle').addEventListener('click',()=>activateTab('anomalies'));
  $('anomaly-filter').addEventListener('change',loadAnomalies);
  $('screener-mode').addEventListener('change',()=>loadGridDca().catch(error=>console.error(error)));
  document.addEventListener('click', event => {
    const btn = event.target.closest('[data-open-symbol]');
    if (btn) openSymbol(btn.dataset.openSymbol);
  });
  connectWs();
  Promise.allSettled([loadCoin(),loadMacro(),loadHealth(),loadScalp()]);
  setInterval(()=>loadMacro().catch(()=>{}),60000);
  setInterval(()=>{
    if(state.tab==='grid-dca')loadGridDcaView().catch(()=>{});
    if(state.tab==='funnel')loadFunnel().catch(()=>{});
    if(state.tab==='pump-dump')loadPumpDump().catch(()=>{});
    if(state.tab==='scalp-map')loadScalp().catch(()=>{});
  },30000);
})();
