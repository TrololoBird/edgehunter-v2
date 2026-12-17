(() => {
  'use strict';
  const C = { bg: '#0B111B', card: '#131B29', border: '#1E293B', text: '#E6EDF7', muted: '#8A99B2', green: '#10B981', red: '#EF4444', amber: '#F59E0B', blue: '#3B82F6', purple: '#8B5CF6' };
  const $ = (id) => document.getElementById(id);
  const state = { symbol: 'BTCUSDT', tf: '15m', direction: 'LONG', tab: 'terminal', signalId: null, selectedZoneId: null, coin: null, charts: null, allZones: false, logScale: false, zoneTierFilter: 'all', chartMode: 'structure', flowMode: 'oi', structureMagnets: false, reviewedSignalId: null };
  const esc = (value) => String(value ?? '—').replace(/[&<>"']/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]));
  const priceRR = (entry, stop, target) => {
    if (![entry, stop, target].every(p => Number.isFinite(p) && p > 0)) return null;
    return (target - entry) * (entry - stop) > 0 ? Math.abs(target - entry) / Math.abs(entry - stop) : null;
  };
  const fmt = (value, digits = 4) => value === null || value === undefined || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('ru-RU', { maximumFractionDigits: digits });
  const percent = (value, digits = 2) => {
    const result = fmt(value, digits);
    if (result === '—') return result;
    return `${result === '-0' ? '0' : result}%`;
  };
  const dateTime = (stamp, options) => stamp == null ? '—' : new Date(stamp).toLocaleString('ru-RU', options);
  const fetchJson = async (url, options) => {
    const r = await fetch(url, options);
    if (!r.ok) {
      let detail = `${r.status} ${r.statusText}`;
      try {
        const body = await r.json();
        if (body?.detail) detail = typeof body.detail === 'string' ? body.detail : JSON.stringify(body.detail);
      } catch {
        // Non-JSON error responses are still reported via their HTTP status.
      }
      throw new Error(detail);
    }
    return r.json();
  };
  const WRAPPED_ASSETS = new Set(['PEPE', 'SHIB', 'BONK', 'FLOKI', 'LUNC', 'XEC', 'RATS', 'CAT']);
  const normalizeSymbolInput = (raw) => {
    const clean = String(raw || '').trim().toUpperCase().replace(/[/\s-]/g, '').replace(/:USDT$/, '');
    if (!clean) return '';
    const base = clean.endsWith('USDT') && clean.length > 4 ? clean.slice(0, -4) : clean;
    if (base === 'MOG') return '1000000MOGUSDT';
    if (WRAPPED_ASSETS.has(base)) return `1000${base}USDT`;
    return `${base}USDT`;
  };
  const api = (name, options) => fetchJson(`/api/${name}`, options);
  function runUi(action) {
    Promise.resolve().then(action).catch(error => console.error('EdgeHunter UI:', error));
  }
  function updateHtml(node, html) {
    if (node.renderedHtml === html) return false;
    node.innerHTML = html;
    node.renderedHtml = html;
    return true;
  }
  const freshnessLabel = value => value === 'WEAKENED' ? 'WATCH' : value;
  const strategyLabels = {
    TREND_BREAKOUT: 'Структурный пробой',
    ABSORPTION_BOUNCE: 'Структурный отбой от границы диапазона',
    BREAKOUT_RETEST: 'Пробой и ретест уровня (S/R Flip)',
  };
  const strategyLabel = id => strategyLabels[id] ?? id;
  const setupLabel = (kind, strategy) => kind === 'RANGE' ?
    strategyLabels.ABSORPTION_BOUNCE : kind || strategyLabel(strategy);
  const planGeometry = plan => plan?.geometry ?? plan?.context_snapshot?.geometry ?? {};
  const zoneColor = zone => {
    if (zone.legacy || zone.structure?.freshness === 'USED') return C.muted;
    return zone.side === 'support' ? C.green : C.red;
  };

  const venuePlural = new Intl.PluralRules('ru-RU');
  const venueCount = n => `${n} ${{ one: 'биржа', few: 'биржи' }[venuePlural.select(n)] || 'бирж'}`;
  function priceDigits(magnitude) {
    if (magnitude >= 1000) return 1;
    if (magnitude >= 10) return 2;
    if (magnitude >= 1) return 3;
    if (magnitude === 0) return 4;
    return Math.max(4, Math.min(12, 4 - Math.floor(Math.log10(magnitude))));
  }
  const fmtPrice = (value) => {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return '—';
    const n = Number(value), a = Math.abs(n);
    const digits = priceDigits(a);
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
  const fmtMagnetUsd = (value) => {
    if (value === null || value === undefined || !Number.isFinite(Number(value))) return '—';
    const n = Number(value), a = Math.abs(n);
    if (a >= 1e9) return `$${(n / 1e9).toFixed(1).replace(/\.0$/, '')}B`;
    if (a >= 1e6) return `$${(n / 1e6).toFixed(1).replace(/\.0$/, '')}M`;
    if (a >= 1e3) return `$${(n / 1e3).toFixed(0)}K`;
    return `$${n.toFixed(0)}`;
  };
  const shortZoneId = (id) => {
    if (!id) return null;
    const parts = String(id).split(':');
    if (parts.length >= 6) {
      const ts = Number(parts[4]);
      const stamp = Number.isFinite(ts) && ts > 1e11 ? timeWithMinutes.format(ts) : parts[4].slice(-4);
      return `${parts[3]}#${stamp}`;
    }
    return id.length > 14 ? `${id.slice(0, 6)}…${id.slice(-5)}` : id;
  };
  const fmtDeltaUsd = value => `${value > 0 ? '+' : ''}${fmtUsd(value)}`;
  const widths = { '1m': 60, '5m': 300, '15m': 900, '1h': 3600, '4h': 14400, '1d': 86400, '1w': 604800 };
  const dedupSeries = (rows, field, width = 1) => {
    const byTime = new Map();
    for (const x of rows) {
      const v = x[field];
      if (v === null || v === undefined || !Number.isFinite(Number(v))) continue;
      const origin = width === widths['1w'] ? 4 * 86400 : 0;
      const stamp = origin + Math.floor((x.ts_ms / 1000 - origin) / width) * width;
      const old = byTime.get(stamp);
      if (!old || x.ts_ms > old.stamp) byTime.set(stamp, {stamp: x.ts_ms, value: Number(v), mask: x.oi_venues_mask ?? null});
    }
    return Array.from(byTime.entries()).sort((a, b) => a[0] - b[0]).map(([time, {value, mask}]) => ({ time, value, mask }));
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
  const extraRejectLabels = {
    COURSE_PP_EARLY_REQUIRES_CONFIRMATION: 'Ранний ПП требует подтверждения',
    COURSE_PRE_LEVEL_CONSOLIDATION: 'Прижатие/накопление перед уровнем',
    COURSE_LEVEL_SAWED: 'Уровень распилен (пила)',
    COURSE_MACRO_EVENT_LIMIT_BLOCK: 'Окно макро-новости (±30 мин): слепая лимитка запрещена',
    COURSE_SL_INSIDE_HTF_ZONE: 'Стоп попадает внутрь охватывающей старшей зоны (4h/1d)',
    COURSE_SL_BEFORE_LIQ_MAGNET: 'За стопом стоит крупный магнит ликвидаций',
  };
  const humanRejectReason = value => extraRejectLabels[value] ?? value;
  const vstReasonLabels = {
    VST_EXIT_SL: 'Выход по SL',
    VST_EXIT_TP1: 'TP1 исполнен',
    VST_EXIT_TP2: 'Выход по TP2',
    VST_EXIT_BE: 'Выход в безубыток',
    VST_EXIT_TIME_STOP: 'Time-stop',
    VST_STOP_NOT_CONFIRMED: 'Стоп не подтверждён',
    VST_ENTRY_EXPIRED: 'Вход истёк',
    VST_ENTRY_CANCELLED: 'Ордер отменён',
    VST_MAX_SAME_SIDE_LIMIT: 'Лимит позиций в одну сторону',
    TRAP_BE_ARMED: 'Ловушка пробоя → TP в БУ',
    TRAP_BE_EXIT: 'Выход в БУ после ловушки пробоя',
  };
  const vstReasonText = reason => vstReasonLabels[reason] ?? reason;
  function vstReasonClass(reason) {
    if (/TP/.test(reason)) return 'vst-ok';
    if (/SL|NOT_CONFIRMED|FAIL|REJECT/.test(reason)) return 'vst-err';
    return 'vst-warn';
  }
  function vstBadges(vst) {
    const pills = [];
    if (vst.owned_stop_live === true) {
      pills.push('<span class="v18-badge vst-ok" title="Защитный SL-ордер активен на BingX VST">SL LIVE</span>');
    } else if (vst.position_status === 'OPEN' && vst.owned_stop_live === false) {
      pills.push('<span class="v18-badge vst-err" title="Нет подтверждённого защитного SL на BingX VST">NO SL</span>');
    }
    if (vst.trap_be_armed) {
      pills.push('<span class="v18-badge vst-warn" title="2 закрытия за уровнем: TP перенесён в безубыток на ретест">TRAP_BE</span>');
    }
    if (Array.isArray(vst.legs) && vst.legs.length) {
      pills.push(`<span class="v18-badge" title="Защитные и целевые ордера BingX VST">${esc(vst.legs.join('·'))}</span>`);
    }
    if (vst.reason) {
      const cls = vstReasonClass(vst.reason);
      pills.push(`<span class="v18-badge ${cls}" title="${esc(vst.reason)}">${esc(vstReasonText(vst.reason))}</span>`);
    }
    return pills;
  }
  function v18BadgesHtml(flags, riskUsdt, vst, options = {}) {
    const pills = [];
    if (options.version != null) pills.push(`<span class="v18-badge ver">v${esc(options.version)}</span>`);
    if (flags?.counter_trend) pills.push('<span class="v18-badge ct" title="Сделка против старшего тренда (v18)">COUNTER_TREND</span>');
    if (flags?.mtf_refined) pills.push('<span class="v18-badge mtf" title="Уточнённый вход по младшему ТФ (v18)">MTF_REFINED</span>');
    if (flags?.base_on_base) pills.push('<span class="v18-badge bob" title="Защитный стоп за вторую базу (v18)">BASE_ON_BASE</span>');
    if (riskUsdt != null && Number.isFinite(Number(riskUsdt)) && Number(riskUsdt) > 0) {
      pills.push(`<span class="v18-badge risk" title="Расчётный риск позиции в USDT">Риск $${fmt(Number(riskUsdt), Number(riskUsdt) >= 10 ? 0 : 1)}</span>`);
    }
    if (vst && !options.hideVst) pills.push(...vstBadges(vst));
    return pills.length ? `<div class="v18-badges">${pills.join('')}</div>` : '';
  }
  function setWsStatus(connected) {
    const el = $('ws-status');
    el.textContent = connected ? 'WS подключён' : 'WS переподключается';
    el.className = `status-pill ${connected ? 'ok' : 'warn'}`;
  }
  function setPriceStatus() {
    const coin = state.coin;
    const stamp = coin?.price_ts_ms;
    const age = Number.isFinite(stamp) ? Math.max(0, Math.round((Date.now() - stamp) / 1000)) : null;
    const live = coin?.price_source === 'binance_ticker' && Number.isFinite(coin.price) && age != null && age <= 12;
    const el = $('price-status');
    const priceAgeText = age == null ? 'Возраст цены —' : `Цена · ${age} с`;
    el.textContent = live ? `Цена LIVE · ${age} с` : priceAgeText;
    el.className = `status-pill ${live ? 'ok' : 'warn'}`;
  }
  const feedScope = 'Точка показывает общее здоровье фида: зелёная при покрытии от 90% рынка и живом потоке.';
  const zoneVisible = (zone, price) => {
    if (!zone.is_active) return false;
    if (!Number.isFinite(price)) return true;
    const structure = zone.structure;
    if (zone.side === 'support') return price >= zone.low && price >= (structure?.wick_low ?? structure?.base_low ?? zone.low);
    if (zone.side === 'resistance') return price <= zone.high && price <= (structure?.wick_high ?? structure?.base_high ?? zone.high);
    return true;
  };
  const zoneLinePrice = (zone, price) => {
    const midpoint = (zone.low + zone.high) / 2;
    if (!Number.isFinite(price)) return midpoint;
    if (zone.side === 'support' && midpoint > price) return zone.low;
    if (zone.side === 'resistance' && midpoint < price) return zone.high;
    return midpoint;
  };
  const zoneSideLabels = new Map([['support', 'SUP'], ['resistance', 'RES'], ['pivot', 'PIVOT']]);
  function sourceTimeframe(sources) {
    const tf = ['1w', '1d', '4h', '1h', '15m', '5m'].find(t => sources.some(s => s.endsWith(`_${t}`)));
    if (tf) return tf;
    if (sources.some(s => s.includes('pdh') || s.includes('pdl'))) return 'PD';
    if (sources.some(s => s.includes('profile_poc'))) return 'POC';
    if (sources.some(s => s.includes('session_ny'))) return 'NY';
    if (sources.some(s => s.includes('session_london'))) return 'LDN';
    return '';
  }
  const formatZoneLabel = (zone) => {
    const side = zoneSideLabels.get(zone.side) ?? 'ZONE';
    const sources = zone.sources || [];
    const tf = zone.structure?.timeframe || sourceTimeframe(sources);
    const fvg = sources.some(s => s.toLowerCase().includes('fvg')) ? 'FVG' : '';
    const kind = {
      RANGE: 'База', POC: 'POC', FLIP_POC: 'Flip POC', STOP_VOLUME: 'Стоп-объём',
      PP_TRUE: 'Истинный ПП', PP_EARLY: 'Ранний ПП',
    }[zone.structure?.kind];
    const watch = zone.structure?.freshness === 'WEAKENED' ? '(набл.)' : '';
    return [side, tf, kind, fvg, watch].filter(Boolean).join(' ');
  };
  const STATS_PARAM_KEYS = ['period', 'logic_version', 'strategy_id', 'stats_tf', 'stats_symbol', 'stats_direction', 'profile_method', 'entry_mode', 'decision_policy_id'];
  function syncStatsUrl(url) {
    for (const key of [...STATS_PARAM_KEYS, 'scope', 'version']) url.searchParams.delete(key);
    if (state.tab !== 'diagnostics') return;
    const form = $('stats-filters');
    if (!form) return;
    const filters = new FormData(form);
    const mapping = { period: 'period', strategy_id: 'strategy_id', tf: 'stats_tf', symbol: 'stats_symbol', direction: 'stats_direction', profile_method: 'profile_method', entry_mode: 'entry_mode' };
    for (const [field, param] of Object.entries(mapping)) {
      const raw = filters.get(field);
      if (typeof raw !== 'string') continue;
      const value = raw.trim();
      if (value && !(field === 'period' && value === 'all')) {
        url.searchParams.set(param, field === 'symbol' ? normalizeSymbolInput(value) : value);
      }
    }
  }
  function syncUrl({ push = false } = {}) {
    const url = new URL(location.href);
    for (const key of ['tab', 'symbol', 'tf', 'direction']) url.searchParams.set(key, state[key]);
    if (state.signalId) url.searchParams.set('signal_id', state.signalId);
    else url.searchParams.delete('signal_id');
    syncStatsUrl(url);
    if (url.href !== location.href) {
      if (push) history.pushState(null, '', url);
      else history.replaceState(history.state, '', url);
    }
  }

  function syncSymbolControls() {
    $('symbol-input').value = state.symbol;
    const list = $('symbol-list');
    list.value = [...list.options].some(option => option.value === state.symbol) ? state.symbol : '';
  }

  function syncChartControls() {
    $('timeframe').value = state.tf;
    document.querySelectorAll('[data-direction]').forEach(button =>
      button.classList.toggle('selected', button.dataset.direction === state.direction));
  }

  function selectSymbol(rawSymbol, options = {}) {
    const symbol = normalizeSymbolInput(rawSymbol) || state.symbol;
    state.reviewedSignalId = options.signalId || null;
    if (options.signalId) setChartMode('structure');
    if (options.openAnalytics || symbol !== state.symbol) {
      state.signalId = options.signalId || null;
      state.selectedZoneId = null;
    }
    state.symbol = symbol;
    if (['LONG', 'SHORT'].includes(options.direction)) state.direction = options.direction;
    if ([...$('timeframe').options].some(option => option.value === options.tf)) state.tf = options.tf;
    syncSymbolControls();
    syncChartControls();
    if (options.openAnalytics || state.tab !== 'terminal') return activateTab('terminal', { push: true });
    syncUrl({ push: true });
    connectWs();
    if (state.tab === 'terminal') return loadCoin();
  }

  function restoreStatsFilters(params) {
    const form = $('stats-filters');
    if (!form) return;
    const setField = (name, val) => {
      const el = form.elements[name];
      if (!el || val == null) return;
      if (el.tagName === 'SELECT') {
        if ([...el.options].some(o => o.value === val)) el.value = val;
      } else {
        el.value = val;
      }
    };
    setField('period', params.get('period') ?? params.get('scope') ?? 'all');
    setField('strategy_id', params.get('strategy_id') ?? '');
    setField('tf', params.get('stats_tf') ?? '');
    setField('symbol', params.get('stats_symbol') ?? '');
    setField('direction', params.get('stats_direction') ?? '');
    setField('profile_method', params.get('profile_method') ?? '');
    setField('entry_mode', params.get('entry_mode') ?? '');
  }

  function restoreUrl() {
    state.selectedZoneId = null;
    state.reviewedSignalId = null;
    state.structureMagnets = false;
    $('show-magnets').checked = false;
    const params = new URLSearchParams(location.search);
    const aliases = {analytics: 'terminal', health: 'system', stats: 'diagnostics', 'scalp-map': 'scanner'};
    const requested = params.get('tab');
    const tab = aliases[requested] || requested;
    const symbol = normalizeSymbolInput(params.get('symbol'));
    state.symbol = /^[\p{L}\p{N}]{1,36}USDT$/u.test(symbol) ? symbol : 'BTCUSDT';
    state.tf = [...$('timeframe').options].find(option => option.value === params.get('tf'))?.value || '15m';
    state.direction = params.get('direction') === 'SHORT' ? 'SHORT' : 'LONG';
    const signalId = params.get('signal_id')?.trim();
    state.signalId = signalId && signalId.length <= 256 ? signalId : null;
    state.reviewedSignalId = state.signalId;
    if (state.signalId) setChartMode('structure');
    restoreStatsFilters(params);
    syncSymbolControls();
    syncChartControls();
    return activateTab($(`view-${tab}`) ? tab : 'terminal', { push: false });
  }

  const symBtn = (sym, label = sym) => `<button type="button" class="sym-link" data-open-symbol="${esc(sym)}">${esc(label)}</button>`;

  const planLink = ({symbol, signal_id, direction, tf}) => `<button type="button" class="sym-link"
    data-open-symbol="${esc(symbol)}" data-signal-id="${esc(signal_id || '')}"
    data-signal-direction="${esc(direction || '')}" data-signal-tf="${esc(tf || '')}">${esc(symbol)}</button>`;

  const timeWithSeconds = new Intl.DateTimeFormat('ru-RU', { timeZone: 'UTC', hour: '2-digit', minute: '2-digit', second: '2-digit' });

  const timeWithMinutes = new Intl.DateTimeFormat('ru-RU', { timeZone: 'UTC', hour: '2-digit', minute: '2-digit' });

  function makeChart(node, height, showTime = true, usdAxis = false, showSeconds = false) {
    if (!window.LightweightCharts) return null;
    const opts = {
      height, autoSize: true, attributionLogo: true,
      layout: { background: { type: 'solid', color: C.card }, textColor: C.muted, fontFamily: 'Inter,system-ui,sans-serif' },
      grid: { vertLines: { color: C.border }, horzLines: { color: C.border } },
      rightPriceScale: { borderColor: C.border, minimumWidth: 74,
        scaleMargins: { top: 0.08, bottom: 0.12 }, alignLabels: true, entireTextOnly: true },
      timeScale: { borderColor: C.border, visible: showTime, timeVisible: true, secondsVisible: showSeconds, fixLeftEdge: true, fixRightEdge: false, rightOffsetPixels: CHART_RIGHT_GUTTER,
        tickMarkFormatter: (time, type) => type === LightweightCharts.TickMarkType.TimeWithSeconds
          ? timeWithSeconds.format(time * 1000) : null },
      crosshair: { vertLine: { color: C.muted }, horzLine: { color: C.muted } },
    };
    if (usdAxis) opts.localization = { priceFormatter: (p) => fmtUsd(p) };
    const chart = LightweightCharts.createChart(node, opts);
    return chart;
  }

  function candleVolumePoint(bar) {
    return Number.isFinite(bar.volume) && bar.volume >= 0
      ? { time: Math.floor(bar.ts_ms / 1000), value: bar.volume,
          color: (bar.close >= bar.open ? C.green : C.red) + (bar.bar_status === 'final' ? 'a0' : '60') }
      : null;
  }

  function sizeTerminalPanes(chart) {
    chart.panes().forEach((pane, index) => pane.setStretchFactor([5, 1.25, 1.5][index] ?? 1));
  }

  function initializeCharts() {
    if (state.charts) return;
    if (!window.LightweightCharts) {
      $('price-chart').innerHTML = '<div class="chart-error" role="alert">Библиотека графиков не загрузилась</div>';
      return;
    }
    const price = makeChart($('price-chart'), $('price-chart').clientHeight, true);
    const main = price.addSeries(LightweightCharts.CandlestickSeries, {
      upColor: C.green, downColor: C.red, borderVisible: false, wickUpColor: C.green, wickDownColor: C.red,
    }, 0);
    const zonePrimitive = new CourseZonePrimitive(price, main);
    main.attachPrimitive(zonePrimitive);
    const volume = price.addSeries(LightweightCharts.HistogramSeries, {
      title: 'Объём', priceFormat: { type: 'volume' }, priceLineVisible: false, lastValueVisible: false,
    }, 1);
    volume.priceScale().applyOptions({ scaleMargins: { top: 0.15, bottom: 0 } });
    sizeTerminalPanes(price);
    state.charts = { price, main, volume, zoneLines: [], zonePrimitive, levels: [] };
    const refreshLabels = () => scheduleChartLabels(state.charts);
    price.timeScale().subscribeVisibleLogicalRangeChange(refreshLabels);
    price.timeScale().subscribeSizeChange(refreshLabels);
    const node = $('price-chart');
    for (const event of ['pointermove', 'pointerup', 'wheel', 'dblclick']) {
      node.addEventListener(event, refreshLabels, { passive: true });
    }
    new ResizeObserver(refreshLabels).observe(node);
    const layers = $('chart-levels'), tooltip = $('chart-tooltip');
    const showTip = event => {
      const level = event.target.closest('[data-level-tip]');
      if (!level) return;
      tooltip.textContent = level.dataset.levelTip;
      tooltip.hidden = false;
      tooltip.style.top = `${Math.max(0, level.offsetTop - 55)}px`;
    };
    layers.addEventListener('pointerover', showTip);
    layers.addEventListener('focusin', showTip);
    layers.addEventListener('click', showTip);
    layers.addEventListener('pointerleave', event => { if (event.pointerType !== 'touch') tooltip.hidden = true; });
    layers.addEventListener('focusout', () => { tooltip.hidden = true; });
    node.addEventListener('pointerdown', event => {
      tooltip.hidden = true;
      if (event.offsetX >= price.timeScale().width()) state.charts.fitPlan = false;
    });
  }

  const heatSymbols = new Set(['BTCUSDT', 'ETHUSDT']);
  const heatTimeframes = new Set(['5m', '15m', '1h']);
  const liquidationArchive = new Map();
  let liquidationHistoryAvailable = false;

  function heatSupported() {
    return liquidationHistoryAvailable && state.chartMode === 'liquidations'
      && heatSymbols.has(state.symbol) && heatTimeframes.has(state.tf);
  }

  function heatEnabled() {
    return heatSupported() && $('liquidation-history').checked;
  }

  function refreshLiquidationHistory() {
    $('liquidation-history-controls').hidden = !heatSupported();
    const status = $('liquidation-history-status');
    if (!heatEnabled()) {
      status.textContent = '';
      return;
    }
    const symbol = state.symbol;
    const cached = liquidationArchive.get(symbol);
    if (cached?.data) {
      const frames = cached.data.frames;
      status.textContent = frames.length
        ? `Срезов: ${frames.length} · начало ${dateTime(frames[0].ts_ms, {
          timeZone: 'UTC', day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit',
        })} UTC · незаписанные интервалы пустые`
        : 'История ещё не накоплена';
    } else if (cached?.failed) {
      status.textContent = 'Не удалось прочитать архив';
    } else {
      status.textContent = 'Загрузка архива…';
    }
    if (cached && Date.now() - cached.requested < 60_000) return;
    const request = { requested: Date.now(), data: cached?.data };
    liquidationArchive.set(symbol, request);
    api(`liquidations/history?symbol=${encodeURIComponent(symbol)}`).then(data => {
      if (!Array.isArray(data?.frames) || !Array.isArray(data?.executions)) {
        throw new TypeError('Некорректный ответ архива');
      }
      request.data = data;
      if (state.symbol === symbol && heatEnabled() && state.coin) {
        drawCoin(state.coin, { preserveViewport: true });
      }
    }).catch(() => {
      request.failed = true;
      request.data = null;
      if (state.symbol === symbol && heatEnabled()) refreshLiquidationHistory();
    });
  }

  function showHistoryWindow(ch) {
    const scale = ch.price.timeScale();
    scale.fitContent();
    const to = scale.getVisibleLogicalRange()?.to;
    if (to != null) scale.setVisibleLogicalRange({ from: to - 86400 / widths[state.tf] - 5, to });
  }

  function oiPointColor(point, previous) {
    if (!previous || previous.mask !== point.mask) return C.muted;
    return point.value >= previous.value ? C.green : C.red;
  }

  function validLiquidation(event) {
    return Number.isFinite(event.ts_ms) && event.notional_usd > 0 && ['long', 'short'].includes(event.side);
  }

  function addLiquidationBuckets(events, width, buckets, venues) {
    for (const event of events || []) {
      if (!validLiquidation(event)) continue;
      const time = Math.floor(event.ts_ms / (width * 1000)) * width;
      const bucket = buckets.get(time) || { time, long: 0, short: 0 };
      bucket[event.side] += event.notional_usd;
      buckets.set(time, bucket);
      if (event.venue) venues.add(event.venue === 'binanceusdm' ? 'Binance' : event.venue);
    }
  }

  function liquidationBuckets(data) {
    const width = widths[data.timeframe];
    const liquidations = new Map();
    const venues = new Set();
    if (width) {
      const archive = liquidationArchive.get(data.symbol)?.data;
      const events = heatEnabled() ? archive?.executions : data.liquidation?.observed_events;
      addLiquidationBuckets(events, width, liquidations, venues);
    }
    const suffix = venues.size ? ' · ' + [...venues].join(', ') : '';
    return {
      source: `Исполненные ликвидации${suffix}`,
      buckets: [...liquidations.values()].sort((a, b) => a.time - b.time),
    };
  }

  function flowWindowText(historyStart, latest, contour) {
    if (historyStart != null) {
      const start = dateTime(historyStart * 1000, { timeZone: 'UTC', day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' });
      return `с ${start} UTC · до ${timeWithMinutes.format(latest * 1000)} UTC`;
    }
    if (state.flowMode === 'cvd' && contour !== 'COURSE_CORE') return 'История CVD на графике доступна для CORE';
    return 'Нет данных для выбранного ряда';
  }

  function drawFlowPane(ch, data, oi, useAggOi, spot, futures) {
    const liquidationFlow = liquidationBuckets(data);
    const cumulative = points => points.map(p => ({ time: p.time, value: p.value - points[0].value }));
    const venuesN = (data.derivatives?.oi_venues || []).length;
    const rows = {
      oi: { source: useAggOi ? `OI · ${venuesN || 'несколько'} бирж` : 'OI Binance',
        series: [{ key: 'oiLine', color: C.blue, points: oi }] },
      cvd: { source: data.source_venue === 'binanceusdm' ? 'CVD Binance · Spot / Perp' : 'CVD · Spot / Perp',
        series: [{ key: 'spot', title: 'Spot', color: C.green, points: cumulative(spot) },
          { key: 'futures', title: 'Perp', color: C.blue, points: cumulative(futures) }] },
      liquidations: { source: liquidationFlow.source,
        series: ['short', 'long'].map(side => ({ key: side, histogram: true,
          color: side === 'short' ? C.green : C.red,
          points: liquidationFlow.buckets.filter(p => p[side]).map(p => ({ time: p.time, value: p[side] * (side === 'short' ? 1 : -1) })) })) },
    };
    const selected = rows[state.flowMode];
    const active = selected.series.filter(row => row.points.length);
    for (const option of $('flow-mode').options) {
      option.disabled = !rows[option.value].series.some(row => row.points.length) && option.value !== state.flowMode;
      option.title = option.disabled ? 'В проекции нет ряда' : '';
    }
    $('flow-source').textContent = active.length ? `${selected.source} · ${data.timeframe}` : '';
    updateHtml($('flow-series-legend'), state.flowMode === 'cvd' ? active.map(row =>
      `<span style="color:${row.color}">${esc(row.title)}</span>`).join('') : '');
    const earliest = Math.min(...active.map(row => row.points[0].time));
    const latest = Math.max(...active.map(row => row.points.at(-1).time));
    ch.historyStart = Number.isFinite(earliest) ? earliest : null;
    $('cvd-window').textContent = flowWindowText(ch.historyStart, latest, data.universe?.symbol_contour);
    replaceFlowSeries(ch, active);
    sizeTerminalPanes(ch.price);
  }

  function zoneStrokeOpacity(collapsedRange, selected, freshness) {
    if (collapsedRange) return selected ? '99' : '66';
    if (selected) return 'ff';
    return freshness === 'WEAKENED' ? '55' : 'b0';
  }

  function replaceFlowSeries(ch, active) {
    for (const [key, series] of Object.entries(ch.flowSeries || {})) {
      if (!active.some(row => row.key === key)) {
        ch.price.removeSeries(series);
        delete ch.flowSeries[key];
      }
    }
    ch.flowSeries ??= {};
    for (const row of active) {
      const series = ch.flowSeries[row.key] ??= ch.price.addSeries(
        row.histogram ? LightweightCharts.HistogramSeries : LightweightCharts.LineSeries,
        { color: row.color, lineWidth: 2, priceLineVisible: false,
          lastValueVisible: false, priceFormat: { type: 'custom', formatter: fmtUsd } }, 2);
      series.priceScale().applyOptions({ scaleMargins: { top: 0.16, bottom: 0.12 }, alignLabels: true, entireTextOnly: true });
      series.setData(row.points);
    }
  }

  const historyLayerColors = ['55,214,198', '247,188,73'];

  function historyPeaks(frames) {
    const peaks = [1, 1];
    for (const frame of frames) {
      for (const bin of frame.bins) {
        peaks[0] = Math.max(peaks[0], bin[2]);
        peaks[1] = Math.max(peaks[1], bin[3]);
      }
    }
    return peaks;
  }

  class CourseZonePrimitive {
    zones = [];
    selectedZoneId = null;

    constructor(chart, series) {
      this.chart = chart;
      this.series = series;
      this.view = { zOrder: () => 'bottom', renderer: () => ({ draw: target => this.draw(target) }) };
    }
    attached(param) { this.requestUpdate = param.requestUpdate; }
    paneViews() { return [this.view]; }
    setZones(zones, barTimes, selectedZoneId = null, labelledIds = new Set()) {
      this.zones = zones;
      this.barTimes = barTimes || [];
      this.selectedZoneId = selectedZoneId;
      this.labelledIds = labelledIds;
      this.requestUpdate?.();
    }
    historyTimeCoordinate() {
      const scale = this.chart.timeScale();
      const tf = this.historyTfSeconds;
      const timeOrigin = this.barTimes[0];
      const previous = this.barTimes.at(-2);
      const latest = this.barTimes.at(-1);
      const barGap = previous == null ? null : scale.timeToCoordinate(latest) - scale.timeToCoordinate(previous);
      return stamp => {
        const seconds = stamp / 1000;
        const bar = timeOrigin + Math.floor((seconds - timeOrigin) / tf) * tf;
        const x = scale.timeToCoordinate(bar);
        if (x == null) return null;
        const next = scale.timeToCoordinate(bar + tf);
        if (next == null && (bar !== latest || !barGap || latest - previous !== tf)) return null;
        return x + (seconds - bar) / tf * (next == null ? barGap : next - x);
      };
    }
    drawHistoryBin(ctx, size, [price, , fact, estimate], left, width, peaks) {
      const y = this.series.priceToCoordinate(price);
      if (y == null || y < 0 || y > size.height) return;
      const boundary = this.series.priceToCoordinate(price * 1.001);
      const height = Math.max(2, Math.min(8, Math.abs(y - (boundary ?? y))));
      const both = this.historyLayers[0] && fact > 0 && this.historyLayers[1] && estimate > 0;
      for (const [layer, amount] of [fact, estimate].entries()) {
        if (this.historyLayers[layer] && amount > 0) {
          const alpha = 0.08 + 0.68 * Math.sqrt(amount / peaks[layer]);
          ctx.fillStyle = `rgba(${historyLayerColors[layer]},${alpha})`;
          ctx.fillRect(left, y - height / 2 + (both && layer ? height / 2 : 0), width, both ? height / 2 : height);
        }
      }
    }
    drawHistory(ctx, size) {
      const history = this.history;
      if (!history?.frames.length || !this.barTimes.length) return;
      const coord = this.historyTimeCoordinate();
      const timeOrigin = this.barTimes[0];
      const peaks = historyPeaks(history.frames);
      for (const [index, frame] of history.frames.entries()) {
        const end = Math.min(frame.ts_ms + history.frame_ms, history.frames[index + 1]?.ts_ms ?? Infinity, history.end_ms);
        const rawLeft = coord(Math.max(frame.ts_ms, timeOrigin * 1000));
        const rawRight = coord(end);
        if (rawLeft == null || rawRight == null) continue;
        const left = Math.max(0, rawLeft), right = Math.min(size.width, rawRight);
        if (right <= left) continue;
        for (const bin of frame.bins) this.drawHistoryBin(ctx, size, bin, left, right - left, peaks);
      }
    }
    drawSecondaryZone(zone, frame, horizontal) {
      const { context, mediaSize, occupied } = frame;
      const { left, length, color } = horizontal;
      const y = this.series.priceToCoordinate(zoneLinePrice(zone));
      if (y == null || y < 0 || y > mediaSize.height || occupied.some(other => Math.abs(y - other) < 5)) return;
      occupied.push(y);
      context.fillStyle = color + '80';
      context.fillRect(left, y, length, 1);
    }
    zoneArea(zone) {
      const meta = zone.structure || {};
      const collapsedRange = !zone.chartRangeEdge && meta.kind === 'RANGE' && zone.low === zone.high
        && Number.isFinite(meta.base_low) && Number.isFinite(meta.base_high) && meta.base_high > meta.base_low;
      const hi = this.series.priceToCoordinate(collapsedRange ? meta.base_high : zone.high);
      const lo = this.series.priceToCoordinate(collapsedRange ? meta.base_low : zone.low);
      if (hi == null || lo == null) return null;
      return {
        pixelMid: (hi + lo) / 2, top: Math.min(hi, lo), height: Math.max(1, Math.abs(hi - lo)),
        collapsedRange, rangeBoundary: collapsedRange ? this.series.priceToCoordinate(zone.low) : null,
      };
    }
    historicalBaseEnd(meta) {
      if (!Number.isFinite(meta.breakout_at_ms)) return null;
      if (meta.setup_origin !== 'atr_envelope') return meta.breakout_at_ms;
      // For this producer only, contacts is the number of contiguous base bars.
      // Confirmed time includes the impulse and a follow-through bar, neither part of the base.
      const width = (widths[meta.timeframe] ?? 0) * 1000;
      if (!width || !Number.isSafeInteger(meta.started_at_ms)
        || !Number.isSafeInteger(meta.contacts) || meta.contacts < 1) return null;
      const end = meta.started_at_ms + meta.contacts * width;
      return end + 2 * width === meta.breakout_at_ms ? end : null;
    }
    drawZoneBox(zone, frame, horizontal, area, selected) {
      const { context, scale } = frame;
      const { left, length, color } = horizontal;
      const { top, height, collapsedRange, rangeBoundary } = area;
      const meta = zone.structure || {};
      if (!collapsedRange) {
        context.fillStyle = color + (selected ? '33' : '1c');
        context.fillRect(left, top, length, height);
      }
      // A collapsed RANGE has one working level. Its broad base is context, not an entry band.
      context.strokeStyle = color + zoneStrokeOpacity(collapsedRange, selected, meta.freshness);
      context.lineWidth = 1;
      context.setLineDash(collapsedRange || meta.freshness === 'WEAKENED' ? [4, 4] : []);
      const baseEnd = collapsedRange ? this.historicalBaseEnd(meta) : null;
      const boundaryBar = baseEnd == null ? null : this.barTimes.find(time => time >= baseEnd / 1000);
      const baseRight = boundaryBar == null ? null : scale.timeToCoordinate(boundaryBar);
      const boxWidth = collapsedRange ? Math.min(length, (baseRight ?? left) - left) : length;
      if (boxWidth > 0) context.strokeRect(left, top, boxWidth, height);
      if (rangeBoundary != null) {
        context.fillStyle = color + (meta.freshness === 'WEAKENED' && !selected ? '88' : 'e6');
        context.fillRect(left, rangeBoundary, length, selected ? 2 : 1);
      }
    }
    drawZoneBadge(zone, frame, horizontal, area) {
      const { context, mediaSize, labelRows } = frame;
      const { left, color } = horizontal;
      const { top, height, rangeBoundary } = area;
      if (!this.labelledIds?.has(zone.zone_id) || mediaSize.width < 76) return;
      const label = formatZoneLabel(zone);
      const resistance = zone.side === 'resistance';
      const boundaryOffset = resistance ? 8 : -8;
      const insideBox = resistance ? top + 8 : top + height - 8;
      const preferred = rangeBoundary == null ? insideBox : rangeBoundary + boundaryOffset;
      const anchor = Math.max(9, Math.min(mediaSize.height - 9, preferred));
      const y = [anchor, anchor + 16, anchor - 16].find(row =>
        row >= 9 && row <= mediaSize.height - 9 && labelRows.every(other => Math.abs(row - other) >= 15));
      if (y == null || Math.abs(y - preferred) > 20) return;
      labelRows.push(y);
      context.font = '10px Inter, system-ui, sans-serif';
      context.textBaseline = 'middle';
      const badgeWidth = Math.min(mediaSize.width - 8, context.measureText(label).width + 10);
      const badgeLeft = Math.min(left + 3, mediaSize.width - badgeWidth - 4);
      context.fillStyle = 'rgba(11, 17, 27, 0.8)';
      context.fillRect(badgeLeft, y - 7, badgeWidth, 14);
      context.fillStyle = color;
      context.fillText(label, badgeLeft + 5, y, badgeWidth - 10);
    }
    drawZonePoc(poc, frame, left, { top, height }) {
      if (!Number.isFinite(poc)) return;
      const y = this.series.priceToCoordinate(poc);
      if (y != null && y > top + 3 && y < top + height - 3) {
        const { context, mediaSize } = frame;
        context.setLineDash([3, 3]);
        context.beginPath();
        context.moveTo(left, y);
        context.lineTo(mediaSize.width, y);
        context.stroke();
      }
    }
    drawZone(zone, frame) {
      const { scale, mediaSize, occupied } = frame;
      const start = this.barTimes.find(time => time >= (zone.structure?.started_at_ms ?? 0) / 1000);
      const x = start == null ? null : scale.timeToCoordinate(start);
      if (x == null || x >= mediaSize.width) return;
      const left = Math.max(0, x);
      const horizontal = { left, length: mediaSize.width - left, color: zoneColor(zone) };
      if (zone.chartSecondary) {
        this.drawSecondaryZone(zone, frame, horizontal);
        return;
      }
      const area = this.zoneArea(zone);
      if (!area) return;
      occupied.push(area.rangeBoundary ?? area.pixelMid);
      const selected = this.selectedZoneId === zone.zone_id;
      this.drawZoneBox(zone, frame, horizontal, area, selected);
      this.drawZoneBadge(zone, frame, horizontal, area);
      if (selected) this.drawZonePoc(zone.structure?.poc, frame, left, area);
    }
    draw(target) {
      const scale = this.chart.timeScale();
      target.useMediaCoordinateSpace(({ context, mediaSize }) => {
        context.save();
        this.drawHistory(context, mediaSize);
        const frame = { context, mediaSize, scale, occupied: [], labelRows: [] };
        for (const zone of this.zones) this.drawZone(zone, frame);
        context.restore();
      });
    }
  }

  let coinRequest = 0;
  let coinPending = false;
  function sameCoinSnapshot(current, next) {
    return current?.as_of_ms === next.as_of_ms && current?.scenario?.state === next.scenario?.state
      && current?.scenario?.signal_id === next.scenario?.signal_id
      && current?.candle_revision === next.candle_revision
      && current?.price_ts_ms === next.price_ts_ms && current?.stale === next.stale;
  }

  function beginCoinLoad(symbol, tf) {
    $('coin-title').textContent = symbol;
    $('quote-meta').textContent = 'Запрос данных…';
    if (state.coin && (state.coin.symbol !== symbol || state.coin.timeframe !== tf)) {
      state.coin = null;
      drawCoin({});
    }
    connectWs();
  }

  async function loadCoin({ silent = false, preserveViewport = true } = {}) {
    const { symbol, tf, direction, signalId } = state;
    const request = ++coinRequest;
    coinPending = true;
    const current = () => request === coinRequest && state.tab === 'terminal'
      && state.symbol === symbol && state.tf === tf && state.direction === direction && state.signalId === signalId;
    if (!silent) beginCoinLoad(symbol, tf);
    const params = new URLSearchParams({ symbol, tf, direction });
    if (signalId) params.set('signal_id', signalId);
    try {
      const data = await api(`coin?${params}`);
      if (!current()) return;
      if (silent && sameCoinSnapshot(state.coin, data)) return;
      if (state.coin?.symbol === symbol && state.coin.price_source === 'binance_ticker'
          && state.coin.price_ts_ms > (data.price_ts_ms ?? 0)) {
        Object.assign(data, {price: state.coin.price, price_ts_ms: state.coin.price_ts_ms, price_source: state.coin.price_source});
      }
      coinPending = false;
      state.coin = data;
      drawCoin(data, { preserveViewport });
      renderQuote(data);
    } catch (error) {
      if (!current()) return;
      if (silent && state.coin) return;
      coinPending = false;
      state.coin = null;
      drawCoin({});
      $('quote-meta').textContent = `Нет данных: ${error.message}`;
    } finally {
      if (request === coinRequest) coinPending = false;
    }
  }

  function renderQuote(coin) {
    const price = fmtTickPrice(coin.price, coin.tick_size);
    const sources = {binance_ticker: 'тикер Binance', binance_rest: 'Binance REST',
      archive_state: 'архив состояния', final_candle: 'закрытая свеча', provisional_candle: 'открытая свеча'};
    const priceClock = Number.isFinite(coin.price_ts_ms) ? ` ${timeWithSeconds.format(coin.price_ts_ms)} UTC` : '';
    const analysis = !coin.on_demand_fallback && Number.isFinite(coin.as_of_ms)
      ? `срез ${timeWithSeconds.format(coin.as_of_ms)} UTC` : 'срез —';
    const coverage = {complete: 'Свечи полные', gapped: `Пропуски: ${coin.missing_closed_slots?.length ?? 0}`, empty: 'Свечей нет'};
    $('quote-meta').textContent = [`${price} · ${sources[coin.price_source] ?? 'источник —'}${priceClock}`,
      analysis, coverage[coin.bar_completeness] ?? 'Полнота —'].join(' · ');
    setPriceStatus();
  }

  const CHART_RIGHT_GUTTER = 80;
  const initialBars = { '1m': 120, '5m': 100, '15m': 96, '1h': 84, '4h': 72, '1d': 62, '1w': 52 };
  function resetChartRange(ch, tf) {
    const scale = ch.price.timeScale();
    scale.fitContent();
    const range = scale.getVisibleLogicalRange();
    if (!range) return;
    const count = (initialBars[tf] || 96) * (matchMedia('(max-width: 700px)').matches ? 0.65 : 1);
    const last = ch.barTimes.length - 1;
    if (last < 0 || scale.width() <= CHART_RIGHT_GUTTER) return;
    const visible = Math.min(count, last + 1);
    const spacing = (scale.width() - CHART_RIGHT_GUTTER) / visible;
    const right = last + CHART_RIGHT_GUTTER / spacing;
    scale.setVisibleLogicalRange({ from: right - visible - CHART_RIGHT_GUTTER / spacing + 1, to: right });
  }

  function updateTradeMarkers(ch, data, barTimes) {
    const width = widths[data.timeframe];
    const tradeMarkers = (events, source, color) => {
      const seen = new Set();
      return events
        .filter(e => ['ENTRY_FILLED', 'PLAN_ENTERED', 'IN_TRADE', 'TP_FILLED', 'TP1_PARTIAL', 'TP_TOUCHED', 'POSITION_CLOSED', 'TRACK_CLOSED'].includes(e.kind))
        .map(e => {
          if (e.price == null || !Number.isFinite(Number(e.price))) return null;
          const stamp = Math.floor(e.event_ts_ms / 1000);
          const entry = ['ENTRY_FILLED', 'PLAN_ENTERED', 'IN_TRADE'].includes(e.kind);
          const time = ch.barTimes.findLast(value => value <= stamp);
          if (time == null || stamp >= time + width) return null;
          const exitLabel = e.kind === 'TP1_PARTIAL' ? 'TP1 · 50%' : e.track || 'Выход';
          const label = entry ? 'Вход' : e.reason || exitLabel;
          const priceStr = fmtTickPrice(Number(e.price), data.tick_size);
          const dedupKey = `${time}|${source}|${label}|${priceStr}`;
          if (seen.has(dedupKey)) return null;
          seen.add(dedupKey);
          const short = data.scenario_direction === 'SHORT';
          const planTf = data.selected_plan?.structure_tf || data.active_plan?.structure_tf || null;
          const tfTag = planTf && planTf !== data.timeframe ? ` (${planTf})` : '';
          const arrow = short ? 'arrowDown' : 'arrowUp';
          return {time, position: entry && !short ? 'belowBar' : 'aboveBar',
            shape: entry ? arrow : 'circle',
            color, text: `${source} ${label}${tfTag} ${priceStr}`};
        })
        .filter(marker => marker && barTimes.has(marker.time));
    };
    const markers = width && chartScenarioVisible(data.scenario) ? [
      ...tradeMarkers(data.model_events || [], 'Модель', C.blue),
      ...tradeMarkers(data.vst_events || [], 'VST', C.purple),
    ] : [];
    ch.markers ??= LightweightCharts.createSeriesMarkers(ch.main, []);
    markers.sort((a, b) => a.time - b.time);
    ch.markers.setMarkers(markers);
  }

  function drawCoinFlow(ch, data) {
    const flows = data.flows || [];
    const width = widths[data.timeframe];
    const spotPoints = dedupSeries(flows, 'spot_cvd', width);
    const futuresPoints = dedupSeries(flows, 'futures_cvd', width);
    const hasSpread = points => points.length > 1 && points.some(point => point.value !== points[0].value);
    const hasOiHist = Array.isArray(data.oi_history) && data.oi_history.length > 0;
    const aggOi = dedupSeries(flows, 'oi_agg_usd', width);
    const binOi = dedupSeries(hasOiHist && data.oi_history.length > flows.length ? data.oi_history : flows, 'oi_usd', width);
    const venuesN = (data.derivatives?.oi_venues || []).length;
    const aggMasks = new Set(aggOi.map(p => p.mask).filter(m => m != null && m > 0));
    const aggMaskConsistent = aggMasks.size <= 1;
    const useAggOi = hasSpread(aggOi) && (!hasSpread(binOi) || (venuesN > 1 && aggMaskConsistent && aggOi.length >= binOi.length * 0.5));
    const oi = useAggOi ? aggOi : binOi;
    const oiColors = oi.map((point, index) => ({
      time: point.time, value: point.value, color: oiPointColor(point, oi[index - 1]),
    }));
    drawFlowPane(ch, data, oiColors, useAggOi, spotPoints, futuresPoints);
  }

  function drawPriceChart(ch, data, preserveViewport) {
    const scale = ch.price.timeScale();
    const sameChart = data.symbol && ch.symbol === data.symbol && ch.timeframe === data.timeframe;
    const range = sameChart && preserveViewport ? scale.getVisibleLogicalRange() : null;
    const tick = Number(data.tick_size);
    const minMove = tick > 0 && Number.isFinite(tick) ? tick : 0.01;
    const [mantissa, exponent = '0'] = String(minMove).split('e');
    const precision = Math.max(0, (mantissa.split('.')[1]?.length || 0) - Number(exponent));
    ch.main.applyOptions({ priceFormat: { type: 'price', minMove, precision }, lastValueVisible: false, priceLineVisible: false });
    if (!sameChart && data.symbol) {
      ch.fitPlan = false;
      ch.main.priceScale('right').applyOptions({ autoScale: true });
    }
    const bars = (data.candles || []).map(b => ({ time: Math.floor(b.ts_ms / 1000), open: b.open, high: b.high, low: b.low, close: b.close }));
    ch.main.setData(bars);
    ch.volume.setData((data.candles || []).map(candleVolumePoint).filter(Boolean));
    ch.lastBarTime = bars.at(-1)?.time ?? -Infinity;
    ch.lastFinalTime = (data.candles || []).findLast(bar => bar.bar_status === 'final')?.ts_ms / 1000;
    if (!Number.isFinite(ch.lastFinalTime)) ch.lastFinalTime = -Infinity;
    const barTimes = new Set(bars.map(bar => bar.time));
    ch.barTimes = [...barTimes];
    updateTradeMarkers(ch, data, barTimes);
    drawCoinFlow(ch, data);
    drawZoneLines(data);
    if (range) scale.setVisibleLogicalRange(range);
    else if (data.symbol && !sameChart && bars.length) {
      resetChartRange(ch, data.timeframe);
      if (heatEnabled()) showHistoryWindow(ch);
    }
    ch.symbol = data.symbol;
    ch.timeframe = data.timeframe;
  }

  function drawCoinTelemetry(data) {
    const deriv = data.derivatives || {};
    const market = data.coin_state;
    const f8 = deriv.funding_8h !== null && deriv.funding_8h !== undefined ? `${fmt(Number(deriv.funding_8h) * 100, 3)}%` : '—';
    const spreadBps = data.spread_bps != null ? `${fmt(data.spread_bps, 2)} bps` : '—';
    const breadth = market?.context_tags?.core_breadth;
    const rawGaps = market?.data_gaps || [];
    const visibleGaps = rawGaps.filter(g => g !== 'outside_core' && !(data.has_spot_market === false && g === 'spot_flow'));
    const showIncomplete = market?.data_complete === false && visibleGaps.length > 0;
    updateHtml($('coin-telemetry'), [
      `<span class="tele-pill">Цена <b id="coin-telemetry-price">${fmtTickPrice(data.price, data.tick_size)}</b></span>`,
      `<span class="tele-pill">OI <b>${fmtUsd(deriv.oi_usd)}</b> (${venueCount((deriv.oi_venues || []).length)})</span>`,
      `<span class="tele-pill">Funding 8h <b>${f8}</b></span>`,
      `<span class="tele-pill">Spread <b>${spreadBps}</b></span>`,
      `<span class="tele-pill">ΔCVD 15m <b>${fmtDeltaUsd(data.spot_cvd_15m)} / ${fmtDeltaUsd(data.futures_cvd_15m)}</b></span>`,
      breadth?.covered ? `<span class="tele-pill" title="Охват ${breadth.covered}/${breadth.core_alts}">CORE S/R <b>${percent(breadth.support_pct, 1)} / ${percent(breadth.resistance_pct, 1)}</b></span>` : '',
      market?.phase ? `<span class="tele-pill">Фаза <b>${esc(market.phase)}</b></span>` : '',
      showIncomplete
        ? `<span class="tele-pill amber-text" title="${esc(feedScope + ' Локальные пропуски: ' + visibleGaps.join(', '))}">Неполные потоки · эта пара</span>` : '',
      data.has_spot_market === false ? `<span class="tele-pill amber-text">PERP-ONLY</span>` : '',
    ].filter(Boolean).join(''));
  }

  function drawStaleBanner(data) {
    const isStale = data.freshness_status === 'STALE' || data.stale === true;
    const isEvicted = data.tracking_status === 'EVICTED';
    const staleBanner = $('stale-banner');
    if (!staleBanner) return;
    staleBanner.hidden = !(isStale || isEvicted);
    if (staleBanner.hidden) {
      staleBanner.textContent = '';
      return;
    }
    const ageSec = data.age_ms != null ? Math.round(data.age_ms / 1000) : null;
    const parts = [];
    const staleAge = ageSec == null ? '' : ` (${ageSec} с)`;
    if (isStale) parts.push(`Снимок устарел${staleAge}`);
    if (isEvicted) parts.push('EVICTED (вне активного наблюдения)');
    staleBanner.textContent = `⚠ ${parts.join(' · ')} — актуальные сценарии и индикаторы заблокированы`;
  }

  function drawCoin(data, { preserveViewport = false } = {}) {
    initializeCharts();
    refreshLiquidationHistory();
    const ch = state.charts;
    for (const id of ['scenario-snapshot', 'cvd-snapshot', 'liq-snapshot']) {
      $(id).textContent = data.as_of_ms ? `срез ${timeWithSeconds.format(data.as_of_ms)} UTC` : '';
    }
    if (ch) drawPriceChart(ch, data, preserveViewport);
    drawCoinTelemetry(data);
    if (state.selectedZoneId && !(data.zones || []).some(z => z.zone_id === state.selectedZoneId)
        && !(data.structure_decisions || []).some(d => d.zone_id === state.selectedZoneId)) {
      state.selectedZoneId = null;
    }
    const activeScenario = selectedContext(data);
    drawTimeframeContext(data);
    drawChartStructureSummary(data);
    drawZoneList(data);
    drawStaleBanner(data);
    drawScenarioStrip(activeScenario, data.scenario_direction, data.timeframe, data.tick_size, data);
    drawScenario(activeScenario, data.checklist, data.scenario_direction, data.flow_anchor_issues,
      !state.selectedZoneId || activeScenario?.signal_id === data.scenario?.signal_id ? data.indicator_context : null,
      data.tick_size, data);
    drawLiquidation(data.liquidation, data.coin_state?.liquidation_empty_reason);
    drawRiskContext(data, activeScenario);
    const impulse = data.post_impulse;
    $('post-impulse-panel').hidden = !impulse;
    $('post-impulse').textContent = impulse ? impulseDescription(impulse) : '';
  }

  function impulseDescription(impulse) {
    const direction = impulse.direction === 'UP' ? 'вверх' : 'вниз';
    const warning = impulse.low_sample_warning ? ' (малая выборка)' : '';
    return `Импульс ${direction} ${percent(impulse.impulse_return * 100)} (${dateTime(impulse.impulse_ts_ms, { timeZone: 'UTC' })} UTC) · N_eff ${fmt(impulse.analog_count, 0)}${warning}`;
  }

  function refreshCountdown() {
    const context = selectedContext(state.coin);
    const expires = context?.expires_at_ms;
    if (!context?.plan || !expires || context?.state !== 'PENDING' || state.coin?.stale) {
      $('plan-countdown').textContent = '';
      return;
    }
    const remaining = Math.max(0, Math.ceil((expires - Date.now()) / 1000));
    $('plan-countdown').textContent = remaining ? `до входа ${Math.floor(remaining / 60)}:${String(remaining % 60).padStart(2, '0')}` : 'Окно истекло';
  }

  const riskTrendGlyphs = new Map([[1, '↑'], [-1, '↓'], [0, '•']]);

  function weekendRiskLabel(geometry) {
    if (geometry.weekend_formed) return 'База выходного дня';
    return geometry.weekend_cme_warning ? 'Интрадей в выходные' : 'Обслуживание CME';
  }

  function riskEntryDistance(data, plan, geometry) {
    const gap = plan?.entry > 0 && data.price != null ? Math.abs(data.price - plan.entry) : null;
    const atr = plan?.structure_atr || geometry.structure_atr;
    const atrDistance = gap != null && atr ? ` / ${fmt(gap / atr, 2)} ATR` : '';
    return gap == null ? '—' : percent(100 * gap / plan.entry) + atrDistance;
  }

  function derivativeRiskRows(data, plan, geometry, tags) {
    const trend = tags.course_htf ?? data.course_htf ?? data.structure_trends ?? {};
    const htf = ['1h', '4h', '1d'].map(tf => `${tf} ${riskTrendGlyphs.get(trend[tf]) ?? 'н/д'}`).join(' / ');
    return [
      ...(plan ? [['До Entry', riskEntryDistance(data, plan, geometry), 'blue']] : []), ['Course HTF', htf, ''],
      ['BTC 15m', tags.btc_change_15m == null ? '—' : percent(tags.btc_change_15m), ''],
      ['Spot / Perp', (() => {
        if (tags.spot_perp_lead !== 'SPOT_PERP_ALIGNED') {
          return ({NO_SPOT: 'Нет спота на Binance · Basis к индексу', SPOT_PERP_DIVERGENT: 'Разнонаправлены'})[tags.spot_perp_lead] || '—';
        }
        const spotCvd = tags.spot_cvd_15m ?? data.spot_cvd_15m;
        const perpCvd = tags.futures_cvd_15m ?? data.futures_cvd_15m;
        if (spotCvd != null && perpCvd != null) {
          if (spotCvd > 0 && perpCvd > 0) return 'Сонаправлены (покупки)';
          if (spotCvd < 0 && perpCvd < 0) return 'Сонаправлены (продажи)';
        }
        return 'Сонаправлены';
      })(), tags.spot_perp_lead === 'SPOT_PERP_DIVERGENT' ? 'amber-text' : ''],
      ['Basis', tags.basis == null ? '—' : percent(100 * tags.basis, 3), tags.basis_warning ? 'amber-text' : ''],
      ['Funding 24h', (() => {
        if (tags.funding_cum_24h == null) return '—';
        let txt = percent(100 * tags.funding_cum_24h, 3);
        if (tags.funding_extreme_streak) txt += ` · серия ${tags.funding_extreme_streak}`;
        if (tags.funding_crowded_tag) txt += ` · ${tags.funding_crowded_tag}`;
        return txt;
      })(), tags.funding_crowded_tag ? 'amber-text' : ''],
      ...([tags.predicted_funding_binance, tags.predicted_funding_bybit, tags.predicted_funding_hl].some(v => v != null) ? [[
        'Прогноз F (BN/BB/HL)',
        [tags.predicted_funding_binance, tags.predicted_funding_bybit, tags.predicted_funding_hl]
          .map(v => v == null ? '—' : percent(100 * v, 3)).join(' / '),
        '',
      ]] : []),
      ...(tags.hlp_position_usd != null && Math.abs(tags.hlp_position_usd) >= 50000 ? [[
        'HLP Пул',
        `${tags.hlp_position_usd >= 0 ? 'Лонг' : 'Шорт'} ${fmtUsd(Math.abs(tags.hlp_position_usd))}`,
        tags.hlp_position_usd >= 0 ? 'green' : 'red',
      ]] : []),
      ['Basis 24h', (() => {
        if (tags.basis_median_24h == null) return '—';
        let txt = `мед. ${percent(100 * tags.basis_median_24h, 3)}`;
        if (tags.basis_deviation_24h != null) txt += ` / Δ ${percent(100 * tags.basis_deviation_24h, 3)}`;
        if (tags.basis_regime_tag) txt += ` · ${tags.basis_regime_tag}`;
        return txt;
      })(), tags.basis_regime_tag ? 'amber-text' : ''],
    ];
  }

  function structuralRiskRows(data, samePlan, geometry, tags) {
    return [
      ...(data.checklist_reasons?.atr?.length ? [[
        'ATR', data.checklist_reasons.atr.join(' · '), 'amber-text',
      ]] : []),
      ...(data.thin_book_risk ? [['THIN_BOOK_RISK', 'Разреженная ликвидность', 'amber-text']] : []),
      ...(samePlan && data.sl_before_liq_magnet ? [['Стоп перед магнитом', fmtPrice(data.sl_before_liq_magnet.price), 'amber-text']] : []),
      ...(tags.daily_keltner?.touched && data.scenario_direction === 'LONG' ? [['1D Keltner', 'Нижняя граница', 'green']] : []),
      ...(geometry.sniper_confluence ? [['SNIPER_CONFLUENCE', geometry.sniper_confluence.tf, 'blue']] : []),
      ...[
        ['1D Wick Trap', 'Вход в дневной тени', geometry.wick_trap_1d],
        ['Wall', `Стена у цели · ${fmt(geometry.wall_age_s, 0)} с`, geometry.opposing_wall_warning],
        ['Funding', tags.funding_window, tags.funding_window],
        ['Macro', 'Окно события', tags.macro_window],
        ['WEEKEND_CME', weekendRiskLabel(geometry), geometry.weekend_cme_warning || tags.weekend_cme_closed],
        ['BASE_ON_BASE', 'Короткий SL не защищает вторую базу', geometry.base_on_base?.short_stop_warning],
      ].filter(([, , active]) => active).map(([label, value]) => [label, value, 'amber-text']),
    ];
  }

  function microstructureRiskRows(data, tags) {
    return [
      ['Absorption', fmt(tags.absorption_ratio, 2), ''],
      ['Amihud · 5m / база', fmt(data.illiq_ratio, 2), ''],
      ['Kyle λ · 15m', data.kyle_lambda == null ? '—' : Number(data.kyle_lambda).toExponential(2).replace('.', ','), ''],
      ['OBI · Binance / BingX', `${fmt(data.obi_binance, 2)} / ${fmt(data.obi_bingx, 2)}`, ''],
      ...((data.orderbook_wide_spread || data.book_checks?.binance === 'wide_spread') ? [['Стакан Binance', 'Широкий спред', 'amber-text']] : []),
      ...(data.book_checks?.bingx && data.book_checks.bingx !== 'ok' ? [[
        'Стакан BingX', ({not_subscribed: 'Вне подписки', missing_book: 'Нет кадров',
          stale_book: 'Кадр устарел', empty_side: 'Пустая сторона'})[data.book_checks.bingx] || data.book_checks.bingx,
        data.book_checks.bingx === 'not_subscribed' ? '' : 'amber-text',
      ]] : []),
    ];
  }

  function drawRiskJournal(data, context, samePlan) {
    const journal = $('terminal-journal');
    const event = state.selectedZoneId ? null : data.selected_pump_event;
    const hiddenPlanId = context?.plan && !chartScenarioVisible(context) ? context.signal_id : null;
    const reviewId = event?.sl_price == null ? hiddenPlanId : event.signal_id;
    const review = reviewId && reviewId !== state.reviewedSignalId
      ? `<button type="button" id="review-trade" data-signal-id="${esc(reviewId)}">Показать уровни на графике</button>` : '';
    updateHtml(journal, review + table(
      [['Источник','source'],['Событие','kind'],['Цена','price']],
      (samePlan ? [['Модель', data.model_events], ['VST', data.vst_events]] : []).flatMap(([source, events]) =>
        (events || []).slice(-5).map(event => ({source, kind: event.kind, price: fmtPrice(event.price)}))),
    ));
    const timeline = $('terminal-timeline');
    const signalId = context?.signal_id || '';
    if (timeline.dataset.signalId !== signalId) {
      timeline.innerHTML = signalId ? timelineLink(signalId) : '';
      timeline.dataset.signalId = signalId;
    }
  }

  function drawRiskContext(data, context) {
    const plan = context?.plan;
    const samePlan = plan && context.signal_id && context.signal_id === data.scenario?.signal_id;
    const geometry = planGeometry(plan);
    const tags = data.coin_state?.context_tags || plan?.context_snapshot?.context_tags || {};
    const rows = [...derivativeRiskRows(data, plan, geometry, tags), ...structuralRiskRows(data, samePlan, geometry, tags)];
    const microRows = microstructureRiskRows(data, tags);
    updateHtml($('risk-context'), rows.map(([label, value, style]) =>
      `<div><span>${esc(label)}</span><b class="${style}">${esc(value)}</b></div>`).join(''));
    const microEl = $('microstructure-context');
    if (microEl) {
      updateHtml(microEl, microRows.map(([label, value, style]) =>
        `<div><span>${esc(label)}</span><b class="${style}">${esc(value)}</b></div>`).join(''));
    }
    drawRiskJournal(data, context, samePlan);
    refreshCountdown();
  }

  // Chart-only structure, calculated from the exact final candles in the
  // loaded series. Do not feed these labels back into Course or admission.
  function chartClosedStructureBars(data) {
    const duration = widths[data.timeframe] * 1000;
    const at = data.as_of_ms;
    if (!duration || !Number.isFinite(at) || !Array.isArray(data.candles)) return [];
    const closed = data.candles.filter(bar => bar.bar_status === 'final' &&
      Number.isFinite(bar.ts_ms) && bar.ts_ms + duration <= at).slice(-180);
    if (!closed.length || closed.at(-1).ts_ms + 2 * duration <= at) return [];
    let start = closed.length - 1;
    // Never treat candles on opposite sides of a gap as adjacent pivot evidence.
    while (start > 0 && closed[start].ts_ms - closed[start - 1].ts_ms === duration) start--;
    const bars = closed.slice(start);
    const invalid = bars.some(bar => ![bar.open, bar.high, bar.low, bar.close].every(Number.isFinite));
    return bars.length >= 6 && !invalid ? bars : [];
  }

  function chartStructurePivots(bars) {
    const highs = [], lows = [];
    for (let i = 3; i + 2 < bars.length; i++) {
      const bar = bars[i];
      const others = [...bars.slice(i - 3, i), ...bars.slice(i + 1, i + 3)];
      const high = others.every(x => bar.high > x.high);
      const low = others.every(x => bar.low < x.low);
      // OHLC does not resolve the order of the two extremes of an outside bar.
      if (high && !low) highs.push(bar);
      if (low && !high) lows.push(bar);
    }
    return {highs, lows};
  }

  function chartStructureDirection(hiStep, loStep) {
    if (hiStep > 0 && loStep > 0) return 'up';
    if (hiStep < 0 && loStep < 0) return 'down';
    if (hiStep * loStep < 0) return 'mixed';
    return 'unresolved';
  }

  function chartStructureAtr(bars) {
    if (bars.length < 15) return null;
    const ranges = bars.slice(1).map((bar, i) => Math.max(bar.high - bar.low,
      Math.abs(bar.high - bars[i].close), Math.abs(bar.low - bars[i].close)));
    let atr = ranges.slice(0, 14).reduce((sum, value) => sum + value, 0) / 14;
    for (const value of ranges.slice(14)) atr += (value - atr) / 14;
    return atr;
  }

  function chartStructureCrossing(bars, direction, high, low) {
    const close = bars.at(-1).close;
    let breakSide, fullBody;
    if (direction !== 'down' && close < low) {
      breakSide = 'down';
      fullBody = bar => Math.max(bar.open, bar.close) < low;
    } else if (direction !== 'up' && close > high) {
      breakSide = 'up';
      fullBody = bar => Math.min(bar.open, bar.close) > high;
    } else {
      return {breakSide: null, fullBodies: 0};
    }
    let fullBodies = 0;
    for (let i = bars.length - 1; i >= 0 && fullBody(bars[i]); i--) fullBodies++;
    return {breakSide, fullBodies};
  }

  function chartStructureSummary(data) {
    const bars = chartClosedStructureBars(data);
    const {highs, lows} = chartStructurePivots(bars);
    if (highs.length < 2 || lows.length < 2) return {direction: 'unavailable'};
    const hi = highs.at(-1), lo = lows.at(-1);
    const hiStep = hi.high - highs.at(-2).high, loStep = lo.low - lows.at(-2).low;
    const direction = chartStructureDirection(hiStep, loStep);
    const atr = chartStructureAtr(bars);
    const amplitudeAtr = atr > 0 && (direction === 'up' || direction === 'down')
      ? Math.min(Math.abs(hiStep), Math.abs(loStep)) / atr : null;
    return {direction, hiStep, loStep, amplitudeAtr, ...chartStructureCrossing(bars, direction, hi.high, lo.low)};
  }

  function drawChartStructureSummary(data) {
    const summary = $('chart-structure-summary');
    const result = chartStructureSummary(data);
    const labels = {
      up: ['↑ Вверх', 'green'], down: ['↓ Вниз', 'red'], mixed: ['Смешанная структура', 'amber-text'],
      unresolved: ['Направление не установлено', 'muted'], unavailable: ['Недостаточно данных', 'muted'],
    };
    const [label, color] = labels[result.direction];
    const amplitude = result.amplitudeAtr == null ? '' :
      `<span title="Меньший из двух сдвигов свингов в единицах ATR(14); не меняет направление">Амплитуда <b>${fmt(result.amplitudeAtr, 2)} ATR</b></span>`;
    const arrow = result.breakSide === 'down' ? '↓' : '↑';
    const crossing = result.breakSide == null ? '' :
      `<span title="Положение закрытых свечей относительно крайнего свинга, не отметка о готовом переприоре">За свингом <b class="amber-text">${arrow} · тел: ${result.fullBodies}</b></span>`;
    const tf = widths[data.timeframe] ? ' · ' + data.timeframe.toUpperCase() : '';
    updateHtml(summary, `<span>Структура${tf} <b class="${color}">${label}</b></span>${amplitude}${crossing}`);
  }

  const directionAppearance = new Map([[1, ['green', '↑']], [-1, ['red', '↓']]]);

  function drawTimeframeContext(data) {
    const daily = data.live_candle_1d;
    const contour = data.universe?.symbol_contour;
    const contourColor = contour === 'COURSE_CORE' ? 'green' : 'blue';
    $('timeframe-context').innerHTML = [
      '<span title="Отдельная оценка действующей торговой модели">Модель Course:</span>',
      contour ? `<span class="market-contour ${contourColor}">${esc(contour)}</span>` : '',
      ...['15m', '1h', '4h', '1d'].map(tf => {
        const trend = data.structure_trends?.[tf];
        const [color, label] = directionAppearance.get(trend) ?? ['muted', '—'];
        return `<span>${tf} <b class="${color}">${label}</b></span>`;
      }),
      `<span>1d сейчас <b class="${daily?.close >= daily?.open ? 'green' : 'red'}">${daily ? percent(100 * (daily.close / daily.open - 1)) : '—'}</b></span>`,
      `<span>ΔCVD 15m · спот / перп <b>${fmtDeltaUsd(data.spot_cvd_15m)} / ${fmtDeltaUsd(data.futures_cvd_15m)}</b></span>`,
    ].join('');
  }

  function defaultZoneForTimeframe(data) {
    const tf = data.timeframe;
    const zones = (data.zones || []).filter(z => z.structure?.timeframe === tf && zoneVisible(z, data.price));
    if (!zones.length) return null;
    const dir = data.scenario_direction || state.direction;
    const targetSide = dir === 'SHORT' ? 'resistance' : 'support';
    const preferred = zones.filter(z => z.side === targetSide);
    const pool = preferred.length ? preferred : zones;
    const px = Number(data.price);
    if (Number.isFinite(px)) {
      return pool.slice().sort((a, b) => {
        const da = px >= a.low && px <= a.high ? 0 : Math.min(Math.abs(px - a.low), Math.abs(px - a.high));
        const db = px >= b.low && px <= b.high ? 0 : Math.min(Math.abs(px - b.low), Math.abs(px - b.high));
        return da - db || (b.score || 0) - (a.score || 0);
      })[0];
    }
    return pool.slice().sort((a, b) => (b.score || 0) - (a.score || 0))[0];
  }

  function selectedZoneId(data, baseZoneId, baseTf) {
    if (state.selectedZoneId) return state.selectedZoneId;
    if (baseZoneId && (state.signalId || !baseTf || baseTf === data.timeframe)) return baseZoneId;
    return defaultZoneForTimeframe(data)?.zone_id || baseZoneId;
  }

  function contextWithZone(base, zones) {
    if (!base) return null;
    if (base.zone || !base.zone_id) return base;
    return { ...base, zone: (zones || []).find(z => z.zone_id === base.zone_id) || null };
  }

  function selectedContext(data) {
    if (!data) return null;
    const base = data.scenario;
    const baseZoneId = base?.zone_id || base?.zone?.zone_id || null;
    const baseTf = base?.plan?.structure_tf || base?.zone?.structure?.timeframe || null;
    const targetId = selectedZoneId(data, baseZoneId, baseTf);
    if (!targetId || targetId === baseZoneId) return contextWithZone(base, data.zones);
    const dec = (data.structure_decisions || []).find(d => d.zone_id === targetId);
    const zone = (data.zones || []).find(z => z.zone_id === targetId) || null;
    if (dec) return { ...dec, zone, plan: dec.signal_id && ['PENDING', 'IN_TRADE'].includes(dec.state) ? dec.plan : null,
      reject_reason_ru: dec.reject_reason_ru || dec.reject_reason || null };
    if (zone) return { zone_id: zone.zone_id, zone, direction: zone.structure?.direction, freshness: zone.structure?.freshness, reject_reason_ru: 'Нет расчёта решения для этой зоны' };
    return base;
  }

  const zoneSourceLabels = {
    course_poc_5m: 'POC 5m', course_poc_15m: 'POC 15m', course_poc_1h: 'POC 1h', course_poc_4h: 'POC 4h', course_poc_1d: 'POC 1d', course_poc_1w: 'POC 1w',
    course_pp_early_5m: 'Ранний ПП 5m', course_pp_early_15m: 'Ранний ПП 15m', course_pp_early_1h: 'Ранний ПП 1h', course_pp_early_4h: 'Ранний ПП 4h', course_pp_early_1d: 'Ранний ПП 1d',
    course_pp_true_5m: 'Истинный ПП 5m', course_pp_true_15m: 'Истинный ПП 15m', course_pp_true_1h: 'Истинный ПП 1h', course_pp_true_4h: 'Истинный ПП 4h', course_pp_true_1d: 'Истинный ПП 1d',
    course_range_5m: 'Диапазон 5m', course_range_15m: 'Диапазон 15m', course_range_1h: 'Диапазон 1h', course_range_4h: 'Диапазон 4h', course_range_1d: 'Диапазон 1d',
    course_flip_poc_5m: 'Flip POC 5m', course_flip_poc_15m: 'Flip POC 15m', course_flip_poc_1h: 'Flip POC 1h', course_flip_poc_4h: 'Flip POC 4h', course_flip_poc_1d: 'Flip POC 1d',
  };
  const formatZoneSource = (src) => {
    if (zoneSourceLabels[src]) return zoneSourceLabels[src];
    const m = /^course_(pp_early|pp_true|flip_poc|poc|range|stop_volume)_(.+)$/i.exec(String(src || ''));
    if (!m) return src;
    const kinds = { poc: 'POC', pp_early: 'Ранний ПП', pp_true: 'Истинный ПП', range: 'Диапазон', flip_poc: 'Flip POC', stop_volume: 'Стоп-объём' };
    return `${kinds[m[1].toLowerCase()] || m[1]} ${m[2]}`;
  };

  const zoneTierBadges = new Map([
    ['WATCH_BY_FACT', ' <span class="tag amber-text">Наблюдение</span>'],
    ['LIMIT_READY', ' <span class="tag green">Лимит готов</span>'],
    ['USED_RETEST', ' <span class="tag muted">Ретест</span>'],
  ]);

  function zoneSideBadge(side, direction) {
    if (side === 'pivot') return 'amber-text';
    if (direction === 'LONG' && side === 'support') return 'green';
    if (direction !== 'LONG' && side === 'resistance') return 'red';
    return 'muted';
  }

  function zoneDistance(zone, price) {
    if (!Number.isFinite(price) || price <= 0) return '—';
    if (price >= zone.low && price <= zone.high) return 'В ЗОНЕ';
    const gap = Math.min(Math.abs(price - zone.low), Math.abs(price - zone.high));
    return `${fmt(gap / price * 100, 2)}%`;
  }

  function zoneDetailTag(text) {
    return text ? ` <span class="tag">· ${esc(text)}</span>` : '';
  }

  function zoneListRow(zone, activeId, tier, price, tickSize) {
    const row = document.createElement('button');
    row.type = 'button';
    const selected = Boolean(activeId && zone.zone_id === activeId);
    row.className = `zone-row${selected ? ' selected' : ''}`;
    row.dataset.zoneId = zone.zone_id;
    row.setAttribute('aria-pressed', String(selected));
    row.style.cursor = 'pointer';
    if (selected) row.style.borderLeft = `3px solid ${C.blue}`;
    const side = zoneSideBadge(zone.side, state.direction);
    const tierBadge = zoneTierBadges.get(tier) ?? '';
    const distance = zoneDistance(zone, price);
    const source = zoneDetailTag((zone.sources || []).map(formatZoneSource).filter(Boolean).join(' · '));
    const metadata = zoneDetailTag([freshnessLabel(zone.structure?.freshness), zone.legacy ? 'Архив' : '', zone.display_role_conflict ? 'Конфликт ролей' : '', ...(zone.tags || [])].filter(Boolean).join(' · '));
    const range = `${fmtTickPrice(zone.low, tickSize)} – ${fmtTickPrice(zone.high, tickSize)}`;
    row.innerHTML = `<span class="zone-main"><span class="tag ${side}">${esc(formatZoneLabel(zone))}</span>${tierBadge} <span class="price-range">${range}</span> <span class="tag">· ${esc(distance)}</span>${source}${metadata}</span><span class="muted">×${esc(zone.touches)}</span>`;
    return row.outerHTML;
  }

  function drawZoneList(data) {
    const lastPrice = data.price ?? Number.NaN;
    const tierMap = new Map();
    for (const dec of data.structure_decisions || []) {
      if (dec.zone_id && dec.zone_tier) tierMap.set(dec.zone_id, dec.zone_tier);
    }
    const allVisible = (data.zones || []).filter(zone => zone.legacy || zoneVisible(zone, lastPrice));
    const zones = state.zoneTierFilter === 'all'
      ? allVisible
      : allVisible.filter(zone => tierMap.get(zone.zone_id) === state.zoneTierFilter);
    $('zone-count').textContent = `${zones.length} зон`;
    const activeId = state.selectedZoneId || selectedContext(data)?.zone_id || data.scenario?.zone_id || data.scenario?.zone?.zone_id || null;
    const rows = zones.map(zone => zoneListRow(zone, activeId, tierMap.get(zone.zone_id), lastPrice, data.tick_size));
    const listEl = $('zones-list');
    updateHtml(listEl, rows.length ? rows.join('') : '<div class="empty">Нет зон по выбранному фильтру</div>');
    if (!listEl.dataset.boundZoneClick) {
      listEl.dataset.boundZoneClick = '1';
      listEl.addEventListener('click', (ev) => {
        const row = ev.target.closest('[data-zone-id]');
        if (!row || !state.coin) return;
        state.selectedZoneId = row.dataset.zoneId;
        const active = selectedContext(state.coin);
        drawZoneList(state.coin);
        drawZoneLines(state.coin);
        drawScenarioStrip(active, state.coin.scenario_direction, state.coin.timeframe, state.coin.tick_size, state.coin);
        drawScenario(active, state.coin.checklist, state.coin.scenario_direction, state.coin.flow_anchor_issues,
          active?.signal_id && active.signal_id === state.coin.scenario?.signal_id ? state.coin.indicator_context : null,
          state.coin.tick_size, state.coin);
        drawRiskContext(state.coin, active);
      });
    }
  }

  function setChartQuote(ch, price) {
    ch.currentPrice = price;
    if (Number.isFinite(price)) {
      if (ch.quoteLine) ch.quoteLine.applyOptions({ price });
      else ch.quoteLine = ch.main.createPriceLine({
        price, color: C.blue, lineWidth: 1, lineStyle: LightweightCharts.LineStyle.Dotted, axisLabelVisible: true,
      });
    } else if (ch.quoteLine) {
      ch.main.removePriceLine(ch.quoteLine);
      ch.quoteLine = null;
    }
  }

  function setChartMode(mode) {
    state.chartMode = mode;
    $('chart-mode').value = mode;
    if (state.charts) state.charts.fitPlan = false;
    $('chart-tooltip').hidden = true;
    refreshLiquidationHistory();
    if (state.coin) drawCoin(state.coin, { preserveViewport: true });
    if (state.charts && heatEnabled()) showHistoryWindow(state.charts);
  }

  function chartScenarioVisible(scenario) {
    return Boolean(scenario?.plan && (['PENDING', 'IN_TRADE'].includes(scenario.state)
      || (scenario.signal_id && state.reviewedSignalId === scenario.signal_id)));
  }

  function pickNearestZones(zones, data) {
    const price = data.price;
    if (!Number.isFinite(price)) return [];
    const width = widths[data.timeframe] || 0;
    const bars = (data.candles || []).filter(b => b.ts_ms + width * 1000 <= data.as_of_ms);
    const ranges = bars.slice(1).map((b, i) => Math.max(
      b.high - b.low, Math.abs(b.high - bars[i].close), Math.abs(b.low - bars[i].close),
    ));
    const atr = ranges.length >= 14 ? ranges.slice(14).reduce((a, tr) => (13 * a + tr) / 14,
      ranges.slice(0, 14).reduce((sum, tr) => sum + tr, 0) / 14) : 0;
    const keyKinds = new Set(['RANGE', 'POC', 'PP_TRUE', 'FLIP_POC']);
    const boxes = zones.filter(z => keyKinds.has(z.structure?.kind))
      .map(z => z.structure.kind === 'RANGE' ? [z.structure.base_low, z.structure.base_high] : [z.low, z.high])
      .filter(([low, high]) => low <= price && price <= high);
    const distance = z => Math.max(z.low - price, price - z.high, 0);
    const senior = z => widths[z.structure?.timeframe] || 0;
    const micro = z => !z.chartRangeEdge && z.structure?.freshness === 'WEAKENED' && (
      (distance(z) < 0.35 * atr && (!keyKinds.has(z.structure.kind) || z.high - z.low < 0.35 * atr)) || boxes.some(([low, high]) => low <= z.low && z.high <= high && z.high - z.low < high - low)
    );
    const primaryBase = zones.filter(z => {
      const meta = z.structure;
      return meta?.kind === 'RANGE' && meta.timeframe === data.timeframe
        && meta.base_low < price && price < meta.base_high;
    }).sort((a, b) => Number(b.structure.freshness === 'FRESH') - Number(a.structure.freshness === 'FRESH')
      || Math.abs((a.structure.base_low + a.structure.base_high) / 2 - price)
        - Math.abs((b.structure.base_low + b.structure.base_high) / 2 - price)
      || b.structure.breakout_at_ms - a.structure.breakout_at_ms)[0];
    const oppositeEdges = zones.flatMap(z => {
      const meta = z.structure;
      if (z === primaryBase || meta?.kind !== 'RANGE' || !(meta.base_low < price && price < meta.base_high)
          || !['support', 'resistance'].includes(z.side)) return [];
      const side = z.side === 'support' ? 'resistance' : 'support';
      const edge = side === 'resistance' ? meta.base_high : meta.base_low;
      return [{ ...z, zone_id: `${z.zone_id}:chart-edge`, side, low: edge, high: edge, chartRangeEdge: true }];
    });
    const minimum = data.timeframe === '1d' ? widths['4h'] : width;
    const tier = z => z.structure?.freshness === 'USED' ? 2 : Number(z.structure?.freshness === 'WEAKENED');
    const bucket = z => atr ? Math.floor(distance(z) / (0.35 * atr)) : distance(z);
    const overlaps = (a, b) => a.low <= b.high && b.low <= a.high;
    return ['support', 'resistance'].flatMap(side => {
      const candidates = [...zones, ...oppositeEdges].filter(z => z.side === side && senior(z) >= minimum && !micro(z))
        .sort((a, b) => bucket(a) - bucket(b)
          || Number(Boolean(b.chartRangeEdge)) - Number(Boolean(a.chartRangeEdge))
          || tier(a) - tier(b)
          || senior(b) - senior(a)
          || distance(a) - distance(b) || (b.score || 0) - (a.score || 0));
      const selected = primaryBase?.side === side ? [primaryBase] : [];
      for (const zone of candidates) {
        if (selected.some(other => overlaps(zone, other))) continue;
        if (!zone.chartRangeEdge && tier(zone) && candidates.some(other =>
          tier(other) < tier(zone) && overlaps(zone, other))) continue;
        selected.push(zone);
        if (selected.length === 2) break;
      }
      return selected;
    });
  }

  function zoneOverlaySelection(scenario, data) {
    let chartScenario = null;
    if (chartScenarioVisible(scenario)) chartScenario = scenario;
    else if (!state.selectedZoneId && chartScenarioVisible(data.scenario)) chartScenario = data.scenario;
    const pumpEvent = state.selectedZoneId ? null : data.selected_pump_event;
    const reviewedPumpEvent = pumpEvent && pumpEvent.signal_id === state.reviewedSignalId ? pumpEvent : null;
    const plan = reviewedPumpEvent || chartScenario?.plan;
    const linked = state.selectedZoneId ? scenario?.zone : chartScenario?.zone;
    return { chartScenario, reviewedPumpEvent, plan, linked };
  }

  function removeWeakenedZones(shown, linkedId) {
    for (const [id, zone] of shown) {
      if (id !== linkedId && zone.structure?.freshness === 'WEAKENED') shown.delete(id);
    }
  }

  function updateZonePrimitive(ch, data, mode, linked, plan, distance) {
    const linkedId = linked?.zone_id;
    const zones = (data.zones || []).filter(zone => zoneVisible(zone, data.price))
      .sort((a, b) => distance(a) - distance(b) || (b.score || 0) - (a.score || 0));
    const shown = new Map();
    if (mode === 'structure') {
      for (const zone of pickNearestZones(zones, data)) shown.set(zone.zone_id, zone);
    }
    if (linked && (mode === 'structure' ? state.selectedZoneId : plan)) shown.set(linked.zone_id, linked);
    const additional = mode === 'structure' && state.allZones
      ? [...zones, ...(data.zones || []).filter(zone => zone.legacy)]
        .filter(zone => !shown.has(zone.zone_id)).map(zone => ({ ...zone, chartSecondary: true }))
      : [];
    ch.zonePrimitive.history = heatEnabled() ? liquidationArchive.get(data.symbol)?.data : null;
    ch.zonePrimitive.historyTfSeconds = widths[data.timeframe];
    ch.zonePrimitive.historyLayers = [$('heat-hl').checked, $('heat-cex').checked];
    if (mode === 'structure' && plan) removeWeakenedZones(shown, linkedId);
    const extraZones = additional.filter(zone => !plan || zone.structure?.freshness !== 'WEAKENED');
    ch.zonePrimitive.setZones([...shown.values(), ...extraZones], ch.barTimes, linkedId, new Set(shown.keys()));
    return shown;
  }

  function updatePlanVersionBadge(chartScenario, reviewedPumpEvent, plan) {
    const version = chartScenario?.logic_version;
    const badge = $('chart-plan-version');
    const shadow = reviewedPumpEvent?.plan?.shadow === true;
    badge.hidden = !shadow && (!plan || !version || Boolean(reviewedPumpEvent));
    const planVersion = badge.hidden ? '' : `План v${version}`;
    badge.textContent = shadow ? 'SHADOW' : planVersion;
  }

  function addStructureLines(data, shown, linkedId, distance, nativeLine) {
    const impulse = data.impulse_phase === 'DUMP_QUALIFIED' ? 'Dump' : 'Pump';
    const daily = data.dpoc_1d ?? data.ppoc_1d;
    const dailyLabel = data.dpoc_1d != null ? 'POC дня' : 'POC пред. дня';
    const bases = [...shown.values()].filter(z => !z.chartRangeEdge && z.structure?.kind === 'RANGE'
      && Number.isFinite(z.structure.volume_poc) && z.structure.volume_poc >= z.structure.base_low
      && z.structure.volume_poc <= z.structure.base_high);
    let base = bases.find(z => z.zone_id === linkedId);
    if (!base) {
      bases.sort((a, b) => distance(a) - distance(b));
      base = bases[0];
    }
    if (base) nativeLine(base.structure.volume_poc, `POC базы ${base.structure.timeframe}`,
      C.amber, LightweightCharts.LineStyle.Dashed);
    const mergedPoc = daily > 0 && data.imp_poc > 0 && Math.abs(data.imp_poc / daily - 1) < 0.0015;
    for (const [price, label, color] of [
      [data.imp_vwap, `${impulse} VWAP`, C.blue],
      [data.imp_poc, mergedPoc ? `${impulse}/${dailyLabel}` : `${impulse} POC`, C.amber],
      [mergedPoc ? null : daily, dailyLabel, C.muted],
    ]) {
      nativeLine(price, label, color, LightweightCharts.LineStyle.Dotted);
    }
  }

  function addPlanLines(plan, nativeLine) {
    const geometry = planGeometry(plan || {});
    const planLevels = plan ? [
      [plan.entry ?? plan.entry_price, 'Entry', C.blue], [plan.sl ?? plan.sl_price, 'SL', C.red],
      [plan.tp1 ?? plan.tp1_price, 'TP1', C.green], [plan.tp2 ?? plan.tp2_price, 'TP2', C.green],
      [plan.setup_kind === 'RANGE' ? geometry.protective_boundary : null, 'Cancel', C.amber],
    ] : [];
    if (planLevels[2]?.[0] === planLevels[3]?.[0] && planLevels.length) {
      planLevels[2][1] = 'TP1 / TP2';
      planLevels.splice(3, 1);
    }
    for (const [price, title, color] of planLevels) {
      nativeLine(price, title, color, title === 'Cancel' ? 2 : 0);
    }
  }

  function addLiquidationLevels(data, mode, add, status) {
    const bins = (data.liquidation?.bins || []).filter(b => Number.isFinite(b.price)
      && ['long', 'short'].includes(b.side) && (b.hyperliquid_usd > 0 || b.cex_est_usd > 0));
    const score = b => (b.hyperliquid_usd || 0) + (b.cex_est_usd || 0);
    const ranked = bins.slice().sort((a, b) => score(b) - score(a));
    const peak = score(ranked[0] || {}) || 1;
    for (const bin of ranked.slice(0, mode === 'liquidations' ? 24 : 6)) {
      const fact = bin.hyperliquid_usd || 0, estimate = bin.cex_est_usd || 0;
      const side = bin.side === 'short' ? 'Ликвидации шортов' : 'Ликвидации лонгов';
      add(bin.price, fmtMagnetUsd(score(bin)), bin.side === 'short' ? C.green : C.red, 3, {
        side, source: [fact > 0 && 'HL Fact', estimate > 0 && 'CEX Est'].filter(Boolean).join(' / '),
        stamp: data.liquidation.as_of_ms, usd: score(bin), fact, estimate,
        profile: mode === 'liquidations' ? { fact: fact / peak, estimate: estimate / peak } : null,
      }, estimate && !fact ? 2 : 0, mode === 'structure');
    }
    updateHtml(status, bins.length
      ? '<span><i class="profile-key fact"></i> HL Fact · позиции наблюдаемых адресов Hyperliquid</span><span><i class="profile-key estimate"></i> CEX Est · оценочные кластеры</span>'
      : 'Нет доступного среза кластеров');
  }

  function addOrderbookLevels(data, add, status) {
    const walls = data.coin_state?.orderbook_walls;
    updateHtml(status, orderbookLayerStatus(walls, data.checklist?.orderbook));
    for (const wall of (walls || []).slice(0, 8)) {
      const side = wall.side === 'bid' ? 'Bid · покупка' : 'Ask · продажа';
      add(wall.price, `${wall.side === 'bid' ? 'Bid' : 'Ask'} ${fmtUsd(wall.notional_usd)}`,
        wall.side === 'bid' ? C.green : C.red, 3, { side, source: wall.venue || 'Binance', stamp: data.as_of_ms, usd: wall.notional_usd });
    }
  }

  function drawZoneLines(data) {
    const ch = state.charts;
    if (!ch) return;
    for (const line of ch.zoneLines) ch.main.removePriceLine(line);
    ch.zoneLines = [];
    ch.levels = [];
    ch.chartData = data;
    setChartQuote(ch, data.price ?? data.candles?.at(-1)?.close);
    const mode = state.chartMode;
    const scenario = selectedContext(data);
    const { chartScenario, reviewedPumpEvent, plan, linked } = zoneOverlaySelection(scenario, data);
    const linkedId = linked?.zone_id;
    const distance = zone => Math.max(zone.low - data.price, data.price - zone.high, 0);
    const shown = updateZonePrimitive(ch, data, mode, linked, plan, distance);
    updatePlanVersionBadge(chartScenario, reviewedPumpEvent, plan);
    const nativePrices = [];
    const nativeLine = (price, title, color, lineStyle) => {
      if (!Number.isFinite(price) || price <= 0) return;
      nativePrices.push(price);
      ch.zoneLines.push(ch.main.createPriceLine({price, title, color, lineStyle, lineWidth: 1, axisLabelVisible: true}));
    };
    const add = (price, title, color, priority, details, style = 0, line = true) => {
      if (!Number.isFinite(price) || price <= 0) return;
      ch.levels.push({ price, title, color, priority, ...details });
      if (line) ch.zoneLines.push(ch.main.createPriceLine({
        price, color, lineStyle: style, lineWidth: 1, axisLabelVisible: false,
      }));
    };
    if (mode === 'structure') addStructureLines(data, shown, linkedId, distance, nativeLine);
    addPlanLines(plan, nativeLine);
    const status = $('chart-layer-status');
    status.hidden = mode === 'structure' && !state.structureMagnets;
    if (mode === 'liquidations' || (mode === 'structure' && state.structureMagnets)) {
      addLiquidationLevels(data, mode, add, status);
    } else if (mode === 'orderbook') {
      addOrderbookLevels(data, add, status);
    }
    const prices = plan || ch.fitPlan ? nativePrices : [];
    ch.main.applyOptions({ autoscaleInfoProvider: original => {
      const info = original();
      if (!info?.priceRange || !prices.length) return info;
      return { ...info, priceRange: {
        minValue: Math.min(info.priceRange.minValue, ...prices),
        maxValue: Math.max(info.priceRange.maxValue, ...prices),
      }};
    }});
    scheduleChartLabels(ch);
  }

  function orderbookLayerStatus(walls, fresh) {
    if (walls?.length) return `Живой стакан · ${walls.length} стен в срезе`;
    if (!Array.isArray(walls)) return 'Проекция стен стакана для этой пары недоступна';
    return fresh === false ? 'Нет доступного среза стакана' : 'В срезе нет стен, прошедших фильтр';
  }

  function levelDescription(level, data) {
    const age = Number.isFinite(level.stamp) ? `${Math.max(0, Math.round((Date.now() - level.stamp) / 1000))} с назад` : 'возраст неизвестен';
    const notional = Number.isFinite(level.usd) ? fmtUsd(level.usd) : 'объём недоступен';
    const volume = level.fact || level.estimate
      ? [level.fact > 0 && `HL Fact ${fmtUsd(level.fact)}`, level.estimate > 0 && `CEX Est ${fmtUsd(level.estimate)}`].filter(Boolean).join(' · ')
      : notional;
    return `${level.side || level.title} · ${fmtTickPrice(level.price, data.tick_size)} · ${volume} · ${level.source} · ${age}`;
  }

  function profileBar(level, tip, x, y, width) {
    const fact = level.profile.fact ? `<i class="fact" style="width:${level.profile.fact * 100}%"></i>` : '';
    const estimate = level.profile.estimate ? `<i class="estimate" style="width:${level.profile.estimate * 100}%"></i>` : '';
    return `<button type="button" class="profile-bar" style="left:${x}px;top:${y}px;width:${width}px;--level:${level.color}" data-level-tip="${tip}" aria-label="${tip}">${fact}${estimate}</button>`;
  }

  function chartLevelLabels(ch, height, width) {
    const data = ch.chartData || {};
    const levels = ch.levels;
    const labels = [], bars = [], occupied = [], occupiedBars = [];
    const spacing = 24;
    for (const level of levels) {
      if (!Number.isFinite(level.price)) continue;
      const y = ch.main.priceToCoordinate(level.price);
      if (y == null || y < 0 || y > height) continue;
      const tip = esc(levelDescription(level, data));
      if (level.profile && occupiedBars.every(other => Math.abs(y - other) >= 11)) {
        occupiedBars.push(y);
        const maximum = Math.min(98, width * .25);
        bars.push(profileBar(level, tip, width - maximum, y - 5, maximum));
      }
      const origin = Math.round(Math.min(height - 11, Math.max(11, y)));
      if (occupied.some(other => Math.abs(origin - other) < spacing)) continue;
      occupied.push(origin);
      const name = esc(level.title), price = esc(fmtTickPrice(level.price, data.tick_size));
      const off = Math.round(y - origin);
      const leader = Math.abs(off) > 2
        ? `<i class="price-tag-leader" aria-hidden="true" style="top:calc(50% + ${Math.min(0, off)}px);height:${Math.abs(off)}px"></i>` : '';
      labels.push(`<button type="button" class="price-tag priority-${level.priority}" style="right:${Math.max(0, $('price-chart').clientWidth - width + 7)}px;top:${origin}px;--level:${level.color}" data-level-tip="${tip}" aria-label="${tip}"><span>${name}</span> ${price}${leader}</button>`);
    }
    return bars.join('') + labels.join('');
  }

  function layoutChartHistoryStart(ch, width) {
    const start = $('history-start');
    const x = ch.historyStart == null ? null : ch.price.timeScale().timeToCoordinate(ch.historyStart);
    start.hidden = x == null || x < 0 || x > width;
    if (!start.hidden) {
      start.style.left = `${x}px`;
      start.style.height = `${ch.price.panes().reduce((total, pane) => total + pane.getHeight(), 0)}px`;
    }
  }

  function scheduleChartLabels(ch) {
    if (!ch || ch.labelFrame) return;
    ch.labelFrame = requestAnimationFrame(() => {
      ch.labelFrame = null;
      const height = ch.price.panes()[0].getHeight();
      const width = ch.price.timeScale().width();
      updateHtml($('chart-levels'), chartLevelLabels(ch, height, width));
      layoutChartHistoryStart(ch, width);
    });
  }

  function drawPumpScenarioStrip(strip, event, direction, tickSize) {
    const price = value => fmtTickPrice(value, tickSize);
    const title = event.signal_type === 'BSE_SHORT' ? 'BSE-SHORT · SHADOW · наблюдение'
      : `${event.signal_type} · ${event.plan?.status ?? event.observation_kind ?? 'Наблюдение'}`;
    const shadowSuffix = event.plan?.shadow ? ' до TP2' : '';
    const levels = event.sl_price == null ? '' : `<span>Entry <b>${price(event.entry_price)}</b> · SL <b>${price(event.sl_price)}</b> · TP1 <b>${price(event.tp1_price)}</b> · TP2 <b>${price(event.tp2_price)}</b> · ${fmt(event.rr_net, 2)}R net${shadowSuffix}</span>`;
    updateHtml(strip, `<span class="dir-badge ${direction === 'LONG' ? 'long' : 'short'}">${esc(direction)}</span>
      <strong>${esc(title)}</strong>
      <span>${esc(dateTime(event.ts_ms))} UTC</span>${levels}`);
  }

  function drawEmptyScenarioStrip(strip, scenario, coinData) {
    if (coinPending && !scenario) {
      updateHtml(strip, '<span class="badge">Загрузка</span><span>Загрузка сценария…</span>');
      return;
    }
    const nonCore = coinData?.in_core === false && !(coinData.structure_decisions || []).length;
    const watch = scenario?.zone_tier === 'WATCH_BY_FACT' || scenario?.freshness === 'WEAKENED';
    const badgeCls = watch ? 'amber' : '';
    const noPlanText = nonCore ? 'Non-CORE' : 'Нет плана';
    const badgeTxt = watch ? 'WATCH' : noPlanText;
    updateHtml(strip, `<span class="badge ${badgeCls}">${badgeTxt}</span>`);
  }

  function drawPlanScenarioStrip(strip, scenario, plan, direction, timeframe, tickSize) {
    const side = scenario.direction || direction;
    const geometry = planGeometry(plan);
    const entry = plan.entry;
    const fill = plan.entry_fill_px;
    const risk = geometry.risk_pct ?? (entry > 0 && Number.isFinite(plan.sl) ? Math.abs(entry - plan.sl) / entry * 100 : null);
    const rr = plan.rr_net ?? geometry.rr ?? priceRR(plan.entry, plan.sl, plan.tp2);
    const price = value => fmtTickPrice(value, tickSize);
    const content = `<span class="dir-badge ${side === 'LONG' ? 'long' : 'short'}">${esc(side)}</span>
      <strong>${esc(setupLabel(plan.setup_kind, plan.strategy_id || scenario.strategy_id))} · ${esc(plan.structure_tf || scenario.structure?.timeframe || timeframe)}${geometry.freshness ? ` · ${esc(freshnessLabel(geometry.freshness))}` : ''}</strong>
      <span>Entry <b>${price(entry)}</b>${fill != null && fill !== entry ? ` · Fill <b>${price(fill)}</b>` : ''} · SL <b>${price(plan.sl)}</b> (${percent(risk)}) · TP2 <b>${price(plan.tp2)}</b> (${fmt(rr, 2)} R:R)</span>
      <button type="button" id="scenario-more" class="sym-link">Подробнее ↓</button>`;
    updateHtml(strip, content);
  }

  function drawScenarioStrip(scenario, direction, timeframe, tickSize, coinData = null) {
    const strip = $('scenario-strip');
    const event = state.selectedZoneId ? null : coinData?.selected_pump_event;
    if (event) {
      drawPumpScenarioStrip(strip, event, direction, tickSize);
      return;
    }
    const plan = scenario?.plan;
    if (!plan) {
      drawEmptyScenarioStrip(strip, scenario, coinData);
      return;
    }
    drawPlanScenarioStrip(strip, scenario, plan, direction, timeframe, tickSize);
  }

  function courseScoreText(score, breakdown) {
    if (!Number.isFinite(score)) return '';
    const labels = { base: 'база', htf: 'HTF', structure: 'структура', flow: 'поток', oi_context: 'OI базы',
      indicators: 'индикаторы', tp1: 'цель', context_penalties: 'контекст', clamp: 'лимит' };
    const components = Object.entries(breakdown || {}).filter(([, value]) => Number.isFinite(value) && value);
    const adjustment = score - components.reduce((total, [, value]) => total + value, 0);
    if (components.length && adjustment) components.push(['clamp', adjustment]);
    const factors = components.map(([key, value]) => `${labels[key] ?? key} ${value > 0 ? '+' : ''}${value}`);
    return [`Скор ${score}/100`, ...factors].join(' · ');
  }

  function drawShadowScenario(pump, tickSize) {
    $('scenario-state').textContent = `SHADOW · ${pump.signal_type}`;
    $('scenario-state').className = 'badge amber';
    const facts = [['Entry', pump.entry_price], ['SL', pump.sl_price], ['TP1', pump.tp1_price], ['TP2', pump.tp2_price]];
    const grid = facts.map(([key, value]) => `<div class="scenario-item"><small>${key}</small><b>${fmtTickPrice(value, tickSize)}</b></div>`).join('');
    updateHtml($('scenario-body'), `<div class="scenario-grid">${grid}</div>
      <div>Риск ${percent(pump.plan.risk_pct)} · RR net до TP2 ${fmt(pump.rr_net, 2)} · без авто-входа VST</div>`);
  }

  function scenarioStatusText({ pending, plan, zoneHeader, nonCore, context }) {
    if (pending && !plan) return 'Загрузка…';
    if (plan) return context.join(' · ');
    const status = nonCore ? 'Вне CORE' : 'Нет плана';
    if (zoneHeader) return `${zoneHeader} · ${status}`;
    return nonCore ? status : 'Нет валидного плана';
  }

  function drawScenarioStatus(details) {
    const { fresh, scenario, plan, direction } = details;
    const badge = $('scenario-state');
    const watching = fresh === 'WATCH' || scenario?.zone_tier === 'WATCH_BY_FACT';
    const activeColor = direction === 'LONG' ? 'green' : 'red';
    const planColor = plan ? activeColor : '';
    badge.textContent = scenarioStatusText(details);
    badge.className = `badge ${watching ? 'amber' : planColor}`;
  }

  function scenarioRejectReason(scenario, zoneTf, coinData) {
    if (scenario?.reject_reason === 'COURSE_PUMP_DUMP_REGIME' && Array.isArray(scenario.live_veto_codes)) {
      const reasons = Object.entries({
        COURSE_REGIME_PHASE: 'активная фаза пампа/дампа',
        COURSE_REGIME_MOVE_24H: 'движение за 24 ч ≥ 30%',
        COURSE_REGIME_FUNDING_INTERVAL: 'фандинг начисляется каждый час',
        COURSE_REGIME_FUNDING_8H: 'фандинг за 8 ч по модулю ≥ 0,08%',
        COURSE_REGIME_FUNDING_24H: 'фандинг за 24 ч по модулю ≥ 0,4%',
      }).filter(([code]) => scenario.live_veto_codes.includes(code)).map(([, label]) => label);
      if (reasons.length) return ['Фильтр режима', ...reasons].join(' · ');
    }
    if (scenario?.reject_reason === 'COURSE_WATCH_CONFIRMATION') {
      const watch = scenario.watch_confirmation?.state;
      if (watch === 'retest_too_far') return 'Защищённый ретест есть · закрытие дальше 0,35 ATR от уровня входа';
      if (watch === 'awaiting_mtf_break') return 'Ретест есть · ждём подтверждённый переприор на младшем ТФ';
    }
    const htf1h = (scenario?.geometry?.htf_contexts || []).find(item => item.tf === '1h');
    const trend1h = coinData?.structure_trends?.['1h'] ?? coinData?.course_htf?.['1h'] ?? coinData?.coin_state?.context_tags?.course_htf?.['1h'];
    const neutral1hFor15m = scenario?.reject_reason === 'COURSE_HTF_CONFLICT'
      && (zoneTf === '15m' || scenario?.tf === '15m')
      && (htf1h ? htf1h.direction == null : !trend1h);
    if (neutral1hFor15m) return 'Нет подтверждения тренда 1h';
    return humanRejectReason(scenario?.reject_reason_ru) || 'Нет подтверждённого сценария';
  }

  function checklistResult(value) {
    if (value === true) return '✓';
    if (value === false || value == null) return '—';
    return `⚠ ${value}`;
  }

  function drawEmptyScenario({ scenario, nonCore, zoneTf, coinData, anchorIssues, checks, scoreHtml, indicators }) {
    if (coinPending && !scenario) {
      updateHtml($('scenario-body'), 'Загрузка данных инструмента…');
      return;
    }
    if (nonCore && !scenario?.reject_reason_ru) {
      updateHtml($('scenario-body'), 'Монета вне CORE-списка: график, OI и потоки доступны по факту, лимитные сетапы Course не рассчитываются.');
      showCourseIndicators(indicators);
      return;
    }
    const reject = scenarioRejectReason(scenario, zoneTf, coinData);
    const missing = (scenario?.missing_fields || []).length ? ` · нет: ${(scenario.missing_fields || []).join(', ')}` : '';
    const preview = scenario?.geometry?.preview ? ' · геометрия предварительная' : '';
    const issues = anchorIssues?.length
      ? ` · <span class="muted" tabindex="0" title="${esc(anchorIssues.join(' · '))}">Диагностика потока</span>` : '';
    const checkEntries = Object.entries(checks || {}).filter(([, v]) => v !== undefined);
    const checklist = checkEntries.map(([key, value]) => key + ' ' + checklistResult(value)).join(' / ').trim();
    const checklistHtml = checklist ? ` · чеклист: ${esc(checklist)}` : '';
    updateHtml($('scenario-body'), `${scoreHtml}${esc(reject + missing + preview)}${issues}${checklistHtml}`);
    showCourseIndicators(indicators);
  }

  function scenarioLiquidityText(plan, direction) {
    const observed = plan.context_snapshot;
    const liquidity = observed?.liquidity;
    const long = direction === 'LONG';
    const stopSide = long ? 'bid' : 'ask';
    const poolLabels = {
      squeeze_to_stop: 'Риск сквиза к SL',
      stop_sweep: 'Риск прокола стопа',
      near_entry: 'Пул у входа',
    };
    return [
      ...(liquidity?.walls || []).filter(wall => {
        const distance = (long ? 1 : -1) * (wall.price - plan.entry);
        return wall.side === stopSide ? distance < 0 : distance > 0;
      }).slice(0, 3).map(wall =>
        `${wall.side === stopSide ? 'Защита' : 'Препятствие у цели'} · ${esc(wall.side.toUpperCase())} ${fmtUsd(wall.notional_usd)} на ${fmtPrice(wall.price)}`),
      ...(liquidity?.pools || []).slice(0, 3).map(pool =>
        `${poolLabels[pool.role] ?? 'Пул ликвидности'} · ${esc(pool.kind)} ${fmtPrice(pool.price)}`),
    ].join(' · ');
  }

  function scenarioObservedLabel(observed) {
    if (!observed) return '';
    return [
      observed.universe === 'HOT_RADAR' ? 'HOT_RADAR' : null,
      observed.phase ? `Фаза ${observed.phase}` : null,
      observed.oi_chg_15m != null ? `ΔOI 15m ${fmt(observed.oi_chg_15m, 2)}%` : null,
      observed.spot_cvd_15m != null || observed.futures_cvd_15m != null
        ? `ΔCVD 15m спот/перп ${fmtUsd(observed.spot_cvd_15m)} / ${fmtUsd(observed.futures_cvd_15m)}` : null,
      observed.top_magnet || observed.bottom_magnet
        ? `Магниты ${fmtPrice(observed.bottom_magnet?.price)} / ${fmtPrice(observed.top_magnet?.price)}` : null,
      ...(observed.minute_impulses || []).slice(0, 3).map(item => item.kind),
    ].filter(Boolean).map(esc).join(' · ');
  }

  function scenarioPriceField(name, price, color) {
    return `<div class="scenario-item"><small>${esc(name)}</small><button type="button" class="copy-level ${color}" data-copy-level="${esc(price)}" aria-label="Копировать ${esc(name)}"><b>${price}</b></button></div>`;
  }

  function drawPlannedScenario({ scenario, plan, geometry, direction, tickSize, scoreHtml, checks }) {
    const tick = tickSize ?? plan.context_snapshot?.liquidity?.tick_size;
    const priceText = value => fmtTickPrice(value, tick);
    const tp1r = geometry.tp1_rr ?? priceRR(plan.entry, plan.sl, plan.tp1);
    const targetSource = source => source?.kind
      ? [({zone: 'зона', liq_magnet: 'магнит ликвидаций', hvn_profile: 'HVN', struct_mid: 'середина',
          htf_barrier: 'граница HTF', range_mid: 'середина диапазона', swing: 'свинг'})[source.kind] ?? source.kind,
        source.tf].filter(Boolean).join(' ')
      : '';
    const sourceLabel = source => source ? ` · ${source}` : '';
    const slSource = ({structure: 'граница структуры', pre_base_swing: 'свинг перед базой',
      enclosing_htf_zone: 'охватывающая зона HTF', base_on_base: 'старшая база'})[geometry.protection_source]
      ?? geometry.protection_source;
    const tp2r = plan.rr_net ?? geometry.rr ?? priceRR(plan.entry, plan.sl, plan.tp2);
    const rrLabel = plan.cost_pct > 0 ? 'Net R:R' : 'R:R';
    const riskAtr = geometry.risk_atr == null ? '' : ' / ' + fmt(geometry.risk_atr, 2) + ' ATR';
    const riskText = geometry.risk_pct == null ? '' : `Риск <b>${percent(geometry.risk_pct)}${riskAtr}</b> · `;
    const cancelText = plan.setup_kind !== 'RANGE' || geometry.protective_boundary == null ? '' : `<div>Отмена: 2 тела за <b>${priceText(geometry.protective_boundary)}</b></div>`;
    const zone = scenario.zone;
    const archiveMark = zone?.is_active ? '' : ' · архивная';
    const linkedZone = zone ? `<div class="muted">Зона сетапа ${priceText(zone.low)}–${priceText(zone.high)}${archiveMark}</div>` : '';
    const orderType = plan.entry_mode === 'next_open' ? 'Вход по рынку / на открытии (next_open)' : 'Лимитный вход';
    const entryLabel = plan.entry_fill_px == null ? orderType : 'Вход модели';
    const fields = [[entryLabel, plan.entry_fill_px ?? plan.entry, 'blue'], [`SL${sourceLabel(slSource)}`, plan.sl, 'red'],
      ...(plan.tp1 === plan.tp2 ? [[`TP${sourceLabel(targetSource(geometry.tp2_source))}`, plan.tp2, 'green']]
        : [[`TP1 · ${fmt(tp1r, 2)}R${sourceLabel(targetSource(geometry.tp1_source))}`, plan.tp1, 'green'], [`TP2 · ${fmt(tp2r, 2)}R${sourceLabel(targetSource(geometry.tp2_source))}`, plan.tp2, 'green']])];
    const refined = geometry.mtf_refined_entry;
    if (refined) fields.push([`MTF Entry · ${fmt(refined.rr_net, 2)}R`, refined.entry, 'blue'],
                             ['MTF SL', refined.sl, 'red']);
    if (geometry.base_on_base) fields.push(['Защитный SL', geometry.base_on_base.sl, 'red']);
    const liquidityText = scenarioLiquidityText(plan, direction);
    const observedLabel = scenarioObservedLabel(plan.context_snapshot);
    const v18Flags = {
      counter_trend: Boolean(geometry.counter_trend),
      mtf_refined: Boolean(refined && (refined.applied || refined.entry != null)),
      base_on_base: Boolean(geometry.base_on_base && (geometry.base_on_base.applied || geometry.base_on_base.sl != null || geometry.base_on_base.short_stop_warning)),
    };
    const scenarioBadges = v18BadgesHtml(v18Flags, null, null);
    const observedHtml = observedLabel ? `<div class="muted">${observedLabel}</div>` : '';
    const liquidityHtml = liquidityText ? `<div class="muted">${liquidityText}</div>` : '';
    const grid = fields.map(([name, value, color]) => scenarioPriceField(name, priceText(value), color)).join('');
    const checklist = Object.entries(checks || {}).map(([key, value]) => `${esc(key)} ${value ? '✓' : '—'}`).join(' · ');
    updateHtml($('scenario-body'), `${scoreHtml}${scenarioBadges}${linkedZone}${observedHtml}<div class="scenario-grid">${grid}</div><div>${riskText}${rrLabel} <b class="blue">${fmt(tp2r, 2)}</b></div>${cancelText}${liquidityHtml}<div class="muted">${checklist}</div>`);
  }

  function drawScenario(scenario, checks, direction, anchorIssues, indicators, tickSize, coinData = null) {
    const isBlocked = coinData && (coinData.freshness_status === 'STALE' || coinData.stale === true || coinData.tracking_status === 'EVICTED');
    const pump = state.selectedZoneId ? null : coinData?.selected_pump_event;
    if (pump?.plan?.shadow && pump.signal_id === state.reviewedSignalId) {
      drawShadowScenario(pump, tickSize);
      return;
    }
    const selectedZone = scenario?.zone;
    const zoneShort = shortZoneId(selectedZone?.zone_id || scenario?.zone_id);
    const zoneTf = selectedZone?.structure?.timeframe || scenario?.plan?.structure_tf || null;
    const zoneType = selectedZone ? formatZoneLabel(selectedZone) : setupLabel(scenario?.plan?.setup_kind, scenario?.plan?.strategy_id);
    const zoneRange = selectedZone ? `${fmtTickPrice(selectedZone.low, tickSize)}–${fmtTickPrice(selectedZone.high, tickSize)}` : null;
    const zoneHeader = zoneShort ? `${zoneShort} · ${[zoneTf, zoneType, zoneRange].filter(Boolean).join(' · ')}` : null;
    if (isBlocked) {
      $('scenario-state').textContent = zoneHeader ? `Заблокировано · ${zoneHeader}` : 'Снимок устарел';
      $('scenario-state').className = 'badge amber';
      updateHtml($('scenario-body'), 'Актуальные сценарии заблокированы из-за устаревшего или вытесненного снимка.');
      updateHtml($('course-indicators'), '<div class="muted">Индикаторы заблокированы (STALE / EVICTED)</div>');
      return;
    }
    const plan = scenario?.plan;
    const geometry = planGeometry(plan);
    const fresh = freshnessLabel(geometry.freshness || scenario?.freshness);
    const scoreText = courseScoreText(geometry.course_score ?? scenario?.course_score,
      geometry.score_breakdown ?? scenario?.score_breakdown);
    const scoreHtml = scoreText ? `<div class="muted">${esc(scoreText)}</div>` : '';
    const nonCore = coinData?.in_core === false && !(coinData.structure_decisions || []).length;
    const context = [zoneHeader, direction, setupLabel(plan?.setup_kind, plan?.strategy_id), fresh, tradeState(scenario?.state)].filter(Boolean);
    drawScenarioStatus({ pending: coinPending && !scenario, plan, scenario, direction, fresh, zoneHeader, nonCore, context });
    if (!plan) {
      drawEmptyScenario({ scenario, nonCore, zoneTf, coinData, anchorIssues, checks, scoreHtml, indicators });
      return;
    }
    drawPlannedScenario({ scenario, plan, geometry, direction, tickSize, scoreHtml, checks });
    showCourseIndicators(indicators);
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
  function timelineEventHtml(event) {
    const track = event.track ? ` · ${esc(event.track)}` : '';
    const price = event.price == null ? '' : ` · ${fmtPrice(event.price)}`;
    const reason = event.reason_ru ? `<div class="muted">${esc(event.reason_ru)}</div>` : '';
    return `<li><time>${dateTime(event.event_ts_ms, {timeZone: 'UTC'})} UTC</time><div><b>${esc(eventLabels[event.kind] || event.kind)}</b>
          ${track}${price}
          ${reason}</div></li>`;
  }

  function timelineSourceColumn([key, source]) {
    const demo = key === 'bingx_vst';
    const title = demo ? 'BingX VST · демо' : 'Модель · 1m Binance';
    const status = demo ? [source.entry_order_status, source.position_status].filter(Boolean).map(tradeState).join(' / ') : tradeState(source.state);
    const events = source.events.map(timelineEventHtml).join('');
    return `<section><h4>${title} <span class="muted">${esc(status)}</span></h4><ol>${events}</ol></section>`;
  }

  document.addEventListener('toggle', async event => {
    const detail = event.target;
    if (!detail.matches?.('details[data-trade-id]') || !detail.open || detail.dataset.loading) return;
    const body = detail.querySelector('.timeline-body');
    if (Number(detail.dataset.loadedAt) + 60000 > Date.now()) return;
    if (!body.textContent) body.textContent = 'Загрузка…';
    detail.dataset.loading = '1';
    try {
      const trade = await api(`working-trades/${encodeURIComponent(detail.dataset.tradeId)}`);
      const publication = {before_entry:'до входа', after_entry:'после входа', same_timestamp:'в момент входа'};
      const published = trade.tg_published_at_ms == null ? '—' : `опубликован ${dateTime(trade.tg_published_at_ms, {timeZone: 'UTC'})} UTC`;
      const timing = publication[trade.publish_vs_entry] ?? (trade.state === 'PENDING' && trade.tg_published_at_ms != null ? 'ожидает входа' : '');
      const metrics = geometry => geometry ? `Риск ${percent(geometry.risk_pct)} · TP1 ${fmt(geometry.tp1_r, 2)}R · TP2 ${fmt(geometry.tp2_r, 2)}R` : '—';
      const columns = Object.entries(trade.sources || {}).map(timelineSourceColumn).join('');
      const missed = trade.missed_reason_ru ? `<p class="amber-text">${esc(trade.missed_reason_ru)}</p>` : '';
      body.innerHTML = `<div class="timeline-meta"><span>План (RR до цели) · ${metrics(trade.plan_geometry)}</span>
        <span>Модель (от fill) · ${metrics(trade.model_geometry)}</span><span>Telegram · ${esc([published, timing].filter(Boolean).join(' · '))}</span>
        <span>ACK → ${trade.entry_mode === 'next_open' ? 'вход' : 'касание'} · ${esc(elapsed(trade.tg_ack_ms, trade.entry_mode === 'next_open' ? trade.entered_at_ms : trade.first_touch_ms, trade.entry_mode !== 'next_open' && trade.first_touch_source === 'candle_close_bound'))}</span>
        <span>fill → ACK · ${esc(elapsed(trade.entered_at_ms, trade.tg_ack_ms))}</span></div>
        ${missed}${columns}`;
      detail.dataset.loadedAt = String(Date.now());
    } catch (error) {
      body.textContent = `Журнал недоступен. ${error.message}`;
    } finally {
      delete detail.dataset.loading;
    }
  }, true);

  function movingAverageFactors(context) {
    const factors = [];
    const anchor = context.anchor === 'entry' ? 'вход' : 'цена';
    for (const name of ['ema', 'sma']) {
      const distance = context[`${name}200_dist_atr`];
      if (distance != null) factors.push(`${name.toUpperCase()}200 (${anchor}) ${fmt(distance, 2)} ATR`);
      for (const label of ['tp1', 'tp2']) {
        const target = context[`${name}200_${label}_atr`];
        if (target != null) factors.push(`${name.toUpperCase()}200 (${label.toUpperCase()}) ${fmt(target, 2)} ATR`);
      }
    }
    return factors;
  }

  function showCourseIndicators(context) {
    if (!context) { $('course-indicators').textContent = 'Нет индикаторов в срезе'; return; }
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
    factors.push(...movingAverageFactors(context));
    $('course-indicators').textContent = [context.timeframe, ...factors].filter(Boolean).join(' · ');
  }

  function drawLiquidation(liq, emptyReason) {
    const rawBins = liq?.bins || [];
    const grouped = new Map();
    for (const bin of rawBins) {
      const side = bin.side === 'short' ? 'short' : 'long';
      const label = fmtPrice(bin.price);
      const key = `${side}|${label}`;
      const usd = Number(bin.notional_usd) || 0;
      const fact = Number(bin.hyperliquid_usd) || 0;
      const cex = Number(bin.cex_est_usd) || 0;
      const prev = grouped.get(key);
      if (prev) {
        prev.notional_usd += usd;
        prev.hyperliquid_usd += fact;
        prev.cex_est_usd += cex;
        prev._wpx += (Number(bin.price) || 0) * usd;
        if (prev.notional_usd > 0) prev.price = prev._wpx / prev.notional_usd;
      } else {
        grouped.set(key, {
          side, label, price: Number(bin.price) || 0, _wpx: (Number(bin.price) || 0) * usd,
          notional_usd: usd, hyperliquid_usd: fact, cex_est_usd: cex,
        });
      }
    }
    const clusters = Array.from(grouped.values());
    const maxRaw = Math.max(0, ...clusters.map(x => x.notional_usd));
    const bins = clusters
      .filter(x => maxRaw > 0 && x.notional_usd >= 0.05 * maxRaw)
      .sort((a, b) => b.notional_usd - a.notional_usd)
      .slice(0, 8)
      .sort((a, b) => a.price - b.price);
    const max = Math.max(1, ...bins.map(x => x.notional_usd));
    $('liq-bars').replaceChildren(...bins.map(bin => {
      const row = document.createElement('div'); row.className = 'liq-row';
      const side = bin.side;
      const factWidth = 100 * bin.hyperliquid_usd / max;
      const cexWidth = 100 * bin.cex_est_usd / max;
      row.innerHTML = `<span class="price-range ${side === 'long' ? 'red' : 'green'}">${esc(bin.label)}</span><div class="liq-track"><i class="liq-layer fact ${side}" style="width:${factWidth}%"></i><i class="liq-layer cex ${side}" style="width:${cexWidth}%"></i></div><span class="liq-usd">${fmtUsd(bin.notional_usd)}</span>`;
      return row;
    }));
    if (!bins.length) $('liq-bars').textContent = emptyReason || 'Нет расчётных уровней';
    $('magnet-summary').textContent = `↑ ${fmtPrice(liq?.top_magnet?.price)} (${fmtUsd(liq?.top_magnet?.notional_usd)}) · ↓ ${fmtPrice(liq?.bottom_magnet?.price)} (${fmtUsd(liq?.bottom_magnet?.notional_usd)}) · Cascade ${fmtPrice(liq?.cascade_threshold)}`;
  }

  function table(headers, rows, htmlCols = new Set()) {
    if (!rows.length) return '<div class="empty">Пока нет данных</div>';
    const headings = headers.map(([label]) => `<th>${esc(label)}</th>`).join('');
    const body = rows.map(row => tableRow(headers, row, htmlCols)).join('');
    return `<table><thead><tr>${headings}</tr></thead><tbody>${body}</tbody></table>`;
  }

  function tableRow(headers, row, htmlCols) {
    const cells = headers.map(([label, key]) => {
      const content = htmlCols.has(key) ? (row[key] ?? '—') : esc(row[key]);
      return `<td data-label="${esc(label)}">${content}</td>`;
    }).join('');
    return `<tr>${cells}</tr>`;
  }

  function rejectionChips(rejections, maxCount) {
    return (rejections || []).slice(0, maxCount).map(rejection =>
      `<span class="reject-chip"><b>${esc(rejection.code)}</b>: ${fmt(rejection.count, 0)} — ${esc(rejection.reason_ru || '')}</span>`
    ).join('');
  }

  function funnelDiagnostics(data) {
    const d = data.diagnostics || {};
    const top = rejectionChips(d.top_rejections, 6);
    const windowLabel = d.window_ms ? `${Math.round(d.window_ms / 60000)} мин` : '—';
    const active = ['FORMING', 'PENDING', 'IN_TRADE'].reduce((count, stage) => count + (data.stage_counts?.[stage] || 0), 0);
    const metricItems = [
      ['Оценок с повторами', fmt(d.evaluations, 0)],
      ['Уникальных зон', fmt(d.unique_zones?.evaluated, 0)],
      ['Совпадений', fmt(d.matched, 0)],
      ['Отклонено', fmt(d.rejected, 0)],
      ['Активных в БД за всё время', fmt(active, 0)],
    ];
    const rejectionList = top ? `<div class="reject-chips">${top}</div>` : '';
    const lifecycle = metricsGrid(lifecycleMetrics(data.lifecycle_counts));
    return `<div class="panel-head"><h1>Воронка и диагностика сигналов</h1><span class="muted">Окно оценок: ${windowLabel}</span></div><div class="stats-grid">${metricsGrid(metricItems)}</div>${rejectionList}<div class="stats-grid">${lifecycle}</div>`;
  }

  function funnelSignalCard(signal) {
    const link = planLink({ symbol: signal.symbol, signal_id: signal.signal_id, direction: signal.direction, tf: signal.setup?.structure_tf });
    const kind = esc([setupLabel(signal.setup?.setup_kind, signal.strategy_id), signal.setup?.structure_tf].filter(Boolean).join(' · '));
    const side = signal.direction === 'LONG' ? 'green' : 'red';
    const badges = v18BadgesHtml(signal.v18_flags, signal.risk_usdt, signal.vst);
    const entry = fmtPrice(signal.entry_fill_px ?? signal.entry_price);
    const reason = esc(signal.reject_reason_ru || new Date(signal.formed_at_ms).toLocaleTimeString('ru-RU'));
    return `<div class="signal-card"><strong>${link} · ${kind} <span class="${side}">${esc(signal.direction || '')}</span></strong>${badges}<span class="price-range">${entry} / SL ${fmtPrice(signal.sl_price)} / TP1 ${fmtPrice(signal.tp1_price)} / TP2 ${fmtPrice(signal.tp2_price)} (${fmt(signal.fill_rr_net ?? signal.rr_net, 2)}R)</span><span class="muted">${reason}</span>${timelineLink(signal.signal_id)}</div>`;
  }

  function funnelStage(stage, rows, total) {
    const section = document.createElement('article');
    section.className = 'stage';
    const cards = rows.length ? rows.slice(0, 20).map(funnelSignalCard).join('') : '<div class="empty">Нет сигналов в выборке</div>';
    section.innerHTML = `<h2>${esc(stage)} <span class="badge">${fmt(total || 0, 0)}</span></h2>${cards}`;
    const shown = Math.min(20, rows.length);
    if (Number.isSafeInteger(total) && total > shown) {
      const capped = document.createElement('small');
      capped.className = 'muted';
      capped.textContent = `Показано ${shown} из ${total}`;
      section.append(capped);
    }
    return section;
  }

  function renderFunnel(data) {
    $('funnel-diagnostics').innerHTML = funnelDiagnostics(data);
    const totals = data.stage_counts || {};
    const stages = $('funnel-content');
    const nextStages = Object.entries(data.stages || {}).map(([stage, rows]) => funnelStage(stage, rows, totals[stage]));
    const html = nextStages.map(section => section.outerHTML).join('');
    if (stages.renderedHtml === html) return;
    const openDetails = new Map([...stages.querySelectorAll('details[open]')].map(item => [item.dataset.tradeId, item]));
    for (const section of nextStages) {
      for (const detail of section.querySelectorAll('details[data-trade-id]')) {
        const previous = openDetails.get(detail.dataset.tradeId);
        if (previous) detail.replaceWith(previous);
      }
    }
    stages.replaceChildren(...nextStages);
    stages.renderedHtml = html;
  }

  let funnelRequest = 0;
  let funnelController;
  async function loadFunnel() {
    const request = ++funnelRequest;
    funnelController?.abort();
    const controller = new AbortController();
    funnelController = controller;
    const current = () => request === funnelRequest && state.tab === 'scanner';
    try {
      const data = await api('funnel', {signal: controller.signal});
      if (!current()) return;
      renderFunnel(data);
    } catch (error) {
      if (!current() || error.name === 'AbortError') return;
      updateHtml($('funnel-content'), `<div class="empty red">Не удалось загрузить воронку: ${esc(error.message)}</div>`);
    }
  }

  function anomalyRow(item) {
    let kind = item.kind;
    if (item.legacy) kind = 'OI · прежняя методика';
    else if (kind === 'oi_qty_5m_z') kind = 'OI Binance · 5m';
    const zone = item.near_zone_id;
    const caption = zone ? `<span class="anomaly-zone" title="${esc(zone)}">${esc(item.near_zone_label || zone.slice(0, 24) + '…')}</span>` : '—';
    return { ...item, kind, zone_caption: caption, symbol_link: symBtn(item.symbol), ts_ms: dateTime(item.ts_ms), z_score: fmt(item.z_score, 2) };
  }

  let anomalyRequest = 0;
  async function loadAnomalies() {
    const request = ++anomalyRequest;
    try {
      const data = await fetchJson(`/api/anomalies?filter=${$('anomaly-filter').value}`);
      if (request !== anomalyRequest) return;
      $('anomaly-content').innerHTML = table(
        [['Время','ts_ms'],['Символ','symbol_link'],['Событие','kind'],['Z','z_score'],['Уровень','near_zone_label'],['Зона','zone_caption']],
        (data.items || []).map(anomalyRow), new Set(['symbol_link','zone_caption']));
    } catch (error) {
      if (request !== anomalyRequest) return;
      $('anomaly-content').innerHTML = `<div class="empty red">Не удалось загрузить аномалии: ${esc(error.message)}</div>`;
    }
  }
  function phaseCard(phase) {
    const extras = [phase.fuel_state, phase.pump_character].filter(Boolean);
    const tags = [...new Set([...(phase.tags || []), ...extras])];
    const tagItems = tags.map(tag => `<span class="warning-tag">${esc(tag)}</span>`).join(' ');
    const tagList = tags.length ? `<div class="muted">${tagItems}</div>` : '';
    const poc = phase.imp_poc == null ? '' : ` · POC ≈ ${fmtPrice(phase.imp_poc)}`;
    return `<div class="metric-card"><small>${symBtn(phase.symbol)} · ${esc(phase.phase)}</small><strong>${percent(phase.pump_pct,1)}</strong><div class="muted">VWAP ≈ ${fmtPrice(phase.imp_vwap)}${poc}</div>${tagList}</div>`;
  }

  function compressionPhases(phases, otherPhases) {
    if (!phases.length) return otherPhases.length ? '' : '<div class="empty">Нет активных фаз вне NEUTRAL</div>';
    const pills = phases.map(phase => `<span class="comp-pill">${symBtn(phase.symbol)} <span>${fmtPrice(phase.range_low)}–${fmtPrice(phase.range_high)}</span></span>`).join('');
    return `<div class="comp-bar"><span>Сжатие (${phases.length}):</span>${pills}</div>`;
  }

  const minuteStages = {
    WATCH: 'Всплеск оборота', BREAKOUT: 'Минутный пробой', FOLLOW_THROUGH: 'Удержание пробоя',
    CONTINUATION: 'Повторный пробой', CREEPING_DUMP: 'Плавное снижение', CREEPING_PUMP: 'Плавный рост',
  };

  function minuteStage(event) {
    if (event.kind !== 'BREAKOUT') return minuteStages[event.kind] || event.kind;
    return event.direction === 'SHORT' ? 'Резкий слив · пробой 1m' : 'Резкий импульс · пробой 1m';
  }

  function minuteDelivery(event) {
    if (event.tg_ack_ms) return `Отправлено · ${fmt((event.tg_ack_ms - event.ts_ms) / 1000, 2)} с`;
    if (event.tg_delivery_status === 'AMBIGUOUS') return 'Отправка не подтверждена';
    if (event.tg_delivery_status === 'EXPIRED') return 'Окно истекло';
    if (event.queued_ms) return `В очереди · ${fmt((event.queued_ms - event.ts_ms) / 1000, 2)} с`;
    return event.delivered_ms ? 'Архив · подтверждение неизвестно' : '—';
  }

  function minuteRow(event) {
    return {
      time: dateTime(event.ts_ms), symbol: symBtn(event.symbol),
      stage: minuteStage(event) + ' · ' + event.direction, price: fmtPrice(event.price),
      vol: fmt(event.turnover, 0), rvol: fmt(event.rvol, 1), delta: percent(100 * event.imbalance, 1),
      calculation: fmt((event.evaluated_ms - event.ts_ms) / 1000, 2), delivery: minuteDelivery(event),
    };
  }

  const pumpSignalLabels = new Map([
    ['EARLY_IGNITION', 'Ранний импульс'], ['EARLY_EXPANSION', 'Ранний импульс'],
    ['PUMP_EXHAUSTION', 'Истощение (наблюдение)'], ['CLIMAX_WARNING', 'Истощение (наблюдение)'],
    ['MARKET_DUMP_BREAKDOWN', 'Самостоятельный слив 15m'], ['BSE_SHORT', 'BSE-SHORT · SHADOW · наблюдение'],
    ['SQUEEZE_WARNING', 'Риск шорт-сквиза'],
  ]);
  const yesNoLabel = new Map([[true, 'Да'], [false, 'Нет']]);

  function pumpSignalLabel(event) {
    if (event.signal_type !== 'DUMP_CONFIRMATION') return pumpSignalLabels.get(event.signal_type) ?? event.signal_type;
    const rules = event.rules_matched || [];
    const hasMss = rules.includes('MSS_BEAR') || rules.includes('SHORT_TRIGGER');
    return hasMss ? 'Подтверждённый слом пампа' : 'Самостоятельный слив 15m';
  }

  function pumpSignalDelivery(event) {
    if (event.tg_ack_ms) return `Отправлено (${dateTime(event.tg_ack_ms)})`;
    if (event.outbox_id) return `Очередь #${event.outbox_id} (${event.tg_delivery_status || 'PENDING'})`;
    return event.tg_delivery_status || '—';
  }

  function pumpSignalPlan(event) {
    if (event.observation_only || event.signal_type === 'PRE_PUMP_COMPRESSION') return 'Наблюдение';
    if (!event.sl_price) return '—';
    return `${fmtPrice(event.entry_price)} / SL ${fmtPrice(event.sl_price)} / TP1 ${fmtPrice(event.tp1_price)} / TP2 ${fmtPrice(event.tp2_price)} (${fmt(event.rr_net, 2)}R net)`;
  }

  function pumpSignalRow(x, asOf) {
    const tags = {
      NO_ENTRY_IN_WINDOW: 'Касания Entry нет',
      MISSED_TP1_BEFORE_ENTRY: 'TP1 до Entry',
      MISSED_SL_BEFORE_ENTRY: 'SL до Entry',
      AMBIGUOUS_ENTRY_EXIT: 'Порядок входа и выхода неизвестен',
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
        return `${label}: ${values[0]} MFE / ${values[1]} MAE / ${values[2]} при выходе · к концу окна ${percent(item.window_close_pct, 1)}${item.intrabar_exit_ambiguous ? ' · путь внутри свечи неизвестен' : ''} · ${tags[item.failure_tag] || item.failure_tag}`;
      }
      const now = asOf || Date.now();
      const status = now < endMs ? 'окно наблюдения открыто' : 'результат ещё не рассчитан';
      return `${label}: ${status}`;
    }).map(line => `<div>${esc(line)}</div>`).join('');
    return {
      ts: new Date(x.ts_ms).toLocaleString('ru-RU'),
      symbol: x.direction === "NEUTRAL" ? symBtn(x.symbol) : planLink({symbol: x.symbol, signal_id: x.signal_id, direction: x.direction, tf: "15m"}),
      type: `${esc(pumpSignalLabel(x))} (${esc(x.direction)})${x.legacy ? ' · прежняя методика' : ''}`,
      price: fmtPrice(x.price_last),
      plan: pumpSignalPlan(x),
      pump: percent(x.pump_pct_from_base, 1),
      rvol: fmt(x.rvol_15m, 2),
      oi15: x.oi_chg_15m !== null && x.oi_chg_15m !== undefined ? `${fmt(x.oi_chg_15m, 2)}%` : '—',
      oi_adv: yesNoLabel.get(x.oi_adv_available) ?? '—',
      f8h: x.funding_8h_norm !== null && x.funding_8h_norm !== undefined ? `${fmt(x.funding_8h_norm * 100, 3)}%` : '—',
      score: x.soft_score,
      telegram: pumpSignalDelivery(x),
      outcome: outcomeStr,
    };
  }

  async function loadPumpDump() {
    try {
      const data = await api('pump-dump');
      const allPhases = data.phases || [];
      const activePhases = allPhases.filter(p => p.phase !== 'COMPRESSION');
      const compPhases = allPhases.filter(p => p.phase === 'COMPRESSION');
      $('pump-dump-meta').textContent = `Активных движений: ${activePhases.length} · Сжатие: ${compPhases.length} · Сигналов в ленте: ${(data.signals||[]).length} из ${data.total_signals ?? (data.signals||[]).length}`;
      const cards = activePhases.map(phaseCard).join('');
      const cardsHtml = activePhases.length ? `<div class="stats-grid" style="margin-bottom:12px">${cards}</div>` : '';
      const compHtml = compressionPhases(compPhases, activePhases);
      $('pump-dump-phases').className = '';
      const minute = data.minute_status || {};
      const fast = (data.minute_events || []).map(minuteRow);
      const delivery = data.minute_delivery_1h;
      const deliverySummary = delivery ? '<p class="muted">Telegram за час · в очереди ' +
        fmt(delivery.pending, 0) + ' · окно истекло ' + fmt(delivery.expired, 0) +
        ' · отправка не подтверждена ' + fmt(delivery.ambiguous, 0) +
        ' · доставлено через ≥180 с ' + fmt(delivery.delivered_late, 0) +
        ' · внутренних триггеров ' + fmt(delivery.internal, 0) + '</p>' : '';
      const breakoutStages = {RECLAIMED: 'Ложный пробой (SFP)', DISPLACED: 'Истинный пробой'};
      const followups = (data.breakout_updates || []).map(x => ({
        time: new Date(x.ts_ms).toLocaleString('ru-RU'), symbol: symBtn(x.symbol),
        stage: `WATCH · ${breakoutStages[x.kind] || x.kind}`,
        level: (x.evidence.side === 'support' ? 'Поддержка ' : 'Сопротивление ') +
          x.evidence.level_tf + ' ' + fmtPrice(x.evidence.support),
        extreme: fmtPrice(x.evidence.sweep_extreme), close: fmtPrice(x.evidence.price),
      }));
      $('pump-dump-phases').innerHTML = cardsHtml + compHtml + deliverySummary +
        '<h2>События структурных зон</h2><div class="table-wrap">' +
        table([['Время','time'],['Символ','symbol'],['Событие','stage'],['Уровень','level'],
          ['Экстремум прокола','extreme'],['Закрытие','close']],followups,new Set(['symbol'])) +
        '</div><h2>Минутные импульсы</h2><p>Свежая минутная база у ' + esc(minute.ready ?? 0) +
        ' из ' + esc(minute.subscribed ?? 0) + ' контрактов · CORE_HOT: ' + esc(minute.hot ?? 0) + '</p><div class="table-wrap">' +
        table([['Время','time'],['Символ','symbol'],['Стадия','stage'],['Цена','price'],['Оборот USDT','vol'],
          ['RVOL 1м','rvol'],['Дельта','delta'],['До расчёта, с','calculation'],['До Telegram, с','delivery']],fast,new Set(['symbol'])) + '</div>';
      const rows = (data.signals || []).map(signal => pumpSignalRow(signal, data.as_of_ms));
      const cohorts = (data.event_stats || []).map(x => ({
        ...x, gross: percent(x.paired_gross_pct, 2), net: percent(x.net_ret_close_pct, 2),
        window: percent(x.window_close_pct, 2), mfe: percent(x.mfe_pct, 2), mae: percent(x.mae_pct, 2), ret: percent(x.ret_close_pct, 2),
      }));
      const byType = table([['Тип события','signal_type'],['Горизонт','horizon'],['Методика','outcome_method'],['Рассчитано','evaluated'],['В средних','samples'],['Без входа','without_entry'],['Неоднозначно','ambiguous'],
        ['MFE','mfe'],['MAE','mae'],['Выход до расходов','ret'],['Неясный путь','uncertain_path'],
        ['Парных','paired_samples'],['До расходов в паре','gross'],['После расходов в паре','net'],
        ['Полных окон','window_samples'],['Конец окна','window']], cohorts);
      $('pump-dump-content').innerHTML = '<h2>Движение по типам событий</h2>' + byType + table([['Время','ts'],['Символ','symbol'],['Сигнал','type'],['Цена','price'],['План','plan'],['Движение от базы','pump'],['RVOL','rvol'],['ΔOI 15m¹','oi15'],['OI/ADV','oi_adv'],['Funding 8h','f8h'],['Правила','score'],['Telegram','telegram'],['MFE / MAE / закрытие','outcome']], rows, new Set(['symbol','outcome'])) + '<p class="muted">¹ Binance для сигналов новой методики.</p>';
      const vrRes = await api('macro-rebound').catch(() => null);
      if ($('bots-v-rebound')) {
        if (!Array.isArray(vrRes?.events)) {
          $('bots-v-rebound').textContent = 'Данные V-rebound недоступны';
          return;
        }
        const vrRows = vrRes.events.map(v => ({
          ts: `${dateTime(v.available_at_ms ?? v.ts_ms, {timeZone: 'UTC'})} UTC`,
          symbol: symBtn(v.symbol),
          subtype: v.subtype || '—',
          net: (vrRes.horizons || []).map(h => `${h} ${percent(v.outcomes?.[h]?.estimated_net_pct, 2)}`).join(' · '),
          bounce: v.bounce_pct != null ? percent(v.bounce_pct, 2) : '—',
          reclaim: v.reclaim_ratio != null ? `${fmt(v.reclaim_ratio * 100, 1)}%` : '—',
          spot: v.delta_cvd_spot != null ? fmt(v.delta_cvd_spot, 0) : '—',
          perp: v.delta_cvd_perp != null ? fmt(v.delta_cvd_perp, 0) : '—',
        }));
        $('bots-v-rebound').innerHTML = vrRows.length
          ? table([['Время','ts'],['Символ','symbol'],['Тип','subtype'],['Отскок','bounce'],['Reclaim','reclaim'],['ΔCVD Spot','spot'],['ΔCVD Perp','perp'],['Оценка после расходов','net']], vrRows, new Set(['symbol']))
            + '<p class="muted">Наблюдения V-rebound. Оценка вычитает 0,10% за оборот и измеренный спред. Без спреда оценка отсутствует.</p>'
          : '<div class="empty">Событий V-rebound пока нет</div>';
      }
    } catch (error) {
      $('pump-dump-phases').replaceChildren();
      $('pump-dump-meta').textContent = 'Данные недоступны';
      $('pump-dump-content').innerHTML = `<div class="empty red">Не удалось загрузить детектор: ${esc(error.message)}</div>`;
    }
  }
  let scalpItems = null;
  const scalpFilters = new Set();
  let scalpRequest = 0;
  async function loadScalp() {
    const request = ++scalpRequest;
    try {
      const data = await api('scalp-map');
      if (request !== scalpRequest) return;
      if (!Array.isArray(data?.items) || !data.items.every(item => typeof item?.symbol === 'string')) {
        throw new Error('Некорректный ответ сканера');
      }
      const items = data.items;
      if (JSON.stringify(items) === JSON.stringify(scalpItems)) return;
      scalpItems = items;
      $('symbol-list').replaceChildren(new Option('Пары', ''), ...items.map(item => new Option(item.symbol, item.symbol)));
      const list = $('symbol-list');
      list.value = [...list.options].some(option => option.value === state.symbol) ? state.symbol : '';
      drawScalp();
    } catch (error) {
      if (request !== scalpRequest) return;
      scalpItems = null;
      $('scalp-count').textContent = '';
      updateHtml($('scalp-content'), `<div class="empty red">Сканер недоступен: ${esc(error.message)}</div>`);
    }
  }

  function drawScalp() {
    if (scalpItems === null) return;
    const scope = $('scalp-setup').value;
    const distance = Number($('scalp-distance').value) || Infinity;
    const query = $('scalp-search').value.trim().toUpperCase();
    const freshness = [...scalpFilters];
    const items = scalpItems.filter(item => {
      const geometry = planGeometry(item.setup?.plan);
      const checks = {
        FRESH: geometry.freshness === 'FRESH',
        WATCH: Boolean(item.watch) && !item.setup,
        SNIPER: Boolean(geometry.sniper_confluence),
      };
      const matches = matchesScalpScope(item, scope);
      return matches && (!freshness.length || freshness.some(chip => checks[chip]))
        && (distance === Infinity || (item.zone_distance_atr != null && item.zone_distance_atr <= distance))
        && item.symbol.includes(query);
    });
    $('scalp-count').textContent = `${items.length} / ${scalpItems.length} пар`;
    const open = new Set([...$('scalp-content').querySelectorAll('details[open]')].map(item => item.dataset.symbol));
    const rows = items.map(item => ({
      ...item,
      ...scalpSetupRow(item),
      anomaly: item.latest_anomaly ? `${item.latest_anomaly.kind} · z ${fmt(item.latest_anomaly.z_score, 1)}` : '—',
      next: ({WATCH:'Ждёт закрытия с подтверждением', FORMING:'Условия ещё формируются',
        PENDING:`Ожидает входа ${fmtPrice(item.setup?.plan.entry)}`,IN_TRADE:'Вход зафиксирован'})[item.stage] || '—',
      price: fmtPrice(item.price), rvol: fmt(item.rvol, 2), magnet: fmtPrice(item.top_magnet),
      zone_distance_atr: fmt(item.zone_distance_atr, 2),
      spot_cvd: fmtUsd(item.spot_cvd),
      futures_cvd: fmtUsd(item.futures_cvd),
      oi_delta: fmtUsd(item.oi_delta),
    }));
    if (!rows.length) {
      updateHtml($('scalp-content'), '<div class="empty">Нет пар по выбранным фильтрам</div>');
      return;
    }
    const desktop = table([['Пара','symbol_link'],['Цена','price'],['RVOL','rvol'],['Магнит','magnet'],
      ['Режим','scope'],['Сетап','setup_label'],['Зона','zone'],['Дистанция ATR','zone_distance_atr'],['Стадия','stage'],
      ['Аномалия','anomaly'],['ΔSpot CVD 15m','spot_cvd'],['ΔFutures CVD 15m','futures_cvd'],
      ['ΔOI Binance 15m, USD','oi_delta'],['Что дальше','next']], rows, new Set(['symbol_link']));
    const mobile = rows.map(row => `<article class="scalp-row">
      <div class="scalp-row-main">${row.symbol_link}<b>${esc(row.price)}</b>
        <span>${esc(row.scope)} · ${esc(row.setup_label)}</span><span>${row.zone_distance_atr === '—' ? '—' : `${esc(row.zone_distance_atr)} ATR`}</span>
        ${row.stage ? `<span class="muted">${esc(tradeState(row.stage))}</span>` : ''}
      </div>
      <details data-symbol="${esc(row.symbol)}"${open.has(row.symbol) ? ' open' : ''}>
        <summary>Потоки и зона</summary>
        <dl>${[['Зона', row.zone], ['Аномалия', row.anomaly], ['Что дальше', row.next], ['ΔSpot CVD 15m', row.spot_cvd],
          ['ΔFutures CVD 15m', row.futures_cvd], ['ΔOI Binance 15m', row.oi_delta]]
          .map(([label, value]) => `<dt>${label}</dt><dd>${esc(value)}</dd>`).join('')}</dl>
      </details>
    </article>`).join('');
    updateHtml($('scalp-content'), `<div class="scalp-desktop table-wrap">${desktop}</div><div class="scalp-mobile">${mobile}</div>`);
  }
  const metricsGrid = entries => entries.map(([label, value]) => `<div class="metric-card"><small>${esc(label)}</small><strong>${esc(value)}</strong></div>`).join('');
  const lifecycleMetrics = (x = {}) => [
    ['Допущено', x.admitted], ['Telegram до касания лимита / входа next open',
      x.proven_before_touch == null ? '—' : `${x.proven_before_touch} / ${x.proven_before_touch + (x.proven_late ?? 0)}`], ['Telegram в момент входа или касания и позже', x.proven_late],
    ['Нет касания / входа', x.no_touch_observed], ['Порядок событий неизвестен', x.unknown],
    ...Object.entries({agg_trade_confirmed: 'Цена подтверждена сделкой Binance',
      trade_through_2ticks: 'Проход на два тика', touch_only_ohlc: 'Касание по OHLC',
      next_open_model: 'Модель по открытию', unknown: 'Подтверждение модельного входа неизвестно'})
      .filter(([key]) => key in (x.model_entries_by_evidence ?? {}))
      .map(([key, label]) => [label, x.model_entries_by_evidence[key]]),
    ['VST принял', x.vst_accepted], ['VST исполнил', x.vst_filled],
  ];
  const elapsed = (start, end, bound = false) => {
    if (!Number.isFinite(start) || !Number.isFinite(end)) return '—';
    return `${bound ? '≤ ' : ''}${fmt((end - start) / 1000, 2)} с`;
  };
  function scalpSetupRow(item) {
    const { setup, watch, symbol } = item;
    const zone = setup?.zone || watch?.zone;
    const zoneLabel = zone ? formatZoneLabel(zone) : '—';
    if (setup) {
      const geometry = planGeometry(setup.plan);
      const label = [setup.direction, setupLabel(setup.plan.setup_kind, setup.strategy_id),
        freshnessLabel(geometry.freshness), geometry.sniper_confluence ? 'SNIPER' : ''];
      return { symbol_link: planLink({ symbol, signal_id: setup.signal_id, direction: setup.direction, tf: setup.plan?.structure_tf }),
        scope: 'С планом', setup_label: label.filter(Boolean).join(' · '), zone: zoneLabel };
    }
    if (watch) {
      const label = [watch.direction, 'WATCH', courseScoreText(watch.course_score, watch.score_breakdown), humanRejectReason(watch.reject_reason_ru)];
      return { symbol_link: planLink({ symbol, direction: watch.direction, tf: watch.zone?.structure?.timeframe }),
        scope: 'Наблюдение', setup_label: label.filter(Boolean).join(' · '), zone: zoneLabel };
    }
    return { symbol_link: symBtn(symbol), scope: '—', setup_label: '—', zone: zoneLabel };
  }

  function matchesScalpScope(item, scope) {
    if (scope === 'active') return Boolean(item.setup);
    if (scope === 'watch') return !item.setup && Boolean(item.watch);
    return true;
  }

  const rate = value => value == null ? '—' : percent(value * 100, 1);
  let statsRequest = 0;
  function statsQuery() {
    const filters = new FormData($('stats-filters'));
    const params = new URLSearchParams();
    for (const [key, value] of filters) {
      if (key === 'period') {
        if (value === 'start') params.set('since_start', 'true');
        else if (value !== 'all') params.set('since_ms', Date.now() - Number(value) * 3600000);
      } else if (value.trim()) params.set(key, key === 'symbol' ? normalizeSymbolInput(value) : value);
    }
    return params;
  }

  function showStatsError(error) {
    for (const id of ['stats-lifecycle', 'stats-lifecycle-cohorts', 'cohort-stats', 'cohort-tracks',
      'recent-trades', 'calendar-cohorts', 'session-cohorts', 'diagnostics-rejects', 'failure-matrix', 'vst-stats']) {
      $(id)?.replaceChildren();
    }
    $('equity-empty').hidden = true;
    $('equity-chart').hidden = true;
    $('stats-content').textContent = `Статистика недоступна: ${error.message}`;
  }

  function drawLifecycleStats(data) {
    $('stats-lifecycle').innerHTML = metricsGrid(lifecycleMetrics(data.lifecycle_counts));
    $('stats-lifecycle-cohorts').innerHTML = table([
      ['Версия','logic_version'], ['Стратегия','strategy'], ['ТФ','tf'], ['Профиль','profile_method'],
      ['Вход','entry_mode'], ['Допущено','admitted'], ['Telegram заранее','proven_before_touch'],
      ['Модельный вход','model_filled'], ['VST принял','vst_accepted'], ['VST исполнил','vst_filled'],
    ], (data.lifecycle_cohorts || []).map(x => ({...x, strategy: strategyLabel(x.strategy_id)})));
    const m = data.cohort_summary || {};
    $('cohort-stats').innerHTML = metricsGrid([
      ['Планы', m.plans_total], ['Публикации', m.published_count], ['Входы', m.entered_count],
      ['Ожидают входа', m.pending_count], ['Закрыты без входа', m.no_fill_closed_count], ['Доля входов', rate(m.fill_rate)],
      ['Время до входа, мин', fmt(m.avg_time_to_entry_ms == null ? null : m.avg_time_to_entry_ms / 60000, 1)],
      ['Средний риск', percent(m.avg_risk_pct)], ['Доля прибыльных среди Win/Loss · B', rate(m.win_rate)], ['FLAT · B', m.flat_count],
      ['Ожидание · B, R', fmt(m.expectancy_r, 2)], ['Profit factor · B', fmt(m.profit_factor, 2)],
      ['Просадка · B, R', fmt(m.max_drawdown_r, 2)], ['MFE / MAE, R', `${fmt(m.mfe_r, 2)} / ${fmt(m.mae_r, 2)}`],
    ]);
    const trackRows = Object.entries(m.tracks || {}).map(([track, x]) => ({
      track: track.toUpperCase(), closed: x.closed_count,
      mean_r: fmt(x.expectancy_r, 2),
      tp1: rate(x.tp1_rate), tp2: rate(x.tp2_rate), sl: rate(x.sl_rate), be: rate(x.be_rate),
    }));
    const tc = data.track_c_be_1r || {};
    const tcN = tc.n ?? 0;
    trackRows.push({
      track: 'TRACK_C_BE_1R (BE +1R)',
      closed: tcN,
      mean_r: tc.mean_r != null ? fmt(tc.mean_r, 2) : '—',
      tp1: '—',
      tp2: tcN ? rate((tc.tp2_exits ?? 0) / tcN) : '—',
      sl: tcN ? rate((tc.sl_exits ?? 0) / tcN) : '—',
      be: tcN ? rate((tc.be_exits ?? 0) / tcN) : '—',
    });
    $('cohort-tracks').innerHTML = table(
      [['Трек','track'],['Закрыто','closed'],['Средний R','mean_r'],['TP1','tp1'],['TP2','tp2'],['SL','sl'],['BE','be']],
      trackRows,
    ) + Object.entries(m.missed_by_reason || {}).map(([code, n]) => `<span class="reject-chip">${esc(code)} · ${n}</span>`).join('');
  }

  function drawRejectedStats(data) {
    if (!$('diagnostics-rejects')) return;
    const rd = data.reject_summary || {};
    const topRej = rejectionChips(rd.top_rejections, 8);
    const scope = data.rejects_scope === 'global_unfiltered'
      ? '<p class="muted">Общие отказы движка за скользящее окно. Фильтры сделок к ним не применяются.</p>' : '';
    const metrics = metricsGrid([['Оценок', rd.evaluations], ['Совпадений', rd.matched], ['Отклонено', rd.rejected]]);
    const chips = topRej ? `<div class="reject-chips">${topRej}</div>` : '<div class="empty">Нет данных об отклонениях</div>';
    $('diagnostics-rejects').innerHTML = `${scope}<div class="stats-grid">${metrics}</div>${chips}`;
  }

  function recentTradeVst(vst) {
    const vstParts = [];
    if (vst) {
      const st = tradeState(vst.position_status || vst.state || vst.entry_order_status || '—');
      vstParts.push(`<span>${esc(st)}</span>`);
      if (vst.realized_pnl_usdt != null) {
        const pnl = Number(vst.realized_pnl_usdt);
        vstParts.push(`<b class="${pnl >= 0 ? 'green' : 'red'}">${pnl >= 0 ? '+' : ''}${fmt(pnl, 2)} USDT</b>`);
      }
    }
    const vstBadges = v18BadgesHtml(null, null, vst);
    return (vstParts.length || vstBadges) ? `${vstParts.join(' · ')}${vstBadges}` : '<span class="muted">—</span>';
  }

  function recentTradeRow(x) {
    const modelPnl = x.model_pnl_r == null ? '' : ` · ${fmt(x.model_pnl_r, 2)}R`;
    const vst = x.vst;
    const vstHtml = recentTradeVst(vst);
    const rulesHtml = v18BadgesHtml(x.v18_flags, x.risk_usdt, null, { hideVst: true }) || '<span class="muted">—</span>';
    return {
      ts: x.formed_at_ms ? `${dateTime(x.formed_at_ms, {timeZone: 'UTC', day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit'})} UTC` : '—',
      ver: `<span class="v18-badge ver">v${esc(x.logic_version)}</span>`,
      symbol: planLink({ symbol: x.symbol, signal_id: x.signal_id, direction: x.direction, tf: x.tf }),
      side: `<span class="dir-badge ${x.direction === 'LONG' ? 'long' : 'short'}">${esc(x.direction)}</span> ${esc(x.tf || '')}`,
      rules: rulesHtml,
      fill_rr: x.fill_rr_net == null ? '—' : `${fmt(x.fill_rr_net, 2)}R`,
      plan_rr: x.rr_net == null ? '—' : `${fmt(x.rr_net, 2)}R`,
      model: `${tradeState(x.state)}${modelPnl}`,
      ack_touch: elapsed(x.tg_ack_ms, x.entry_mode === 'next_open' ? x.entered_at_ms : x.first_touch_ms, x.entry_mode !== 'next_open' && x.first_touch_source === 'candle_close_bound'),
      fill_ack: elapsed(x.entered_at_ms, x.tg_ack_ms),
      vst: vstHtml,
    };
  }

  function drawRecentTrades(data) {
    const v = data.bingx_vst || {};
    $('vst-stats').innerHTML = metricsGrid([
      ['Демо-планы', v.plans_total], ['Исполненные входы', v.entered_count],
      ['Открытые позиции', v.open_positions], ['Закрытые позиции', v.positions_closed],
      ['PnL, VST', fmt(v.realized_pnl_usdt, 2)], ['Доля прибыльных', rate(v.win_rate)],
    ]);
    if ($('recent-trades')) {
      const recent = (data.recent_trades || []).map(recentTradeRow);
      $('recent-trades').innerHTML = table(
        [['Время','ts'],['Версия','ver'],['Монета','symbol'],['Сторона / ТФ','side'],['Правила / Риск','rules'],['RR плана','plan_rr'],['RR от входа','fill_rr'],['Модель (от fill)','model'],['ACK → касание / вход','ack_touch'],['fill → ACK','fill_ack'],['BingX VST (демо)','vst']],
        recent,
        new Set(['ver', 'symbol', 'side', 'rules', 'vst']),
      );
    }
  }

  function drawStrategyStats(data) {
    const rows = Object.entries(data.strategies || {}).map(([strategy, x]) => ({
      strategy: strategyLabel(strategy), n: x.n, n_eff: x.n_eff, bounds: `${fmt(x.expectancy_pess, 2)} … ${fmt(x.expectancy_opt, 2)}`,
      ambiguous: rate(x.ambiguous_rate), a: fmt(x.track_a_mean_r, 2), b: fmt(x.track_b_mean_r, 2),
      mae: fmt(x.mae_p85_winners_r, 2), mfe: fmt(x.mfe_median_all_r, 2),
      loser_mfe: fmt(x.mfe_median_losers_r, 2), touch: `${percent(x.touch_only_fill_rate_pct)} (N=${fmt(x.touch_only_fill_sample_count, 0)})`,
      sample: x.sample_label ? `<span class="badge amber">${esc(x.sample_label)}</span>` : '',
    }));
    const cohorts = data.publication_cohorts || {};
    const hasCompleted = rows.some(r => (r.n || 0) > 0);
    const reportStart = data.statistics_since_ms ? `<p>Статистика с ${new Date(data.statistics_since_ms).toLocaleString('ru-RU')}</p>` : '';
    const metrics = metricsGrid([['PUBLISHED', cohorts.PUBLISHED ?? 0],
      ['UNPUBLISHED_15M', cohorts.UNPUBLISHED_15M ?? 0], ['N_eff', data.cohort_summary?.n_eff ?? 0]]);
    $('stats-content').innerHTML = `${reportStart}<div class="stats-grid">${metrics}</div>` + (hasCompleted
      ? table([['Стратегия','strategy'],['N','n'],['N_eff','n_eff'],['Ожидание, R','bounds'],
          ['AMBIGUOUS, %','ambiguous'],['A, R','a'],['B, R','b']], rows) +
        table([['Стратегия','strategy'],['MAE p85 победителей, R','mae'],['MFE медиана, R','mfe'],
          ['MFE медиана убыточных, R','loser_mfe'],['TOUCH_ONLY_FILL, %','touch'],['Выборка','sample']], rows, new Set(['sample']))
      : '<div class="empty">Нет завершённых сделок в выбранной когорте</div>');
  }

  function drawContextStats(data) {
    $('failure-matrix').innerHTML = table(
      [['Стратегия','strategy_id'],['Причина','reason'],['N','n'],['Сделки','links']],
      (data.failure_matrix || []).map(row => ({...row, strategy_id: strategyLabel(row.strategy_id), links: (row.trades || []).map(planLink).join(' · ')})),
      new Set(['links']),
    );
    $('calendar-cohorts').innerHTML = table(
      [['Сессия','session'],['Исходы','n'],['N_eff','n_eff'],['Ожидание, R','bounds'],['AMBIGUOUS, %','ambiguous']],
      Object.entries(data.calendar_cohorts || {}).map(([session, row]) => ({
        session: session === 'WEEKEND' ? 'Выходные' : 'Будни',
        n: row.n, n_eff: row.n_eff, bounds: `${fmt(row.expectancy_pess, 2)} … ${fmt(row.expectancy_opt, 2)}`,
        ambiguous: rate(row.ambiguous_rate),
      })),
    );
    if ($('session-cohorts')) {
      const sessionLabels = {ASIA: 'Asia (00-07 UTC)', LONDON_OPEN: 'London (07-13 UTC)', NY_OPEN: 'NY (13-20 UTC)', OFF_HOURS: 'Off-hours (20-00 UTC)', WEEKEND: 'Weekend (сб-вс)'};
      $('session-cohorts').innerHTML = table(
        [['Сессия UTC','session'],['Исходы','n'],['N_eff','n_eff'],['Ожидание, R','bounds'],['AMBIGUOUS, %','ambiguous']],
        Object.entries(data.session_cohorts || {}).map(([session, row]) => ({
          session: sessionLabels[session] || session,
          n: row.n, n_eff: row.n_eff, bounds: `${fmt(row.expectancy_pess, 2)} … ${fmt(row.expectancy_opt, 2)}`,
          ambiguous: rate(row.ambiguous_rate),
        })),
      );
    }
  }

  function drawEquity(data) {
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

  async function loadStats() {
    const request = ++statsRequest;
    syncUrl({ push: false });
    const params = statsQuery();
    let data;
    try {
      data = await api(`stats?${params}`);
      if (!data?.cohort_summary || !Array.isArray(data.recent_trades) || !Array.isArray(data.equity_curve)) {
        throw new Error('Некорректный ответ статистики');
      }
    } catch (error) {
      if (request !== statsRequest) return;
      showStatsError(error);
      return;
    }
    if (request !== statsRequest) return;
    drawLifecycleStats(data);
    drawRejectedStats(data);
    drawRecentTrades(data);
    drawStrategyStats(data);
    drawContextStats(data);
    drawEquity(data);
  }
  const engineStatusClasses = new Map([['READY', 'ok'], ['OK', 'ok'], ['WARMING', 'warn'], ['DEGRADED', 'warn']]);

  function updateHealthHeader(data) {
    const unavailableColor = data.status === 'degraded' ? C.amber : C.red;
    $('health-dot').style.background = data.ok && data.data_quality_ok ? C.green : unavailableColor;
    $('live-status-bar').title = data.ok ? 'Система · OK (нажмите для деталей)' : 'Система · требуется проверка';
    const engEl = $('engine-status');
    if (engEl) {
      const st = String(data.lifecycle_state || data.status || 'UNKNOWN').toUpperCase();
      engEl.textContent = st;
      engEl.className = `status-pill ${engineStatusClasses.get(st) ?? 'err'}`;
    }
    const lagEl = $('lag-status');
    if (lagEl) {
      const p95 = data.loop_lag_p95_ms != null ? `${fmt(data.loop_lag_p95_ms, 0)}ms` : '—';
      const age = data.binance_trade_age_ms != null ? `${fmt(data.binance_trade_age_ms / 1000, 1)}s` : '—';
      lagEl.textContent = `lag ${p95} · ${age}`;
    }
  }

  function dataQualityLabel(ok) {
    if (ok == null) return 'нет фида';
    return ok ? 'OK' : 'проверить';
  }

  function telegramIntegrationStatus(telegram, errors) {
    if (!telegram.enabled) return 'выключен';
    const followup = telegram.trade_followup_enabled ? 'включено' : 'выключено';
    return `Сопровождение ${followup} · ошибки опроса ${errors ?? '—'}`;
  }

  function vstIntegrationStatus(vst, mode) {
    if (mode === 'paused') return 'Модель · авто-VST на паузе';
    if (vst.authenticated) {
      const positions = vst.open_positions_count ?? vst.open_positions ?? '—';
      const orders = vst.open_orders_count ?? vst.open_orders ?? '—';
      return `Сверка ${dateTime(vst.last_reconcile_ms)} · позиции ${positions} · открытые ордера ${orders}`;
    }
    return vst.enabled ? 'Ожидание авторизации' : 'Ключи VST недоступны или интеграция выключена';
  }

  function renderIntegrationHealth(data) {
    const integrations = data.integrations || {};
    const tg = integrations.telegram || {}, vst = integrations.bingx_vst || {};
    const macro = integrations.macro || {}, hl = integrations.hyperliquid || {};
    const runtime = Object.entries(data.runtime_errors || {}).map(([name, count]) => `${name}: ${count}`).join(' · ');
    $('integration-health').innerHTML = table([['Проверка','name'],['Состояние','status']], [
      {name:'Telegram',status:telegramIntegrationStatus(tg, data.tg_poll_errors)},
      {name:'BingX VST',status:vstIntegrationStatus(vst, data.vst_mode)},
      {name:'Universe',status:`Course ${data.universe?.course_core_count ?? 0} · Radar ${data.universe?.pump_dump_radar_count ?? 0} · Hot ${data.universe?.hot_tracked_count ?? 0}`},
      {name:'Макро',status:`Недоступно источников: ${(macro.unavailable_metrics || []).length} · ошибок: ${macro.feed_errors ?? 0}`},
      {name:'Hyperliquid (киты/позиции)',status:hl.public_info_available ? `Активен · кошельков ${hl.cached_wallets ?? hl.last_batch_successful_wallets ?? 0}/${hl.configured_wallets ?? 0} · позиций ${hl.positions_in_snapshot ?? 0} · ошибки ${hl.last_batch_failed_wallets ?? 0}` : 'Позиции не активны / отключены'},
      {name:'Ошибки сервиса',status:runtime || 'Нет с запуска'},
    ]);
  }

  function renderHealthDetails(data, exchangeData) {
    const entries = [['Состояние', data.lifecycle_state || data.status], ['API',data.status], ['Engine PID',data.engine_pid], ['Delivery PID',data.delivery_pid],
      ['Engine RSS / PSS MiB', `${data.engine_rss_bytes == null ? '—' : fmt(data.engine_rss_bytes/1048576,1)} / ${data.engine_pss_bytes == null ? '—' : fmt(data.engine_pss_bytes/1048576,1)}`],
      ['Engine CPU / MainThread', `${data.engine_cpu_pct == null ? '—' : fmt(data.engine_cpu_pct,1)}% / ${data.engine_main_thread_cpu_pct == null ? '—' : fmt(data.engine_main_thread_cpu_pct,1)}%`],
      ['Engine Threads', fmt(data.engine_threads, 0)],
      ['Loop lag p95 / max, ms', `${fmt(data.loop_lag_p95_ms, 0)} / ${fmt(data.loop_lag_max_ms, 0)}`],
      ['Delivery RSS MiB', data.delivery_rss_bytes == null ? '—' : fmt(data.delivery_rss_bytes/1048576,1)],
      ['Пропущенные события',data.queue_drops_total], ['Возраст Parquet, с',fmt(data.watchdog?.parquet_flush_age_ms / 1000,1)], ['VST snapshots',data.watchdog?.vst_snapshots],['Данные',dataQualityLabel(data.data_quality_ok)],['Аптайм, ч',fmt(data.uptime_sec/3600,2)],['Свежие тикеры',`${data.fresh_tickers ?? data.ready_core_count ?? 0} / ${data.symbols_loaded ?? 0}`],['Последняя сделка Binance, с',data.binance_trade_age_ms == null ? '—' : fmt(data.binance_trade_age_ms/1000,1)],['WS lag, ms',fmt(data.ws_lag_ms ?? data.ws_latency_ms ?? data.latest_ws_delay_ms,0)],['WS decode errors',fmt(data.ws_decode_errors ?? data.decode_errors,0)],['SQLite WAL',data.sqlite_wal?.mode],['WAL bytes',fmt(data.sqlite_wal?.wal_bytes,0)],['Parquet files',fmt(data.parquet?.files,0)],['WS reconnects',fmt(data.ws_reconnects,0)]];
    const bingxBooks = data.bingx_books;
    if (bingxBooks) {
      entries.push(['Стаканы BingX (канарейка)', `${bingxBooks.canary_subscribed ?? bingxBooks.subscribed} / ${bingxBooks.canary_target ?? 3}`],
        ['Стаканы BingX · покрытие CORE', `${bingxBooks.subscribed} / ${bingxBooks.core}`],
        ['Стаканы BingX · исправные подписки', `${bingxBooks.healthy} / ${bingxBooks.subscribed}`]);
    }
    for (const [queue, count] of Object.entries(data.queue_drops_by_queue || {})) {
      entries.push([`Пропуски · ${queue}`, fmt(count, 0)]);
    }
    const watchdog = data.watchdog || {};
    entries.push(['Пропуски 1m BTC / ETH / SOL', ['BTCUSDT','ETHUSDT','SOLUSDT']
      .map(symbol => fmt(watchdog.anchor_missing_1m?.[symbol], 0)).join(' / ')],
      ['Telegram · исход неизвестен (вся история)', watchdog.outbox_ambiguous],
      ['Telegram · нет маршрута (вся история)', watchdog.outbox_route_unavailable],
      ['Course · проверки с пропуском 1m', data.course_global_data_gaps?.['1m'] ?? 0],
      ['Course · уникальные пары монета / минута', data.course_1m_gap_observations?.symbol_minutes ?? 0],
      ['Course · запросы восстановления', data.course_1m_gap_observations?.repair_requests ?? 0],
      ['Зависшие PENDING', watchdog.stuck_pending], ['Модель / VST >15 bps', watchdog.vst_divergences],
      ['Δ WAL / снимки VST', `${fmt(watchdog.delta?.wal_bytes, 0)} / ${fmt(watchdog.delta?.vst_snapshots, 0)}`]);
    $('health-content').innerHTML=entries.map(([label,value])=>`<div class="metric-card"><small>${esc(label)}</small><strong>${esc(value)}</strong></div>`).join('');
    const venues = Object.entries(exchangeData.venues || {}).map(([venue, entry]) => ({
      venue, markets: fmt(entry.markets, 0),
      data: Object.values(entry.received || {}).some(x => x > 0) ? 'Получены' : 'Ожидание',
      oi: fmt(entry.received?.oi, 0),
      liquidations: entry.liquidations_supported ? fmt(entry.received?.liquidation_events ?? 0, 0) : 'Не поддерживаются',
      limited: fmt(entry.http_429, 0),
    }));
    renderIntegrationHealth(data);
    $('venues-content').innerHTML = table([['Биржа','venue'],['Рынки','markets'],['Данные с запуска','data'],['Срезы OI','oi'],['События ликвидации','liquidations'],['HTTP 429','limited']], venues);
  }

  async function loadHealth() {
    const [data, exchangeData] = await Promise.all([api('health'), state.tab === 'system' ? api('market-venues') : {}]);
    liquidationHistoryAvailable = data.liquidation_history === true;
    refreshLiquidationHistory();
    updateHealthHeader(data);
    if (state.tab !== 'system') return;
    renderHealthDetails(data, exchangeData);
  }
  async function loadMacro() {
    try {
      const data = await api('macro');
      if (!data?.metrics || typeof data.metrics !== 'object' || Array.isArray(data.metrics)) {
        throw new Error('Некорректный ответ макро');
      }
      const m = data.metrics;
      const metrics = ['US10Y', 'DXY', 'USDJPY', 'Gold', 'Oil', 'Nasdaq', 'VIX'];
      const event = data.calendar;
      const label = event?.event_name
        ? [event.event_name, event.ts_ms && `${timeWithMinutes.format(event.ts_ms)} UTC`, event.impact].filter(Boolean).join(' · ')
        : 'календарь —';
      $('macro-line').innerHTML = metrics.map(key => `<span>${key} ${fmt(m[key], 2)}</span>`).join('')
        + `<span>${esc(label)}</span>`;
      $('macro-line').classList.toggle('amber-text', Boolean(data.macro_window && ['High', 'Medium'].includes(event?.impact)));
    } catch (error) {
      $('macro-line').textContent = `Макро недоступно: ${error.message}`;
      $('macro-line').classList.remove('amber-text');
    }
  }

  async function activateTab(tab, { push = true } = {}) {
    state.tab=tab;
    if (tab !== 'scanner') funnelController?.abort();
    syncUrl({ push });
    connectWs();
    document.querySelectorAll('.tabs button').forEach(b=>b.classList.toggle('active',b.dataset.tab===tab));
    document.querySelectorAll('.view').forEach(v=>v.classList.toggle('active',v.id===`view-${tab}`));
    try {
      if(tab==='terminal') await loadCoin();
      if(tab==='scanner') await Promise.all([loadScalp(), loadFunnel(), loadAnomalies()]);
      if(tab==='bots') await loadPumpDump();
      if(tab==='diagnostics') await loadStats();
      if(tab==='system') await loadHealth();
    } catch(error) { console.error(error); }
  }
  let marketWs = null;
  let marketSubscription = '';
  function isCurrentMarketUpdate(data) {
    return data.type === 'market_update' && state.charts && state.coin?.symbol === state.symbol
      && state.coin.source_venue === 'binanceusdm' && state.coin.timeframe === state.tf && data.candles;
  }

  function applyStreamQuote(data) {
    const quote = (data.prices || []).find(x=>x.symbol===state.symbol);
    if (quote?.price != null && quote.price_ts_ms != null
        && data.as_of_ms - quote.price_ts_ms >= 0 && data.as_of_ms - quote.price_ts_ms <= 12_000
        && quote.price_ts_ms >= (state.coin.price_ts_ms || 0)) {
      const coin = state.coin;
      const oldPrice = coin.price;
      coin.price = quote.price;
      coin.price_ts_ms = quote.price_ts_ms;
      coin.price_source = 'binance_ticker';
      setChartQuote(state.charts, quote.price);
      scheduleChartLabels(state.charts);
      renderQuote(coin);
      const priceEl = $('coin-telemetry-price');
      if (priceEl) priceEl.textContent = fmtTickPrice(quote.price, coin.tick_size);
      if (oldPrice !== coin.price && (coin.zones || []).some(zone =>
        zoneVisible(zone, oldPrice) !== zoneVisible(zone, coin.price) ||
        zoneLinePrice(zone, oldPrice) !== zoneLinePrice(zone, coin.price))) {
        drawZoneLines(coin);
        drawZoneList(coin);
      }
    }
  }

  function applyStreamCandle(data) {
    const candle = data.candles.find(x => x.symbol === state.symbol && x.timeframe === state.tf);
    if (!candle) return;
    const time = Math.floor(candle.ts_ms / 1000);
    const main = state.charts.main;
    const provisional = candle.bar_status !== 'final';
    const current = candle.ts_ms <= data.as_of_ms && data.as_of_ms < candle.ts_ms + widths[state.tf] * 1000;
    if (time >= state.charts.lastBarTime && (!provisional || (current && time > state.charts.lastFinalTime))) {
      if (!provisional) state.charts.lastFinalTime = time;
      main.update({time,open:candle.open,high:candle.high,low:candle.low,close:candle.close});
      const volumePoint = candleVolumePoint(candle);
      if (volumePoint) state.charts.volume.update(volumePoint);
      if (time > state.charts.lastBarTime) state.charts.barTimes.push(time);
      state.charts.lastBarTime = time;
    }
  }

  function connectWs() {
    const subscription = new URLSearchParams({symbol: state.symbol, tf: state.tf}).toString();
    if (marketWs && marketSubscription === subscription && marketWs.readyState < WebSocket.CLOSING) return;
    const previous = marketWs;
    const ws = new WebSocket(`${location.protocol==='https:'?'wss':'ws'}://${location.host}/ws/live?${subscription}`);
    marketWs = ws;
    marketSubscription = subscription;
    setWsStatus(false);
    if (previous) previous.close();
    ws.onopen = () => {
      if (marketWs !== ws) return;
      setWsStatus(true);
    };
    ws.onerror = () => {
      if (marketWs !== ws) return;
      setWsStatus(false);
    };
    ws.onmessage = event => {
      if (marketWs !== ws || state.tab !== 'terminal') return;
      const data = JSON.parse(event.data);
      setWsStatus(true);
      if (!isCurrentMarketUpdate(data)) return;
      applyStreamQuote(data);
      if (data.timeframe_context) drawTimeframeContext(data.timeframe_context);
      applyStreamCandle(data);
    };
    ws.onclose = () => {
      if (marketWs !== ws) return;
      marketWs = null;
      setWsStatus(false);
      setTimeout(connectWs, 3000);
    };
  }
  $('live-status-bar').addEventListener('click', () => activateTab('system'));
  $('chart-png').addEventListener('click', () => {
    const canvas = state.charts?.price.takeScreenshot(true, false);
    if (!canvas) return;
    const overlay = $('chart-levels');
    const bounds = overlay.getBoundingClientRect();
    const ctx = canvas.getContext('2d');
    ctx.save();
    ctx.scale(canvas.width / bounds.width, canvas.height / bounds.height);
    for (const bar of overlay.querySelectorAll('.profile-bar i')) {
      const rect = bar.getBoundingClientRect();
      const color = getComputedStyle(bar).getPropertyValue('--level').trim();
      const x = rect.left - bounds.left, y = rect.top - bounds.top;
      ctx.fillStyle = ctx.strokeStyle = color;
      if (bar.classList.contains('fact')) ctx.fillRect(x, y, rect.width, rect.height);
      else {
        ctx.setLineDash([2, 2]);
        ctx.strokeRect(x, y, rect.width, rect.height);
        ctx.setLineDash([]);
      }
    }
    for (const tag of overlay.querySelectorAll('.price-tag')) {
      const rect = tag.getBoundingClientRect(), style = getComputedStyle(tag);
      const x = rect.left - bounds.left, y = rect.top - bounds.top;
      ctx.fillStyle = style.backgroundColor;
      ctx.strokeStyle = style.borderColor;
      ctx.fillRect(x, y, rect.width, rect.height);
      ctx.strokeRect(x, y, rect.width, rect.height);
      ctx.fillStyle = style.color;
      ctx.font = `${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
      ctx.textBaseline = 'middle';
      ctx.fillText(tag.textContent, x + 5, y + rect.height / 2);
    }
    ctx.restore();
    const link = document.createElement('a');
    link.download = `${state.symbol}-${state.tf}.png`;
    link.href = canvas.toDataURL('image/png');
    link.click();
  });
  setInterval(refreshCountdown, 1000);
  document.querySelectorAll('.tabs button').forEach(button=>button.addEventListener('click',()=>runUi(() => activateTab(button.dataset.tab))));
  $('load-symbol').addEventListener('click', () => runUi(() => selectSymbol($('symbol-input').value, { openAnalytics: true })));
  $('symbol-input').addEventListener('keydown', event => {
    if (event.key === 'Enter') {
      event.preventDefault();
      runUi(() => selectSymbol(event.target.value, { openAnalytics: true }));
    }
  });
  $('symbol-list').addEventListener('change', event => {
    const symbol = event.target.value;
    if (symbol) runUi(() => selectSymbol(symbol, { openAnalytics: true }));
  });
  $('timeframe').addEventListener('change', event => {
    state.tf = event.target.value;
    state.signalId = null;
    syncUrl({ push: true });
    runUi(() => loadCoin());
  });
  document.querySelectorAll('[data-direction]').forEach(button => button.addEventListener('click', () => {
    state.signalId = null;
    state.selectedZoneId = null;
    state.direction = button.dataset.direction;
    syncChartControls();
    syncUrl({ push: true });
    runUi(() => loadCoin());
  }));
  $('show-magnets').addEventListener('change', event => {
    state.structureMagnets = event.target.checked;
    if (state.coin) drawZoneLines(state.coin);
  });
  $('terminal-journal').addEventListener('click', event => {
    const button = event.target.closest('#review-trade');
    if (!button || !state.coin) return;
    state.reviewedSignalId = button.dataset.signalId;
    drawCoin(state.coin, { preserveViewport: true });
  });
  $('liquidation-history').addEventListener('change', () => {
    if (!state.coin) return;
    if (heatEnabled()) {
      state.flowMode = 'liquidations';
      $('flow-mode').value = state.flowMode;
    }
    drawCoin(state.coin, { preserveViewport: true });
    if (heatEnabled()) showHistoryWindow(state.charts);
  });
  for (const id of ['heat-hl', 'heat-cex']) {
    $(id).addEventListener('change', () => { if (state.coin) drawZoneLines(state.coin); });
  }
  $('chart-mode').addEventListener('change', event => setChartMode(event.target.value));
  $('flow-mode').addEventListener('change', event => {
    state.flowMode = event.target.value;
    if (state.coin) drawCoin(state.coin, { preserveViewport: true });
  });
  $('all-zones').addEventListener('change',event=>{state.allZones=event.target.checked;if(state.coin)drawZoneLines(state.coin);});
  $('reset-chart-scale').addEventListener('click', () => {
    if (!state.charts || !state.coin) return;
    state.charts.fitPlan = false;
    state.charts.main.priceScale('right').applyOptions({ autoScale: true });
    resetChartRange(state.charts, state.tf);
    drawZoneLines(state.coin);
  });
  $('fit-chart-plan').addEventListener('click', () => {
    if (!state.charts || !state.coin) return;
    state.charts.fitPlan = true;
    state.charts.main.priceScale('right').applyOptions({ autoScale: true });
    drawZoneLines(state.coin);
  });
  $('scale-mode-btn')?.addEventListener('click', () => {
    state.logScale = !state.logScale;
    const btn = $('scale-mode-btn');
    btn.textContent = state.logScale ? 'Linear' : 'Log';
    btn.setAttribute('aria-pressed', String(state.logScale));
    if (state.charts?.main) {
      state.charts.main.priceScale('right').applyOptions({ mode: state.logScale ? 1 : 0 });
      scheduleChartLabels(state.charts);
    }
  });
  $('zone-tier-filter')?.addEventListener('click', (ev) => {
    const btn = ev.target.closest('[data-zone-tier]');
    if (!btn) return;
    state.zoneTierFilter = btn.dataset.zoneTier || 'all';
    for (const child of $('zone-tier-filter').querySelectorAll('[data-zone-tier]')) {
      child.setAttribute('aria-pressed', String(child === btn));
    }
    if (state.coin) drawZoneList(state.coin);
  });
  $('events-toggle').addEventListener('click', async () => {
    const section = $('scanner-anomalies');
    section.open = true;
    await activateTab('scanner');
    section.scrollIntoView({block: 'nearest'});
  });
  $('anomaly-filter').addEventListener('change',loadAnomalies);
  $('stats-filters').addEventListener('submit', event => {
    event.preventDefault();
    loadStats().catch(error => { $('stats-content').textContent = error.message; });
  });
  $('stats-filters').addEventListener('change', () => {
    loadStats().catch(error => { $('stats-content').textContent = error.message; });
  });
  $('scalp-setup').addEventListener('change', drawScalp);
  $('scalp-distance').addEventListener('change', drawScalp);
  $('scalp-search').addEventListener('input', drawScalp);
  $('scalp-chips').addEventListener('click', event => {
    const chip = event.target.closest('[data-setup-chip]');
    if (!chip) return;
    const key = chip.dataset.setupChip;
    if (scalpFilters.has(key)) scalpFilters.delete(key);
    else scalpFilters.add(key);
    chip.setAttribute('aria-pressed', String(scalpFilters.has(key)));
    drawScalp();
  });
  $('scenario-strip').addEventListener('click', event => {
    if (!event.target.closest('#scenario-more')) return;
    $('terminal-scenario').open = true;
    const detail = $('scenario-detail');
    detail.focus({ preventScroll: true });
    detail.scrollIntoView({ behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
  });
  document.addEventListener('click', event => {
    const copy = event.target.closest('[data-copy-level]');
    if (copy) {
      if (navigator.clipboard) navigator.clipboard.writeText(copy.dataset.copyLevel).then(() => {
        copy.setAttribute('aria-label', 'Скопировано');
      }).catch(() => {});
      return;
    }
    const btn = event.target.closest('[data-open-symbol]');
    if (btn) runUi(() => selectSymbol(btn.dataset.openSymbol, {
      openAnalytics: true, signalId: btn.dataset.signalId, direction: btn.dataset.signalDirection, tf: btn.dataset.signalTf,
    }));
  });
  async function start() {
    window.addEventListener('popstate', () => runUi(restoreUrl));
    const view = restoreUrl();
    await Promise.allSettled([view, loadMacro(), ...(state.tab === 'system' ? [] : [loadHealth()]),
      ...(state.tab === 'scanner' ? [] : [loadScalp()])]);
  }
  runUi(start);
  setInterval(loadMacro, 60000);
  setInterval(() => { setPriceStatus(); refreshCountdown(); }, 1000);
  setInterval(()=>{
    if (state.tab === 'terminal' && !document.hidden && !coinPending) {
      runUi(() => loadCoin({ silent: true, preserveViewport: true }));
    }
    if (state.tab === 'bots') runUi(loadPumpDump);
    if (state.tab === 'scanner') {
      for (const update of [loadScalp, loadFunnel, loadAnomalies]) runUi(update);
    }
    runUi(loadHealth);
    refreshCountdown();
  },30000);
})();
