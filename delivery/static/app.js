(() => {
  'use strict';
  const C = { bg: '#0B111B', card: '#131B29', border: '#1E293B', text: '#E6EDF7', muted: '#8A99B2', green: '#10B981', red: '#EF4444', amber: '#F59E0B', blue: '#3B82F6' };
  const $ = (id) => document.getElementById(id);
  const state = { symbol: 'BTCUSDT', tf: '15m', direction: 'LONG', tab: 'analytics', coin: null, charts: null, allZones: false };
  const SCREENER_TOKEN_KEY = 'edgehunter.screenerWriteToken';
  const esc = (value) => String(value ?? '—').replace(/[&<>"']/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]));
  const fmt = (value, digits = 4) => value === null || value === undefined || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('ru-RU', { maximumFractionDigits: digits });
  const fetchJson = async (url) => { const r = await fetch(url); if (!r.ok) throw new Error(`${r.status} ${r.statusText}`); return r.json(); };
  const api = (name) => fetchJson(`/api/${name}`);

  function makeChart(node, height) {
    if (!window.LightweightCharts) return null;
    const chart = LightweightCharts.createChart(node, {
      height, autoSize: true, attributionLogo: true,
      layout: { background: { type: 'solid', color: C.card }, textColor: C.muted, fontFamily: 'Inter,system-ui,sans-serif' },
      grid: { vertLines: { color: C.border }, horzLines: { color: C.border } },
      rightPriceScale: { borderColor: C.border }, timeScale: { borderColor: C.border, timeVisible: true, secondsVisible: false },
      crosshair: { vertLine: { color: C.muted }, horzLine: { color: C.muted } },
    });
    return chart;
  }

  function initializeCharts() {
    if (state.charts || !window.LightweightCharts) return;
    const price = makeChart($('price-chart'), 370);
    const oi = makeChart($('oi-chart'), 100);
    const cvd = makeChart($('cvd-chart'), 100);
    if (!price || !oi || !cvd) return;
    const main = price.addSeries(LightweightCharts.CandlestickSeries, {
      upColor: C.green, downColor: C.red, borderVisible: false, wickUpColor: C.green, wickDownColor: C.red,
    });
    const oiLine = oi.addSeries(LightweightCharts.LineSeries, { color: C.blue, lineWidth: 2, priceLineVisible: false });
    const spot = cvd.addSeries(LightweightCharts.LineSeries, { color: C.green, lineWidth: 2, priceLineVisible: false });
    const futures = cvd.addSeries(LightweightCharts.LineSeries, { color: C.blue, lineWidth: 2, priceLineVisible: false });
    price.timeScale().subscribeVisibleLogicalRangeChange(range => { if (range) { oi.timeScale().setVisibleLogicalRange(range); cvd.timeScale().setVisibleLogicalRange(range); } });
    state.charts = { price, oi, cvd, main, oiLine, spot, futures, zoneLines: [] };
    new ResizeObserver(() => { price.timeScale().fitContent(); }).observe($('price-chart'));
  }

  async function loadCoin() {
    state.symbol = $('symbol-input').value.trim().toUpperCase() || state.symbol;
    state.tf = $('timeframe').value;
    $('coin-title').textContent = state.symbol;
    $('quote-meta').textContent = 'Запрос данных…';
    try {
      const data = await fetchJson(`/api/coin?symbol=${encodeURIComponent(state.symbol)}&tf=${encodeURIComponent(state.tf)}&direction=${state.direction}`);
      state.coin = data;
      drawCoin(data);
      $('quote-meta').textContent = `${fmt(data.price)} · as_of ${new Date(data.as_of_ms).toLocaleTimeString('ru-RU')} · ${data.timeframe}`;
    } catch (error) {
      $('quote-meta').textContent = `Нет данных: ${error.message}`;
    }
  }

  function drawCoin(data) {
    initializeCharts();
    const ch = state.charts;
    if (ch) {
      const bars = (data.candles || []).map(b => ({ time: Math.floor(b.ts_ms / 1000), open: b.open, high: b.high, low: b.low, close: b.close }));
      ch.main.setData(bars);
      const flows = data.flows || [];
      ch.oiLine.setData(flows.filter(x => x.oi_usd !== null).map(x => ({ time: Math.floor(x.ts_ms / 1000), value: x.oi_usd })));
      ch.spot.setData(flows.filter(x => x.spot_cvd !== null).map(x => ({ time: Math.floor(x.ts_ms / 1000), value: x.spot_cvd })));
      ch.futures.setData(flows.filter(x => x.futures_cvd !== null).map(x => ({ time: Math.floor(x.ts_ms / 1000), value: x.futures_cvd })));
      ch.zoneLines.forEach(line => { try { ch.main.removePriceLine(line); } catch (_) {} });
      ch.zoneLines = [];
      const zoneRows = data.zones || [];
      const activeZones = state.allZones ? zoneRows : zoneRows.slice(0, 1);
      activeZones.forEach((zone, i) => {
        const price = (zone.low + zone.high) / 2;
        if (Number.isFinite(price)) ch.zoneLines.push(ch.main.createPriceLine({ price, color: i === 0 ? C.blue : C.muted, lineWidth: 1, lineStyle: 2, axisLabelVisible: true, title: `Зона ${i + 1}` }));
      });
      const plan = data.scenario?.plan;
      if (plan) [[plan.entry, C.blue, 'Entry'], [plan.sl, C.red, 'SL'], [plan.tp1, C.green, 'TP1'], [plan.tp2, C.green, 'TP2']].forEach(([price, color, title]) => {
        if (price !== null && Number.isFinite(price)) ch.zoneLines.push(ch.main.createPriceLine({ price, color, lineWidth: 1, axisLabelVisible: true, title }));
      });
      ch.price.timeScale().fitContent(); ch.oi.timeScale().fitContent(); ch.cvd.timeScale().fitContent();
    }
    $('zone-count').textContent = `${(data.zones || []).length} зон`;
    $('zones-list').replaceChildren(...(data.zones || []).map(zone => {
      const row = document.createElement('div'); row.className = 'zone-row';
      row.innerHTML = `<div><span class="price-range">${fmt(zone.low)} – ${fmt(zone.high)}</span><span class="tag">${esc((zone.sources || []).join(', '))}</span><span class="tag">${esc((zone.tags || []).join(' · '))}</span></div><span class="zone-score">${fmt(zone.score, 2)}</span><span class="muted">×${esc(zone.touches)}</span>`;
      return row;
    }));
    drawScenario(data.scenario, data.checklist, data.scenario_direction);
    drawLiquidation(data.liquidation);
    $('post-impulse').textContent = data.post_impulse ? JSON.stringify(data.post_impulse) : 'Недостаточно данных для аналогов';
  }

  function drawScenario(scenario, checks, direction) {
    const plan = scenario?.plan;
    $('scenario-state').textContent = plan ? `${direction} · ${plan.strategy_id}` : 'Нет валидного плана';
    $('scenario-state').className = `badge ${plan ? 'blue' : 'amber'}`;
    if (!plan) {
      const reject = scenario?.reject_reason_ru || 'Нет подтверждённого сценария';
      $('scenario-body').textContent = `${reject} · чеклист: ${Object.entries(checks || {}).map(([k,v]) => `${k} ${v ? '✓' : '—'}`).join(' / ')}`;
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
      const factWidth = 100 * (factByPrice.get(key) || 0) / max;
      const cexWidth = 100 * (cexByPrice.get(key) || 0) / max;
      row.innerHTML = `<span class="price-range">${fmt(bin.price)}</span><div class="liq-track"><i class="liq-layer fact" style="width:${factWidth}%"></i><i class="liq-layer cex" style="width:${cexWidth}%"></i></div>`;
      return row;
    }));
    $('magnet-summary').textContent = `↑ ${fmt(liq?.top_magnet?.price)} · ↓ ${fmt(liq?.bottom_magnet?.price)} · Cascade ${fmt(liq?.cascade_threshold)}`;
  }

  function table(headers, rows) {
    if (!rows.length) return '<div class="empty">Пока нет данных</div>';
    return `<table><thead><tr>${headers.map(h => `<th>${esc(h[0])}</th>`).join('')}</tr></thead><tbody>${rows.map(row => `<tr>${headers.map(([label,key]) => `<td data-label="${esc(label)}">${esc(row[key])}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
  }

  async function loadFunnel() {
    const data = await api('funnel');
    $('funnel-content').replaceChildren(...Object.entries(data.stages || {}).map(([stage, rows]) => {
      const section = document.createElement('article'); section.className = 'stage';
      section.innerHTML = `<h2>${esc(stage)} <span class="badge">${rows.length}</span></h2>${rows.length ? rows.slice(0, 20).map(x => `<div class="signal-card"><strong>${esc(x.symbol)} · ${esc(x.strategy_id)}</strong><span class="price-range">${fmt(x.entry_price)} / SL ${fmt(x.sl_price)} / TP ${fmt(x.tp1_price)}</span><span class="muted">${esc(x.reject_reason_ru || x.direction || '')}</span></div>`).join('') : '<div class="empty">Нет сигналов</div>'}`;
      return section;
    }));
  }

  async function loadAnomalies() {
    const data = await fetchJson(`/api/anomalies?filter=${$('anomaly-filter').value}`);
    $('anomaly-content').innerHTML = table([['Время','ts_ms'],['Символ','symbol'],['Событие','kind'],['Z','z_score'],['Уровень','near_zone_label'],['Зона','near_zone_id']], (data.items||[]).map(x => ({...x,ts_ms:new Date(x.ts_ms).toLocaleString('ru-RU')})));
  }
  async function loadScalp() {
    const data = await api('scalp-map');
    $('scalp-content').innerHTML = table([['Пара','symbol'],['Цена','price'],['Дистанция ATR','zone_distance_atr'],['Spot CVD','spot_cvd'],['Futures CVD','futures_cvd'],['ΔOI','oi_delta'],['Стадия','stage']], data.items||[]);
    const list = $('symbol-list'); const old = state.symbol;
    list.replaceChildren(...(data.items||[]).map(item => { const option = document.createElement('option'); option.value = item.symbol; option.textContent = item.symbol; option.selected = item.symbol === old; return option; }));
  }
  async function loadLiq() {
    const data = await fetchJson(`/api/liquidations?symbol=${encodeURIComponent(state.symbol)}`);
    $('liq-detail-title').textContent = data.symbol;
    $('liq-content').innerHTML = `<div class="stats-grid"><div class="metric-card"><small>Верхний магнит ↑</small><strong>${fmt(data.top_magnet?.price)}</strong></div><div class="metric-card"><small>Нижний магнит ↓</small><strong>${fmt(data.bottom_magnet?.price)}</strong></div><div class="metric-card"><small>Cascade Trigger</small><strong>${fmt(data.cascade_threshold)}</strong></div><div class="metric-card"><small>Корзины</small><strong>${(data.bins||[]).length}</strong></div></div>`;
    drawLiquidation(data);
  }
  async function loadStats() {
    const data = await api('stats');
    const rows = Object.entries(data.strategies||{}).map(([strategy,x]) => ({strategy,n:x.n,a:x.track_a_mean_r,b:x.track_b_mean_r,ci:(x.bca_95_ci||[]).map(v=>fmt(v,3)).join(' – '),p:x.p_value,status:x.status,whip:x.be_whipsaw_rate}));
    $('stats-content').innerHTML = table([['Стратегия','strategy'],['N','n'],['A mean R','a'],['B mean R','b'],['BCa 95%','ci'],['p-value','p'],['Вывод','status'],['BE Whipsaw','whip']], rows);
    const curve = data.equity_curve||[];
    const block=document.createElement('div');block.className='equity-row';block.innerHTML=curve.slice(-60).map(x=>`<div class="equity-point">${fmt(x.r_cumulative,2)}R</div>`).join('');$('stats-content').append(block);
  }
  async function loadHealth() {
    const data = await api('health');
    $('health-dot').style.background = data.ok ? C.green : C.red;
    const entries = [['API',data.status],['Данные',data.data_quality_ok === null?'нет фида':data.data_quality_ok?'OK':'проверить'],['RSS MiB',fmt(data.rss_bytes/1048576,1)],['Аптайм, ч',fmt(data.uptime_seconds/3600,2)],['WS lag, ms',fmt(data.ws_lag_ms)],['WS decode errors',fmt(data.ws_decode_errors)],['SQLite WAL',data.sqlite_wal?.mode],['WAL bytes',data.sqlite_wal?.wal_bytes],['Parquet files',data.parquet?.files],['NRestarts',data.NRestarts]];
    $('health-content').innerHTML=entries.map(([label,value])=>`<div class="metric-card"><small>${esc(label)}</small><strong>${esc(value)}</strong></div>`).join('');
  }
  function renderGridPreset(p) {
    if(!p) return '—';
    return `Lower–Upper ${fmt(p.grid_lower)}–${fmt(p.grid_upper)} · SL ${fmt(p.grid_sl_lower)}–${fmt(p.grid_sl_upper)} · Step ${fmt(p.step_pct,2)}% · ${fmt(p.levels,0)} levels · Lev ${fmt(p.recommended_max_leverage,0)}x · Min ${fmt(p.grid_min_deposit_usdt,2)} USDT`;
  }
  function renderDcaPreset(p) {
    if(!p) return '—';
    return `Step ${fmt(p.step_pct,2)}% · TP ${fmt(p.tp_pct,2)}% · Mult ${fmt(p.multiplier,2)}x · Adds ${fmt(p.max_additions,0)} · Lev ${fmt(p.recommended_max_leverage,0)}x · Min ${fmt(p.dca_min_deposit_usdt,2)} USDT`;
  }
  async function loadGridDca() {
    const mode=$('screener-mode').value;
    const data=await fetchJson(`/api/screener/grid-dca?mode=${encodeURIComponent(mode)}`);
    const rows=data.items||[];
    $('screener-meta').textContent=`${data.count||0} пар · обновлено ${rows.length?new Date(rows[0].as_of_ms).toLocaleString('ru-RU'):'—'}`;
    if(!rows.length){$('screener-content').innerHTML='<div class="empty">Нет срезов. Скринер выключен или цикл ещё не записывал результаты.</div>';return;}
    $('screener-content').innerHTML=`<table class="screener-table"><thead><tr><th>Symbol</th><th>Status</th><th>Hours</th><th>NATR</th><th>ER</th><th>ADX</th><th>OI 24h%</th><th>Funding</th><th>Range Pos%</th><th>Warnings / Data</th><th>Presets</th></tr></thead><tbody>${rows.map(x=>{
      const statusClass=({BOTH_READY:'ready',GRID_READY:'ready',DCA_READY:'ready',SKIP:'skip',DATA_INSUFFICIENT:'insufficient'})[x.classification]||'skip';
      const flags=[...(x.warning_flags||[]),...(x.data_status&&x.data_status!=='OK'?[x.data_status]:[])];
      const preset=`<details><summary>Показать</summary><div class="preset-lines"><div><b>Grid</b> ${esc(renderGridPreset(x.grid_preset))}</div><div><b>DCA</b> ${esc(renderDcaPreset(x.dca_preset))}</div></div></details>`;
      return `<tr><td>${esc(x.symbol)}</td><td><span class="screener-status ${statusClass}">${esc(x.classification)}</span></td><td>${fmt(x.hours_in_regime,1)}</td><td>${fmt(x.natr,2)}</td><td>${fmt(x.er,3)}</td><td>${fmt(x.adx,1)}</td><td>${fmt(x.oi_change_24h_pct,2)}</td><td>${fmt(x.funding_rate,5)}</td><td>${fmt(x.range_pos_pct,1)}</td><td>${flags.length?flags.map(flag=>`<span class="warning-tag">${esc(flag)}</span>`).join(' '):'—'}${x.reject_reasons?.length?`<small class="reject-line">${esc(x.reject_reasons.join(', '))}</small>`:''}</td><td>${preset}</td></tr>`;
    }).join('')}</tbody></table>`;
  }
  async function loadWatchlist() {
    const data=await api('screener/watchlist');
    const rows=data.items||[];
    if(!rows.length){$('watchlist-content').innerHTML='<div class="empty">Нет активных ручных ботов в watchlist</div>';return;}
    $('watchlist-content').innerHTML=`<table><thead><tr><th>Symbol</th><th>Type / Side</th><th>Bounds / Entry</th><th>Status</th><th>Current</th><th>Last alert</th><th></th></tr></thead><tbody>${rows.map(x=>{
      const bounds=x.bot_type==='GRID'?`${fmt(x.grid_lower)}–${fmt(x.grid_upper)}`:`Entry ${fmt(x.dca_entry)}`;
      const badge=x.status==='ALERT'?'<span class="screener-status alert">Alert</span>':'<span class="screener-status ready">OK</span>';
      const current=x.metrics?`ADX ${fmt(x.metrics.adx,1)} · ER ${fmt(x.metrics.er,3)} · OI ${fmt(x.metrics.oi_change_24h_pct,1)}% · F ${fmt(x.metrics.funding_rate,5)}`:'—';
      const alert=x.last_alert_code?`${x.last_alert_code} · ${x.last_alert_at_ms?new Date(x.last_alert_at_ms).toLocaleString('ru-RU'):''}`:'—';
      return `<tr><td>${esc(x.symbol)}</td><td>${esc(x.bot_type)} / ${esc(x.side)}</td><td>${bounds}</td><td>${badge}</td><td>${esc(current)}</td><td>${esc(alert)}</td><td><button class="small-button" data-remove-bot="${esc(x.bot_id)}">Удалить</button></td></tr>`;
    }).join('')}</tbody></table>`;
  }
  async function loadGridDcaView() { await Promise.all([loadGridDca(),loadWatchlist()]); }
  function updateWatchlistFields() {
    const isGrid=$('watchlist-form').elements.bot_type.value==='GRID';
    document.querySelectorAll('.grid-field').forEach(node=>{node.hidden=!isGrid;const input=node.querySelector('input');if(input)input.required=isGrid;});
    document.querySelectorAll('.dca-field').forEach(node=>{node.hidden=isGrid;const input=node.querySelector('input');if(input)input.required=!isGrid;});
  }
  async function submitWatchlist(event) {
    event.preventDefault();const form=$('watchlist-form');const fd=new FormData(form);const type=fd.get('bot_type');
    const payload={symbol:fd.get('symbol'),exchange:'bingx',bot_type:type,side:fd.get('side')};
    if(type==='GRID'){payload.grid_lower=Number(fd.get('grid_lower'));payload.grid_upper=Number(fd.get('grid_upper'));}
    else payload.dca_entry=Number(fd.get('dca_entry'));
    const message=$('watchlist-message');message.textContent='Сохранение…';
    try {const response=await fetch('/api/screener/watchlist',{method:'POST',headers:{'Content-Type':'application/json','X-Screener-Token':$('screener-write-token').value},body:JSON.stringify(payload)});const data=await response.json();if(!response.ok)throw new Error(data.detail||`${response.status}`);form.reset();updateWatchlistFields();message.textContent=`Добавлен ${data.symbol}`;await loadWatchlist();}
    catch(error){message.textContent=`Ошибка: ${error.message}`;}
  }
  async function removeWatchlistBot(botId) {
    try {const response=await fetch(`/api/screener/watchlist/${encodeURIComponent(botId)}`,{method:'DELETE',headers:{'X-Screener-Token':$('screener-write-token').value}});if(!response.ok)throw new Error(`${response.status}`);await loadWatchlist();}
    catch(error){$('watchlist-message').textContent=`Ошибка удаления: ${error.message}`;}
  }
  async function loadMacro() {
    const data=await api('macro');const m=data.metrics||{};
    $('macro-line').textContent=`US10Y ${fmt(m.US10Y)} · DXY ${fmt(m.DXY)} · USDJPY ${fmt(m.USDJPY)} · Gold ${fmt(m.Gold)} · Oil ${fmt(m.Oil)} · Nasdaq ${fmt(m.Nasdaq)} · VIX ${fmt(m.VIX)} · ${data.calendar?.event_name || 'календарь —'}`;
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
      if(data.type==='market_update' && state.charts && data.candles) {
        const candle=data.candles.find(x=>x.symbol===state.symbol && x.timeframe===state.tf);
        if(candle) state.charts.main.update({time:Math.floor(candle.ts_ms/1000),open:candle.open,high:candle.high,low:candle.low,close:candle.close});
      }
    };
    ws.onclose=()=>{ $('health-dot').style.background=C.amber; setTimeout(connectWs,3000); };
  }
  document.querySelectorAll('.tabs button').forEach(button=>button.addEventListener('click',()=>activateTab(button.dataset.tab)));
  $('load-symbol').addEventListener('click',loadCoin);
  $('symbol-list').addEventListener('change',event=>{ $('symbol-input').value=event.target.value; loadCoin(); });
  $('timeframe').addEventListener('change',loadCoin);
  document.querySelectorAll('[data-direction]').forEach(button=>button.addEventListener('click',()=>{
    state.direction=button.dataset.direction;document.querySelectorAll('[data-direction]').forEach(x=>x.classList.toggle('selected',x===button));loadCoin();
  }));
  $('all-zones').addEventListener('change',event=>{state.allZones=event.target.checked;if(state.coin)drawCoin(state.coin);});
  $('events-toggle').addEventListener('change',event=>{if(event.target.checked)activateTab('anomalies');});
  $('anomaly-filter').addEventListener('change',loadAnomalies);
  $('screener-mode').addEventListener('change',()=>loadGridDca().catch(error=>console.error(error)));
  $('watchlist-form').elements.bot_type.addEventListener('change',updateWatchlistFields);
  $('watchlist-form').addEventListener('submit',submitWatchlist);
  $('watchlist-content').addEventListener('click',event=>{const button=event.target.closest('[data-remove-bot]');if(button)removeWatchlistBot(button.dataset.removeBot);});
  $('screener-write-token').value=localStorage.getItem(SCREENER_TOKEN_KEY)||'';
  $('save-screener-token').addEventListener('click',()=>{
    localStorage.setItem(SCREENER_TOKEN_KEY,$('screener-write-token').value);
    $('screener-token-message').textContent='Токен сохранён в этом браузере';
  });
  updateWatchlistFields();
  connectWs();
  Promise.allSettled([loadCoin(),loadMacro(),loadHealth(),loadScalp()]);
  setInterval(()=>loadMacro().catch(()=>{}),60000);
  setInterval(()=>{if(state.tab==='grid-dca')loadGridDcaView().catch(()=>{});},30000);
})();
