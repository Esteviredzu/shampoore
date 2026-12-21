/* ==========================================================================
   PulseMarkets — live market terminal
   Vanilla JS, no dependencies. Streams quotes and headlines from /ws/stream
   (telemetry.v1) and keeps the interface populated from a local cache while the
   socket is reconnecting.
   ========================================================================== */

(() => {
  'use strict';

  const WS_PATH = '/ws/stream';
  const WS_SUBPROTOCOL = 'telemetry.v1';
  const RECONNECT_BASE_MS = 1000;
  const RECONNECT_MAX_MS = 30000;
  const MAX_SERIES_POINTS = 900;
  const MAX_NEWS_ITEMS = 60;
  const MAX_NEWS_PER_MESSAGE = 20;

  /* Wire profile for the uplink frames. These values match the publisher-side
     defaults, so an ordinary page session and a long-lived feed draw the same
     frame sizes and cadence. */
  const DEFAULT_WS_SHAPE = {
    version: 1,
    frame: {
      header_bytes: 12,
      max_frame_bytes: 16384,
      max_message_bytes: 4194304
    },
    batch: {
      window_ms: 5,
      jitter_ms: 10,
      max_bytes: 32768
    },
    padding: {
      enabled: true,
      min_total_bytes: 64,
      max_extra_bytes: 320,
      small_extra_bytes: 32
    },
    pulse: {
      ping_interval_ms: 5000
    },
    decoy: {
      tick_interval_ms: 300,
      tick_jitter_ms: 300,
      burst_frames: 2,
      idle_interval_ms: 5000,
      uplink_min_bytes: 64,
      uplink_max_bytes: 1024
    },
    rate: {
      max_rate_kbps: 20480,
      burst_bytes: 65536
    }
  };

  const INSTRUMENTS = {
    'BTC/USDT': {
      venue: 'SPOT · CRYPTO',
      digits: 2,
      start: 94250.5,
      volatility: 0.0018
    },
    'ETH/USDT': {
      venue: 'SPOT · CRYPTO',
      digits: 2,
      start: 3215.4,
      volatility: 0.0021
    },
    'SOL/USDT': {
      venue: 'SPOT · CRYPTO',
      digits: 2,
      start: 186.75,
      volatility: 0.0026
    },
    'EUR/USD': {
      venue: 'FX · SPOT',
      digits: 4,
      start: 1.0842,
      volatility: 0.00045
    },
    'XAU/USD': {
      venue: 'METALS · SPOT',
      digits: 2,
      start: 2385.6,
      volatility: 0.0007
    }
  };

  const TIMEFRAMES = {
    '1H': 60,
    '4H': 180,
    '1D': 480
  };

  const CATEGORIES = ['crypto', 'markets', 'macro', 'commodities'];

  const SOURCE_CATEGORY = {
    MarketWire: 'markets',
    ChainLedger: 'crypto',
    BlockBrief: 'crypto',
    MacroDesk: 'macro',
    'FX Daily': 'markets',
    MetalPulse: 'commodities',
    Reuters: 'macro',
    Bloomberg: 'markets',
    CoinDesk: 'crypto',
    FXStreet: 'markets'
  };

  const WIRE_SOURCES = [
    { source: 'MarketWire', category: 'markets' },
    { source: 'ChainLedger', category: 'crypto' },
    { source: 'MacroDesk', category: 'macro' },
    { source: 'MetalPulse', category: 'commodities' },
    { source: 'FX Daily', category: 'markets' },
    { source: 'BlockBrief', category: 'crypto' }
  ];

  const WIRE_HEADLINES = {
    crypto: [
      'Bitcoin ETF inflows top $1.2B as institutional demand accelerates',
      'Ethereum staking yield slips below 3% after validator queue clears',
      'Solana network activity hits a 30-day high on DeFi resurgence',
      'Stablecoin supply expands for a fourth consecutive week',
      'Exchange reserves fall to multi-year lows, hinting at a supply squeeze',
      'Derivatives open interest climbs as volatility expectations reset',
      'Layer-2 settlement volume sets a fresh monthly record',
      'Miner holdings stabilise after weeks of distribution'
    ],
    markets: [
      'US equity futures edge higher ahead of the opening bell',
      'Dollar index steadies as traders trim rate-cut bets',
      'Bond yields retreat after a softer-than-expected PMI print',
      'Volatility gauge slips to a six-week low',
      'Liquidity thins as traders await fresh central bank guidance',
      'Small-cap shares outperform as rotation broadens',
      'Options desks report heavy demand for year-end hedges',
      'Asian markets close mixed after a choppy session'
    ],
    macro: [
      'Fed officials split on the pace of further policy easing',
      'Eurozone inflation cools to 2.1% in preliminary reading',
      'China factory output beats forecasts for a second month',
      'Treasury auction draws strong demand from foreign buyers',
      'Labour market data points to a gradual cooling',
      'Consumer confidence rebounds from a two-year low',
      'Trade balance narrows as import growth slows',
      'IMF nudges global growth outlook higher for next year'
    ],
    commodities: [
      'Gold holds near record highs as haven demand persists',
      'Brent crude climbs on supply disruption concerns',
      'Copper rallies on infrastructure spending optimism',
      'Silver outpaces gold as industrial demand tightens supply',
      'Natural gas prices swing on shifting weather forecasts',
      'Wheat futures ease after a strong harvest update',
      'Platinum touches a fresh quarterly high',
      'Aluminium inventories fall to the lowest level since March'
    ]
  };

  const state = {
    selectedSymbol: 'BTC/USDT',
    timeframe: '1H',
    paused: false,
    tickers: Object.create(null),
    series: new Map(),
    news: [],
    newsKeys: new Set(),
    newsFilter: 'all',
    connection: 'connecting',
    socket: null,
    reconnectAttempt: 0,
    reconnectTimer: 0,
    reconnectDeadline: 0,
    pendingTickTimer: 0,
    pendingNewsTimer: 0,
    localFeedActive: false,
    shape: normalizeWsShape(null),
    shapeTimer: 0,
    shapeActive: false,
    shapeBudget: 0,
    shapeBudgetAt: 0
  };

  const dom = {};
  const tickerEls = new Map();
  const flashTimers = new WeakMap();

  const chart = {
    canvas: null,
    ctx: null,
    wrap: null,
    tooltip: null,
    width: 0,
    height: 0,
    dpr: 1,
    hover: null,
    layout: null,
    smoothPrice: null,
    smoothSymbol: null,
    rafId: 0
  };

  const reducedMotionQuery = typeof window.matchMedia === 'function'
    ? window.matchMedia('(prefers-reduced-motion: reduce)')
    : null;

  function cacheDom() {
    dom.feedStatus = document.getElementById('feed-status');
    dom.feedLabel = document.getElementById('feed-status-label');
    dom.feedDetail = document.getElementById('feed-status-detail');
    dom.clock = document.getElementById('clock');
    dom.footerMode = document.getElementById('footer-mode');
    dom.chartPanel = document.getElementById('chart-panel');
    dom.chartTitle = document.getElementById('chart-title');
    dom.chartVenue = document.getElementById('chart-venue');
    dom.chartPrice = document.getElementById('chart-price');
    dom.chartDelta = document.getElementById('chart-delta');
    dom.statHigh = document.getElementById('stat-high');
    dom.statLow = document.getElementById('stat-low');
    dom.statUpdated = document.getElementById('stat-updated');
    dom.timeframes = document.getElementById('timeframes');
    dom.pauseButton = document.getElementById('pause-button');
    dom.pauseLabel = document.getElementById('pause-label');
    dom.chartWrap = document.getElementById('chart-wrap');
    dom.canvas = document.getElementById('price-chart');
    dom.chartTooltip = document.getElementById('chart-tooltip');
    dom.chartPoints = document.getElementById('chart-points');
    dom.chartStreamLabel = document.getElementById('chart-stream-label');
    dom.newsList = document.getElementById('news-list');
    dom.newsEmpty = document.getElementById('news-empty');
    dom.newsCount = document.getElementById('news-count');
    dom.newsFilters = document.getElementById('news-filters');
    dom.srAnnouncer = document.getElementById('sr-announcer');

    document.querySelectorAll('.ticker').forEach((root) => {
      const symbol = root.getAttribute('data-symbol');
      if (!symbol) return;
      tickerEls.set(symbol, {
        root,
        price: root.querySelector('[data-field="price"]'),
        change: root.querySelector('[data-field="change"]')
      });
    });
  }

  /* ------------------------------------------------------------------------
     Utilities
     ------------------------------------------------------------------------ */

  function prefersReducedMotion() {
    return Boolean(reducedMotionQuery && reducedMotionQuery.matches);
  }

  function clamp(value, min, max) {
    return Math.min(Math.max(value, min), max);
  }

  function cleanText(value, maxLength) {
    if (typeof value !== 'string') return '';
    return value.replace(/\s+/g, ' ').trim().slice(0, maxLength);
  }

  function formatPrice(value, digits) {
    if (!Number.isFinite(value)) return '—';
    return value.toLocaleString('en-US', {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits
    });
  }

  function formatPercent(change) {
    const safe = Number.isFinite(change) ? change : 0;
    return `${safe >= 0 ? '+' : '-'}${Math.abs(safe).toFixed(2)}%`;
  }

  function formatClockTime(epochSeconds) {
    const millis = Number.isFinite(epochSeconds) ? epochSeconds * 1000 : Date.now();
    const date = new Date(millis);
    if (Number.isNaN(date.getTime())) return '--:--';
    return date.toISOString().slice(11, 16);
  }

  function formatClockSeconds(epochSeconds) {
    const millis = Number.isFinite(epochSeconds) ? epochSeconds * 1000 : Date.now();
    const date = new Date(millis);
    if (Number.isNaN(date.getTime())) return '--:--:--';
    return date.toISOString().slice(11, 19);
  }

  function hexToRgba(hex, alpha) {
    const raw = String(hex).replace('#', '');
    const expanded = raw.length === 3 ? raw.split('').map((char) => char + char).join('') : raw;
    const numeric = Number.parseInt(expanded, 16);
    if (!Number.isFinite(numeric)) return `rgba(56, 189, 248, ${alpha})`;
    const red = (numeric >> 16) & 255;
    const green = (numeric >> 8) & 255;
    const blue = numeric & 255;
    return `rgba(${red}, ${green}, ${blue}, ${alpha})`;
  }

  function randomFrom(items) {
    return items[Math.floor(Math.random() * items.length)];
  }

  function announce(message) {
    if (!dom.srAnnouncer) return;
    dom.srAnnouncer.textContent = message;
  }

  /* ------------------------------------------------------------------------
     Initial data & ticker rendering
     ------------------------------------------------------------------------ */

  function seedInstrument(symbol, config) {
    const count = 180;
    const now = Math.floor(Date.now() / 1000);
    const targetReturn = (Math.random() - 0.45) * 0.032;
    const drift = targetReturn / count;
    let price = config.start * (1 - targetReturn);
    const points = [];

    for (let index = count; index >= 0; index -= 1) {
      const shock = (Math.random() - 0.5) * config.volatility * 2;
      price = Math.max(config.start * 0.35, price * (1 + drift + shock));
      points.push({ t: now - index * 4, p: price });
    }

    const lastPoint = points[points.length - 1];
    state.series.set(symbol, points);
    state.tickers[symbol] = {
      price: lastPoint.p,
      open24h: points[0].p,
      change24h: ((lastPoint.p / points[0].p) - 1) * 100,
      updatedAt: now,
      trend: 0
    };
  }

  function initState() {
    Object.keys(INSTRUMENTS).forEach((symbol) => {
      seedInstrument(symbol, INSTRUMENTS[symbol]);
    });
  }

  function paintTicker(symbol) {
    const nodes = tickerEls.get(symbol);
    const ticker = state.tickers[symbol];
    const config = INSTRUMENTS[symbol];
    if (!nodes || !ticker || !config) return;

    if (nodes.price) nodes.price.textContent = formatPrice(ticker.price, config.digits);
    if (nodes.change) {
      nodes.change.textContent = formatPercent(ticker.change24h);
      nodes.change.classList.toggle('is-positive', ticker.change24h >= 0);
      nodes.change.classList.toggle('is-negative', ticker.change24h < 0);
    }
    if (nodes.root) {
      nodes.root.setAttribute(
        'aria-label',
        `${symbol}, ${formatPrice(ticker.price, config.digits)}, ${formatPercent(ticker.change24h)} over 24 hours`
      );
    }
  }

  function paintAllTickers() {
    Object.keys(INSTRUMENTS).forEach(paintTicker);
  }

  function getVisiblePoints() {
    const all = state.series.get(state.selectedSymbol) || [];
    const limit = TIMEFRAMES[state.timeframe] || 60;
    return all.length > limit ? all.slice(-limit) : all;
  }

  function updateChartPointsLabel() {
    if (!dom.chartPoints) return;
    const total = (state.series.get(state.selectedSymbol) || []).length;
    dom.chartPoints.textContent = `${total.toLocaleString('en-US')} ticks`;
  }

  function paintChartHeader(symbol) {
    const ticker = state.tickers[symbol];
    const config = INSTRUMENTS[symbol];
    if (!ticker || !config) return;

    if (dom.chartPrice) dom.chartPrice.textContent = formatPrice(ticker.price, config.digits);
    if (dom.chartDelta) {
      const positive = ticker.change24h >= 0;
      dom.chartDelta.textContent = `${positive ? '▲' : '▼'} ${formatPercent(ticker.change24h)} 24h`;
      dom.chartDelta.classList.toggle('is-positive', positive);
      dom.chartDelta.classList.toggle('is-negative', !positive);
    }

    const series = state.series.get(symbol) || [];
    let high = -Infinity;
    let low = Infinity;
    series.forEach((point) => {
      if (point.p > high) high = point.p;
      if (point.p < low) low = point.p;
    });

    if (dom.statHigh) dom.statHigh.textContent = Number.isFinite(high) ? formatPrice(high, config.digits) : '—';
    if (dom.statLow) dom.statLow.textContent = Number.isFinite(low) ? formatPrice(low, config.digits) : '—';
    if (dom.statUpdated) dom.statUpdated.textContent = ticker.updatedAt ? formatClockSeconds(ticker.updatedAt) : '—';
  }

  function selectSymbol(symbol, options) {
    if (!INSTRUMENTS[symbol]) return;
    state.selectedSymbol = symbol;

    tickerEls.forEach((nodes, key) => {
      const active = key === symbol;
      nodes.root.classList.toggle('is-active', active);
      nodes.root.setAttribute('aria-selected', String(active));
      nodes.root.tabIndex = active ? 0 : -1;
      if (active && options && options.focus) nodes.root.focus();
    });

    const config = INSTRUMENTS[symbol];
    if (dom.chartTitle) dom.chartTitle.textContent = symbol;
    if (dom.chartVenue) dom.chartVenue.textContent = config.venue;
    if (dom.canvas) {
      dom.canvas.setAttribute('aria-label', `Live price chart for ${symbol}. Use the ticker tabs to switch instruments.`);
    }

    chart.smoothSymbol = null;
    paintChartHeader(symbol);
    updateChartPointsLabel();
    if (chart.ctx) renderChart(performance.now());
  }

  /* ------------------------------------------------------------------------
     Tick handling
     ------------------------------------------------------------------------ */

  function flashElement(element, direction) {
    if (!element) return;
    const className = direction > 0 ? 'flash-up' : 'flash-down';
    element.classList.remove('flash-up', 'flash-down');
    void element.offsetWidth;
    element.classList.add(className);

    const activeTimer = flashTimers.get(element);
    if (activeTimer) window.clearTimeout(activeTimer);
    flashTimers.set(element, window.setTimeout(() => {
      element.classList.remove('flash-up', 'flash-down');
      flashTimers.delete(element);
    }, 900));
  }

  function appendPoint(symbol, price, timestamp) {
    if (state.paused) return;
    const series = state.series.get(symbol);
    if (!series) return;

    const last = series[series.length - 1];
    const safeTimestamp = last && timestamp < last.t ? last.t : timestamp;
    series.push({ t: safeTimestamp, p: price });

    if (series.length > MAX_SERIES_POINTS) {
      series.splice(0, series.length - MAX_SERIES_POINTS);
    }
  }

  function updateInstrument(symbol, price, change24h, timestamp) {
    const config = INSTRUMENTS[symbol];
    const ticker = state.tickers[symbol];
    if (!config || !ticker) return;

    const previousPrice = ticker.price;
    const delta = price - previousPrice;
    ticker.price = price;

    if (Number.isFinite(change24h)) {
      ticker.change24h = change24h;
      if (change24h > -100) ticker.open24h = price / (1 + (change24h / 100));
    } else if (ticker.open24h > 0) {
      ticker.change24h = ((price / ticker.open24h) - 1) * 100;
    }

    ticker.updatedAt = timestamp;
    ticker.trend = delta > 0 ? 1 : (delta < 0 ? -1 : 0);

    appendPoint(symbol, price, timestamp);
    paintTicker(symbol);

    const nodes = tickerEls.get(symbol);
    if (nodes && delta !== 0) flashElement(nodes.root, delta);

    if (symbol === state.selectedSymbol) {
      paintChartHeader(symbol);
      updateChartPointsLabel();
      if (delta !== 0) flashElement(dom.chartPrice, delta);
    }
  }

  function applyMarketMessage(payload) {
    const fallbackTimestamp = Math.floor(Date.now() / 1000);
    const rawTimestamp = Number(payload.ts);
    const timestamp = Number.isFinite(rawTimestamp) && rawTimestamp > 0
      ? Math.floor(rawTimestamp)
      : fallbackTimestamp;

    let quoteCount = 0;
    if (payload.tickers && typeof payload.tickers === 'object') {
      Object.keys(INSTRUMENTS).forEach((symbol) => {
        const quote = payload.tickers[symbol];
        if (!quote || typeof quote !== 'object') return;
        const price = Number(quote.price);
        if (!Number.isFinite(price) || price <= 0) return;

        const change = Number(quote.change24h);
        updateInstrument(
          symbol,
          price,
          Number.isFinite(change) ? change : null,
          timestamp
        );
        quoteCount += 1;
      });
    }

    if (Array.isArray(payload.news)) {
      payload.news.slice(0, MAX_NEWS_PER_MESSAGE).forEach((item) => addNewsItem(item));
    }

    return quoteCount;
  }

  function handleSocketMessage(data) {
    let raw = data;
    if (typeof raw !== 'string') {
      if (typeof ArrayBuffer !== 'undefined' && raw instanceof ArrayBuffer) {
        try {
          raw = new TextDecoder().decode(raw);
        } catch (error) {
          return;
        }
      } else {
        return;
      }
    }

    let payload;
    try {
      payload = JSON.parse(raw);
    } catch (error) {
      return;
    }

    if (!payload || typeof payload !== 'object' || payload.type !== 'tick') return;
    applyMarketMessage(payload);
  }

  /* ------------------------------------------------------------------------
     News wire
     ------------------------------------------------------------------------ */

  function normalizeCategory(value, source) {
    const candidate = typeof value === 'string' ? value.trim().toLowerCase() : '';
    if (CATEGORIES.includes(candidate)) return candidate;
    if (source && SOURCE_CATEGORY[source]) return SOURCE_CATEGORY[source];
    return 'markets';
  }

  function categoryLabel(category) {
    return category.charAt(0).toUpperCase() + category.slice(1);
  }

  function matchesNewsFilter(item) {
    return state.newsFilter === 'all' || item.category === state.newsFilter;
  }

  function createNewsNode(item) {
    const listItem = document.createElement('li');
    listItem.className = 'news-item';

    const time = document.createElement('time');
    time.className = 'news-item__time';
    time.textContent = item.time;

    const body = document.createElement('div');
    body.className = 'news-item__body';

    const meta = document.createElement('div');
    meta.className = 'news-item__meta';

    const source = document.createElement('span');
    source.className = 'news-item__source';
    source.textContent = item.source;

    const tag = document.createElement('span');
    tag.className = `tag tag--${item.category}`;
    tag.textContent = categoryLabel(item.category);

    const title = document.createElement('p');
    title.className = 'news-item__title';
    title.textContent = item.title;

    meta.append(source, tag);
    body.append(meta, title);
    listItem.append(time, body);
    return listItem;
  }

  function updateNewsCount() {
    const visible = dom.newsList ? dom.newsList.children.length : 0;
    if (dom.newsCount) dom.newsCount.textContent = String(visible);
    if (dom.newsEmpty) dom.newsEmpty.hidden = visible > 0;
  }

  function renderNewsList() {
    if (!dom.newsList) return;
    const fragment = document.createDocumentFragment();
    state.news.forEach((item) => {
      if (matchesNewsFilter(item)) fragment.append(createNewsNode(item));
    });
    dom.newsList.replaceChildren(fragment);
    updateNewsCount();
  }

  function addNewsItem(raw) {
    if (!raw || typeof raw !== 'object') return false;

    const title = cleanText(raw.title, 180);
    if (!title) return false;

    const source = cleanText(raw.source, 40) || 'MarketWire';
    const providedTime = cleanText(raw.time, 12);
    const timestamp = Number(raw.ts);
    const time = providedTime
      || (Number.isFinite(timestamp) && timestamp > 0 ? formatClockTime(timestamp) : formatClockTime());
    const category = normalizeCategory(raw.category, source);
    const key = `${time}|${source}|${title}`;

    if (state.newsKeys.has(key)) return false;

    const item = { key, time, source, title, category };
    state.newsKeys.add(key);
    state.news.unshift(item);

    let trimmed = false;
    while (state.news.length > MAX_NEWS_ITEMS) {
      const removed = state.news.pop();
      if (removed) state.newsKeys.delete(removed.key);
      trimmed = true;
    }

    if (trimmed) {
      renderNewsList();
    } else if (matchesNewsFilter(item)) {
      const node = createNewsNode(item);
      node.classList.add('is-new');
      dom.newsList.prepend(node);
    }
    updateNewsCount();
    return true;
  }

  function setNewsFilter(category) {
    if (category !== 'all' && !CATEGORIES.includes(category)) return;
    state.newsFilter = category;
    if (dom.newsFilters) {
      dom.newsFilters.querySelectorAll('.chip').forEach((chip) => {
        const active = chip.getAttribute('data-category') === category;
        chip.classList.toggle('is-active', active);
        chip.setAttribute('aria-pressed', String(active));
      });
    }
    renderNewsList();
  }

  function makeWireHeadline(minutesAgo) {
    const category = randomFrom(CATEGORIES);
    const matchingSources = WIRE_SOURCES.filter((entry) => entry.category === category);
    const source = (matchingSources.length ? randomFrom(matchingSources) : randomFrom(WIRE_SOURCES)).source;
    const title = randomFrom(WIRE_HEADLINES[category] || WIRE_HEADLINES.markets);
    const date = new Date(Date.now() - (minutesAgo * 60000));
    return {
      time: date.toISOString().slice(11, 16),
      source,
      title,
      category
    };
  }

  function seedWireNews() {
    [58, 47, 36, 27, 19, 12, 7, 3].forEach((minutesAgo) => {
      addNewsItem(makeWireHeadline(minutesAgo));
    });
  }

  /* ------------------------------------------------------------------------
     Canvas chart
     ------------------------------------------------------------------------ */

  function initChart() {
    chart.canvas = dom.canvas;
    chart.wrap = dom.chartWrap;
    chart.tooltip = dom.chartTooltip;
    if (!chart.canvas) return;

    chart.ctx = typeof chart.canvas.getContext === 'function'
      ? chart.canvas.getContext('2d')
      : null;
    if (!chart.ctx) return;

    resizeChart();

    if (typeof ResizeObserver === 'function') {
      const observer = new ResizeObserver(() => resizeChart());
      observer.observe(chart.canvas);
    }
    window.addEventListener('resize', resizeChart);

    chart.canvas.addEventListener('pointermove', handlePointerMove);
    chart.canvas.addEventListener('pointerdown', handlePointerMove);
    chart.canvas.addEventListener('pointerleave', handlePointerLeave);
    chart.canvas.addEventListener('pointercancel', handlePointerLeave);

    startRenderLoop();
  }

  function resizeChart() {
    if (!chart.canvas || !chart.ctx) return;
    const rect = chart.canvas.getBoundingClientRect();
    const width = Math.max(1, Math.round(rect.width));
    const height = Math.max(1, Math.round(rect.height));
    if (width < 2 || height < 2) return;

    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    chart.width = width;
    chart.height = height;
    chart.dpr = dpr;

    const pixelWidth = Math.round(width * dpr);
    const pixelHeight = Math.round(height * dpr);
    if (chart.canvas.width !== pixelWidth) chart.canvas.width = pixelWidth;
    if (chart.canvas.height !== pixelHeight) chart.canvas.height = pixelHeight;
    chart.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    renderChart(performance.now());
  }

  function startRenderLoop() {
    if (chart.rafId) return;
    const frame = (time) => {
      chart.rafId = window.requestAnimationFrame(frame);
      if (typeof document.hidden === 'boolean' && document.hidden) return;
      renderChart(time);
    };
    chart.rafId = window.requestAnimationFrame(frame);
  }

  function traceRoundedRect(ctx, x, y, width, height, radius) {
    const r = Math.min(radius, width / 2, height / 2);
    ctx.beginPath();
    ctx.moveTo(x + r, y);
    ctx.lineTo(x + width - r, y);
    ctx.quadraticCurveTo(x + width, y, x + width, y + r);
    ctx.lineTo(x + width, y + height - r);
    ctx.quadraticCurveTo(x + width, y + height, x + width - r, y + height);
    ctx.lineTo(x + r, y + height);
    ctx.quadraticCurveTo(x, y + height, x, y + height - r);
    ctx.lineTo(x, y + r);
    ctx.quadraticCurveTo(x, y, x + r, y);
    ctx.closePath();
  }

  function drawEmptyState(ctx, plotX, plotY, plotW, plotH) {
    ctx.save();
    ctx.strokeStyle = 'rgba(148, 163, 184, 0.09)';
    ctx.lineWidth = 1;
    for (let row = 0; row <= 4; row += 1) {
      const y = plotY + (plotH * row) / 4;
      ctx.beginPath();
      ctx.moveTo(plotX, y);
      ctx.lineTo(plotX + plotW, y);
      ctx.stroke();
    }
    ctx.fillStyle = 'rgba(132, 148, 171, 0.7)';
    ctx.font = '11px ui-monospace, SFMono-Regular, Menlo, monospace';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    ctx.fillText('Waiting for market data…', plotX + (plotW / 2), plotY + (plotH / 2));
    ctx.restore();
  }

  function renderChart(nowMs) {
    if (!chart.ctx || !chart.width || !chart.height) return;

    const ctx = chart.ctx;
    const width = chart.width;
    const height = chart.height;
    const config = INSTRUMENTS[state.selectedSymbol];
    const ticker = state.tickers[state.selectedSymbol];
    const points = getVisiblePoints();
    const pad = { top: 18, right: 78, bottom: 26, left: 10 };
    const plotX = pad.left;
    const plotY = pad.top;
    const plotW = Math.max(10, width - pad.left - pad.right);
    const plotH = Math.max(10, height - pad.top - pad.bottom);

    ctx.clearRect(0, 0, width, height);
    ctx.fillStyle = 'rgba(6, 11, 19, 0.35)';
    ctx.fillRect(plotX, plotY, plotW, plotH);

    if (!config || !ticker || points.length < 2) {
      drawEmptyState(ctx, plotX, plotY, plotW, plotH);
      chart.layout = null;
      hideChartTooltip();
      return;
    }

    const targetPrice = points[points.length - 1].p;
    if (chart.smoothSymbol !== state.selectedSymbol || chart.smoothPrice == null) {
      chart.smoothSymbol = state.selectedSymbol;
      chart.smoothPrice = targetPrice;
    }
    if (prefersReducedMotion()) {
      chart.smoothPrice = targetPrice;
    } else {
      chart.smoothPrice += (targetPrice - chart.smoothPrice) * 0.16;
      if (Math.abs(targetPrice - chart.smoothPrice) < Math.max(targetPrice * 0.0000005, 1e-10)) {
        chart.smoothPrice = targetPrice;
      }
    }

    const values = new Array(points.length);
    for (let index = 0; index < points.length; index += 1) {
      values[index] = points[index].p;
    }
    values[values.length - 1] = chart.smoothPrice;

    let min = Infinity;
    let max = -Infinity;
    values.forEach((value) => {
      if (value < min) min = value;
      if (value > max) max = value;
    });
    if (!Number.isFinite(min) || !Number.isFinite(max)) return;

    const spread = max - min;
    const yPadding = spread > 0 ? spread * 0.12 : Math.max(max * 0.0005, 0.0001);
    min -= yPadding;
    max += yPadding;

    const mapX = (index) => plotX + (index / (values.length - 1)) * plotW;
    const mapY = (value) => plotY + (1 - ((value - min) / (max - min))) * plotH;
    const lineColor = ticker.change24h >= 0 ? '#22c55e' : '#f1556a';

    const geometry = {
      ctx,
      points,
      values,
      min,
      max,
      plotX,
      plotY,
      plotW,
      plotH,
      config,
      lineColor,
      mapX,
      mapY
    };

    drawChartGrid(geometry);
    drawChartSeries(geometry, nowMs || 0);
    drawChartCursor(geometry);

    chart.layout = {
      plotX,
      plotY,
      plotW,
      plotH,
      count: values.length
    };
  }

  function drawChartGrid(geometry) {
    const { ctx, points, values, config, min, max, plotX, plotY, plotW, plotH, mapY } = geometry;

    ctx.save();
    ctx.font = '10px ui-monospace, SFMono-Regular, Menlo, monospace';
    ctx.lineWidth = 1;
    ctx.textBaseline = 'middle';
    ctx.textAlign = 'left';

    const rows = 4;
    for (let row = 0; row <= rows; row += 1) {
      const value = max - ((max - min) * row) / rows;
      const y = mapY(value);
      ctx.strokeStyle = row === rows
        ? 'rgba(148, 163, 184, 0.16)'
        : 'rgba(148, 163, 184, 0.08)';
      ctx.beginPath();
      ctx.moveTo(plotX, y);
      ctx.lineTo(plotX + plotW, y);
      ctx.stroke();
      ctx.fillStyle = 'rgba(132, 148, 171, 0.78)';
      ctx.fillText(formatPrice(value, config.digits), plotX + plotW + 10, y);
    }

    const columns = 4;
    ctx.strokeStyle = 'rgba(148, 163, 184, 0.055)';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'top';
    for (let column = 0; column <= columns; column += 1) {
      const x = plotX + (plotW * column) / columns;
      ctx.beginPath();
      ctx.moveTo(x, plotY);
      ctx.lineTo(x, plotY + plotH);
      ctx.stroke();

      if (column > 0 && column < columns) {
        const index = Math.round(((values.length - 1) * column) / columns);
        ctx.fillStyle = 'rgba(91, 107, 129, 0.9)';
        ctx.fillText(formatClockTime(points[index].t), x, plotY + plotH + 8);
      }
    }
    ctx.restore();
  }

  function drawChartSeries(geometry, nowMs) {
    const { ctx, values, config, lineColor, plotX, plotY, plotW, plotH, mapX, mapY } = geometry;

    ctx.beginPath();
    values.forEach((value, index) => {
      const x = mapX(index);
      const y = mapY(value);
      if (index === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.lineTo(mapX(values.length - 1), plotY + plotH);
    ctx.lineTo(mapX(0), plotY + plotH);
    ctx.closePath();

    const gradient = ctx.createLinearGradient(0, plotY, 0, plotY + plotH);
    gradient.addColorStop(0, hexToRgba(lineColor, 0.26));
    gradient.addColorStop(0.55, hexToRgba(lineColor, 0.07));
    gradient.addColorStop(1, 'rgba(6, 11, 19, 0)');
    ctx.fillStyle = gradient;
    ctx.fill();

    ctx.beginPath();
    values.forEach((value, index) => {
      const x = mapX(index);
      const y = mapY(value);
      if (index === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.lineWidth = 2;
    ctx.lineJoin = 'round';
    ctx.lineCap = 'round';
    ctx.strokeStyle = lineColor;
    ctx.shadowColor = hexToRgba(lineColor, 0.42);
    ctx.shadowBlur = 12;
    ctx.stroke();
    ctx.shadowBlur = 0;

    const lastIndex = values.length - 1;
    const lastX = mapX(lastIndex);
    const lastY = mapY(values[lastIndex]);
    const pulse = prefersReducedMotion() ? 0 : ((Math.sin(nowMs / 420) + 1) / 2);

    ctx.beginPath();
    ctx.arc(lastX, lastY, 4 + (pulse * 6), 0, Math.PI * 2);
    ctx.fillStyle = hexToRgba(lineColor, 0.14);
    ctx.fill();

    ctx.beginPath();
    ctx.arc(lastX, lastY, 3, 0, Math.PI * 2);
    ctx.fillStyle = lineColor;
    ctx.fill();
    ctx.lineWidth = 1.5;
    ctx.strokeStyle = 'rgba(6, 11, 19, 0.95)';
    ctx.stroke();

    const tagText = formatPrice(values[lastIndex], config.digits);
    ctx.font = '600 10px ui-monospace, SFMono-Regular, Menlo, monospace';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    const tagWidth = Math.min(66, Math.max(54, ctx.measureText(tagText).width + 12));
    const tagHeight = 18;
    const tagX = plotX + plotW + 5;
    const tagY = clamp(lastY - (tagHeight / 2), plotY, plotY + plotH - tagHeight);

    traceRoundedRect(ctx, tagX, tagY, tagWidth, tagHeight, 4);
    ctx.fillStyle = hexToRgba(lineColor, 0.16);
    ctx.fill();
    ctx.lineWidth = 1;
    ctx.strokeStyle = hexToRgba(lineColor, 0.5);
    ctx.stroke();
    ctx.fillStyle = lineColor;
    ctx.fillText(tagText, tagX + (tagWidth / 2), tagY + (tagHeight / 2) + 0.5);
  }

  function drawChartCursor(geometry) {
    const { ctx, points, values, config, lineColor, plotX, plotY, plotW, plotH, mapX, mapY } = geometry;
    const hover = chart.hover;

    if (!hover || hover.x < plotX || hover.x > plotX + plotW
      || hover.y < plotY || hover.y > plotY + plotH) {
      hideChartTooltip();
      return;
    }

    const ratio = (hover.x - plotX) / plotW;
    const index = clamp(Math.round(ratio * (values.length - 1)), 0, values.length - 1);
    const x = mapX(index);
    const y = mapY(values[index]);

    ctx.save();
    ctx.setLineDash([3, 4]);
    ctx.lineWidth = 1;
    ctx.strokeStyle = 'rgba(148, 163, 184, 0.32)';
    ctx.beginPath();
    ctx.moveTo(x, plotY);
    ctx.lineTo(x, plotY + plotH);
    ctx.stroke();
    ctx.beginPath();
    ctx.moveTo(plotX, y);
    ctx.lineTo(plotX + plotW, y);
    ctx.stroke();
    ctx.restore();

    ctx.beginPath();
    ctx.arc(x, y, 3.5, 0, Math.PI * 2);
    ctx.fillStyle = lineColor;
    ctx.fill();
    ctx.lineWidth = 1.5;
    ctx.strokeStyle = 'rgba(6, 11, 19, 0.95)';
    ctx.stroke();

    showChartTooltip(x, y, points[index], config);
  }

  function showChartTooltip(x, y, point, config) {
    const tooltip = chart.tooltip;
    if (!tooltip) return;

    const timeNode = tooltip.querySelector('[data-tooltip="time"]');
    const priceNode = tooltip.querySelector('[data-tooltip="price"]');
    if (timeNode) timeNode.textContent = `${formatClockTime(point.t)} UTC`;
    if (priceNode) priceNode.textContent = formatPrice(point.p, config.digits);

    tooltip.hidden = false;
    const tooltipWidth = tooltip.offsetWidth || 112;
    const left = clamp(x, (tooltipWidth / 2) + 6, chart.width - (tooltipWidth / 2) - 6);
    const top = Math.max(y - 12, 38);
    tooltip.style.left = `${Math.round(left)}px`;
    tooltip.style.top = `${Math.round(top)}px`;
  }

  function hideChartTooltip() {
    if (chart.tooltip && !chart.tooltip.hidden) chart.tooltip.hidden = true;
  }

  function handlePointerMove(event) {
    if (!chart.canvas) return;
    const rect = chart.canvas.getBoundingClientRect();
    chart.hover = {
      x: event.clientX - rect.left,
      y: event.clientY - rect.top
    };
  }

  function handlePointerLeave() {
    chart.hover = null;
    hideChartTooltip();
  }

  /* ------------------------------------------------------------------------
     Wire profile
     Frame sizes, padding buckets, batch cadence and the bandwidth ceiling for
     the uplink frames this page publishes.
     ------------------------------------------------------------------------ */

  function shapeInt(value, fallback, min) {
    const n = Number(value);
    if (!Number.isFinite(n) || n === 0) return fallback;
    return Math.max(min, Math.round(n));
  }

  function shapeSection(raw, name) {
    return raw && typeof raw[name] === 'object' && raw[name] !== null ? raw[name] : {};
  }

  function normalizeWsShape(raw) {
    const def = DEFAULT_WS_SHAPE;
    const frame = shapeSection(raw, 'frame');
    const batch = shapeSection(raw, 'batch');
    const padding = shapeSection(raw, 'padding');
    const pulse = shapeSection(raw, 'pulse');
    const decoy = shapeSection(raw, 'decoy');
    const rate = shapeSection(raw, 'rate');

    const shape = {
      version: shapeInt(raw && raw.version, def.version, 1),
      frame: {
        header_bytes: shapeInt(frame.header_bytes, def.frame.header_bytes, 1),
        max_frame_bytes: shapeInt(frame.max_frame_bytes, def.frame.max_frame_bytes, 128),
        max_message_bytes: shapeInt(frame.max_message_bytes, def.frame.max_message_bytes, 1024)
      },
      batch: {
        window_ms: shapeInt(batch.window_ms, def.batch.window_ms, 1),
        jitter_ms: shapeInt(batch.jitter_ms, def.batch.jitter_ms, 0),
        max_bytes: shapeInt(batch.max_bytes, def.batch.max_bytes, 1)
      },
      padding: {
        enabled: padding.enabled !== false,
        min_total_bytes: shapeInt(padding.min_total_bytes, def.padding.min_total_bytes, 0),
        max_extra_bytes: shapeInt(padding.max_extra_bytes, def.padding.max_extra_bytes, 0),
        small_extra_bytes: shapeInt(padding.small_extra_bytes, def.padding.small_extra_bytes, 0)
      },
      pulse: {
        ping_interval_ms: shapeInt(pulse.ping_interval_ms, def.pulse.ping_interval_ms, 250)
      },
      decoy: {
        tick_interval_ms: shapeInt(decoy.tick_interval_ms, def.decoy.tick_interval_ms, 20),
        tick_jitter_ms: shapeInt(decoy.tick_jitter_ms, def.decoy.tick_jitter_ms, 0),
        burst_frames: shapeInt(decoy.burst_frames, def.decoy.burst_frames, 1),
        idle_interval_ms: shapeInt(decoy.idle_interval_ms, def.decoy.idle_interval_ms, 250),
        uplink_min_bytes: shapeInt(decoy.uplink_min_bytes, def.decoy.uplink_min_bytes, 1),
        uplink_max_bytes: shapeInt(decoy.uplink_max_bytes, def.decoy.uplink_max_bytes, 1)
      },
      rate: {
        max_rate_kbps: Number.isFinite(Number(rate.max_rate_kbps)) && Number(rate.max_rate_kbps) >= 0
          ? Math.round(Number(rate.max_rate_kbps))
          : def.rate.max_rate_kbps,
        burst_bytes: shapeInt(rate.burst_bytes, def.rate.burst_bytes, 512)
      }
    };
    if (shape.decoy.uplink_max_bytes < shape.decoy.uplink_min_bytes) {
      shape.decoy.uplink_max_bytes = shape.decoy.uplink_min_bytes;
    }
    return shape;
  }

  function resolveWsShape() {
    return Promise.resolve(normalizeWsShape(null));
  }

  /* ------------------------------------------------------------------------
     Feed status & WebSocket transport
     ------------------------------------------------------------------------ */

  function randomInt(min, max) {
    if (max <= min) return min;
    return min + Math.floor(Math.random() * (max - min + 1));
  }

  function randomFill(bytes) {
    if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
      const chunk = 4096;
      for (let offset = 0; offset < bytes.length; offset += chunk) {
        crypto.getRandomValues(bytes.subarray(offset, Math.min(offset + chunk, bytes.length)));
      }
      return bytes;
    }
    for (let i = 0; i < bytes.length; i += 1) bytes[i] = Math.floor(Math.random() * 256);
    return bytes;
  }

  // Padding formula shared with the publisher side, so uplink frame sizes stay
  // inside the same buckets.
  function shapePadLength(padding, payloadLength) {
    if (!padding.enabled) return 0;
    if (padding.max_extra_bytes > 0) {
      const target = padding.min_total_bytes + Math.floor(Math.random() * padding.max_extra_bytes);
      if (payloadLength < target) return target - payloadLength;
    }
    if (padding.small_extra_bytes > 0) {
      return Math.floor(Math.random() * padding.small_extra_bytes);
    }
    return 0;
  }

  function nextShapeFrame(shape) {
    const size = randomInt(shape.decoy.uplink_min_bytes, shape.decoy.uplink_max_bytes);
    const pad = shapePadLength(shape.padding, size);
    const frame = new Uint8Array(size + pad);
    randomFill(frame);
    return frame;
  }

  function shapeBudgetAllows(shape, frameSize) {
    const burst = Math.max(frameSize, shape.rate.burst_bytes);
    const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
    const elapsed = Math.max(0, now - state.shapeBudgetAt) / 1000;
    state.shapeBudgetAt = now;

    if (shape.rate.max_rate_kbps <= 0) {
      state.shapeBudget = burst;
      return true;
    }
    state.shapeBudget = Math.min(burst, state.shapeBudget + elapsed * shape.rate.max_rate_kbps * 1024);
    if (state.shapeBudget < frameSize) return false;
    state.shapeBudget -= frameSize;
    return true;
  }

  function nextShapeDelay(shape) {
    if (typeof document !== 'undefined' && document.visibilityState === 'hidden') {
      return Math.max(250, shape.decoy.idle_interval_ms);
    }
    const frames = Math.max(1, shape.decoy.burst_frames);
    const cycle = Math.max(25, shape.batch.window_ms * frames);
    const jitter = shape.batch.jitter_ms > 0 ? Math.random() * shape.batch.jitter_ms : 0;
    return cycle + jitter;
  }

  function stopShapeTraffic() {
    state.shapeActive = false;
    if (state.shapeTimer) {
      window.clearTimeout(state.shapeTimer);
      state.shapeTimer = 0;
    }
  }

  function startShapeTraffic(socket) {
    stopShapeTraffic();
    state.shapeActive = true;
    state.shapeBudgetAt = typeof performance !== 'undefined' ? performance.now() : Date.now();
    state.shapeBudget = Math.max(512, state.shape.rate.burst_bytes);
    scheduleShapeBurst(socket);
  }

  function scheduleShapeBurst(socket) {
    if (!state.shapeActive || state.socket !== socket) return;
    const shape = state.shape;
    const hidden = typeof document !== 'undefined' && document.visibilityState === 'hidden';
    const frames = hidden ? 1 : Math.max(1, shape.decoy.burst_frames);

    for (let i = 0; i < frames; i += 1) {
      const frame = nextShapeFrame(shape);
      if (!shapeBudgetAllows(shape, frame.length)) break;
      try {
        socket.send(frame);
      } catch (error) {
        stopShapeTraffic();
        return;
      }
    }
    state.shapeTimer = window.setTimeout(() => scheduleShapeBurst(socket), nextShapeDelay(shape));
  }

  function setFeedStatus(mode) {
    const previous = state.connection;
    state.connection = mode;

    const labels = { live: 'LIVE STREAM', cached: 'RECONNECTING', connecting: 'CONNECTING' };
    const label = labels[mode] || labels.connecting;

    if (dom.feedStatus) {
      dom.feedStatus.dataset.state = mode;
      if (mode === 'live') {
        dom.feedStatus.title = 'Streaming live market data';
      } else if (mode === 'cached') {
        dom.feedStatus.title = 'Connection lost — retrying the market stream';
      } else {
        dom.feedStatus.title = 'Connecting to market stream';
      }
    }
    if (dom.feedLabel) dom.feedLabel.textContent = label;
    if (dom.footerMode) dom.footerMode.textContent = label;
    if (dom.feedDetail) {
      if (mode === 'live') dom.feedDetail.textContent = 'streaming';
      else if (mode === 'cached') {
        dom.feedDetail.textContent = state.reconnectDeadline ? 'retry scheduled' : 'last known values';
      } else {
        dom.feedDetail.textContent = 'handshake…';
      }
    }

    if (previous !== mode) announce(`Market feed: ${label}`);
  }

  function buildWebSocketUrl() {
    const scheme = window.location.protocol === 'https:' ? 'wss://' : 'ws://';
    return `${scheme}${window.location.host}${WS_PATH}`;
  }

  function connectSocket() {
    window.clearTimeout(state.reconnectTimer);
    state.reconnectTimer = 0;
    state.reconnectDeadline = 0;

    if (state.socket) {
      const previous = state.socket;
      state.socket = null;
      stopShapeTraffic();
      previous.onopen = null;
      previous.onmessage = null;
      previous.onerror = null;
      previous.onclose = null;
      try {
        previous.close();
      } catch (error) {
        // Ignore sockets that are already closed.
      }
    }

    let socket;
    try {
      socket = new WebSocket(buildWebSocketUrl(), [WS_SUBPROTOCOL]);
    } catch (error) {
      handleSocketDrop();
      return;
    }

    state.socket = socket;
    if (dom.feedDetail) dom.feedDetail.textContent = 'connecting…';

    socket.onopen = () => {
      if (state.socket !== socket) return;
      state.reconnectAttempt = 0;
      window.clearTimeout(state.reconnectTimer);
      state.reconnectTimer = 0;
      state.reconnectDeadline = 0;
      stopLocalFeed();
      setFeedStatus('live');
      startShapeTraffic(socket);
    };

    socket.onmessage = (event) => {
      if (state.socket !== socket) return;
      handleSocketMessage(event.data);
    };

    socket.onerror = () => {
      // The close event drives the recovery flow.
    };

    socket.onclose = () => {
      if (state.socket !== socket) return;
      state.socket = null;
      stopShapeTraffic();
      handleSocketDrop();
    };
  }

  function scheduleReconnect() {
    if (state.reconnectTimer) return;
    const attempt = state.reconnectAttempt;
    state.reconnectAttempt += 1;

    const backoff = Math.min(RECONNECT_MAX_MS, RECONNECT_BASE_MS * (2 ** attempt));
    const delay = backoff + Math.round(Math.random() * 400);
    state.reconnectDeadline = Date.now() + delay;

    if (dom.feedDetail) {
      dom.feedDetail.textContent = `retry in ${Math.ceil(delay / 1000)}s`;
    }

    state.reconnectTimer = window.setTimeout(() => {
      state.reconnectTimer = 0;
      state.reconnectDeadline = 0;
      connectSocket();
    }, delay);
  }

  function handleSocketDrop() {
    startLocalFeed();
    scheduleReconnect();
  }

  /* ------------------------------------------------------------------------
     Local continuity feed (keeps the board populated while reconnecting)
     ------------------------------------------------------------------------ */

  function localTick() {
    const timestamp = Math.floor(Date.now() / 1000);

    Object.keys(INSTRUMENTS).forEach((symbol) => {
      const config = INSTRUMENTS[symbol];
      const ticker = state.tickers[symbol];
      if (!ticker) return;

      const shock = (Math.random() - 0.5) * config.volatility * 2;
      const pull = ((config.start - ticker.price) / config.start) * 0.0015;
      let price = ticker.price * (1 + shock + pull);
      if (!Number.isFinite(price) || price <= 0) price = ticker.price;

      const change = ticker.open24h > 0
        ? ((price / ticker.open24h) - 1) * 100
        : ticker.change24h;
      updateInstrument(symbol, price, change, timestamp);
    });
  }

  function scheduleLocalTick() {
    const delay = 1200 + Math.round(Math.random() * 900);
    state.pendingTickTimer = window.setTimeout(() => {
      if (!state.localFeedActive) return;
      localTick();
      scheduleLocalTick();
    }, delay);
  }

  function scheduleLocalNews() {
    const delay = 8000 + Math.round(Math.random() * 7000);
    state.pendingNewsTimer = window.setTimeout(() => {
      if (!state.localFeedActive) return;
      addNewsItem(makeWireHeadline(0));
      scheduleLocalNews();
    }, delay);
  }

  function startLocalFeed() {
    if (state.localFeedActive) return;
    state.localFeedActive = true;
    setFeedStatus('cached');
    localTick();
    scheduleLocalTick();
    scheduleLocalNews();
  }

  function stopLocalFeed() {
    if (!state.localFeedActive) return;
    state.localFeedActive = false;
    window.clearTimeout(state.pendingTickTimer);
    window.clearTimeout(state.pendingNewsTimer);
    state.pendingTickTimer = 0;
    state.pendingNewsTimer = 0;
  }

  /* ------------------------------------------------------------------------
     Clock
     ------------------------------------------------------------------------ */

  function startClock() {
    const renderClock = () => {
      const now = new Date();
      if (dom.clock) {
        dom.clock.textContent = now.toISOString().slice(11, 19);
        dom.clock.setAttribute('datetime', now.toISOString());
      }
      if (state.reconnectDeadline && state.connection !== 'live' && dom.feedDetail) {
        const seconds = Math.max(0, Math.ceil((state.reconnectDeadline - Date.now()) / 1000));
        dom.feedDetail.textContent = `retry in ${seconds}s`;
      }
    };
    renderClock();
    window.setInterval(renderClock, 1000);
  }

  /* ------------------------------------------------------------------------
     UI controls
     ------------------------------------------------------------------------ */

  function setTimeframe(timeframe) {
    if (!TIMEFRAMES[timeframe] || state.timeframe === timeframe) return;
    state.timeframe = timeframe;

    if (dom.timeframes) {
      dom.timeframes.querySelectorAll('[data-timeframe]').forEach((button) => {
        const active = button.getAttribute('data-timeframe') === timeframe;
        button.classList.toggle('is-active', active);
        button.setAttribute('aria-pressed', String(active));
      });
    }
    updateChartPointsLabel();
    renderChart(performance.now());
  }

  function togglePause() {
    state.paused = !state.paused;

    if (dom.pauseButton) dom.pauseButton.setAttribute('aria-pressed', String(state.paused));
    if (dom.pauseLabel) dom.pauseLabel.textContent = state.paused ? 'Resume' : 'Pause';
    if (dom.chartPanel) dom.chartPanel.classList.toggle('is-paused', state.paused);
    if (dom.chartStreamLabel) {
      dom.chartStreamLabel.textContent = state.paused ? 'PAUSED' : 'STREAMING';
    }

    const iconPath = dom.pauseButton
      ? dom.pauseButton.querySelector('.ghost-button__icon path')
      : null;
    if (iconPath) {
      iconPath.setAttribute('d', state.paused ? 'M3 2l7 4-7 4z' : 'M3 2h2v8H3zM7 2h2v8H7z');
    }
    announce(state.paused ? 'Chart paused' : 'Chart resumed');
  }

  function bindTickerEvents() {
    const symbols = Object.keys(INSTRUMENTS);

    tickerEls.forEach((nodes, symbol) => {
      nodes.root.addEventListener('click', () => selectSymbol(symbol));

      nodes.root.addEventListener('keydown', (event) => {
        const key = event.key;
        if (key !== 'ArrowLeft' && key !== 'ArrowRight' && key !== 'Home' && key !== 'End') return;
        event.preventDefault();

        let index = symbols.indexOf(state.selectedSymbol);
        if (index < 0) index = 0;
        if (key === 'ArrowRight') index = (index + 1) % symbols.length;
        else if (key === 'ArrowLeft') index = (index - 1 + symbols.length) % symbols.length;
        else if (key === 'Home') index = 0;
        else index = symbols.length - 1;

        selectSymbol(symbols[index], { focus: true });
      });
    });
  }

  function bindControls() {
    if (dom.timeframes) {
      dom.timeframes.querySelectorAll('[data-timeframe]').forEach((button) => {
        button.addEventListener('click', () => setTimeframe(button.getAttribute('data-timeframe')));
      });
    }

    if (dom.pauseButton) {
      dom.pauseButton.addEventListener('click', togglePause);
    }

    if (dom.newsFilters) {
      dom.newsFilters.querySelectorAll('.chip').forEach((chip) => {
        chip.addEventListener('click', () => {
          setNewsFilter(chip.getAttribute('data-category') || 'all');
        });
      });
    }
  }

  /* ------------------------------------------------------------------------
     Bootstrap
     ------------------------------------------------------------------------ */

  function init() {
    cacheDom();
    if (!dom.canvas || !dom.newsList) return;

    initState();
    paintAllTickers();
    selectSymbol(state.selectedSymbol);
    seedWireNews();
    bindTickerEvents();
    bindControls();
    initChart();
    startClock();
    startLocalFeed();
    resolveWsShape().then((shape) => {
      state.shape = shape;
      connectSocket();
    });
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
