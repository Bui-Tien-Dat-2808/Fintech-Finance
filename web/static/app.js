"use strict";

const state = {
  activeFlow: "all",
  chartMode: "vwap",
  selectedSymbol: "ALL",
  primaryChartKind: null, // "multi" | "single"
  allQuotes: [],
  allCompanies: [],
  allAnomalies: [],
  latestCandles: [],
  multiSeriesCache: {},
  totalCandlesCount: 0,
  latestRunAt: null,
  charts: {
    priceVwap: null,
    performance: null,
    marketShare: null,
  },
  countdownSeconds: 60,
  countdownTimer: null,
};

const PALETTE = [
  "#38bdf8",
  "#22c55e",
  "#a78bfa",
  "#f59e0b",
  "#f43f5e",
  "#14b8a6",
  "#fb923c",
  "#60a5fa",
  "#e879f9",
  "#84cc16",
  "#2dd4bf",
  "#facc15",
];

const ALERT_TYPE_LABELS = {
  EXTREME_PRICE_MOVEMENT: "Price Swing",
  HIGH_INTRADAY_VOLATILITY: "High Volatility",
  LARGE_BLOCK_TRADE: "Heavy Volume",
};

const FLOW_NOTES = {
  all: "Showing US equities & digital assets",
  equities: "Focused on US equity capital flow",
  crypto: "Focused on 24/7 digital asset liquidity",
};

const FLOW_TITLES = {
  all: "All Markets",
  equities: "US Equities",
  crypto: "Crypto",
};

const prefersReducedMotion = () =>
  window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;

function isCryptoSymbol(symbol) {
  return String(symbol || "").includes(":");
}

function matchesFlow(symbol, flow = state.activeFlow) {
  if (flow === "equities") return !isCryptoSymbol(symbol);
  if (flow === "crypto") return isCryptoSymbol(symbol);
  return true;
}

function fmtPrice(val) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
  const num = Number(val);
  if (num >= 1000) {
    return `$${num.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  }
  if (num > 0 && num < 10) {
    return `$${num.toFixed(4)}`;
  }
  return `$${num.toFixed(2)}`;
}

function fmtPct(val) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
  const num = Number(val);
  const sign = num > 0 ? "+" : "";
  return `${sign}${num.toFixed(2)}%`;
}

function fmtUtc(iso) {
  if (!iso) return "--";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return String(iso);
  return d.toISOString().replace("T", " ").slice(0, 19);
}

function displaySymbol(symbol) {
  const raw = String(symbol || "");
  return raw.includes(":") ? raw.split(":", 2)[1] : raw;
}

function formatAlertType(rawType) {
  if (!rawType) return "Market Event";
  if (ALERT_TYPE_LABELS[rawType]) return ALERT_TYPE_LABELS[rawType];
  return String(rawType)
    .toLowerCase()
    .split("_")
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1))
    .join(" ");
}

function escapeHtml(text) {
  return String(text ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function animateNumber(el, target, formatter) {
  if (!el) return;
  const from = Number(el.dataset.numValue);
  el.dataset.numValue = String(target);
  if (prefersReducedMotion() || Number.isNaN(from) || from === target) {
    el.textContent = formatter(target);
    return;
  }

  const duration = 360;
  const startTime = performance.now();
  function frame(now) {
    const progress = Math.min(1, (now - startTime) / duration);
    const eased = 1 - Math.pow(1 - progress, 3);
    const current = from + (target - from) * eased;
    el.textContent = formatter(current);
    if (progress < 1) {
      requestAnimationFrame(frame);
    } else {
      el.textContent = formatter(target);
    }
  }
  requestAnimationFrame(frame);
}

function moveSlidingIndicator(containerId, indicatorId, activeSelector) {
  const container = document.getElementById(containerId);
  const indicator = document.getElementById(indicatorId);
  if (!container || !indicator) return;
  const activeEl = container.querySelector(activeSelector);
  if (!activeEl) return;

  indicator.style.width = `${activeEl.offsetWidth}px`;
  indicator.style.transform = `translateX(${activeEl.offsetLeft}px)`;
}

function pulseElement(el, className = "fade-slide-in") {
  if (!el || prefersReducedMotion()) return;
  el.classList.remove(className);
  void el.offsetWidth;
  el.classList.add(className);
}

function showToast(message) {
  const banner = document.getElementById("toastBanner");
  banner.textContent = message;
  banner.classList.remove("hidden");
  window.clearTimeout(banner._hideTimer);
  banner._hideTimer = window.setTimeout(() => {
    banner.classList.add("hidden");
  }, 4200);
}

function setStatus(ok, text) {
  const badge = document.getElementById("statusBadge");
  const label = document.getElementById("statusText");
  badge.classList.remove("status-loading", "status-ok", "status-err");
  badge.classList.add(ok ? "status-ok" : "status-err");
  label.textContent = text;
}

async function fetchJson(url, options = {}) {
  const resp = await fetch(url, options);
  const payload = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    throw new Error(payload.detail || `Request failed (${resp.status})`);
  }
  return payload;
}

function getFilteredQuotes() {
  return state.allQuotes.filter((q) => matchesFlow(q.symbol));
}

function getFilteredCompanies() {
  return state.allCompanies.filter((c) => matchesFlow(c.symbol));
}

function getFilteredAnomalies() {
  return state.allAnomalies.filter((a) => matchesFlow(a.symbol));
}

function updateFlowCounts() {
  const allCount = state.allQuotes.length;
  const eqCount = state.allQuotes.filter((q) => !isCryptoSymbol(q.symbol)).length;
  const cryptoCount = state.allQuotes.filter((q) => isCryptoSymbol(q.symbol)).length;
  document.getElementById("countAll").textContent = String(allCount);
  document.getElementById("countEquities").textContent = String(eqCount);
  document.getElementById("countCrypto").textContent = String(cryptoCount);
  document.getElementById("flowContextNote").textContent = FLOW_NOTES[state.activeFlow] || FLOW_NOTES.all;
}

function updateKpis(quotes, anomalies) {
  const gainers = quotes.filter((q) => Number(q.percent_change || 0) > 0).length;
  const losers = quotes.filter((q) => Number(q.percent_change || 0) < 0).length;
  const avgVal = quotes.length
    ? quotes.reduce((acc, q) => acc + Number(q.percent_change || 0), 0) / quotes.length
    : 0;

  animateNumber(document.getElementById("kpiSymbols"), quotes.length, (v) => String(Math.round(v)));
  document.getElementById("kpiBreadth").textContent = `${gainers} up / ${losers} down`;

  const avgEl = document.getElementById("kpiAvgChange");
  avgEl.className = `kpi-value mono ${avgVal >= 0 ? "text-up" : "text-down"}`;
  animateNumber(avgEl, avgVal, (v) => fmtPct(v));

  animateNumber(document.getElementById("kpiCandles"), state.totalCandlesCount, (v) =>
    Math.round(v).toLocaleString("en-US")
  );
  animateNumber(document.getElementById("kpiAnomalies"), anomalies.length, (v) =>
    Math.round(v).toLocaleString("en-US")
  );

  const latestQuoteTs = quotes.reduce((latest, q) => {
    if (!q.quoted_at) return latest;
    return !latest || new Date(q.quoted_at) > new Date(latest) ? q.quoted_at : latest;
  }, state.latestRunAt);

  document.getElementById("kpiLastRun").textContent = latestQuoteTs
    ? `Updated: ${fmtUtc(latestQuoteTs).slice(5, 16)} UTC`
    : "Updated: Just now";
}

function selectSymbol(symbol, { scrollToChart = false } = {}) {
  if (!symbol) return;
  if (symbol !== "ALL" && !matchesFlow(symbol)) {
    setActiveFlow("all", { targetSymbol: symbol });
    if (scrollToChart) {
      document.getElementById("primaryChartPanel")?.scrollIntoView({
        behavior: prefersReducedMotion() ? "auto" : "smooth",
        block: "nearest",
      });
    }
    return;
  }

  state.selectedSymbol = symbol;
  renderSymbolPills(getFilteredQuotes());
  updateSelectedSummary(true);
  renderCompanies(getFilteredCompanies());
  loadPrimaryChart();

  if (scrollToChart) {
    document.getElementById("primaryChartPanel")?.scrollIntoView({
      behavior: prefersReducedMotion() ? "auto" : "smooth",
      block: "nearest",
    });
  }
}

function renderSymbolPills(quotes) {
  const container = document.getElementById("symbolPills");
  container.innerHTML = "";
  if (!quotes.length) return;

  if (
    state.selectedSymbol !== "ALL" &&
    !quotes.some((q) => q.symbol === state.selectedSymbol)
  ) {
    state.selectedSymbol = "ALL";
  }

  const allBtn = document.createElement("button");
  allBtn.type = "button";
  allBtn.role = "tab";
  const allActive = state.selectedSymbol === "ALL";
  allBtn.setAttribute("aria-selected", String(allActive));
  allBtn.className = `symbol-pill symbol-pill-all${allActive ? " active" : ""}`;
  allBtn.textContent = "All";
  allBtn.addEventListener("click", () => selectSymbol("ALL"));
  container.appendChild(allBtn);

  for (const quote of quotes) {
    const isActive = quote.symbol === state.selectedSymbol;
    const pct = Number(quote.percent_change || 0);
    const dotClass = pct > 0 ? "pill-dot-up" : pct < 0 ? "pill-dot-down" : "";

    const btn = document.createElement("button");
    btn.type = "button";
    btn.role = "tab";
    btn.setAttribute("aria-selected", String(isActive));
    btn.className = `symbol-pill${isActive ? " active" : ""}`;
    btn.innerHTML = `<span class="pill-dot ${dotClass}" aria-hidden="true"></span>${escapeHtml(displaySymbol(quote.symbol))}`;
    btn.addEventListener("click", () => selectSymbol(quote.symbol));
    container.appendChild(btn);
  }
}

function updateSelectedSummary(shouldPulse = false) {
  const quotes = getFilteredQuotes();
  const strip = document.getElementById("selectedSymbolStrip");
  const titleEl = document.getElementById("primaryChartTitle");
  const descEl = document.getElementById("primaryChartDesc");
  const modeSwitcher = document.getElementById("chartModeSwitcher");

  if (state.selectedSymbol === "ALL") {
    titleEl.textContent = `${FLOW_TITLES[state.activeFlow] || "All Markets"} — Relative Performance`;
    descEl.textContent = "Comparing all tracked assets together — click any symbol pill above to view its dedicated chart";
    modeSwitcher.classList.add("hidden");

    document.getElementById("selLabel1").textContent = "Scope";
    document.getElementById("selLabel2").textContent = "Top Mover";
    document.getElementById("selLabel3").textContent = "Avg Return";
    document.getElementById("selLabel4").textContent = "Market Breadth";
    document.getElementById("selLabel5").textContent = "Latest Quote (UTC)";

    if (!quotes.length) {
      document.getElementById("selSymbol").textContent = "--";
      document.getElementById("selPrice").textContent = "--";
      document.getElementById("selChange").textContent = "--";
      document.getElementById("selHighLow").textContent = "--";
      document.getElementById("selUpdated").textContent = "--";
      return;
    }

    const sorted = [...quotes].sort(
      (a, b) => Number(b.percent_change || 0) - Number(a.percent_change || 0)
    );
    const top = sorted[0];
    const avg = quotes.reduce((s, q) => s + Number(q.percent_change || 0), 0) / quotes.length;
    const up = quotes.filter((q) => Number(q.percent_change || 0) > 0).length;
    const down = quotes.filter((q) => Number(q.percent_change || 0) < 0).length;
    const latestTs = quotes.reduce((latest, q) => {
      if (!q.quoted_at) return latest;
      return !latest || new Date(q.quoted_at) > new Date(latest) ? q.quoted_at : latest;
    }, null);

    document.getElementById("selSymbol").textContent = `${FLOW_TITLES[state.activeFlow]} (${quotes.length})`;
    document.getElementById("selPrice").textContent = `${displaySymbol(top.symbol)} ${fmtPct(top.percent_change)}`;
    const avgEl = document.getElementById("selChange");
    avgEl.textContent = fmtPct(avg);
    avgEl.className = `mono ${avg >= 0 ? "text-up" : "text-down"}`;
    document.getElementById("selHighLow").textContent = `${up} up / ${down} down`;
    document.getElementById("selUpdated").textContent = fmtUtc(latestTs);

    if (shouldPulse) pulseElement(strip, "flash");
    return;
  }

  const quote = quotes.find((q) => q.symbol === state.selectedSymbol);
  titleEl.textContent = `${displaySymbol(state.selectedSymbol)} — Price Action & VWAP`;
  descEl.textContent = "Close price compared against Volume-Weighted Average Price (VWAP)";
  modeSwitcher.classList.remove("hidden");
  requestAnimationFrame(() => moveSlidingIndicator("chartModeSwitcher", "modeIndicator", ".mode-tab.active"));

  document.getElementById("selLabel1").textContent = "Asset";
  document.getElementById("selLabel2").textContent = "Last Price";
  document.getElementById("selLabel3").textContent = "Change";
  document.getElementById("selLabel4").textContent = "Session High / Low";
  document.getElementById("selLabel5").textContent = "Latest Quote (UTC)";

  if (!quote) {
    document.getElementById("selSymbol").textContent = "--";
    document.getElementById("selPrice").textContent = "--";
    document.getElementById("selChange").textContent = "--";
    document.getElementById("selHighLow").textContent = "--";
    document.getElementById("selUpdated").textContent = "--";
    return;
  }

  document.getElementById("selSymbol").textContent = displaySymbol(quote.symbol);
  document.getElementById("selPrice").textContent = fmtPrice(quote.current_price);
  const changeEl = document.getElementById("selChange");
  const pct = Number(quote.percent_change || 0);
  changeEl.textContent = fmtPct(pct);
  changeEl.className = `mono ${pct >= 0 ? "text-up" : "text-down"}`;
  document.getElementById("selHighLow").textContent = `${fmtPrice(quote.high_price)} / ${fmtPrice(quote.low_price)}`;
  document.getElementById("selUpdated").textContent = fmtUtc(quote.quoted_at);

  if (shouldPulse) {
    pulseElement(strip, "flash");
  }
}

function destroyPrimaryChartIfKindChanged(nextKind) {
  if (state.charts.priceVwap && state.primaryChartKind !== nextKind) {
    state.charts.priceVwap.destroy();
    state.charts.priceVwap = null;
  }
  state.primaryChartKind = nextKind;
}

function renderMultiAssetChart(seriesMap, quotes) {
  const tagEl = document.getElementById("chartSessionTag");
  tagEl.textContent = "All Assets (%)";
  tagEl.classList.remove("hidden");

  destroyPrimaryChartIfKindChanged("multi");

  const quoteBySymbol = new Map(quotes.map((q) => [q.symbol, q]));
  const orderedSymbols = quotes.map((q) => q.symbol);

  // Build union of sorted timestamps across filtered symbols
  const tsSet = new Set();
  for (const sym of orderedSymbols) {
    const bars = seriesMap[sym] || [];
    if (bars.length) {
      for (const b of bars) tsSet.add(b.window_start);
    } else {
      const q = quoteBySymbol.get(sym);
      if (q && q.quoted_at) tsSet.add(q.quoted_at);
    }
  }

  const timestamps = Array.from(tsSet).sort((a, b) => new Date(a) - new Date(b));
  const labels = timestamps.map((t) => fmtUtc(t).slice(5, 16));

  const datasets = orderedSymbols.map((sym, idx) => {
    const color = PALETTE[idx % PALETTE.length];
    const bars = seriesMap[sym] || [];
    const quote = quoteBySymbol.get(sym);
    const prevClose = Number(quote?.prev_close || 0);
    const basePrice =
      prevClose > 0
        ? prevClose
        : Number(bars[0]?.open_price || bars[0]?.close_price || quote?.current_price || 1);

    const barMap = new Map(bars.map((b) => [b.window_start, b]));
    const rawPrices = [];
    const pctSeries = timestamps.map((ts) => {
      const bar = barMap.get(ts);
      if (bar) {
        const close = Number(bar.close_price);
        rawPrices.push(close);
        if (bars.length === 1 && quote && quote.percent_change !== undefined && quote.percent_change !== null) {
          return Number(quote.percent_change);
        }
        return basePrice > 0 ? Number((((close - basePrice) / basePrice) * 100).toFixed(2)) : 0;
      }
      if (!bars.length && quote && quote.quoted_at === ts) {
        rawPrices.push(Number(quote.current_price));
        return Number(quote.percent_change || 0);
      }
      rawPrices.push(null);
      return null;
    });

    const nonNullCount = pctSeries.filter((v) => v !== null).length;

    return {
      label: displaySymbol(sym),
      data: pctSeries,
      rawPrices,
      borderColor: color,
      backgroundColor: color,
      borderWidth: 2,
      fill: false,
      tension: 0.25,
      spanGaps: true,
      pointRadius: nonNullCount <= 2 ? 5 : 2,
      pointHoverRadius: 6,
    };
  });

  const animDuration = prefersReducedMotion() ? 0 : 450;

  if (state.charts.priceVwap) {
    state.charts.priceVwap.data.labels = labels;
    state.charts.priceVwap.data.datasets = datasets;
    state.charts.priceVwap.update("active");
    return;
  }

  const ctx = document.getElementById("priceVwapChart").getContext("2d");
  state.charts.priceVwap = new Chart(ctx, {
    type: "line",
    data: { labels, datasets },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: animDuration, easing: "easeOutQuart" },
      interaction: { mode: "nearest", axis: "x", intersect: false },
      plugins: {
        legend: {
          labels: { color: "#e6edf7", usePointStyle: true, boxWidth: 10 },
        },
        tooltip: {
          backgroundColor: "rgba(18, 24, 38, 0.96)",
          borderColor: "#233047",
          borderWidth: 1,
          callbacks: {
            label: (ctxItem) => {
              const val = ctxItem.parsed.y;
              const rawPrice = ctxItem.dataset.rawPrices?.[ctxItem.dataIndex];
              const priceSuffix = rawPrice != null ? ` (${fmtPrice(rawPrice)})` : "";
              return `${ctxItem.dataset.label}: ${fmtPct(val)}${priceSuffix}`;
            },
          },
        },
      },
      scales: {
        x: {
          ticks: { color: "#8b9bb4", maxTicksLimit: 10 },
          grid: { color: "rgba(35, 48, 71, 0.45)" },
        },
        y: {
          ticks: { color: "#8b9bb4", callback: (v) => `${Number(v) > 0 ? "+" : ""}${Number(v).toFixed(1)}%` },
          grid: { color: "rgba(35, 48, 71, 0.45)" },
        },
      },
    },
  });
}

function buildSingleSymbolDatasets(candles) {
  const fewPoints = candles.length <= 2;
  const pointRadius = fewPoints ? 6 : candles.length > 40 ? 0 : 3;

  if (state.chartMode === "range") {
    return [
      {
        label: "Session High",
        data: candles.map((c) => Number(c.high_price)),
        borderColor: "#22c55e",
        backgroundColor: "rgba(34, 197, 94, 0.1)",
        borderWidth: 2,
        fill: false,
        tension: 0.25,
        pointRadius,
        pointHoverRadius: 7,
      },
      {
        label: "Close Price",
        data: candles.map((c) => Number(c.close_price)),
        borderColor: "#38bdf8",
        backgroundColor: "rgba(56, 189, 248, 0.14)",
        borderWidth: 2.2,
        fill: false,
        tension: 0.25,
        pointRadius,
        pointHoverRadius: 7,
      },
      {
        label: "Session Low",
        data: candles.map((c) => Number(c.low_price)),
        borderColor: "#ef4444",
        backgroundColor: "rgba(239, 68, 68, 0.08)",
        borderDash: [4, 4],
        borderWidth: 1.8,
        fill: false,
        tension: 0.25,
        pointRadius,
        pointHoverRadius: 7,
      },
    ];
  }

  return [
    {
      label: "Close Price",
      data: candles.map((c) => Number(c.close_price)),
      borderColor: "#38bdf8",
      backgroundColor: "rgba(56, 189, 248, 0.14)",
      borderWidth: 2.2,
      fill: true,
      tension: 0.28,
      pointRadius,
      pointHoverRadius: 7,
      pointBackgroundColor: "#38bdf8",
    },
    {
      label: "VWAP",
      data: candles.map((c) => Number(c.vwap)),
      borderColor: "#f59e0b",
      borderDash: [5, 4],
      borderWidth: 2,
      fill: false,
      tension: 0.28,
      pointRadius: fewPoints ? 6 : 0,
      pointHoverRadius: 7,
      pointStyle: "rectRot",
      pointBackgroundColor: "#f59e0b",
    },
  ];
}

function renderSingleSymbolChart(candles) {
  state.latestCandles = candles;
  const tagEl = document.getElementById("chartSessionTag");
  if (candles.length === 1) {
    tagEl.textContent = "Snapshot";
    tagEl.classList.remove("hidden");
  } else {
    tagEl.classList.add("hidden");
  }

  destroyPrimaryChartIfKindChanged("single");

  const labels = candles.map((c) => fmtUtc(c.window_start).slice(5, 16));
  const datasets = buildSingleSymbolDatasets(candles);
  const animDuration = prefersReducedMotion() ? 0 : 450;

  if (state.charts.priceVwap) {
    state.charts.priceVwap.data.labels = labels;
    state.charts.priceVwap.data.datasets = datasets;
    state.charts.priceVwap.update("active");
    return;
  }

  const ctx = document.getElementById("priceVwapChart").getContext("2d");
  state.charts.priceVwap = new Chart(ctx, {
    type: "line",
    data: { labels, datasets },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: animDuration, easing: "easeOutQuart" },
      interaction: { mode: "index", intersect: false },
      plugins: {
        legend: { labels: { color: "#e6edf7", usePointStyle: true } },
        tooltip: {
          backgroundColor: "rgba(18, 24, 38, 0.96)",
          borderColor: "#233047",
          borderWidth: 1,
          callbacks: {
            label: (ctxItem) => `${ctxItem.dataset.label}: ${fmtPrice(ctxItem.parsed.y)}`,
          },
        },
      },
      scales: {
        x: {
          ticks: { color: "#8b9bb4", maxTicksLimit: 10 },
          grid: { color: "rgba(35, 48, 71, 0.45)" },
        },
        y: {
          ticks: { color: "#8b9bb4", callback: (v) => fmtPrice(v) },
          grid: { color: "rgba(35, 48, 71, 0.45)" },
        },
      },
    },
  });
}

function renderPerformanceChart(quotes) {
  const labels = quotes.map((q) => displaySymbol(q.symbol));
  const values = quotes.map((q) => Number(q.percent_change || 0));
  const colors = values.map((v) => (v >= 0 ? "rgba(34, 197, 94, 0.82)" : "rgba(239, 68, 68, 0.82)"));
  const animDuration = prefersReducedMotion() ? 0 : 450;

  if (state.charts.performance) {
    state.charts.performance.data.labels = labels;
    state.charts.performance.data.datasets[0].data = values;
    state.charts.performance.data.datasets[0].backgroundColor = colors;
    state.charts.performance.update("active");
    return;
  }

  const ctx = document.getElementById("performanceBarChart").getContext("2d");
  state.charts.performance = new Chart(ctx, {
    type: "bar",
    data: {
      labels,
      datasets: [
        {
          label: "Change (%)",
          data: values,
          backgroundColor: colors,
          borderRadius: 6,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: animDuration, easing: "easeOutQuart" },
      onClick: (_, elements) => {
        if (!elements.length) return;
        const idx = elements[0].index;
        const filtered = getFilteredQuotes();
        if (filtered[idx]) {
          selectSymbol(filtered[idx].symbol, { scrollToChart: true });
        }
      },
      onHover: (event, elements) => {
        if (event.native?.target) {
          event.native.target.style.cursor = elements.length ? "pointer" : "default";
        }
      },
      plugins: {
        legend: { display: false },
        tooltip: {
          backgroundColor: "rgba(18, 24, 38, 0.96)",
          borderColor: "#233047",
          borderWidth: 1,
          callbacks: {
            label: (item) => `Return: ${fmtPct(item.parsed.y)}`,
          },
        },
      },
      scales: {
        x: {
          ticks: { color: "#8b9bb4" },
          grid: { display: false },
        },
        y: {
          ticks: { color: "#8b9bb4", callback: (v) => `${v}%` },
          grid: { color: "rgba(35, 48, 71, 0.45)" },
        },
      },
    },
  });
}

function renderMarketShareChart(quotes) {
  const labels = quotes.map((q) => displaySymbol(q.symbol));
  const values = quotes.map((q) => {
    const cap = Number(q.market_capitalization || 0);
    return cap > 0 ? cap : Number(q.current_price || 1);
  });
  const bgColors = labels.map((_, idx) => PALETTE[idx % PALETTE.length]);
  const animDuration = prefersReducedMotion() ? 0 : 480;

  if (state.charts.marketShare) {
    state.charts.marketShare.data.labels = labels;
    state.charts.marketShare.data.datasets[0].data = values;
    state.charts.marketShare.data.datasets[0].backgroundColor = bgColors;
    state.charts.marketShare.update("active");
    return;
  }

  const ctx = document.getElementById("marketShareDonutChart").getContext("2d");
  state.charts.marketShare = new Chart(ctx, {
    type: "doughnut",
    data: {
      labels,
      datasets: [
        {
          data: values,
          backgroundColor: bgColors,
          borderColor: "#121826",
          borderWidth: 2,
          hoverOffset: 6,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      cutout: "62%",
      animation: { duration: animDuration, easing: "easeOutQuart" },
      plugins: {
        legend: {
          position: "right",
          labels: { color: "#e6edf7", boxWidth: 12 },
        },
      },
    },
  });
}

function renderAnomalies(rows) {
  const tbody = document.getElementById("anomaliesTableBody");
  const activeSeverity = document.getElementById("severityFilter").value;

  if (!rows.length) {
    const emptyMsg = activeSeverity
      ? `No ${activeSeverity} alerts in the current view.`
      : "No market alerts detected in the current view.";
    tbody.innerHTML = `<tr><td colspan="5" class="muted-cell">${escapeHtml(emptyMsg)}</td></tr>`;
    return;
  }

  tbody.innerHTML = rows
    .map((row) => {
      const sev = String(row.severity || "INFO").toUpperCase();
      const badgeCls =
        sev === "HIGH" ? "badge-high" : sev === "MEDIUM" ? "badge-medium" : "badge-info";
      return `
        <tr class="clickable-row" data-symbol="${escapeHtml(row.symbol)}">
          <td class="mono">${escapeHtml(fmtUtc(row.detected_at).slice(5, 19))}</td>
          <td class="mono"><strong>${escapeHtml(displaySymbol(row.symbol))}</strong></td>
          <td title="${escapeHtml(row.description)}">${escapeHtml(formatAlertType(row.anomaly_type))}</td>
          <td class="mono">${escapeHtml(fmtPrice(row.price))}</td>
          <td><span class="badge ${badgeCls}">${escapeHtml(sev)}</span></td>
        </tr>
      `;
    })
    .join("");

  tbody.querySelectorAll("tr.clickable-row").forEach((tr) => {
    tr.addEventListener("click", () => selectSymbol(tr.dataset.symbol, { scrollToChart: true }));
  });
}

function renderCompanies(rows) {
  const tbody = document.getElementById("companiesTableBody");
  if (!rows.length) {
    tbody.innerHTML = '<tr><td colspan="5" class="muted-cell">No asset profiles available in this view.</td></tr>';
    return;
  }

  tbody.innerHTML = rows
    .map((row) => {
      const pct = Number(row.percent_change || 0);
      const pctCls = pct >= 0 ? "text-up" : "text-down";
      const selectedCls = row.symbol === state.selectedSymbol ? " selected-row" : "";
      return `
        <tr class="clickable-row${selectedCls}" data-symbol="${escapeHtml(row.symbol)}">
          <td class="mono"><strong>${escapeHtml(displaySymbol(row.symbol))}</strong></td>
          <td>${escapeHtml(row.company_name || displaySymbol(row.symbol))}</td>
          <td>${escapeHtml(row.finnhub_industry || "--")}</td>
          <td class="mono">${escapeHtml(fmtPrice(row.current_price))}</td>
          <td class="mono ${pctCls}">${escapeHtml(fmtPct(row.percent_change))}</td>
        </tr>
      `;
    })
    .join("");

  tbody.querySelectorAll("tr.clickable-row").forEach((tr) => {
    tr.addEventListener("click", () => selectSymbol(tr.dataset.symbol, { scrollToChart: true }));
  });
}

function applyActiveView({ animateTables = false } = {}) {
  updateFlowCounts();
  const quotes = getFilteredQuotes();
  const companies = getFilteredCompanies();
  const anomalies = getFilteredAnomalies();

  updateKpis(quotes, anomalies);

  const emptyBanner = document.getElementById("emptyStateBanner");
  if (!state.allQuotes.length) {
    emptyBanner.classList.remove("hidden");
  } else {
    emptyBanner.classList.add("hidden");
  }

  renderSymbolPills(quotes);
  updateSelectedSummary(animateTables);
  renderPerformanceChart(quotes);
  renderMarketShareChart(quotes);
  renderCompanies(companies);
  renderAnomalies(anomalies);

  if (animateTables) {
    pulseElement(document.getElementById("companiesTableBody"));
    pulseElement(document.getElementById("anomaliesTableBody"));
  }

  if (quotes.length) {
    loadPrimaryChart();
  }
}

function setActiveFlow(flow, { targetSymbol = "ALL" } = {}) {
  if (state.activeFlow === flow && state.selectedSymbol === targetSymbol) return;
  state.activeFlow = flow;
  state.selectedSymbol = targetSymbol;
  document.querySelectorAll("#flowSwitcher .flow-tab").forEach((btn) => {
    const active = btn.dataset.flow === flow;
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-selected", String(active));
  });
  moveSlidingIndicator("flowSwitcher", "flowIndicator", ".flow-tab.active");
  applyActiveView({ animateTables: true });
}

function setChartMode(mode) {
  if (state.chartMode === mode) return;
  state.chartMode = mode;
  document.querySelectorAll("#chartModeSwitcher .mode-tab").forEach((btn) => {
    const active = btn.dataset.mode === mode;
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-selected", String(active));
  });
  moveSlidingIndicator("chartModeSwitcher", "modeIndicator", ".mode-tab.active");
  if (state.selectedSymbol !== "ALL" && state.latestCandles.length) {
    renderSingleSymbolChart(state.latestCandles);
  }
}

async function loadPrimaryChart() {
  const quotes = getFilteredQuotes();
  if (!quotes.length) return;

  const wrap = document.getElementById("priceChartWrap");
  wrap.classList.add("loading");
  try {
    if (state.selectedSymbol === "ALL") {
      const data = await fetchJson("/api/candles?symbol=ALL&limit=60");
      state.multiSeriesCache = data.series || {};
      renderMultiAssetChart(state.multiSeriesCache, quotes);
    } else {
      const data = await fetchJson(
        `/api/candles?symbol=${encodeURIComponent(state.selectedSymbol)}&limit=120`
      );
      renderSingleSymbolChart(data.candles || []);
    }
  } catch (err) {
    const label = state.selectedSymbol === "ALL" ? "all assets" : displaySymbol(state.selectedSymbol);
    showToast(`Could not load price series for ${label}: ${err.message}`);
  } finally {
    wrap.classList.remove("loading");
  }
}

async function loadAnomalies() {
  const severity = document.getElementById("severityFilter").value;
  const query = severity ? `?severity=${encodeURIComponent(severity)}&limit=50` : "?limit=50";
  try {
    const data = await fetchJson(`/api/anomalies${query}`);
    state.allAnomalies = data.anomalies || [];
    const filtered = getFilteredAnomalies();
    renderAnomalies(filtered);
    animateNumber(document.getElementById("kpiAnomalies"), filtered.length, (v) =>
      Math.round(v).toLocaleString("en-US")
    );
  } catch (err) {
    showToast(`Could not load market alerts: ${err.message}`);
  }
}

async function loadDashboard() {
  try {
    const severity = document.getElementById("severityFilter").value;
    const anomalyQuery = severity ? `?severity=${encodeURIComponent(severity)}&limit=50` : "?limit=50";

    const [overview, companiesRes, anomaliesRes] = await Promise.all([
      fetchJson("/api/overview"),
      fetchJson("/api/companies"),
      fetchJson(`/api/anomalies${anomalyQuery}`),
    ]);

    const kpis = overview.kpis || {};
    state.allQuotes = overview.quotes || [];
    state.allCompanies = companiesRes.companies || [];
    state.allAnomalies = anomaliesRes.anomalies || [];
    state.totalCandlesCount = Number(kpis.total_candles || 0);
    state.latestRunAt = overview.latest_run ? overview.latest_run.finished_at : null;

    applyActiveView({ animateTables: false });
    setStatus(true, "Live Connected");
  } catch (err) {
    setStatus(false, "Reconnecting...");
    showToast(`Unable to refresh market feed: ${err.message}`);
  }
}

async function triggerLiveRefresh() {
  const btn = document.getElementById("refreshLiveBtn");
  btn.disabled = true;
  btn.textContent = "Syncing...";
  try {
    const res = await fetchJson("/api/refresh", { method: "POST" });
    if (res.status === "cached") {
      showToast(res.message || "Market data is already up to date.");
    } else {
      showToast(`Live market quotes synced for ${res.symbols_fetched} assets.`);
    }
    state.countdownSeconds = 60;
    await loadDashboard();
  } catch (err) {
    showToast(`Live sync unavailable: ${err.message}`);
  } finally {
    btn.disabled = false;
    btn.textContent = "Refresh Live";
  }
}

function setupAutoRefresh() {
  const toggle = document.getElementById("autoRefreshToggle");
  const label = document.getElementById("autoRefreshLabel");

  const tick = () => {
    if (!toggle.checked) {
      label.textContent = "Auto off";
      return;
    }
    state.countdownSeconds -= 1;
    if (state.countdownSeconds <= 0) {
      state.countdownSeconds = 60;
      loadDashboard();
    }
    label.textContent = `Auto ${state.countdownSeconds}s`;
  };

  toggle.addEventListener("change", () => {
    state.countdownSeconds = 60;
    label.textContent = toggle.checked ? "Auto 60s" : "Auto off";
  });

  window.clearInterval(state.countdownTimer);
  state.countdownTimer = window.setInterval(tick, 1000);
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("refreshLiveBtn").addEventListener("click", triggerLiveRefresh);
  document.getElementById("severityFilter").addEventListener("change", loadAnomalies);

  document.querySelectorAll("#flowSwitcher .flow-tab").forEach((btn) => {
    btn.addEventListener("click", () => setActiveFlow(btn.dataset.flow));
  });

  document.querySelectorAll("#chartModeSwitcher .mode-tab").forEach((btn) => {
    btn.addEventListener("click", () => setChartMode(btn.dataset.mode));
  });

  const syncIndicators = () => {
    moveSlidingIndicator("flowSwitcher", "flowIndicator", ".flow-tab.active");
    moveSlidingIndicator("chartModeSwitcher", "modeIndicator", ".mode-tab.active");
  };

  window.addEventListener("resize", syncIndicators);
  requestAnimationFrame(syncIndicators);

  setupAutoRefresh();
  loadDashboard();
});
