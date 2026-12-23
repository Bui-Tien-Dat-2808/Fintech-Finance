"use strict";

const state = {
  selectedSymbol: null,
  quotes: [],
  charts: {
    priceVwap: null,
    performance: null,
    marketShare: null,
  },
  refreshTimer: null,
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
];

function fmtPrice(val) {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
  const num = Number(val);
  return num >= 1000
    ? `$${num.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`
    : `$${num.toFixed(2)}`;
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

function shortSymbol(symbol) {
  return symbol.startsWith("BINANCE:") ? symbol.replace("BINANCE:", "") : symbol;
}

function escapeHtml(text) {
  return String(text ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function showToast(message) {
  const banner = document.getElementById("toastBanner");
  banner.textContent = message;
  banner.classList.remove("hidden");
  window.clearTimeout(banner._hideTimer);
  banner._hideTimer = window.setTimeout(() => {
    banner.classList.add("hidden");
  }, 4500);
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
    throw new Error(payload.detail || `HTTP ${resp.status}`);
  }
  return payload;
}

function renderSymbolPills(quotes) {
  const container = document.getElementById("symbolPills");
  container.innerHTML = "";
  if (!quotes.length) return;

  if (!state.selectedSymbol || !quotes.some((q) => q.symbol === state.selectedSymbol)) {
    state.selectedSymbol = quotes[0].symbol;
  }

  for (const quote of quotes) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `symbol-pill${quote.symbol === state.selectedSymbol ? " active" : ""}`;
    btn.textContent = shortSymbol(quote.symbol);
    btn.addEventListener("click", () => {
      state.selectedSymbol = quote.symbol;
      renderSymbolPills(state.quotes);
      updateSelectedSummary();
      loadCandles(quote.symbol);
    });
    container.appendChild(btn);
  }
}

function updateSelectedSummary() {
  const quote = state.quotes.find((q) => q.symbol === state.selectedSymbol);
  if (!quote) return;

  document.getElementById("selSymbol").textContent = quote.symbol;
  document.getElementById("selPrice").textContent = fmtPrice(quote.current_price);
  const changeEl = document.getElementById("selChange");
  const pct = Number(quote.percent_change || 0);
  changeEl.textContent = fmtPct(pct);
  changeEl.className = `mono ${pct >= 0 ? "text-up" : "text-down"}`;
  document.getElementById("selHighLow").textContent = `${fmtPrice(quote.high_price)} / ${fmtPrice(quote.low_price)}`;
  document.getElementById("selUpdated").textContent = fmtUtc(quote.quoted_at);
}

function renderPriceVwapChart(candles) {
  const ctx = document.getElementById("priceVwapChart").getContext("2d");
  if (state.charts.priceVwap) {
    state.charts.priceVwap.destroy();
  }

  const labels = candles.map((c) => fmtUtc(c.window_start).slice(5, 16));
  const closeSeries = candles.map((c) => Number(c.close_price));
  const vwapSeries = candles.map((c) => Number(c.vwap));

  state.charts.priceVwap = new Chart(ctx, {
    type: "line",
    data: {
      labels,
      datasets: [
        {
          label: "Close Price",
          data: closeSeries,
          borderColor: "#38bdf8",
          backgroundColor: "rgba(56, 189, 248, 0.14)",
          borderWidth: 2,
          fill: true,
          tension: 0.25,
          pointRadius: candles.length > 40 ? 0 : 3,
        },
        {
          label: "VWAP",
          data: vwapSeries,
          borderColor: "#f59e0b",
          borderDash: [5, 4],
          borderWidth: 1.8,
          fill: false,
          tension: 0.25,
          pointRadius: 0,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: { mode: "index", intersect: false },
      plugins: {
        legend: { labels: { color: "#e6edf7" } },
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
  const ctx = document.getElementById("performanceBarChart").getContext("2d");
  if (state.charts.performance) {
    state.charts.performance.destroy();
  }

  const labels = quotes.map((q) => shortSymbol(q.symbol));
  const values = quotes.map((q) => Number(q.percent_change || 0));
  const colors = values.map((v) => (v >= 0 ? "rgba(34, 197, 94, 0.8)" : "rgba(239, 68, 68, 0.8)"));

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
      plugins: {
        legend: { display: false },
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
  const ctx = document.getElementById("marketShareDonutChart").getContext("2d");
  if (state.charts.marketShare) {
    state.charts.marketShare.destroy();
  }

  const labels = quotes.map((q) => shortSymbol(q.symbol));
  const values = quotes.map((q) => {
    const cap = Number(q.market_capitalization || 0);
    return cap > 0 ? cap : Number(q.current_price || 1);
  });

  state.charts.marketShare = new Chart(ctx, {
    type: "doughnut",
    data: {
      labels,
      datasets: [
        {
          data: values,
          backgroundColor: labels.map((_, idx) => PALETTE[idx % PALETTE.length]),
          borderColor: "#121826",
          borderWidth: 2,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      cutout: "62%",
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
  if (!rows.length) {
    tbody.innerHTML = '<tr><td colspan="5" class="muted-cell">No market anomalies detected yet.</td></tr>';
    return;
  }

  tbody.innerHTML = rows
    .map((row) => {
      const sev = String(row.severity || "INFO").toUpperCase();
      const badgeCls =
        sev === "HIGH" ? "badge-high" : sev === "MEDIUM" ? "badge-medium" : "badge-info";
      return `
        <tr>
          <td class="mono">${escapeHtml(fmtUtc(row.detected_at).slice(5, 19))}</td>
          <td class="mono"><strong>${escapeHtml(shortSymbol(row.symbol))}</strong></td>
          <td title="${escapeHtml(row.description)}">${escapeHtml(row.anomaly_type)}</td>
          <td class="mono">${escapeHtml(fmtPrice(row.price))}</td>
          <td><span class="badge ${badgeCls}">${escapeHtml(sev)}</span></td>
        </tr>
      `;
    })
    .join("");
}

function renderCompanies(rows) {
  const tbody = document.getElementById("companiesTableBody");
  if (!rows.length) {
    tbody.innerHTML = '<tr><td colspan="5" class="muted-cell">No company profiles synced yet.</td></tr>';
    return;
  }

  tbody.innerHTML = rows
    .map((row) => {
      const pct = Number(row.percent_change || 0);
      const pctCls = pct >= 0 ? "text-up" : "text-down";
      return `
        <tr>
          <td class="mono"><strong>${escapeHtml(shortSymbol(row.symbol))}</strong></td>
          <td>${escapeHtml(row.company_name || row.symbol)}</td>
          <td>${escapeHtml(row.finnhub_industry || "--")}</td>
          <td class="mono">${escapeHtml(fmtPrice(row.current_price))}</td>
          <td class="mono ${pctCls}">${escapeHtml(fmtPct(row.percent_change))}</td>
        </tr>
      `;
    })
    .join("");
}

async function loadCandles(symbol) {
  if (!symbol) return;
  try {
    const data = await fetchJson(`/api/candles?symbol=${encodeURIComponent(symbol)}&limit=120`);
    renderPriceVwapChart(data.candles || []);
  } catch (err) {
    showToast(`Could not load candles for ${symbol}: ${err.message}`);
  }
}

async function loadAnomalies() {
  const severity = document.getElementById("severityFilter").value;
  const query = severity ? `?severity=${encodeURIComponent(severity)}&limit=50` : "?limit=50";
  try {
    const data = await fetchJson(`/api/anomalies${query}`);
    renderAnomalies(data.anomalies || []);
  } catch (err) {
    showToast(`Could not load anomalies: ${err.message}`);
  }
}

async function loadDashboard() {
  try {
    const [overview, companiesRes] = await Promise.all([
      fetchJson("/api/overview"),
      fetchJson("/api/companies"),
    ]);

    const kpis = overview.kpis || {};
    state.quotes = overview.quotes || [];

    document.getElementById("kpiSymbols").textContent = String(kpis.active_symbols ?? 0);
    document.getElementById("kpiBreadth").textContent = `${kpis.gainers ?? 0} up / ${kpis.losers ?? 0} down`;

    const avgEl = document.getElementById("kpiAvgChange");
    const avgVal = Number(kpis.avg_percent_change || 0);
    avgEl.textContent = fmtPct(avgVal);
    avgEl.className = `kpi-value mono ${avgVal >= 0 ? "text-up" : "text-down"}`;

    document.getElementById("kpiCandles").textContent = Number(kpis.total_candles || 0).toLocaleString();
    document.getElementById("kpiAnomalies").textContent = Number(kpis.total_anomalies || 0).toLocaleString();
    document.getElementById("kpiLastRun").textContent = overview.latest_run
      ? `Last run: ${fmtUtc(overview.latest_run.finished_at).slice(5, 16)} UTC`
      : "Last run: Live / On-Demand";

    const emptyBanner = document.getElementById("emptyStateBanner");
    if (!state.quotes.length) {
      emptyBanner.classList.remove("hidden");
    } else {
      emptyBanner.classList.add("hidden");
      renderSymbolPills(state.quotes);
      updateSelectedSummary();
      renderPerformanceChart(state.quotes);
      renderMarketShareChart(state.quotes);
      await loadCandles(state.selectedSymbol);
    }

    renderCompanies(companiesRes.companies || []);
    await loadAnomalies();
    setStatus(true, "Live Connected");
  } catch (err) {
    setStatus(false, "API Degraded");
    showToast(`Dashboard sync error: ${err.message}`);
  }
}

async function triggerLiveRefresh() {
  const btn = document.getElementById("refreshLiveBtn");
  btn.disabled = true;
  btn.textContent = "Refreshing...";
  try {
    const res = await fetchJson("/api/refresh", { method: "POST" });
    if (res.status === "cached") {
      showToast(res.message || "Served from recent cache.");
    } else {
      showToast(
        `Refreshed ${res.symbols_fetched} symbols, ${res.candles_built} candles, ${res.anomalies_detected} anomalies.`
      );
    }
    await loadDashboard();
  } catch (err) {
    showToast(`Live refresh failed: ${err.message}`);
  } finally {
    btn.disabled = false;
    btn.textContent = "Refresh Live";
  }
}

function setupAutoRefresh() {
  const toggle = document.getElementById("autoRefreshToggle");
  const resetTimer = () => {
    window.clearInterval(state.refreshTimer);
    if (toggle.checked) {
      state.refreshTimer = window.setInterval(loadDashboard, 60000);
    }
  };
  toggle.addEventListener("change", resetTimer);
  resetTimer();
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("refreshLiveBtn").addEventListener("click", triggerLiveRefresh);
  document.getElementById("severityFilter").addEventListener("change", loadAnomalies);
  setupAutoRefresh();
  loadDashboard();
});
