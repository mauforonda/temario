import * as Plot from "@observablehq/plot";

// --- Configuración de periodos (de situacion / temas_economicos) ------------

const PERIODOS = [
  { id: "1_dia", etiqueta: "1 día", dias: 1, descripcion: "el último día" },
  { id: "3_dias", etiqueta: "3 días", dias: 3, descripcion: "los últimos 3 días" },
  { id: "1_semana", etiqueta: "1 semana", dias: 7, descripcion: "la última semana" },
  { id: "1_mes", etiqueta: "1 mes", dias: 30, descripcion: "el último mes" },
];

const UMBRAL_MINIMO = 3;
const PARTICIPACION_MINIMA = 0.01; // 1% del total de publicaciones del periodo actual

const MARGEN_BARRAS = { top: 18, right: 18, bottom: 28, left: 18 };
const ALTO_FILA = 30;
const PADDING_INTERNO = 0.18;
const PADDING_EXTERNO = 0.14;

const ALTO_MINI = 112;
const MARGEN_MINI = { top: 18, right: 12, bottom: 24, left: 32 };

const MESES_ES = [
  "Enero",
  "Febrero",
  "Marzo",
  "Abril",
  "Mayo",
  "Junio",
  "Julio",
  "Agosto",
  "Septiembre",
  "Octubre",
  "Noviembre",
  "Diciembre",
];

const fmtEntero = new Intl.NumberFormat("es-BO", { maximumFractionDigits: 0 });

// --- Estado -----------------------------------------------------------------

const state = {
  days: [],
  dates: [],
  topics: [],
  seriesByTopic: new Map(),
  postsByTopic: new Map(),
  periodo: PERIODOS[2], // 1 semana por defecto
  ranking: [],
  umbral: UMBRAL_MINIMO,
  usaPorcentaje: false,
  dominioX: [-1, 1],
  anchoChart: 0,
  fijadoId: null,
  hoverId: null,
  // Estado del mini-chart para scrub horizontal sin re-renderizar el SVG
  miniSerie: [],
  miniWidth: 0,
  miniMaxY: 1,
  miniColorClass: "trend-better",
  miniHoverIdx: null,
};

// --- Elementos DOM ----------------------------------------------------------

const elSubtitle = document.getElementById("block-subtitle");
const elLatestValue = document.getElementById("latest-value");
const elValueMain = document.getElementById("value-main");
const elTopicContext = document.getElementById("topic-context");
const elPeriodStrip = document.getElementById("period-strip");
const elMarco = document.getElementById("chart-marco");
const elChartBase = document.getElementById("chart-base");
const elMiniPanel = document.getElementById("mini-chart-panel");
const elMiniDate = document.getElementById("mini-chart-date");
const elMiniValue = document.getElementById("mini-chart-value");
const elMiniWrap = document.getElementById("mini-chart-wrap");
const elMiniBase = document.getElementById("mini-chart-base");
const elMiniRule = document.getElementById("mini-hover-rule");
const elMiniPoint = document.getElementById("mini-hover-point");
const elFootnote = document.getElementById("chart-footnote");
const elPostDots = document.getElementById("topic-post-dots");
const elTooltip = document.getElementById("post-tooltip");
const elTooltipMeta = document.getElementById("post-tooltip-meta");
const elTooltipLink = document.getElementById("post-tooltip-link");
const elTooltipText = document.getElementById("post-tooltip-text");

// --- Utilidades de formato --------------------------------------------------

function parseIsoUtc(iso) {
  const [y, m, d] = iso.split("-").map(Number);
  return new Date(Date.UTC(y, m - 1, d));
}

function formatSigned(valor) {
  const abs = fmtEntero.format(Math.abs(valor));
  if (valor > 0) return `+${abs}`;
  if (valor < 0) return `−${abs}`;
  return "0";
}

function formatDayMonth(date) {
  return `${date.getUTCDate()} de ${MESES_ES[date.getUTCMonth()]}`;
}

function formatPublicaciones(n) {
  return `${fmtEntero.format(n)} ${n === 1 ? "publicación" : "publicaciones"}`;
}

// --- Modelo de variaciones y series -----------------------------------------

function buildSeriesIndex(raw) {
  const days = raw.days;
  const dates = days.map(parseIsoUtc);
  const nDays = days.length;

  const byTopic = new Map();
  for (const t of raw.topics) {
    byTopic.set(t.id, new Uint32Array(nDays));
  }
  for (const [tid, dayIdx, posts] of raw.counts) {
    const arr = byTopic.get(tid);
    if (arr && dayIdx >= 0 && dayIdx < nDays) {
      arr[dayIdx] = posts;
    }
  }

  state.days = days;
  state.dates = dates;
  state.topics = raw.topics;
  state.seriesByTopic = byTopic;

  const postsMap = new Map();
  if (raw.posts && typeof raw.posts === "object") {
    for (const [tidStr, list] of Object.entries(raw.posts)) {
      postsMap.set(
        Number(tidStr),
        list.map(([id, user, fecha, text]) => ({ id, user, fecha, text })),
      );
    }
  }
  state.postsByTopic = postsMap;
}

function computeRanking(dias) {
  const nDays = state.days.length;
  const curStart = Math.max(0, nDays - dias);
  const prevEnd = curStart;
  const prevStart = Math.max(0, prevEnd - dias);

  let totalActual = 0;
  const rawItems = [];
  for (const topic of state.topics) {
    const arr = state.seriesByTopic.get(topic.id);
    if (!arr) continue;

    let actual = 0;
    for (let i = curStart; i < nDays; i++) actual += arr[i];
    totalActual += actual;

    let previo = 0;
    for (let i = prevStart; i < prevEnd; i++) previo += arr[i];

    const delta = actual - previo;
    if (delta === 0) continue;

    rawItems.push({
      id: topic.id,
      name: topic.name,
      actual,
      previo,
      delta,
    });
  }

  const umbralPct = Math.ceil(totalActual * PARTICIPACION_MINIMA);
  const usaPorcentaje = umbralPct >= UMBRAL_MINIMO;
  const umbral = Math.max(UMBRAL_MINIMO, umbralPct);

  const ranking = rawItems
    .filter((d) => Math.abs(d.delta) >= umbral)
    .sort((a, b) => b.delta - a.delta || b.actual - a.actual);

  const maxAbs = Math.max(...ranking.map((d) => Math.abs(d.delta)), 1);

  return {
    ranking: ranking.map((d) => ({
      ...d,
      opacidad: Math.abs(d.delta) / maxAbs,
    })),
    umbral,
    usaPorcentaje,
    dominioX: [-maxAbs, maxAbs],
  };
}

function getTopicSeries(topicId) {
  const arr = state.seriesByTopic.get(topicId);
  if (!arr) return [];
  return state.dates.map((fecha, i) => ({
    fecha,
    fechaClave: state.days[i],
    valor: arr[i],
  }));
}

function getActiveTopic() {
  // Si hay un tema fijado con clic/tap, se mantiene fijo ignorando el hover
  if (state.fijadoId != null) {
    const byPin = state.ranking.find((d) => d.id === state.fijadoId);
    if (byPin) return byPin;
  }
  const byHover = state.ranking.find((d) => d.id === state.hoverId);
  if (byHover) return byHover;
  return state.ranking[0] ?? null;
}

// --- Controles de periodo ---------------------------------------------------

function renderPeriodButtons() {
  elPeriodStrip.replaceChildren(
    ...PERIODOS.map((opcion) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.textContent = opcion.etiqueta;
      btn.classList.toggle("activo", opcion.id === state.periodo.id);
      btn.addEventListener("click", () => {
        if (state.periodo.id === opcion.id) return;
        state.periodo = opcion;
        state.fijadoId = null;
        state.hoverId = null;
        state.miniHoverIdx = null;
        recomputeForPeriod();
        renderPeriodButtons();
        renderAll();
      });
      return btn;
    }),
  );
}

function recomputeForPeriod() {
  const { ranking, umbral, usaPorcentaje, dominioX } = computeRanking(state.periodo.dias);
  state.ranking = ranking;
  state.umbral = umbral;
  state.usaPorcentaje = usaPorcentaje;
  state.dominioX = dominioX;
  if (state.fijadoId != null && !ranking.some((d) => d.id === state.fijadoId)) {
    state.fijadoId = null;
  }
}

// --- Readout superior -------------------------------------------------------

function renderReadout(activo) {
  elSubtitle.textContent = `Variación en publicaciones durante ${state.periodo.descripcion} frente al periodo previo`;
  elFootnote.textContent = state.usaPorcentaje
    ? `Temas con una variación de al menos ${fmtEntero.format(state.umbral)} publicaciones (1% del periodo)`
    : `Temas con una variación de al menos ${fmtEntero.format(state.umbral)} publicaciones`;

  if (!activo) {
    elValueMain.textContent = "—";
    elTopicContext.textContent = "";
    elTopicContext.title = "";
    return;
  }

  const sube = activo.delta >= 0;
  elLatestValue.classList.toggle("trend-better", sube);
  elLatestValue.classList.toggle("trend-worse", !sube);

  elValueMain.textContent = formatSigned(activo.delta);
  elTopicContext.textContent = activo.name;
  elTopicContext.title = activo.name;
}

// --- Mini-chart en posición fija + overlay de scrub -------------------------

function updateMiniOverlay() {
  const serie = state.miniSerie;
  if (!serie.length || !state.miniWidth) {
    elMiniDate.textContent = "";
    elMiniValue.textContent = "";
    elMiniRule.style.display = "none";
    elMiniPoint.style.display = "none";
    return;
  }

  const idx =
    state.miniHoverIdx != null && state.miniHoverIdx >= 0 && state.miniHoverIdx < serie.length
      ? state.miniHoverIdx
      : serie.length - 1;
  const punto = serie[idx];

  const innerW = state.miniWidth - MARGEN_MINI.left - MARGEN_MINI.right;
  const innerH = ALTO_MINI - MARGEN_MINI.top - MARGEN_MINI.bottom;
  const fracX = serie.length > 1 ? idx / (serie.length - 1) : 1;
  const x = MARGEN_MINI.left + fracX * innerW;
  const y = MARGEN_MINI.top + (1 - punto.valor / state.miniMaxY) * innerH;

  elMiniDate.textContent = formatDayMonth(punto.fecha);
  elMiniValue.textContent = formatPublicaciones(punto.valor);

  elMiniRule.style.display = "";
  elMiniRule.style.left = `${x}px`;

  elMiniPoint.style.display = "";
  elMiniPoint.classList.toggle("trend-better", state.miniColorClass === "trend-better");
  elMiniPoint.classList.toggle("trend-worse", state.miniColorClass === "trend-worse");
  elMiniPoint.style.left = `${x}px`;
  elMiniPoint.style.top = `${y}px`;
}

function renderMiniChart(activo) {
  if (!activo || !state.anchoChart) {
    elMiniPanel.style.display = "none";
    elMiniBase.replaceChildren();
    state.miniSerie = [];
    updateMiniOverlay();
    return;
  }

  const serie = getTopicSeries(activo.id);
  if (!serie.length) {
    elMiniPanel.style.display = "none";
    state.miniSerie = [];
    updateMiniOverlay();
    return;
  }

  elMiniPanel.style.display = "";
  elMiniPanel.classList.toggle("is-interactive", state.fijadoId != null);

  const miniWidth = Math.max(
    160,
    Math.min(Math.round(state.anchoChart * 0.46), Math.max(state.anchoChart - 120, 160)),
  );
  elMiniPanel.style.setProperty("--mini-chart-width", `${miniWidth}px`);

  const sube = activo.delta >= 0;
  const colorSerie = sube ? "var(--chart-better)" : "var(--chart-worse)";
  const maxVal = Math.max(...serie.map((d) => d.valor), 1);
  const maxY = maxVal + Math.max(1, maxVal * 0.12);
  const gradientId = "topic-mini-gradient";

  state.miniSerie = serie;
  state.miniWidth = miniWidth;
  state.miniMaxY = maxY;
  state.miniColorClass = sube ? "trend-better" : "trend-worse";

  const plot = Plot.plot({
    width: miniWidth,
    height: ALTO_MINI,
    marginTop: MARGEN_MINI.top,
    marginRight: MARGEN_MINI.right,
    marginBottom: MARGEN_MINI.bottom,
    marginLeft: MARGEN_MINI.left,
    style: {
      background: "transparent",
      overflow: "visible",
      color: "var(--text-muted)",
    },
    x: {
      type: "utc",
      ticks: 3,
      tickSize: 0,
      label: null,
      grid: true,
    },
    y: {
      domain: [0, maxY],
      ticks: 3,
      tickSize: 0,
      tickFormat: (d) => fmtEntero.format(d),
      grid: true,
      label: null,
    },
    marks: [
      Plot.frame({
        fill: "var(--bg-page)",
        fillOpacity: 0.65,
        stroke: "none",
      }),
      Plot.ruleY([0], {
        stroke: "var(--separator)",
        strokeWidth: 1,
      }),
      Plot.areaY(serie, {
        x: "fecha",
        y1: "valor",
        y2: 0,
        curve: "step",
        fill: `url(#${gradientId})`,
      }),
      Plot.lineY(serie, {
        x: "fecha",
        y: "valor",
        curve: "step",
        stroke: colorSerie,
        strokeWidth: 1.6,
      }),
    ],
  });

  const defs = document.createElementNS("http://www.w3.org/2000/svg", "defs");
  defs.innerHTML = `
    <linearGradient id="${gradientId}" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="${colorSerie}" stop-opacity="0.22"></stop>
      <stop offset="100%" stop-color="${colorSerie}" stop-opacity="0.02"></stop>
    </linearGradient>
  `;
  plot.insertBefore(defs, plot.firstChild);
  elMiniBase.replaceChildren(plot);
  updateMiniOverlay();
}

// --- Chart horizontal principal (de ChartDivisiones.svelte) -----------------

function getAltoChart() {
  return Math.max(
    220,
    state.ranking.length * ALTO_FILA + MARGEN_BARRAS.top + MARGEN_BARRAS.bottom,
  );
}

function getColorBarra(fila) {
  const base = fila.delta >= 0 ? "var(--chart-better)" : "var(--chart-worse)";
  return `color-mix(in srgb, ${base} ${12 + fila.opacidad * 78}%, transparent)`;
}

function renderBarChart(activo) {
  if (!state.ranking.length || !state.anchoChart) {
    elChartBase.replaceChildren();
    return;
  }

  const [minX, maxX] = state.dominioX;
  const alto = getAltoChart();
  const activos = activo ? [activo] : [];
  const labelLineWidth = Math.max(
    11,
    Math.min(30, Math.floor((state.anchoChart * 0.44) / 10.5)),
  );

  const plot = Plot.plot({
    width: state.anchoChart,
    height: alto,
    marginTop: MARGEN_BARRAS.top,
    marginRight: MARGEN_BARRAS.right,
    marginBottom: MARGEN_BARRAS.bottom,
    marginLeft: MARGEN_BARRAS.left,
    insetLeft: 38,
    insetRight: 38,
    style: {
      background: "transparent",
      color: "var(--text-muted)",
      overflow: "visible",
    },
    x: {
      domain: [minX, maxX],
      ticks: 4,
      tickSize: 0,
      tickFormat: (d) => formatSigned(d),
      grid: true,
      label: null,
    },
    y: {
      domain: state.ranking.map((d) => d.id),
      axis: null,
      label: null,
      paddingInner: PADDING_INTERNO,
      paddingOuter: PADDING_EXTERNO,
    },
    marks: [
      Plot.ruleX([0], {
        stroke: "var(--separator)",
        strokeWidth: 1,
      }),
      Plot.barX(state.ranking, {
        filter: (d) => d.delta > 0,
        x: "delta",
        y: "id",
        fill: getColorBarra,
        stroke: (d) => (d.id === state.fijadoId ? "var(--text-muted)" : "none"),
        strokeWidth: (d) => (d.id === state.fijadoId ? 0.6 : 0),
        insetTop: 9,
        insetBottom: 9,
        rx2: 2,
      }),
      Plot.barX(state.ranking, {
        filter: (d) => d.delta < 0,
        x: "delta",
        y: "id",
        fill: getColorBarra,
        stroke: (d) => (d.id === state.fijadoId ? "var(--text-muted)" : "none"),
        strokeWidth: (d) => (d.id === state.fijadoId ? 0.6 : 0),
        insetTop: 9,
        insetBottom: 9,
        rx1: 2,
      }),
      Plot.text(
        state.ranking.filter((d) => d.delta >= 0),
        {
          x: 0,
          y: "id",
          text: "name",
          fill: (d) => (d.id === activo?.id ? "var(--text)" : "var(--text-muted)"),
          fontWeight: (d) => (d.id === activo?.id ? 600 : 400),
          textAnchor: "start",
          dx: 4,
          dy: -13,
          fontSize: 11,
          lineWidth: labelLineWidth,
          textOverflow: "ellipsis",
        },
      ),
      Plot.text(
        state.ranking.filter((d) => d.delta < 0),
        {
          x: 0,
          y: "id",
          text: "name",
          fill: (d) => (d.id === activo?.id ? "var(--text)" : "var(--text-muted)"),
          fontWeight: (d) => (d.id === activo?.id ? 600 : 400),
          textAnchor: "end",
          dx: -4,
          dy: -13,
          fontSize: 11,
          lineWidth: labelLineWidth,
          textOverflow: "ellipsis",
        },
      ),
      Plot.text(
        activos.filter((d) => d.delta >= 0),
        {
          x: "delta",
          y: "id",
          text: (d) => formatSigned(d.delta),
          fill: "var(--chart-better)",
          textAnchor: "start",
          dx: 7,
          fontSize: 11,
          fontWeight: 700,
        },
      ),
      Plot.text(
        activos.filter((d) => d.delta < 0),
        {
          x: "delta",
          y: "id",
          text: (d) => formatSigned(d.delta),
          fill: "var(--chart-worse)",
          textAnchor: "end",
          dx: -7,
          fontSize: 11,
          fontWeight: 700,
        },
      ),
    ],
  });

  elChartBase.replaceChildren(plot);
}

// --- Puntos de muestra de posts + tooltip estilo Kumo UI --------------------

const DOT_OPACITIES = [1.0, 0.78, 0.58, 0.4, 0.24];
let tooltipCloseTimer = 0;
let tooltipPinnedPostId = null;
let tooltipActiveButton = null;

function clearTooltipTimer() {
  if (tooltipCloseTimer) {
    clearTimeout(tooltipCloseTimer);
    tooltipCloseTimer = 0;
  }
}

function hidePostTooltip({ force = false } = {}) {
  clearTooltipTimer();
  if (!force && tooltipPinnedPostId !== null) return;
  tooltipPinnedPostId = null;
  if (tooltipActiveButton) {
    tooltipActiveButton.classList.remove("is-open");
    tooltipActiveButton = null;
  }
  elTooltip.hidden = true;
}

function scheduleHidePostTooltip() {
  if (tooltipPinnedPostId !== null) return;
  clearTooltipTimer();
  tooltipCloseTimer = setTimeout(() => {
    tooltipCloseTimer = 0;
    hidePostTooltip({ force: true });
  }, 120);
}

function showPostTooltip(anchorEl, post, { pin = false } = {}) {
  clearTooltipTimer();
  if (tooltipActiveButton && tooltipActiveButton !== anchorEl) {
    tooltipActiveButton.classList.remove("is-open");
  }
  tooltipActiveButton = anchorEl;
  anchorEl.classList.add("is-open");
  if (pin) {
    tooltipPinnedPostId = post.id;
  }

  const fechaStr = post.fecha ? formatDayMonth(parseIsoUtc(post.fecha)) : "";
  const userStr = post.user ? `@${post.user}` : "";
  elTooltipMeta.textContent = [userStr, fechaStr].filter(Boolean).join(" · ");
  elTooltipLink.href = `https://x.com/i/web/status/${post.id}`;
  elTooltipText.textContent = post.text || "(Sin texto)";

  elTooltip.hidden = false;
  elTooltip.dataset.side = "top";

  const anchor = anchorEl.getBoundingClientRect();
  const tipRect = elTooltip.getBoundingClientRect();
  const gap = 9;
  const margin = 10;

  let side = "top";
  let top = anchor.top - tipRect.height - gap;
  if (top < margin) {
    side = "bottom";
    top = anchor.bottom + gap;
  }

  const centerX = anchor.left + anchor.width / 2;
  let left = centerX - tipRect.width / 2;
  left = Math.max(margin, Math.min(window.innerWidth - tipRect.width - margin, left));

  const arrowLeft = Math.max(12, Math.min(tipRect.width - 12, centerX - left));
  elTooltip.dataset.side = side;
  elTooltip.style.left = `${Math.round(left)}px`;
  elTooltip.style.top = `${Math.round(top)}px`;
  elTooltip.style.setProperty("--arrow-left", `${Math.round(arrowLeft)}px`);
}

function renderPostDots(activo) {
  hidePostTooltip({ force: true });
  elPostDots.classList.remove("is-fading-right", "is-fading-left");
  if (!activo || !state.anchoChart) {
    elPostDots.replaceChildren();
    elPostDots.style.display = "none";
    return;
  }

  const posts = (state.postsByTopic.get(activo.id) ?? []).slice(0, 5);
  if (!posts.length) {
    elPostDots.replaceChildren();
    elPostDots.style.display = "none";
    return;
  }

  const idx = state.ranking.findIndex((d) => d.id === activo.id);
  if (idx < 0) {
    elPostDots.style.display = "none";
    return;
  }

  const esPositivo = activo.delta >= 0;
  const marcoRect = elMarco.getBoundingClientRect();
  const baseColor = esPositivo ? "var(--chart-better)" : "var(--chart-worse)";
  const textGroups = elChartBase.querySelectorAll('g[aria-label="text"]');
  const targetGroup = esPositivo ? textGroups[0] : textGroups[1];
  const sameSignIndex = state.ranking
    .slice(0, idx)
    .filter((d) => (esPositivo ? d.delta >= 0 : d.delta < 0)).length;
  const labelNode = targetGroup?.querySelectorAll("text")?.[sameSignIndex];

  const dotsWidth = posts.length * 12 + Math.max(0, posts.length - 1) * 2;
  const gapLabel = 6;
  const edgeMargin = 4;

  let topPx;
  let leftPx;
  if (labelNode) {
    const labelRect = labelNode.getBoundingClientRect();
    topPx = labelRect.top - marcoRect.top + labelRect.height / 2;

    if (esPositivo) {
      const idealLeft = labelRect.right - marcoRect.left + gapLabel;
      const maxLeft = Math.max(edgeMargin, state.anchoChart - dotsWidth - edgeMargin);
      if (idealLeft > maxLeft) {
        leftPx = maxLeft;
        elPostDots.classList.add("is-fading-right");
      } else {
        leftPx = idealLeft;
      }
    } else {
      const idealLeft = labelRect.left - marcoRect.left - dotsWidth - gapLabel;
      if (idealLeft < edgeMargin) {
        leftPx = edgeMargin;
        elPostDots.classList.add("is-fading-left");
      } else {
        leftPx = idealLeft;
      }
    }
  } else {
    const alto = getAltoChart();
    const altoInterior = alto - MARGEN_BARRAS.top - MARGEN_BARRAS.bottom;
    const paso =
      altoInterior /
      Math.max(1, state.ranking.length - PADDING_INTERNO + PADDING_EXTERNO * 2);
    const primerCentro =
      MARGEN_BARRAS.top +
      paso * PADDING_EXTERNO +
      (paso * (1 - PADDING_INTERNO)) / 2;
    topPx = primerCentro + idx * paso - 13;
    leftPx = esPositivo ? state.anchoChart - dotsWidth - edgeMargin : edgeMargin;
  }

  elPostDots.style.display = "inline-flex";
  elPostDots.style.top = `${topPx}px`;
  elPostDots.style.left = `${leftPx}px`;

  // Positivos: izq->der más reciente a más antiguo.
  // Negativos: orden inverso sobre el margen izquierdo (más antiguo a la izq, más reciente junto al texto).
  const ordered = posts.map((post, i) => ({
    post,
    opacity: DOT_OPACITIES[i] ?? 0.24,
  }));
  if (!esPositivo) ordered.reverse();

  elPostDots.replaceChildren(
    ...ordered.map(({ post, opacity }) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "post-dot";
      btn.setAttribute(
        "aria-label",
        `Ver publicación de @${post.user || "X"} (${post.fecha || ""})`,
      );
      const pct = Math.round(opacity * 100);
      btn.style.setProperty(
        "--dot-fill",
        `color-mix(in srgb, ${baseColor} ${pct}%, transparent)`,
      );

      btn.addEventListener("pointerenter", (event) => {
        if (event.pointerType === "mouse" && tooltipPinnedPostId === null) {
          showPostTooltip(btn, post, { pin: false });
        }
      });
      btn.addEventListener("pointerleave", (event) => {
        if (event.pointerType === "mouse") {
          scheduleHidePostTooltip();
        }
      });
      btn.addEventListener("click", (event) => {
        event.stopPropagation();
        if (tooltipPinnedPostId === post.id && !elTooltip.hidden) {
          hidePostTooltip({ force: true });
        } else {
          showPostTooltip(btn, post, { pin: true });
        }
      });
      return btn;
    }),
  );
}

elTooltip.addEventListener("pointerenter", () => {
  clearTooltipTimer();
});

elTooltip.addEventListener("pointerleave", (event) => {
  if (event.pointerType === "mouse") {
    scheduleHidePostTooltip();
  }
});

document.addEventListener("pointerdown", (event) => {
  if (elTooltip.hidden) return;
  if (elTooltip.contains(event.target) || elPostDots.contains(event.target)) return;
  hidePostTooltip({ force: true });
});

document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") {
    hidePostTooltip({ force: true });
  }
});

elPostDots.addEventListener("pointerdown", (event) => {
  event.stopPropagation();
});

elPostDots.addEventListener("pointermove", (event) => {
  event.stopPropagation();
});

function renderAll() {
  const activo = getActiveTopic();
  renderReadout(activo);
  renderBarChart(activo);
  renderMiniChart(activo);
  renderPostDots(activo);
}

// --- Interacción scrub horizontal en el mini-chart (solo con tema fijado) ---

let miniScrubPointerId = null;

function scrubMiniAt(clientX) {
  if (state.fijadoId == null || !state.miniSerie.length || !state.miniWidth) return;
  const bounds = elMiniWrap.getBoundingClientRect();
  const xLocal = clientX - bounds.left;
  const innerW = state.miniWidth - MARGEN_MINI.left - MARGEN_MINI.right;
  const frac = Math.max(0, Math.min(1, (xLocal - MARGEN_MINI.left) / Math.max(1, innerW)));
  const idx = Math.round(frac * (state.miniSerie.length - 1));
  if (idx !== state.miniHoverIdx) {
    state.miniHoverIdx = idx;
    updateMiniOverlay();
  }
}

elMiniPanel.addEventListener("pointerdown", (event) => {
  if (state.fijadoId == null) return;
  event.stopPropagation();
  if (event.pointerType !== "mouse") {
    miniScrubPointerId = event.pointerId;
    if (typeof elMiniPanel.setPointerCapture === "function") {
      elMiniPanel.setPointerCapture(event.pointerId);
    }
  }
  scrubMiniAt(event.clientX);
});

elMiniPanel.addEventListener("pointermove", (event) => {
  if (state.fijadoId == null) return;
  event.stopPropagation();
  if (event.pointerType === "mouse" || miniScrubPointerId === event.pointerId) {
    scrubMiniAt(event.clientX);
  }
});

elMiniPanel.addEventListener("pointerleave", (event) => {
  if (event.pointerType === "mouse" && state.miniHoverIdx !== null) {
    state.miniHoverIdx = null;
    updateMiniOverlay();
  }
});

function clearMiniPointer(event) {
  if (miniScrubPointerId === event.pointerId) {
    miniScrubPointerId = null;
  }
}

elMiniPanel.addEventListener("pointerup", clearMiniPointer);
elMiniPanel.addEventListener("pointercancel", clearMiniPointer);
elMiniPanel.addEventListener("lostpointercapture", clearMiniPointer);

// --- Interacción hover y selección fija por coordenada Y --------------------

function getTopicMasCercano(clientY) {
  if (!state.ranking.length) return null;
  const bounds = elMarco.getBoundingClientRect();
  const yLocal = clientY - bounds.top;
  const alto = getAltoChart();
  const altoInterior = alto - MARGEN_BARRAS.top - MARGEN_BARRAS.bottom;
  const paso =
    altoInterior /
    Math.max(1, state.ranking.length - PADDING_INTERNO + PADDING_EXTERNO * 2);
  // Cada fila visual abarca texto (dy=-13, ~11px alto) + barra (centro 0, ~7px alto),
  // así que su centro visual queda ~7.5px por encima del centro de la barra.
  const primerCentro =
    MARGEN_BARRAS.top +
    paso * PADDING_EXTERNO +
    (paso * (1 - PADDING_INTERNO)) / 2 -
    7.5;
  const idx = Math.round((yLocal - primerCentro) / paso);
  const clamped = Math.max(0, Math.min(state.ranking.length - 1, idx));
  return state.ranking[clamped] ?? null;
}

elMarco.addEventListener("pointermove", (event) => {
  // Con un tema fijado, el hover sobre las barras no cambia la selección
  if (state.fijadoId != null) return;
  if (event.pointerType !== "mouse") return;
  const topic = getTopicMasCercano(event.clientY);
  const nextId = topic?.id ?? null;
  if (nextId !== state.hoverId) {
    state.hoverId = nextId;
    state.miniHoverIdx = null;
    renderAll();
  }
});

elMarco.addEventListener("pointerdown", (event) => {
  const topic = getTopicMasCercano(event.clientY);
  if (!topic) return;
  if (state.fijadoId === topic.id) {
    // Segundo clic sobre el mismo tema: desfijar
    state.fijadoId = null;
    state.hoverId = event.pointerType === "mouse" ? topic.id : null;
  } else {
    // Fijar este tema
    state.fijadoId = topic.id;
    state.hoverId = topic.id;
  }
  state.miniHoverIdx = null;
  renderAll();
});

// --- Inicialización ---------------------------------------------------------

async function init() {
  renderPeriodButtons();

  window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => {
    renderAll();
  });

  let resizeRaf = 0;
  const ro = new ResizeObserver(([entry]) => {
    const nextWidth = Math.round(entry.contentRect.width);
    if (nextWidth > 0 && nextWidth !== state.anchoChart) {
      cancelAnimationFrame(resizeRaf);
      resizeRaf = requestAnimationFrame(() => {
        state.anchoChart = nextWidth;
        renderAll();
      });
    }
  });
  ro.observe(elChartBase);

  try {
    const resp = await fetch("data/cobertura.json");
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const raw = await resp.json();
    buildSeriesIndex(raw);
    recomputeForPeriod();
    state.anchoChart = Math.round(elChartBase.getBoundingClientRect().width) || 640;
    renderAll();
  } catch (err) {
    elChartBase.innerHTML = `<div class="indicator-state error">No se pudo cargar data/cobertura.json (${err.message}).</div>`;
  }
}

init();
