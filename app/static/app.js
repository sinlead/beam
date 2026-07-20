// Vanilla JS only. No CDN, no external libraries, no analytics.
// The browser never talks to Pub/Sub, BigQuery, or Dataflow directly --
// only to this backend's sanitized JSON API.

const prefersReducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

// ============================================================================
// Local DirectRunner Evidence (unchanged behavior, actual local run artifacts)
// ============================================================================

const scenarioSelect = document.getElementById("scenario-select");
const runButton = document.getElementById("run-button");
const runStatus = document.getElementById("run-status");
const runDetails = document.getElementById("run-details");
const railEntries = document.getElementById("rail-entries");
const tabLocal = document.getElementById("tab-local");
const tabCloud = document.getElementById("tab-cloud");
const tabBenchmark = document.getElementById("tab-benchmark");
const tabLanguageBenchmark = document.getElementById("tab-language-benchmark");
const tabContinuousQuery = document.getElementById("tab-continuous-query");
const localMainLayout = document.getElementById("local-main-layout");
const cloudMainLayout = document.getElementById("cloud-main-layout");
const benchmarkMainLayout = document.getElementById("benchmark-main-layout");
const languageBenchmarkMainLayout = document.getElementById("language-benchmark-main-layout");
const continuousQueryMainLayout = document.getElementById("continuous-query-main-layout");

async function loadScenarios() {
  const response = await fetch("/api/scenarios");
  const scenarios = await response.json();
  scenarioSelect.innerHTML = "";
  for (const scenario of scenarios) {
    const option = document.createElement("option");
    option.value = scenario.name;
    option.textContent = `${scenario.title} (shop ${scenario.synthetic_shop_id}, ${scenario.metric_date})`;
    scenarioSelect.appendChild(option);
  }
}

function renderKvTable(tableEl, obj) {
  tableEl.innerHTML = "";
  for (const [key, value] of Object.entries(obj)) {
    const row = document.createElement("tr");
    const keyCell = document.createElement("td");
    keyCell.textContent = key;
    const valueCell = document.createElement("td");
    valueCell.textContent = value === null || value === undefined ? "" : String(value);
    row.appendChild(keyCell);
    row.appendChild(valueCell);
    tableEl.appendChild(row);
  }
}

function renderTimeline(events) {
  const tbody = document.querySelector("#timeline-table tbody");
  tbody.innerHTML = "";
  for (const event of events) {
    const row = document.createElement("tr");
    row.innerHTML = `
      <td>${event.sequence}</td>
      <td>${event.stage}</td>
      <td>${event.event_type ?? ""}</td>
      <td>${event.count_delta}</td>
      <td><span class="badge ${event.status}">${event.status}</span></td>
      <td>${event.reason_code ?? ""}</td>
      <td>${event.event_time}</td>
    `;
    tbody.appendChild(row);
  }
}

function renderExplanationRail(container, entries, emptyMessage) {
  container.innerHTML = "";
  if (!entries.length) {
    container.innerHTML = `<p class="rail-hint">${emptyMessage}</p>`;
    return;
  }
  for (const entry of entries) {
    const div = document.createElement("div");
    div.className = `rail-entry status-${entry.status}`;
    div.innerHTML = `
      <div class="elapsed">+${entry.elapsed_seconds.toFixed(2)}s &middot; ${entry.stage}</div>
      <div class="headline">${entry.headline}</div>
      <div class="field"><b>What happened:</b> ${entry.what_happened}</div>
      <div class="field"><b>Why it matters:</b> ${entry.why_it_matters}</div>
      <div class="field"><b>Concept:</b> ${entry.concept}</div>
    `;
    container.appendChild(div);
  }
}

async function loadPastRuns() {
  const response = await fetch("/api/runs");
  const runs = await response.json();
  const tbody = document.querySelector("#past-runs-table tbody");
  tbody.innerHTML = "";
  for (const run of runs) {
    const row = document.createElement("tr");
    row.innerHTML = `
      <td>${run.run_id}</td>
      <td>${run.scenario}</td>
      <td>${run.synthetic_shop_id}</td>
      <td>${run.metric_date}</td>
      <td><span class="badge ${run.status}">${run.status}</span></td>
      <td>${run.invalid_record_count}</td>
    `;
    tbody.appendChild(row);
  }
}

function renderRunPiiHashTable(records) {
  const tbody = document.querySelector("#run-pii-hash-table tbody");
  tbody.innerHTML = "";
  for (const record of records) {
    const row = document.createElement("tr");
    row.innerHTML = `
      <td>${record.sequence}</td>
      <td>${record.pii_kind}</td>
      <td>${record.hash_algorithm}</td>
      <td><code>${record.hash_value}</code></td>
    `;
    tbody.appendChild(row);
  }
}

async function showRun(runId) {
  const [runResp, metricsResp, telemetryResp, piiHashResp] = await Promise.all([
    fetch(`/api/runs/${runId}`),
    fetch(`/api/runs/${runId}/metrics`),
    fetch(`/api/runs/${runId}/telemetry`),
    fetch(`/api/runs/${runId}/pii-hash-demo`),
  ]);
  const run = await runResp.json();
  const metrics = await metricsResp.json();
  const telemetry = await telemetryResp.json();
  const piiHashRecords = piiHashResp.ok ? await piiHashResp.json() : [];

  runDetails.classList.remove("hidden");
  renderKvTable(document.getElementById("run-details-table"), {
    run_id: run.run_id,
    scenario: run.scenario,
    mode: run.mode,
    runner: run.runner,
    synthetic_shop_id: run.synthetic_shop_id,
    metric_date: run.metric_date,
    started_at: run.started_at,
    completed_at: run.completed_at,
    status: run.status,
  });

  if (metrics.length) {
    const row = metrics[0];
    renderKvTable(document.getElementById("metrics-table"), {
      "sessions_count (x1)": row.sessions_count,
      "conversion_rate (x2)": row.conversion_rate,
      "order_count (x3)": row.order_count,
      "average_order_value (x4)": row.average_order_value,
      "revenue (x5)": row.revenue,
      "registered_members (x6)": row.registered_members,
    });
    renderKvTable(document.getElementById("summary-table"), {
      invalid_record_count: row.invalid_record_count,
      reconciliation_status: row.reconciliation_status,
      run_state: row.run_state,
    });
  }

  renderTimeline(telemetry.events);
  renderExplanationRail(railEntries, telemetry.explanation, "No telemetry yet for this run.");
  renderRunPiiHashTable(piiHashRecords);
}

runButton.addEventListener("click", async () => {
  const scenario = scenarioSelect.value;
  runButton.disabled = true;
  runStatus.textContent = "Running local DirectRunner pipeline...";
  try {
    const response = await fetch("/api/runs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ scenario, mode: "local" }),
    });
    if (!response.ok) {
      const error = await response.json();
      runStatus.textContent = `Error: ${error.detail}`;
      return;
    }
    const run = await response.json();
    runStatus.textContent = `Completed: ${run.status}`;
    await showRun(run.run_id);
    await loadPastRuns();
  } finally {
    runButton.disabled = false;
  }
});

// ============================================================================
// PII Encryption-in-Flight Demo -- "try it" panel. Runs the submitted value
// through the real Beam PiiHashDemo transform (see app/pii_demo_service.py);
// nothing typed here is ever saved to disk or BigQuery.
// ============================================================================

const piiKindSelect = document.getElementById("pii-kind-select");
const piiValueInput = document.getElementById("pii-value-input");
const piiAlgorithmSelect = document.getElementById("pii-algorithm-select");
const piiTryButton = document.getElementById("pii-try-button");
const piiTryStatus = document.getElementById("pii-try-status");
const piiTryResultTable = document.getElementById("pii-try-result-table");

const _PII_KIND_SAMPLE_VALUES = {
  phone_number: "+1-555-0142",
  person_name: "Jamie Q. Sandbox",
};

async function loadPiiAlgorithms() {
  const response = await fetch("/api/pii-demo/algorithms");
  const algorithms = await response.json();
  piiAlgorithmSelect.innerHTML = "";
  for (const algorithm of algorithms) {
    const option = document.createElement("option");
    option.value = algorithm.algorithm;
    option.textContent = algorithm.label;
    piiAlgorithmSelect.appendChild(option);
  }
}

piiKindSelect.addEventListener("change", () => {
  piiValueInput.value = _PII_KIND_SAMPLE_VALUES[piiKindSelect.value] || "";
});

piiTryButton.addEventListener("click", async () => {
  const requestBody = {
    pii_kind: piiKindSelect.value,
    source_value: piiValueInput.value,
    hash_algorithm: piiAlgorithmSelect.value,
  };
  piiTryButton.disabled = true;
  piiTryStatus.textContent = "Running through the real Beam pipeline...";
  try {
    const response = await fetch("/api/pii-demo/try", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(requestBody),
    });
    const body = await response.json();
    if (!response.ok) {
      piiTryStatus.textContent = `Error: ${body.detail}`;
      piiTryResultTable.classList.add("hidden");
      return;
    }
    piiTryStatus.textContent = "Done. Same input + algorithm will always produce this same hash.";
    piiTryResultTable.classList.remove("hidden");
    renderKvTable(piiTryResultTable, {
      kind: body.pii_kind,
      "raw value entered": body.source_value,
      algorithm: body.hash_algorithm,
      "resulting hash (irreversible)": body.hash_value,
    });
  } finally {
    piiTryButton.disabled = false;
  }
});

let cloudEvidenceInitialized = false;
let benchmarkInitialized = false;
let languageBenchmarkInitialized = false;
let continuousQueryInitialized = false;

function activateTab(tab) {
  tabLocal.classList.toggle("active", tab === "local");
  tabCloud.classList.toggle("active", tab === "cloud");
  tabBenchmark.classList.toggle("active", tab === "benchmark");
  tabLanguageBenchmark.classList.toggle("active", tab === "language-benchmark");
  tabContinuousQuery.classList.toggle("active", tab === "continuous-query");
  tabLocal.setAttribute("aria-pressed", String(tab === "local"));
  tabCloud.setAttribute("aria-pressed", String(tab === "cloud"));
  tabBenchmark.setAttribute("aria-pressed", String(tab === "benchmark"));
  tabLanguageBenchmark.setAttribute("aria-pressed", String(tab === "language-benchmark"));
  tabContinuousQuery.setAttribute("aria-pressed", String(tab === "continuous-query"));
  localMainLayout.classList.toggle("hidden", tab !== "local");
  cloudMainLayout.classList.toggle("hidden", tab !== "cloud");
  benchmarkMainLayout.classList.toggle("hidden", tab !== "benchmark");
  languageBenchmarkMainLayout.classList.toggle("hidden", tab !== "language-benchmark");
  continuousQueryMainLayout.classList.toggle("hidden", tab !== "continuous-query");

  if (tab === "cloud" && !cloudEvidenceInitialized) {
    cloudEvidenceInitialized = true;
    initCloudEvidence();
  }
  if (tab === "benchmark" && !benchmarkInitialized) {
    benchmarkInitialized = true;
    initBenchmark();
  }
  if (tab === "language-benchmark" && !languageBenchmarkInitialized) {
    languageBenchmarkInitialized = true;
    initLanguageBenchmark();
  }
  if (tab === "continuous-query" && !continuousQueryInitialized) {
    continuousQueryInitialized = true;
    initContinuousQuery();
  }
}

tabLocal.addEventListener("click", () => activateTab("local"));
tabCloud.addEventListener("click", () => activateTab("cloud"));
tabBenchmark.addEventListener("click", () => activateTab("benchmark"));
tabLanguageBenchmark.addEventListener("click", () => activateTab("language-benchmark"));
tabContinuousQuery.addEventListener("click", () => activateTab("continuous-query"));

// ============================================================================
// Real Dataflow Evidence -- driven only by backend BigQuery + Dataflow reads.
// No browser timer ever advances pipeline state; absent data is labeled
// NOT_YET_OBSERVED / NOT_AVAILABLE_FROM_DATAFLOW, never a fabricated zero.
// ============================================================================

const STAGE_ORDER = [
  "SOURCE_READ",
  "PARSE_NORMALIZE",
  "VALIDATE",
  "FILTER",
  "AGGREGATE",
  "METRICS",
  "RECONCILIATION",
];

const STAGE_LABELS = {
  SOURCE_READ: "Synthetic Pub/Sub Input",
  PARSE_NORMALIZE: "Parse + Normalize",
  VALIDATE: "Validate",
  FILTER: "DBT-Compatible Filter",
  AGGREGATE: "Daily Aggregation",
  METRICS: "Semantic x1–x6 Metrics",
  RECONCILIATION: "Reconciliation",
};

const evidenceModeBadge = document.getElementById("evidence-mode-badge");
const evidenceDataSource = document.getElementById("evidence-data-source");
const evidenceLastRefresh = document.getElementById("evidence-last-refresh");
const evidenceRunSelect = document.getElementById("evidence-run-select");
const evidenceEmptyState = document.getElementById("evidence-empty-state");
const evidenceWaitingBadge = document.getElementById("evidence-waiting-badge");
const evidenceRefreshButton = document.getElementById("evidence-refresh-button");
const replayButton = document.getElementById("replay-button");
const replaySpeedSelect = document.getElementById("replay-speed");
const replayBadge = document.getElementById("replay-badge");
const canvasFlow = document.getElementById("canvas-flow");
const canvasInvalidBranch = document.getElementById("canvas-invalid-branch");
const cloudRailEntries = document.getElementById("cloud-rail-entries");
const cloudTimelineBody = document.querySelector("#cloud-timeline-table tbody");
const cloudMetricsTable = document.getElementById("cloud-metrics-table");
const runnerMetaTable = document.getElementById("runner-meta-table");
const runnerMetaEmpty = document.getElementById("runner-meta-empty");
const openDataflowJobLink = document.getElementById("open-dataflow-job");
const dataflowMetricsTable = document.getElementById("dataflow-metrics-table");
const dataflowMetricsEmpty = document.getElementById("dataflow-metrics-empty");
const runnerStateValue = document.getElementById("runner-state-value");
const businessOutcomeValue = document.getElementById("business-outcome-value");
const businessSummaryTable = document.getElementById("business-summary-table");

const cloudState = {
  status: null,
  approvedJobId: null,
  runs: [],
  selectedRunId: null,
  timelineEvents: [],
  explanation: [],
  metricsRow: null,
  pollTimer: null,
  replayTimer: null,
  replaying: false,
  lastConfirmedEvidenceAt: null,
};

async function fetchJsonSafe(url) {
  try {
    const response = await fetch(url);
    const body = await response.json().catch(() => null);
    return { ok: response.ok, status: response.status, body };
  } catch (err) {
    return { ok: false, status: 0, body: null };
  }
}

function renderCanvas(events) {
  canvasFlow.innerHTML = "";
  const byStage = {};
  for (const event of events) {
    byStage[event.stage] = event;
  }

  for (const stage of STAGE_ORDER) {
    const event = byStage[stage];
    const box = document.createElement("div");
    box.className = "canvas-stage";
    box.dataset.stage = stage;
    const status = event ? event.status : "NOT_YET_OBSERVED";
    box.dataset.status = status;
    box.innerHTML = `
      <div class="canvas-stage-name">${STAGE_LABELS[stage]}</div>
      <div class="canvas-stage-status">${status}</div>
      <div class="canvas-stage-delta">${event ? `count_delta: ${event.count_delta}` : "&mdash;"}</div>
    `;
    canvasFlow.appendChild(box);
  }

  const validateEvent = byStage["VALIDATE"];
  const hasInvalidEvidence = Boolean(validateEvent && validateEvent.reason_code);
  canvasInvalidBranch.dataset.status = hasInvalidEvidence ? validateEvent.status : "NOT_YET_OBSERVED";
  canvasInvalidBranch.querySelector(".canvas-stage-status").textContent = hasInvalidEvidence
    ? `${validateEvent.status} (${validateEvent.reason_code})`
    : "NOT_YET_OBSERVED";
}

function renderCloudTimelineTable(events) {
  cloudTimelineBody.innerHTML = "";
  for (const event of events) {
    const row = document.createElement("tr");
    row.innerHTML = `
      <td>${event.sequence}</td>
      <td>${event.stage}</td>
      <td>${event.event_type ?? ""}</td>
      <td>${event.count_delta}</td>
      <td><span class="badge ${event.status}">${event.status}</span></td>
      <td>${event.reason_code ?? ""}</td>
      <td>${event.event_time}</td>
    `;
    cloudTimelineBody.appendChild(row);
  }
}

function renderBusinessSummary(metricsRows, runnerState) {
  const row = metricsRows && metricsRows.length ? metricsRows[0] : null;
  runnerStateValue.textContent = runnerState || "NOT_AVAILABLE";
  businessOutcomeValue.textContent = row ? row.reconciliation_status : "NOT_YET_OBSERVED";

  if (row) {
    renderKvTable(businessSummaryTable, {
      "run_id (shortened)": row.run_id.length > 20 ? `${row.run_id.slice(0, 20)}…` : row.run_id,
      scenario: row.scenario,
      synthetic_shop_id: row.synthetic_shop_id,
      metric_date: row.metric_date,
      "sessions_count (x1)": row.sessions_count,
      "conversion_rate (x2)": row.conversion_rate,
      "order_count (x3)": row.order_count,
      "average_order_value (x4)": row.average_order_value,
      "revenue (x5)": row.revenue,
      "registered_members (x6)": row.registered_members,
      invalid_record_count: row.invalid_record_count,
      reconciliation_status: row.reconciliation_status,
      processed_at: row.processed_at,
    });
  } else {
    businessSummaryTable.innerHTML = "";
  }
}

function renderCloudPiiHashEvidence(result) {
  const table = document.getElementById("cloud-pii-hash-table");
  const tbody = table.querySelector("tbody");
  const emptyState = document.getElementById("cloud-pii-hash-empty");
  tbody.innerHTML = "";

  if (!result.ok) {
    table.classList.add("hidden");
    const category = result.body && result.body.detail ? result.body.detail.category : null;
    emptyState.textContent =
      category === "PII_HASH_EVIDENCE_NOT_CONFIGURED"
        ? "PII_HASH_EVIDENCE_NOT_CONFIGURED — set BQ_PII_HASH_TABLE to see this evidence."
        : "PII hash evidence is not available yet for this run.";
    emptyState.classList.remove("hidden");
    return;
  }

  const rows = result.body;
  if (!rows.length) {
    table.classList.add("hidden");
    emptyState.textContent = "No PII hash evidence rows yet for this run.";
    emptyState.classList.remove("hidden");
    return;
  }

  emptyState.classList.add("hidden");
  table.classList.remove("hidden");
  for (const record of rows) {
    const row = document.createElement("tr");
    row.innerHTML = `
      <td>${record.sequence}</td>
      <td>${record.pii_kind}</td>
      <td>${record.hash_algorithm}</td>
      <td><code>${record.hash_value}</code></td>
    `;
    tbody.appendChild(row);
  }
}

function renderRunnerMeta(summary) {
  if (!summary) {
    runnerMetaTable.innerHTML = "";
    openDataflowJobLink.classList.add("hidden");
    runnerMetaEmpty.textContent = "RUNNER_METADATA_UNLINKED — no verified Dataflow job is linked to this sandbox.";
    runnerMetaEmpty.classList.remove("hidden");
    return;
  }
  runnerMetaEmpty.classList.add("hidden");
  renderKvTable(runnerMetaTable, {
    "job name": summary.job_name,
    "job ID": summary.job_id_short,
    region: summary.region,
    "job type": summary.job_type,
    "runner state": summary.runner_state,
    "create time": summary.create_time ?? "NOT_AVAILABLE",
    "current-state time": summary.current_state_time ?? "NOT_AVAILABLE",
    "requested state": summary.requested_state ?? "NOT_AVAILABLE",
  });
  openDataflowJobLink.href = summary.console_url;
  openDataflowJobLink.classList.remove("hidden");
}

function renderDataflowMetrics(metricsResponse) {
  if (!metricsResponse) {
    dataflowMetricsTable.innerHTML = "";
    dataflowMetricsEmpty.textContent =
      "RUNNER_METADATA_UNLINKED — no verified Dataflow job is linked, so custom metrics cannot be read.";
    dataflowMetricsEmpty.classList.remove("hidden");
    return;
  }
  dataflowMetricsEmpty.classList.add("hidden");
  const obj = {};
  for (const counter of metricsResponse.counters) {
    obj[counter.name] =
      counter.status === "ACTUAL_DATAFLOW_METRIC" ? `${counter.value} (ACTUAL DATAFLOW METRIC)` : "NOT_AVAILABLE_FROM_DATAFLOW";
  }
  renderKvTable(dataflowMetricsTable, obj);
}

async function loadRunEvidence(runId) {
  cloudState.selectedRunId = runId;

  const [timelineResult, metricsResult] = await Promise.all([
    fetchJsonSafe(`/api/cloud/evidence/runs/${encodeURIComponent(runId)}/timeline`),
    fetchJsonSafe(`/api/cloud/evidence/runs/${encodeURIComponent(runId)}/metrics`),
  ]);

  const events = timelineResult.ok ? timelineResult.body.events : [];
  const explanation = timelineResult.ok ? timelineResult.body.explanation : [];
  const metricsRows = metricsResult.ok ? metricsResult.body : [];

  cloudState.timelineEvents = events;
  cloudState.explanation = explanation;
  cloudState.metricsRow = metricsRows.length ? metricsRows[0] : null;

  renderCanvas(events);
  renderCloudTimelineTable(events);
  renderExplanationRail(
    cloudRailEntries,
    explanation,
    "No real telemetry evidence available yet for this run."
  );
  if (metricsRows.length) {
    renderKvTable(cloudMetricsTable, {
      "sessions_count (x1)": metricsRows[0].sessions_count,
      "conversion_rate (x2)": metricsRows[0].conversion_rate,
      "order_count (x3)": metricsRows[0].order_count,
      "average_order_value (x4)": metricsRows[0].average_order_value,
      "revenue (x5)": metricsRows[0].revenue,
      "registered_members (x6)": metricsRows[0].registered_members,
      invalid_record_count: metricsRows[0].invalid_record_count,
      reconciliation_status: metricsRows[0].reconciliation_status,
      processed_at: metricsRows[0].processed_at,
    });
  } else {
    cloudMetricsTable.innerHTML = "";
  }

  const piiHashResult = await fetchJsonSafe(
    `/api/cloud/evidence/runs/${encodeURIComponent(runId)}/pii-hash-demo`
  );
  renderCloudPiiHashEvidence(piiHashResult);

  replayButton.disabled = events.length === 0;

  let runnerSummary = null;
  let runnerMetrics = null;
  if (cloudState.status && cloudState.status.job_linkage_status === "LINKED") {
    const approvedJobId = cloudState.approvedJobId;
    if (approvedJobId) {
      const [summaryResult, metricsResult2] = await Promise.all([
        fetchJsonSafe(`/api/cloud/evidence/jobs/${encodeURIComponent(approvedJobId)}/summary`),
        fetchJsonSafe(`/api/cloud/evidence/jobs/${encodeURIComponent(approvedJobId)}/metrics`),
      ]);
      runnerSummary = summaryResult.ok ? summaryResult.body : null;
      runnerMetrics = metricsResult2.ok ? metricsResult2.body : null;
    }
  }
  renderRunnerMeta(runnerSummary);
  renderDataflowMetrics(runnerMetrics);
  renderBusinessSummary(metricsRows, runnerSummary ? runnerSummary.runner_state : null);

  cloudState.lastConfirmedEvidenceAt = new Date();
  evidenceWaitingBadge.classList.add("hidden");
}

async function loadCloudRuns() {
  const result = await fetchJsonSafe("/api/cloud/evidence/runs");
  const runs = result.ok ? result.body : [];
  cloudState.runs = runs;
  evidenceRunSelect.innerHTML = "";

  if (!runs.length) {
    evidenceEmptyState.textContent = "NO_RUNS_FOUND — no BigQuery evidence rows are available yet.";
    evidenceEmptyState.classList.remove("hidden");
    replayButton.disabled = true;
    return;
  }

  evidenceEmptyState.classList.add("hidden");
  for (const run of runs) {
    const option = document.createElement("option");
    option.value = run.run_id;
    option.textContent = `${run.scenario} — shop ${run.synthetic_shop_id}, ${run.metric_date} (${run.reconciliation_status})`;
    evidenceRunSelect.appendChild(option);
  }
  await loadRunEvidence(runs[0].run_id);
}

async function refreshCloudStatus() {
  const result = await fetchJsonSafe("/api/cloud/evidence/status");
  if (!result.ok) {
    evidenceModeBadge.textContent = "CLOUD_NOT_CONFIGURED";
    evidenceModeBadge.className = "badge CLOUD_NOT_CONFIGURED";
    evidenceDataSource.textContent = "Unavailable";
    evidenceLastRefresh.textContent = new Date().toISOString();
    return;
  }
  const status = result.body;
  cloudState.status = status;
  cloudState.approvedJobId = null;

  evidenceModeBadge.textContent = status.dashboard_mode;
  evidenceModeBadge.className = `badge ${status.dashboard_mode}`;
  evidenceDataSource.textContent = status.data_source;
  evidenceLastRefresh.textContent = status.last_backend_refresh;

  if (status.job_linkage_status === "LINKED" && status.linked_job_id) {
    // The backend tells us its own approved job id; every /jobs/{id}/...
    // call still re-validates this by exact equality against its own
    // registry server-side and never uses browser input for the actual
    // outbound Dataflow API call.
    cloudState.approvedJobId = status.linked_job_id;
  }

  manageLivePolling(status.dashboard_mode);
  return status;
}

function manageLivePolling(mode) {
  if (mode === "LIVE_MONITORING") {
    if (!cloudState.pollTimer) {
      cloudState.pollTimer = setInterval(pollLiveEvidence, 3000);
    }
  } else if (cloudState.pollTimer) {
    clearInterval(cloudState.pollTimer);
    cloudState.pollTimer = null;
    evidenceWaitingBadge.classList.add("hidden");
  }
}

async function pollLiveEvidence() {
  const status = await refreshCloudStatus();
  if (!status || status.dashboard_mode !== "LIVE_MONITORING") {
    return;
  }
  const previousCount = cloudState.timelineEvents.length;
  if (cloudState.selectedRunId) {
    await loadRunEvidence(cloudState.selectedRunId);
  }
  if (cloudState.timelineEvents.length === previousCount) {
    evidenceWaitingBadge.classList.remove("hidden");
  } else {
    evidenceWaitingBadge.classList.add("hidden");
  }
}

evidenceRunSelect.addEventListener("change", () => {
  if (evidenceRunSelect.value) {
    loadRunEvidence(evidenceRunSelect.value);
  }
});

evidenceRefreshButton.addEventListener("click", async () => {
  await refreshCloudStatus();
  if (cloudState.selectedRunId) {
    await loadRunEvidence(cloudState.selectedRunId);
  }
});

replayButton.addEventListener("click", () => {
  if (cloudState.replaying) {
    stopReplay();
  } else {
    startReplay();
  }
});

function startReplay() {
  const events = [...cloudState.timelineEvents].sort((a, b) => a.sequence - b.sequence);
  if (!events.length) {
    return;
  }
  cloudState.replaying = true;
  replayButton.textContent = "Stop replay";
  replayBadge.classList.remove("hidden");
  canvasFlow.classList.add("historical-replay");

  const speed = Number(replaySpeedSelect.value) || 1;
  const baseStepMs = prefersReducedMotion ? 0 : 500;
  const stepMs = baseStepMs / speed;

  let index = 0;
  renderCanvas([]);
  renderCloudTimelineTable([]);
  renderExplanationRail(cloudRailEntries, [], "Replaying…");

  function playNext() {
    if (!cloudState.replaying || index >= events.length) {
      stopReplay();
      return;
    }
    const visibleSlice = events.slice(0, index + 1);
    renderCanvas(visibleSlice);
    renderCloudTimelineTable(visibleSlice);
    const explanationSlice = cloudState.explanation.slice(0, index + 1);
    renderExplanationRail(cloudRailEntries, explanationSlice, "Replaying…");
    index += 1;
    cloudState.replayTimer = setTimeout(playNext, stepMs);
  }
  playNext();
}

function stopReplay() {
  cloudState.replaying = false;
  replayButton.textContent = "Replay actual event evidence";
  replayBadge.classList.add("hidden");
  canvasFlow.classList.remove("historical-replay");
  if (cloudState.replayTimer) {
    clearTimeout(cloudState.replayTimer);
    cloudState.replayTimer = null;
  }
  // Restore the full, real (non-replay) evidence view.
  renderCanvas(cloudState.timelineEvents);
  renderCloudTimelineTable(cloudState.timelineEvents);
  renderExplanationRail(
    cloudRailEntries,
    cloudState.explanation,
    "No real telemetry evidence available yet for this run."
  );
}

async function initCloudEvidence() {
  await refreshCloudStatus();
  await loadCloudRuns();
  await initLiveDemo();
}

// ============================================================================
// Live Dataflow Demo control panel -- real submit/wait/publish/poll only.
// No browser timer ever advances lifecycle_state; every value shown comes
// from GET /api/cloud/live-demo/status (and, while a session is active,
// the live timeline/metrics/runner endpoints).
// ============================================================================

const liveScenarioSelect = document.getElementById("live-demo-scenario-select");
const liveStartButton = document.getElementById("live-demo-start-button");
const liveStopButton = document.getElementById("live-demo-stop-button");
const liveArmedBadge = document.getElementById("live-demo-armed-badge");
const liveRunnerBadge = document.getElementById("live-demo-runner-badge");
const liveBusinessBadge = document.getElementById("live-demo-business-badge");
const liveLastEvidence = document.getElementById("live-demo-last-evidence");
const liveCountdown = document.getElementById("live-demo-countdown");
const liveMessage = document.getElementById("live-demo-message");

const liveState = {
  pollTimer: null,
  active: false,
};

const _RUNNER_DISPLAY = {
  DISARMED: "NOT_STARTED",
  ARMED: "NOT_STARTED",
  SUBMITTING_DATAFLOW_JOB: "SUBMITTING",
  WAITING_FOR_RUNNER: "SUBMITTING",
  RUNNER_RUNNING: "RUNNING",
  PUBLISHING_SYNTHETIC_EVENTS: "RUNNING",
  WAITING_FOR_CLOUD_EVIDENCE: "RUNNING",
  LIVE_EVIDENCE_RECEIVED: "RUNNING",
  BUSINESS_OUTCOME_AVAILABLE: "RUNNING",
  STOPPING_RUNNER: "STOPPING",
  RUNNER_STOPPED: "CANCELLED",
  FAILED_SAFE: "CANCELLED",
};

const _BUSINESS_WAITING_STATES = new Set([
  "DISARMED",
  "ARMED",
  "SUBMITTING_DATAFLOW_JOB",
  "WAITING_FOR_RUNNER",
  "RUNNER_RUNNING",
  "PUBLISHING_SYNTHETIC_EVENTS",
  "WAITING_FOR_CLOUD_EVIDENCE",
]);

async function loadLiveScenarios() {
  const response = await fetch("/api/scenarios");
  const scenarios = await response.json();
  liveScenarioSelect.innerHTML = "";
  for (const scenario of scenarios) {
    const option = document.createElement("option");
    option.value = scenario.name;
    option.textContent = scenario.title;
    liveScenarioSelect.appendChild(option);
  }
}

function formatCountdown(remainingSeconds) {
  if (remainingSeconds === null || remainingSeconds === undefined) {
    return "—";
  }
  const minutes = Math.floor(remainingSeconds / 60);
  const seconds = remainingSeconds % 60;
  return `${minutes}:${String(seconds).padStart(2, "0")}`;
}

function renderLiveDemoStatus(status) {
  liveArmedBadge.textContent = status.armed ? "ARMED" : "DISARMED";
  liveArmedBadge.className = `badge ${status.armed ? "RUNNING" : "NOT_STARTED"}`;

  const runnerDisplay = _RUNNER_DISPLAY[status.lifecycle_state] || "NOT_STARTED";
  liveRunnerBadge.textContent = runnerDisplay;
  liveRunnerBadge.className = `badge ${runnerDisplay}`;

  let businessDisplay = "WAITING";
  if (status.lifecycle_state === "LIVE_EVIDENCE_RECEIVED") {
    businessDisplay = "RECEIVING";
  } else if (status.business_outcome) {
    businessDisplay = status.business_outcome;
  } else if (!_BUSINESS_WAITING_STATES.has(status.lifecycle_state)) {
    businessDisplay = "RECEIVING";
  }
  liveBusinessBadge.textContent = businessDisplay;
  liveBusinessBadge.className = `badge ${businessDisplay}`;

  liveLastEvidence.textContent = status.last_confirmed_evidence_at || "NOT_YET_AVAILABLE";
  liveCountdown.textContent = status.active ? formatCountdown(status.remaining_seconds) : "—";
  liveMessage.textContent = status.message || "";

  liveStartButton.disabled = !status.armed || status.active;
  liveStopButton.disabled = !status.active;
  liveScenarioSelect.disabled = status.active;

  liveState.active = status.active;
}

async function pollLiveDemoStatus() {
  const result = await fetchJsonSafe("/api/cloud/live-demo/status");
  if (!result.ok) {
    return;
  }
  const status = result.body;
  renderLiveDemoStatus(status);

  // Never mix a historical run browse with an active live session.
  evidenceRunSelect.disabled = status.active;
  replayButton.disabled = status.active || cloudState.timelineEvents.length === 0;

  if (status.active) {
    await refreshLiveDemoEvidence();
  }
}

async function refreshLiveDemoEvidence() {
  const [timelineResult, metricsResult, runnerResult] = await Promise.all([
    fetchJsonSafe("/api/cloud/live-demo/timeline"),
    fetchJsonSafe("/api/cloud/live-demo/metrics"),
    fetchJsonSafe("/api/cloud/live-demo/runner"),
  ]);

  const events = timelineResult.ok ? timelineResult.body.events : [];
  const explanation = timelineResult.ok ? timelineResult.body.explanation : [];
  const metricsRows = metricsResult.ok ? metricsResult.body : [];
  const runner = runnerResult.ok ? runnerResult.body : null;

  renderCanvas(events);
  renderCloudTimelineTable(events);
  renderExplanationRail(
    cloudRailEntries,
    explanation,
    "Waiting for actual telemetry evidence from this live run..."
  );

  if (metricsRows.length) {
    renderKvTable(cloudMetricsTable, {
      "sessions_count (x1)": metricsRows[0].sessions_count,
      "conversion_rate (x2)": metricsRows[0].conversion_rate,
      "order_count (x3)": metricsRows[0].order_count,
      "average_order_value (x4)": metricsRows[0].average_order_value,
      "revenue (x5)": metricsRows[0].revenue,
      "registered_members (x6)": metricsRows[0].registered_members,
      invalid_record_count: metricsRows[0].invalid_record_count,
      reconciliation_status: metricsRows[0].reconciliation_status,
      processed_at: metricsRows[0].processed_at,
    });
  } else {
    cloudMetricsTable.innerHTML = "";
  }

  const piiHashResult = await fetchJsonSafe("/api/cloud/live-demo/pii-hash-demo");
  renderCloudPiiHashEvidence(piiHashResult);

  renderRunnerMeta(runner ? runner.summary : null);
  renderDataflowMetrics(runner ? runner.metrics : null);
  renderBusinessSummary(metricsRows, runner && runner.summary ? runner.summary.runner_state : null);
}

liveStartButton.addEventListener("click", async () => {
  liveStartButton.disabled = true;
  liveMessage.textContent = "Submitting the real Dataflow streaming job...";
  const response = await fetch("/api/cloud/live-demo/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ scenario: liveScenarioSelect.value }),
  });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    liveMessage.textContent = error && error.detail ? error.detail.message : "Could not start the live demo.";
  }
  await pollLiveDemoStatus();
});

liveStopButton.addEventListener("click", async () => {
  liveStopButton.disabled = true;
  const response = await fetch("/api/cloud/live-demo/stop", { method: "POST" });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    liveMessage.textContent = error && error.detail ? error.detail.message : "Could not stop the live demo.";
  }
  await pollLiveDemoStatus();
});

async function initLiveDemo() {
  await loadLiveScenarios();
  await pollLiveDemoStatus();
  if (!liveState.pollTimer) {
    liveState.pollTimer = setInterval(pollLiveDemoStatus, 3000);
  }
}

// ============================================================================
// Throughput Benchmark control panel -- real submit/wait/publish/poll only,
// structural mirror of the Live Dataflow Demo control panel above. No
// browser timer ever advances lifecycle_state; every value shown comes from
// GET /api/cloud/throughput-benchmark/status (and, while a session is
// active, the runner endpoint) plus GET .../results for the accumulated,
// real per-size-tier data points.
// ============================================================================

const benchmarkSizeSelect = document.getElementById("benchmark-size-select");
const benchmarkStartButton = document.getElementById("benchmark-start-button");
const benchmarkAutoButton = document.getElementById("benchmark-auto-button");
const benchmarkStopButton = document.getElementById("benchmark-stop-button");
const benchmarkArmedBadge = document.getElementById("benchmark-armed-badge");
const benchmarkRunnerBadge = document.getElementById("benchmark-runner-badge");
const benchmarkResultBadge = document.getElementById("benchmark-result-badge");
const benchmarkLastEvidence = document.getElementById("benchmark-last-evidence");
const benchmarkCountdown = document.getElementById("benchmark-countdown");
const benchmarkMessage = document.getElementById("benchmark-message");
const benchmarkOpenDataflowJobLink = document.getElementById("benchmark-open-dataflow-job");
const benchmarkResultsTable = document.getElementById("benchmark-results-table");
const benchmarkResultsEmpty = document.getElementById("benchmark-results-empty");
const benchmarkResultsDisclaimer = document.getElementById("benchmark-results-disclaimer");
const benchmarkStepFlow = document.getElementById("benchmark-step-flow");
const benchmarkSweepStartButton = document.getElementById("benchmark-sweep-start-button");
const benchmarkSweepStopButton = document.getElementById("benchmark-sweep-stop-button");
const benchmarkSweepStateBadge = document.getElementById("benchmark-sweep-state-badge");
const benchmarkSweepProgress = document.getElementById("benchmark-sweep-progress");
const benchmarkSweepMessage = document.getElementById("benchmark-sweep-message");

const benchmarkState = {
  pollTimer: null,
  active: false,
  sweepActive: false,
  lastRunId: null,
  lastRunner: null,
};

const _BENCHMARK_RUNNER_DISPLAY = {
  DISARMED: "NOT_STARTED",
  ARMED: "NOT_STARTED",
  SUBMITTING_DATAFLOW_JOB: "SUBMITTING",
  WAITING_FOR_RUNNER: "SUBMITTING",
  RUNNER_RUNNING: "RUNNING",
  PUBLISHING_BENCHMARK_MESSAGES: "RUNNING",
  WAITING_FOR_CLOUD_EVIDENCE: "RUNNING",
  RESULT_AVAILABLE: "RUNNING",
  STOPPING_RUNNER: "STOPPING",
  RUNNER_STOPPED: "CANCELLED",
  FAILED_SAFE: "CANCELLED",
};

const _BENCHMARK_RESULT_WAITING_STATES = new Set([
  "DISARMED",
  "ARMED",
  "SUBMITTING_DATAFLOW_JOB",
  "WAITING_FOR_RUNNER",
  "RUNNER_RUNNING",
  "PUBLISHING_BENCHMARK_MESSAGES",
  "WAITING_FOR_CLOUD_EVIDENCE",
]);

function renderBenchmarkStatus(status) {
  benchmarkArmedBadge.textContent = status.armed ? "ARMED" : "DISARMED";
  benchmarkArmedBadge.className = `badge ${status.armed ? "RUNNING" : "NOT_STARTED"}`;

  const runnerDisplay = _BENCHMARK_RUNNER_DISPLAY[status.lifecycle_state] || "NOT_STARTED";
  benchmarkRunnerBadge.textContent = runnerDisplay;
  benchmarkRunnerBadge.className = `badge ${runnerDisplay}`;

  let resultDisplay = "WAITING";
  let resultBadgeClass = "WAITING";
  if (status.lifecycle_state === "RESULT_AVAILABLE") {
    resultDisplay = "RESULT_AVAILABLE";
    resultBadgeClass = "COMPLETED";
  } else if (status.lifecycle_state === "STOPPING_RUNNER") {
    resultDisplay = "STOPPING";
    resultBadgeClass = "STOPPING";
  } else if (
    status.lifecycle_state === "RUNNER_STOPPED" ||
    status.lifecycle_state === "FAILED_SAFE"
  ) {
    resultDisplay = status.lifecycle_state;
    resultBadgeClass = "CANCELLED";
  } else if (!_BENCHMARK_RESULT_WAITING_STATES.has(status.lifecycle_state)) {
    resultDisplay = "RECEIVING";
    resultBadgeClass = "RECEIVING";
  }
  benchmarkResultBadge.textContent = resultDisplay;
  benchmarkResultBadge.className = `badge ${resultBadgeClass}`;

  benchmarkLastEvidence.textContent = status.last_confirmed_evidence_at || "NOT_YET_AVAILABLE";
  benchmarkCountdown.textContent = status.active ? formatCountdown(status.remaining_seconds) : "—";
  benchmarkMessage.textContent = status.message || "";

  benchmarkStartButton.disabled = !status.armed || status.active || benchmarkState.sweepActive;
  benchmarkAutoButton.disabled = !status.armed || status.active || benchmarkState.sweepActive;
  benchmarkStopButton.disabled = !status.active;
  benchmarkSizeSelect.disabled = status.active || benchmarkState.sweepActive;

  benchmarkState.active = status.active;
}

// --- Full sweep: 1KB -> 5MB, one button ---------------------------------

const _SWEEP_STATE_BADGE_CLASS = {
  IDLE: "NOT_STARTED",
  RUNNING: "RUNNING",
  COMPLETED: "COMPLETED",
  STOPPED: "CANCELLED",
  FAILED: "MISMATCH",
};

function renderBenchmarkSweepStatus(status) {
  benchmarkSweepStateBadge.textContent = status.state;
  benchmarkSweepStateBadge.className = `badge ${_SWEEP_STATE_BADGE_CLASS[status.state] || "NOT_STARTED"}`;

  if (status.active) {
    benchmarkSweepProgress.textContent =
      `${status.completed_size_tiers.length} / ${status.size_tiers.length} complete` +
      ` -- currently: ${status.current_size_tier}`;
  } else if (status.completed_size_tiers.length) {
    benchmarkSweepProgress.textContent = `${status.completed_size_tiers.length} / ${status.size_tiers.length} complete`;
  } else {
    benchmarkSweepProgress.textContent = "—";
  }

  benchmarkSweepMessage.textContent = status.message || "";

  benchmarkSweepStartButton.disabled = status.active || benchmarkState.active;
  benchmarkSweepStopButton.disabled = !status.active;

  benchmarkState.sweepActive = status.active;
  if (status.active) {
    // Mutual exclusion: the backend would reject a manual start anyway
    // (BENCHMARK_ALREADY_ACTIVE / SWEEP_ALREADY_ACTIVE), but disabling
    // these proactively avoids a confusing 409 mid-sweep.
    benchmarkStartButton.disabled = true;
    benchmarkAutoButton.disabled = true;
    benchmarkSizeSelect.disabled = true;
  }
}

async function pollBenchmarkSweepStatus() {
  const result = await fetchJsonSafe("/api/cloud/throughput-benchmark/sweep/status");
  if (!result.ok) {
    return;
  }
  renderBenchmarkSweepStatus(result.body);
}

benchmarkSweepStartButton.addEventListener("click", async () => {
  benchmarkSweepStartButton.disabled = true;
  benchmarkSweepMessage.textContent = "Starting the full sweep...";
  const response = await fetch("/api/cloud/throughput-benchmark/sweep/start", { method: "POST" });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    benchmarkSweepMessage.textContent =
      error && error.detail ? error.detail.message : "Could not start the sweep.";
  }
  await pollBenchmarkSweepStatus();
});

benchmarkSweepStopButton.addEventListener("click", async () => {
  benchmarkSweepStopButton.disabled = true;
  const response = await fetch("/api/cloud/throughput-benchmark/sweep/stop", { method: "POST" });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    benchmarkSweepMessage.textContent =
      error && error.detail ? error.detail.message : "Could not stop the sweep.";
  }
  await pollBenchmarkSweepStatus();
});

async function refreshBenchmarkRunnerInfo() {
  const runnerResult = await fetchJsonSafe("/api/cloud/throughput-benchmark/runner");
  const runner = runnerResult.ok ? runnerResult.body : null;
  const summary = runner ? runner.summary : null;
  if (summary) {
    benchmarkOpenDataflowJobLink.href = summary.console_url;
    benchmarkOpenDataflowJobLink.classList.remove("hidden");
  } else {
    benchmarkOpenDataflowJobLink.classList.add("hidden");
  }
  return runner;
}

// --- Real data-flow step tracker ---------------------------------------
// Every field read here comes from a real backend fact (job_id_short/
// runner_reached_running/published_message_count from GET .../status;
// stage_counters/rows_confirmed_in_bigquery from a real Beam-counter +
// BigQuery re-query on GET .../runner). No step is ever advanced by a
// timer.

const _BENCHMARK_STEP_ORDER = [
  "SUBMIT",
  "RUNNER_RUNNING",
  "PUBLISH",
  "VALIDATE",
  "ENCRYPT",
  "BIGQUERY",
];

const _BENCHMARK_STEP_LABELS = {
  SUBMIT: "1. Submit Dataflow Job",
  RUNNER_RUNNING: "2. Runner Reaches RUNNING",
  PUBLISH: "3. Publish → Pub/Sub",
  VALIDATE: "4. Validate (Dataflow)",
  ENCRYPT: "5. Encrypt (Dataflow)",
  BIGQUERY: "6. Write & Verify in BigQuery",
};

function _formatStageCounterDetail(count, expected) {
  if (count == null || expected == null) {
    return "—";
  }
  if (count > expected) {
    // Real Dataflow "Exactly Once" streaming semantics: a DoFn can be
    // invoked more than once for the same logical message (e.g. worker
    // retry / Pub/Sub redelivery during cold start), incrementing this
    // real Beam counter each time -- but only one committed output per
    // message ever reaches the next stage, so this is not a duplicate-
    // output bug. Cross-check against the BigQuery step below, which
    // reflects final committed rows, not DoFn invocation count.
    return `${count} / ${expected} (Dataflow retried some messages internally; final output is still exactly-once)`;
  }
  return `${count} / ${expected}`;
}

function computeBenchmarkStepStatuses(status, runner) {
  const lifecycle = status.lifecycle_state;
  const failed = lifecycle === "FAILED_SAFE";
  const stageCounters = (runner && runner.stage_counters) || {};
  const expected = (runner && runner.expected_row_count) ?? status.published_message_count ?? null;
  const rowsConfirmed = runner ? runner.rows_confirmed_in_bigquery : null;

  const steps = {};

  steps.SUBMIT = {
    detail: status.job_id_short || "—",
    status: status.job_id_short
      ? "DONE"
      : lifecycle === "SUBMITTING_DATAFLOW_JOB"
      ? "ACTIVE"
      : "NOT_YET_OBSERVED",
  };

  steps.RUNNER_RUNNING = {
    detail: status.runner_state || "—",
    status: status.runner_reached_running
      ? "DONE"
      : lifecycle === "WAITING_FOR_RUNNER"
      ? "ACTIVE"
      : "NOT_YET_OBSERVED",
  };

  const published = status.published_message_count;
  steps.PUBLISH = {
    detail: published != null ? `${published} messages` : "—",
    status:
      published != null ? "DONE" : lifecycle === "PUBLISHING_BENCHMARK_MESSAGES" ? "ACTIVE" : "NOT_YET_OBSERVED",
  };

  const valid = stageCounters.messages_valid;
  steps.VALIDATE = {
    detail: _formatStageCounterDetail(valid, expected),
    status:
      valid != null && expected != null && valid >= expected && expected > 0
        ? "DONE"
        : valid > 0
        ? "ACTIVE"
        : "NOT_YET_OBSERVED",
  };

  const encrypted = stageCounters.messages_encrypted;
  steps.ENCRYPT = {
    detail: _formatStageCounterDetail(encrypted, expected),
    status:
      encrypted != null && expected != null && encrypted >= expected && expected > 0
        ? "DONE"
        : encrypted > 0
        ? "ACTIVE"
        : "NOT_YET_OBSERVED",
  };

  steps.BIGQUERY = {
    detail:
      rowsConfirmed != null && expected != null
        ? `${rowsConfirmed} / ${expected} rows confirmed (live requery)`
        : "—",
    status:
      rowsConfirmed != null && expected != null && rowsConfirmed >= expected && expected > 0
        ? "DONE"
        : lifecycle === "WAITING_FOR_CLOUD_EVIDENCE" || rowsConfirmed > 0
        ? "ACTIVE"
        : "NOT_YET_OBSERVED",
  };

  if (failed) {
    for (const key of _BENCHMARK_STEP_ORDER) {
      if (steps[key].status !== "DONE") {
        steps[key].status = "FAILED";
      }
    }
  }

  return steps;
}

function renderBenchmarkStepFlow(status, runner) {
  const steps = computeBenchmarkStepStatuses(status, runner);
  benchmarkStepFlow.innerHTML = "";
  for (const key of _BENCHMARK_STEP_ORDER) {
    const step = steps[key];
    const box = document.createElement("div");
    box.className = "canvas-stage";
    box.dataset.status = step.status;
    box.innerHTML = `
      <div class="canvas-stage-name">${_BENCHMARK_STEP_LABELS[key]}</div>
      <div class="canvas-stage-status">${step.status}</div>
      <div class="canvas-stage-delta">${step.detail}</div>
    `;
    benchmarkStepFlow.appendChild(box);
  }
}

function renderBenchmarkResultsTable(dataPoints) {
  const tbody = benchmarkResultsTable.querySelector("tbody");
  tbody.innerHTML = "";

  if (!dataPoints.length) {
    benchmarkResultsTable.classList.add("hidden");
    benchmarkResultsEmpty.textContent = "No real benchmark data points yet -- run a size above.";
    benchmarkResultsEmpty.classList.remove("hidden");
    return;
  }

  benchmarkResultsEmpty.classList.add("hidden");
  benchmarkResultsTable.classList.remove("hidden");

  for (const point of dataPoints) {
    const row = document.createElement("tr");
    const throughputMbPerSecond =
      point.throughput_bytes_per_second != null
        ? (point.throughput_bytes_per_second / (1024 * 1024)).toFixed(3)
        : "NOT_AVAILABLE";
    const throughputMsgPerSecond =
      point.throughput_messages_per_second != null
        ? point.throughput_messages_per_second.toFixed(3)
        : "NOT_AVAILABLE";
    const jobCell = point.console_url
      ? `<a href="${point.console_url}" target="_blank" rel="noopener noreferrer">${point.job_id_short ?? "open"}</a>`
      : "NOT_AVAILABLE";
    row.innerHTML = `
      <td>${point.size_tier}</td>
      <td>${point.message_count}</td>
      <td>${point.elapsed_to_result_ms ?? "NOT_AVAILABLE"}</td>
      <td>${point.avg_end_to_end_latency_ms.toFixed(1)}</td>
      <td>${throughputMsgPerSecond}</td>
      <td>${throughputMbPerSecond}</td>
      <td>${point.worker_count}</td>
      <td>${point.vcpu_count ?? "NOT_AVAILABLE"}</td>
      <td>${point.memory_gb ?? "NOT_AVAILABLE"}</td>
      <td>${point.estimated_cost_usd != null ? point.estimated_cost_usd.toFixed(4) : "NOT_AVAILABLE"}</td>
      <td><span class="badge ${point.runner_state ?? "NOT_AVAILABLE"}">${point.runner_state ?? "NOT_AVAILABLE"}</span></td>
      <td>${jobCell}</td>
    `;
    tbody.appendChild(row);
  }
}

async function loadBenchmarkResults() {
  const result = await fetchJsonSafe("/api/cloud/throughput-benchmark/results");
  if (!result.ok) {
    return;
  }
  renderBenchmarkResultsTable(result.body.data_points);
  benchmarkResultsDisclaimer.textContent = result.body.disclaimer;
}

async function pollBenchmarkStatus() {
  // Polled first so benchmarkState.sweepActive is fresh before
  // renderBenchmarkStatus below applies mutual-exclusion to the manual
  // Start/Auto buttons.
  await pollBenchmarkSweepStatus();

  const result = await fetchJsonSafe("/api/cloud/throughput-benchmark/status");
  if (!result.ok) {
    return;
  }
  const status = result.body;
  renderBenchmarkStatus(status);

  // A new run_id means a fresh session -- never carry over a previous
  // run's cached step-flow data into it. Otherwise, once a session goes
  // inactive (job stopped) we stop polling /runner but keep showing its
  // last real snapshot, so completed steps don't misleadingly revert to
  // NOT_YET_OBSERVED just because polling stopped.
  if (status.run_id !== benchmarkState.lastRunId) {
    benchmarkState.lastRunId = status.run_id;
    benchmarkState.lastRunner = null;
  }

  let runner = benchmarkState.lastRunner;
  if (status.active) {
    runner = await refreshBenchmarkRunnerInfo();
    benchmarkState.lastRunner = runner;
  }
  renderBenchmarkStepFlow(status, runner);
  await loadBenchmarkResults();
}

async function startBenchmark(autoStop) {
  benchmarkStartButton.disabled = true;
  benchmarkAutoButton.disabled = true;
  benchmarkMessage.textContent = "Submitting the real Dataflow streaming job...";
  const response = await fetch("/api/cloud/throughput-benchmark/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ size_tier: benchmarkSizeSelect.value, auto_stop: autoStop }),
  });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    benchmarkMessage.textContent =
      error && error.detail ? error.detail.message : "Could not start the throughput benchmark.";
  }
  await pollBenchmarkStatus();
}

benchmarkStartButton.addEventListener("click", () => startBenchmark(false));
benchmarkAutoButton.addEventListener("click", () => startBenchmark(true));

benchmarkStopButton.addEventListener("click", async () => {
  benchmarkStopButton.disabled = true;
  const response = await fetch("/api/cloud/throughput-benchmark/stop", { method: "POST" });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    benchmarkMessage.textContent =
      error && error.detail ? error.detail.message : "Could not stop the throughput benchmark.";
  }
  await pollBenchmarkStatus();
});

async function initBenchmark() {
  await pollBenchmarkStatus();
  if (!benchmarkState.pollTimer) {
    benchmarkState.pollTimer = setInterval(pollBenchmarkStatus, 3000);
  }
}

// ============================================================================
// Language Benchmark control panel -- real submit/wait/publish/poll only,
// structural mirror of the Throughput Benchmark control panel above, but
// with three fixed language buttons instead of a size-tier dropdown. No
// browser timer ever advances lifecycle_state; every value shown comes from
// GET /api/cloud/language-benchmark/status (and, while a session is active,
// the runner endpoint) plus GET .../results for the accumulated, real
// per-language data points.
// ============================================================================

const languageBenchmarkButtons = {
  PYTHON: document.getElementById("language-benchmark-python-button"),
  JAVA: document.getElementById("language-benchmark-java-button"),
  GO: document.getElementById("language-benchmark-go-button"),
};
const languageBenchmarkStopButton = document.getElementById("language-benchmark-stop-button");
const languageBenchmarkArmedBadge = document.getElementById("language-benchmark-armed-badge");
const languageBenchmarkLanguageBadge = document.getElementById("language-benchmark-language-badge");
const languageBenchmarkRunnerBadge = document.getElementById("language-benchmark-runner-badge");
const languageBenchmarkResultBadge = document.getElementById("language-benchmark-result-badge");
const languageBenchmarkLastEvidence = document.getElementById("language-benchmark-last-evidence");
const languageBenchmarkCountdown = document.getElementById("language-benchmark-countdown");
const languageBenchmarkMessage = document.getElementById("language-benchmark-message");
const languageBenchmarkOpenDataflowJobLink = document.getElementById(
  "language-benchmark-open-dataflow-job"
);
const languageBenchmarkResultsTable = document.getElementById("language-benchmark-results-table");
const languageBenchmarkResultsEmpty = document.getElementById("language-benchmark-results-empty");
const languageBenchmarkResultsDisclaimer = document.getElementById(
  "language-benchmark-results-disclaimer"
);

const languageBenchmarkState = {
  pollTimer: null,
  active: false,
};

const _LANGUAGE_BENCHMARK_RUNNER_DISPLAY = {
  DISARMED: "NOT_STARTED",
  ARMED: "NOT_STARTED",
  SUBMITTING_DATAFLOW_JOB: "SUBMITTING",
  WAITING_FOR_RUNNER: "SUBMITTING",
  RUNNER_RUNNING: "RUNNING",
  PUBLISHING_BENCHMARK_MESSAGES: "RUNNING",
  WAITING_FOR_CLOUD_EVIDENCE: "RUNNING",
  RESULT_AVAILABLE: "RUNNING",
  STOPPING_RUNNER: "STOPPING",
  RUNNER_STOPPED: "CANCELLED",
  FAILED_SAFE: "CANCELLED",
};

const _LANGUAGE_BENCHMARK_RESULT_WAITING_STATES = new Set([
  "DISARMED",
  "ARMED",
  "SUBMITTING_DATAFLOW_JOB",
  "WAITING_FOR_RUNNER",
  "RUNNER_RUNNING",
  "PUBLISHING_BENCHMARK_MESSAGES",
  "WAITING_FOR_CLOUD_EVIDENCE",
]);

function renderLanguageBenchmarkStatus(status) {
  languageBenchmarkArmedBadge.textContent = status.armed ? "ARMED" : "DISARMED";
  languageBenchmarkArmedBadge.className = `badge ${status.armed ? "RUNNING" : "NOT_STARTED"}`;

  languageBenchmarkLanguageBadge.textContent = status.language || "—";
  languageBenchmarkLanguageBadge.className = `badge ${status.language ? "RUNNING" : "NOT_STARTED"}`;

  const runnerDisplay = _LANGUAGE_BENCHMARK_RUNNER_DISPLAY[status.lifecycle_state] || "NOT_STARTED";
  languageBenchmarkRunnerBadge.textContent = runnerDisplay;
  languageBenchmarkRunnerBadge.className = `badge ${runnerDisplay}`;

  let resultDisplay = "WAITING";
  let resultBadgeClass = "WAITING";
  if (status.lifecycle_state === "RESULT_AVAILABLE") {
    resultDisplay = "RESULT_AVAILABLE";
    resultBadgeClass = "COMPLETED";
  } else if (status.lifecycle_state === "STOPPING_RUNNER") {
    resultDisplay = "STOPPING";
    resultBadgeClass = "STOPPING";
  } else if (
    status.lifecycle_state === "RUNNER_STOPPED" ||
    status.lifecycle_state === "FAILED_SAFE"
  ) {
    resultDisplay = status.lifecycle_state;
    resultBadgeClass = "CANCELLED";
  } else if (!_LANGUAGE_BENCHMARK_RESULT_WAITING_STATES.has(status.lifecycle_state)) {
    resultDisplay = "RECEIVING";
    resultBadgeClass = "RECEIVING";
  }
  languageBenchmarkResultBadge.textContent = resultDisplay;
  languageBenchmarkResultBadge.className = `badge ${resultBadgeClass}`;

  languageBenchmarkLastEvidence.textContent = status.last_confirmed_evidence_at || "NOT_YET_AVAILABLE";
  languageBenchmarkCountdown.textContent = status.active
    ? formatCountdown(status.remaining_seconds)
    : "—";
  languageBenchmarkMessage.textContent = status.message || "";

  for (const [language, button] of Object.entries(languageBenchmarkButtons)) {
    button.disabled = !status.armed || status.active;
  }
  languageBenchmarkStopButton.disabled = !status.active;

  languageBenchmarkState.active = status.active;
}

async function refreshLanguageBenchmarkRunnerInfo() {
  const runnerResult = await fetchJsonSafe("/api/cloud/language-benchmark/runner");
  const runner = runnerResult.ok ? runnerResult.body : null;
  const summary = runner ? runner.summary : null;
  if (summary) {
    languageBenchmarkOpenDataflowJobLink.href = summary.console_url;
    languageBenchmarkOpenDataflowJobLink.classList.remove("hidden");
  } else {
    languageBenchmarkOpenDataflowJobLink.classList.add("hidden");
  }
}

function renderLanguageBenchmarkResultsTable(dataPoints) {
  const tbody = languageBenchmarkResultsTable.querySelector("tbody");
  tbody.innerHTML = "";

  if (!dataPoints.length) {
    languageBenchmarkResultsTable.classList.add("hidden");
    languageBenchmarkResultsEmpty.textContent =
      "No real benchmark data points yet -- run a language above.";
    languageBenchmarkResultsEmpty.classList.remove("hidden");
    return;
  }

  languageBenchmarkResultsEmpty.classList.add("hidden");
  languageBenchmarkResultsTable.classList.remove("hidden");

  for (const point of dataPoints) {
    const row = document.createElement("tr");
    const throughputMbPerSecond =
      point.throughput_bytes_per_second != null
        ? (point.throughput_bytes_per_second / (1024 * 1024)).toFixed(3)
        : "NOT_AVAILABLE";
    const throughputMsgPerSecond =
      point.throughput_messages_per_second != null
        ? point.throughput_messages_per_second.toFixed(3)
        : "NOT_AVAILABLE";
    const jobCell = point.console_url
      ? `<a href="${point.console_url}" target="_blank" rel="noopener noreferrer">${point.job_id_short ?? "open"}</a>`
      : "NOT_AVAILABLE";
    row.innerHTML = `
      <td>${point.language}</td>
      <td>${point.message_count}</td>
      <td>${point.elapsed_to_result_ms ?? "NOT_AVAILABLE"}</td>
      <td>${point.avg_end_to_end_latency_ms.toFixed(1)}</td>
      <td>${throughputMsgPerSecond}</td>
      <td>${throughputMbPerSecond}</td>
      <td>${point.worker_count}</td>
      <td>${point.vcpu_count ?? "NOT_AVAILABLE"}</td>
      <td>${point.memory_gb ?? "NOT_AVAILABLE"}</td>
      <td>${point.estimated_cost_usd != null ? point.estimated_cost_usd.toFixed(4) : "NOT_AVAILABLE"}</td>
      <td><span class="badge ${point.runner_state ?? "NOT_AVAILABLE"}">${point.runner_state ?? "NOT_AVAILABLE"}</span></td>
      <td>${jobCell}</td>
    `;
    tbody.appendChild(row);
  }
}

async function loadLanguageBenchmarkResults() {
  const result = await fetchJsonSafe("/api/cloud/language-benchmark/results");
  if (!result.ok) {
    return;
  }
  renderLanguageBenchmarkResultsTable(result.body.data_points);
  languageBenchmarkResultsDisclaimer.textContent = result.body.disclaimer;
}

async function pollLanguageBenchmarkStatus() {
  const result = await fetchJsonSafe("/api/cloud/language-benchmark/status");
  if (!result.ok) {
    return;
  }
  const status = result.body;
  renderLanguageBenchmarkStatus(status);

  if (status.active) {
    await refreshLanguageBenchmarkRunnerInfo();
  }
  await loadLanguageBenchmarkResults();
}

async function startLanguageBenchmark(language) {
  for (const button of Object.values(languageBenchmarkButtons)) {
    button.disabled = true;
  }
  languageBenchmarkMessage.textContent = `Submitting the real ${language} Dataflow streaming job...`;
  const response = await fetch("/api/cloud/language-benchmark/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ language }),
  });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    languageBenchmarkMessage.textContent =
      error && error.detail ? error.detail.message : "Could not start the language benchmark.";
  }
  await pollLanguageBenchmarkStatus();
}

for (const [language, button] of Object.entries(languageBenchmarkButtons)) {
  button.addEventListener("click", () => startLanguageBenchmark(language));
}

languageBenchmarkStopButton.addEventListener("click", async () => {
  languageBenchmarkStopButton.disabled = true;
  const response = await fetch("/api/cloud/language-benchmark/stop", { method: "POST" });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    languageBenchmarkMessage.textContent =
      error && error.detail ? error.detail.message : "Could not stop the language benchmark.";
  }
  await pollLanguageBenchmarkStatus();
});

async function initLanguageBenchmark() {
  await pollLanguageBenchmarkStatus();
  if (!languageBenchmarkState.pollTimer) {
    languageBenchmarkState.pollTimer = setInterval(pollLanguageBenchmarkStatus, 3000);
  }
}

// ============================================================================
// Continuous Query demo -- real submit/wait/write/wait/poll only, deliberately
// the OPPOSITE safety pattern from every other tab: the raw mock value lands
// in real BigQuery storage before it is hashed. No browser timer ever
// advances lifecycle_state; every value shown comes from
// GET /api/cloud/continuous-query/status plus GET .../results.
// ============================================================================

const continuousQueryStartButton = document.getElementById("continuous-query-start-button");
const continuousQueryStopButton = document.getElementById("continuous-query-stop-button");
const continuousQueryArmedBadge = document.getElementById("continuous-query-armed-badge");
const continuousQueryStateBadge = document.getElementById("continuous-query-state-badge");
const continuousQueryResultBadge = document.getElementById("continuous-query-result-badge");
const continuousQueryLastEvidence = document.getElementById("continuous-query-last-evidence");
const continuousQueryCountdown = document.getElementById("continuous-query-countdown");
const continuousQueryMessage = document.getElementById("continuous-query-message");
const continuousQueryOpenJobLink = document.getElementById("continuous-query-open-job");
const continuousQueryStepFlow = document.getElementById("continuous-query-step-flow");
const continuousQueryEvidenceTable = document.getElementById("continuous-query-evidence-table");
const continuousQueryEvidenceEmpty = document.getElementById("continuous-query-evidence-empty");
const continuousQueryComparisonTable = document.getElementById("continuous-query-comparison-table");
const continuousQueryComparisonEmpty = document.getElementById("continuous-query-comparison-empty");
const continuousQueryDisclaimer = document.getElementById("continuous-query-disclaimer");

const continuousQueryState = {
  pollTimer: null,
  active: false,
};

const _CQ_STATE_BADGE_DISPLAY = {
  DISARMED: "NOT_STARTED",
  ARMED: "NOT_STARTED",
  STARTING_QUERY: "SUBMITTING",
  WAITING_FOR_QUERY_ACTIVE: "SUBMITTING",
  WRITING_RAW_ROW: "RUNNING",
  WAITING_FOR_HASHED_ROW: "RUNNING",
  RESULT_AVAILABLE: "RUNNING",
  STOPPING_QUERY: "STOPPING",
  QUERY_STOPPED: "CANCELLED",
  FAILED_SAFE: "CANCELLED",
};

const _CQ_RESULT_WAITING_STATES = new Set([
  "DISARMED",
  "ARMED",
  "STARTING_QUERY",
  "WAITING_FOR_QUERY_ACTIVE",
  "WRITING_RAW_ROW",
  "WAITING_FOR_HASHED_ROW",
]);

function renderContinuousQueryStatus(status) {
  continuousQueryArmedBadge.textContent = status.armed ? "ARMED" : "DISARMED";
  continuousQueryArmedBadge.className = `badge ${status.armed ? "RUNNING" : "NOT_STARTED"}`;

  const stateDisplay = _CQ_STATE_BADGE_DISPLAY[status.lifecycle_state] || "NOT_STARTED";
  continuousQueryStateBadge.textContent = status.job_state
    ? `${stateDisplay} (${status.job_state})`
    : stateDisplay;
  continuousQueryStateBadge.className = `badge ${stateDisplay}`;

  let resultDisplay = "WAITING";
  let resultBadgeClass = "WAITING";
  if (status.lifecycle_state === "RESULT_AVAILABLE") {
    resultDisplay = "RESULT_AVAILABLE";
    resultBadgeClass = "COMPLETED";
  } else if (status.lifecycle_state === "STOPPING_QUERY") {
    resultDisplay = "STOPPING";
    resultBadgeClass = "STOPPING";
  } else if (status.lifecycle_state === "QUERY_STOPPED" || status.lifecycle_state === "FAILED_SAFE") {
    resultDisplay = status.lifecycle_state;
    resultBadgeClass = "CANCELLED";
  } else if (!_CQ_RESULT_WAITING_STATES.has(status.lifecycle_state)) {
    resultDisplay = "RECEIVING";
    resultBadgeClass = "RECEIVING";
  }
  continuousQueryResultBadge.textContent = resultDisplay;
  continuousQueryResultBadge.className = `badge ${resultBadgeClass}`;

  continuousQueryLastEvidence.textContent = status.last_confirmed_evidence_at || "NOT_YET_AVAILABLE";
  continuousQueryCountdown.textContent = status.active ? formatCountdown(status.remaining_seconds) : "—";
  continuousQueryMessage.textContent = status.message || "";

  if (status.job_id_short) {
    continuousQueryOpenJobLink.classList.remove("hidden");
  } else {
    continuousQueryOpenJobLink.classList.add("hidden");
  }

  continuousQueryStartButton.disabled = !status.armed || status.active;
  continuousQueryStopButton.disabled = !status.active;

  continuousQueryState.active = status.active;
}

// --- Real data-flow step tracker ----------------------------------------

const _CQ_STEP_ORDER = ["SUBMIT", "QUERY_RUNNING", "WRITE_RAW_ROW", "HASH_COMPUTED", "BIGQUERY_CONFIRMED"];

const _CQ_STEP_LABELS = {
  SUBMIT: "1. Submit Continuous Query",
  QUERY_RUNNING: "2. Query Reaches RUNNING",
  WRITE_RAW_ROW: "3. Write 20 Raw Rows → BigQuery (raw table)",
  HASH_COMPUTED: "4. Continuous Query Hashes Row (APPENDS + SHA256)",
  BIGQUERY_CONFIRMED: "5. Hashed Row Confirmed in BigQuery",
};

function computeContinuousQueryStepStatuses(status) {
  const lifecycle = status.lifecycle_state;
  const failed = lifecycle === "FAILED_SAFE";

  // Sticky, backend-confirmed facts -- each stays true even after the
  // lifecycle later moves on to STOPPING_QUERY/QUERY_STOPPED, so the
  // diagram never misleadingly reverts a completed step to
  // NOT_YET_OBSERVED just because the session is winding down. Mirrors
  // how runner_reached_running works for the Dataflow-based tabs.
  const queryEverActive = Boolean(
    status.job_state === "RUNNING" ||
      ["WRITING_RAW_ROW", "WAITING_FOR_HASHED_ROW", "RESULT_AVAILABLE", "STOPPING_QUERY", "QUERY_STOPPED"].includes(
        lifecycle
      )
  );
  const rawRowEverWritten = Boolean(
    ["WAITING_FOR_HASHED_ROW", "RESULT_AVAILABLE", "STOPPING_QUERY", "QUERY_STOPPED"].includes(lifecycle)
  );
  const hashEverConfirmed = Boolean(status.last_confirmed_evidence_at);

  const steps = {};

  steps.SUBMIT = {
    detail: status.job_id_short || "—",
    status: status.job_id_short ? "DONE" : lifecycle === "STARTING_QUERY" ? "ACTIVE" : "NOT_YET_OBSERVED",
  };

  steps.QUERY_RUNNING = {
    detail: status.job_state || "—",
    status: queryEverActive ? "DONE" : lifecycle === "WAITING_FOR_QUERY_ACTIVE" ? "ACTIVE" : "NOT_YET_OBSERVED",
  };

  steps.WRITE_RAW_ROW = {
    detail: lifecycle === "WRITING_RAW_ROW" ? "writing 20 rows…" : rawRowEverWritten ? "20 rows written" : "—",
    status: lifecycle === "WRITING_RAW_ROW" ? "ACTIVE" : rawRowEverWritten ? "DONE" : "NOT_YET_OBSERVED",
  };

  steps.HASH_COMPUTED = {
    detail: hashEverConfirmed
      ? "all 20 hashed"
      : lifecycle === "WAITING_FOR_HASHED_ROW"
      ? "waiting on continuous query…"
      : "—",
    status: hashEverConfirmed ? "DONE" : lifecycle === "WAITING_FOR_HASHED_ROW" ? "ACTIVE" : "NOT_YET_OBSERVED",
  };

  steps.BIGQUERY_CONFIRMED = {
    detail: hashEverConfirmed ? status.last_confirmed_evidence_at : "—",
    status: hashEverConfirmed ? "DONE" : "NOT_YET_OBSERVED",
  };

  if (failed) {
    for (const key of _CQ_STEP_ORDER) {
      if (steps[key].status !== "DONE") {
        steps[key].status = "FAILED";
      }
    }
  }

  return steps;
}

function renderContinuousQueryStepFlow(status) {
  const steps = computeContinuousQueryStepStatuses(status);
  continuousQueryStepFlow.innerHTML = "";
  for (const key of _CQ_STEP_ORDER) {
    const step = steps[key];
    const box = document.createElement("div");
    box.className = "canvas-stage";
    box.dataset.status = step.status;
    box.innerHTML = `
      <div class="canvas-stage-name">${_CQ_STEP_LABELS[key]}</div>
      <div class="canvas-stage-status">${step.status}</div>
      <div class="canvas-stage-delta">${step.detail}</div>
    `;
    continuousQueryStepFlow.appendChild(box);
  }
}

// --- Evidence + comparison tables ----------------------------------------

function renderContinuousQueryEvidenceTable(rows) {
  const tbody = continuousQueryEvidenceTable.querySelector("tbody");
  tbody.innerHTML = "";

  if (!rows.length) {
    continuousQueryEvidenceTable.classList.add("hidden");
    continuousQueryEvidenceEmpty.textContent = "No real evidence yet -- click Run Continuous Query Demo above.";
    continuousQueryEvidenceEmpty.classList.remove("hidden");
    return;
  }

  continuousQueryEvidenceEmpty.classList.add("hidden");
  continuousQueryEvidenceTable.classList.remove("hidden");

  for (const row of rows) {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${row.message_index ?? "—"}</td>
      <td>${row.run_id}</td>
      <td>${row.pii_kind}</td>
      <td><code>${row.source_value ?? "—"}</code></td>
      <td>${row.landed_at ?? "—"}</td>
      <td>${row.hash_algorithm ?? "NOT_YET_AVAILABLE"}</td>
      <td><code>${row.hash_value ?? "NOT_YET_AVAILABLE"}</code></td>
      <td>${row.encrypted_at ?? "NOT_YET_AVAILABLE"}</td>
    `;
    tbody.appendChild(tr);
  }
}

function formatSlotMs(totalSlotMs) {
  if (totalSlotMs == null) {
    return "NOT_AVAILABLE";
  }
  return `${totalSlotMs} slot-ms`;
}

function renderContinuousQueryComparisonTable(dataPoint, languageComparison) {
  const tbody = continuousQueryComparisonTable.querySelector("tbody");
  tbody.innerHTML = "";

  const hasCqRow = dataPoint != null;
  const hasAnyRow = hasCqRow || languageComparison.length > 0;

  if (!hasAnyRow) {
    continuousQueryComparisonTable.classList.add("hidden");
    continuousQueryComparisonEmpty.textContent = "No comparison data yet.";
    continuousQueryComparisonEmpty.classList.remove("hidden");
    return;
  }

  continuousQueryComparisonEmpty.classList.add("hidden");
  continuousQueryComparisonTable.classList.remove("hidden");

  if (hasCqRow) {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>BigQuery Continuous Query</td>
      <td>${dataPoint.message_count}</td>
      <td>${dataPoint.elapsed_to_result_ms ?? "NOT_AVAILABLE"} ms</td>
      <td>${formatSlotMs(dataPoint.total_slot_ms)}</td>
      <td><b>YES</b> (lands in <code>demo_continuous_query_raw</code> before hashing)</td>
    `;
    tbody.appendChild(tr);
  }

  for (const point of languageComparison) {
    const tr = document.createElement("tr");
    const resource =
      point.vcpu_count != null && point.memory_gb != null
        ? `${point.vcpu_count} vCPU, ${point.memory_gb} GB`
        : "NOT_AVAILABLE";
    tr.innerHTML = `
      <td>Beam ${point.language} (Dataflow)</td>
      <td>${point.message_count}</td>
      <td>${point.elapsed_to_result_ms ?? "NOT_AVAILABLE"} ms</td>
      <td>${resource}</td>
      <td>NO (hashed in worker memory, never persisted)</td>
    `;
    tbody.appendChild(tr);
  }
}

async function loadContinuousQueryResults() {
  const result = await fetchJsonSafe("/api/cloud/continuous-query/results");
  if (!result.ok) {
    return;
  }
  const body = result.body;
  renderContinuousQueryEvidenceTable(body.rows || []);
  renderContinuousQueryComparisonTable(body.data_point, body.language_comparison || []);
  continuousQueryDisclaimer.textContent = body.disclaimer || "";

  const dataPoint = body.data_point;
  if (dataPoint && dataPoint.console_url) {
    continuousQueryOpenJobLink.href = dataPoint.console_url;
  }
}

async function pollContinuousQueryStatus() {
  const result = await fetchJsonSafe("/api/cloud/continuous-query/status");
  if (!result.ok) {
    return;
  }
  const status = result.body;
  renderContinuousQueryStatus(status);
  renderContinuousQueryStepFlow(status);
  await loadContinuousQueryResults();
}

continuousQueryStartButton.addEventListener("click", async () => {
  continuousQueryStartButton.disabled = true;
  continuousQueryMessage.textContent = "Submitting the real BigQuery Continuous Query job...";
  const response = await fetch("/api/cloud/continuous-query/start", { method: "POST" });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    continuousQueryMessage.textContent =
      error && error.detail ? error.detail.message : "Could not start the continuous query demo.";
  }
  await pollContinuousQueryStatus();
});

continuousQueryStopButton.addEventListener("click", async () => {
  continuousQueryStopButton.disabled = true;
  const response = await fetch("/api/cloud/continuous-query/stop", { method: "POST" });
  if (!response.ok) {
    const error = await response.json().catch(() => null);
    continuousQueryMessage.textContent =
      error && error.detail ? error.detail.message : "Could not stop the continuous query demo.";
  }
  await pollContinuousQueryStatus();
});

async function initContinuousQuery() {
  await pollContinuousQueryStatus();
  if (!continuousQueryState.pollTimer) {
    continuousQueryState.pollTimer = setInterval(pollContinuousQueryStatus, 3000);
  }
}

loadScenarios();
loadPastRuns();
loadPiiAlgorithms();
