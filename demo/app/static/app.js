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
const localMainLayout = document.getElementById("local-main-layout");
const cloudMainLayout = document.getElementById("cloud-main-layout");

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

async function showRun(runId) {
  const [runResp, metricsResp, telemetryResp] = await Promise.all([
    fetch(`/api/runs/${runId}`),
    fetch(`/api/runs/${runId}/metrics`),
    fetch(`/api/runs/${runId}/telemetry`),
  ]);
  const run = await runResp.json();
  const metrics = await metricsResp.json();
  const telemetry = await telemetryResp.json();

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

let cloudEvidenceInitialized = false;

function activateTab(tab) {
  tabLocal.classList.toggle("active", tab === "local");
  tabCloud.classList.toggle("active", tab === "cloud");
  tabLocal.setAttribute("aria-pressed", String(tab === "local"));
  tabCloud.setAttribute("aria-pressed", String(tab === "cloud"));
  localMainLayout.classList.toggle("hidden", tab !== "local");
  cloudMainLayout.classList.toggle("hidden", tab !== "cloud");

  if (tab === "cloud" && !cloudEvidenceInitialized) {
    cloudEvidenceInitialized = true;
    initCloudEvidence();
  }
}

tabLocal.addEventListener("click", () => activateTab("local"));
tabCloud.addEventListener("click", () => activateTab("cloud"));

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

loadScenarios();
loadPastRuns();
