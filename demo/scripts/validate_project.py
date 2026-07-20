#!/usr/bin/env python
"""Read-only safety/consistency validator for the sandbox project.

Run with:
    python demo/scripts/validate_project.py

Never creates, modifies, or contacts any cloud resource. Exits non-zero
if any check fails.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

THIS_FILE = Path(__file__).resolve()

REQUIRED_FILES = [
    "README.md",
    "pyproject.toml",
    "requirements.txt",
    "requirements.lock.txt",
    ".gitignore",
    ".env.example",
    "demo/config/sandbox.example.yaml",
    "demo/config/scenario_definitions.yaml",
    "demo/app/main.py",
    "demo/app/api_models.py",
    "demo/app/settings.py",
    "demo/app/scenario_service.py",
    "demo/app/local_run_store.py",
    "demo/app/cloud_publish_service.py",
    "demo/app/cloud_telemetry_service.py",
    "demo/app/bigquery_results_service.py",
    "demo/app/explanation_service.py",
    "demo/app/static/index.html",
    "demo/app/static/app.js",
    "demo/app/static/styles.css",
    "demo/pipeline/main.py",
    "demo/pipeline/options.py",
    "demo/pipeline/event_schema.py",
    "demo/pipeline/parsing.py",
    "demo/pipeline/validation.py",
    "demo/pipeline/order_filter.py",
    "demo/pipeline/aggregation.py",
    "demo/pipeline/telemetry.py",
    "demo/pipeline/metrics.py",
    "demo/pipeline/sinks.py",
    "demo/pipeline/run_manifest.py",
    "demo/shared/synthetic_events.py",
    "demo/shared/scenario_models.py",
    "demo/shared/safety.py",
    "demo/scripts/run_local_demo.py",
    "demo/scripts/run_dashboard.py",
    "demo/scripts/preflight_cloud.py",
    "demo/scripts/submit_dataflow.py",
    "demo/scripts/stop_dataflow.py",
    "demo/scripts/cleanup_instructions.md",
    "demo/infra/README_CLOUD_SETUP.md",
    "demo/infra/bigquery_schema.sql",
    "demo/infra/pubsub_resource_plan.md",
    "demo/infra/iam_role_plan.md",
    "demo/infra/dataflow_submission_plan.md",
    "demo/infra/cost_and_cleanup_plan.md",
    "runtime/.gitkeep",
    "runtime/README.md",
    "demo/app/dataflow_submission_service.py",
    "demo/app/dataflow_stop_service.py",
    "demo/app/live_demo_service.py",
    "demo/app/live_demo_models.py",
    "demo/app/live_demo_registry.py",
    "demo/app/google_auth_client.py",
    "demo/docs/live_dataflow_demo_runbook.md",
]

SOURCE_GLOBS = [
    "demo/app/**/*.py",
    "demo/pipeline/**/*.py",
    "demo/shared/**/*.py",
    "demo/scripts/**/*.py",
    "demo/app/static/*.js",
    "demo/app/static/*.html",
    "demo/app/static/*.css",
]

URL_PATTERN = re.compile(r"https?://[^\s\"'<>]+")
CLOUD_API_HOST_PATTERN = re.compile(
    r"googleapis\.com|pubsub\.googleapis|bigquery\.googleapis|dataflow\.googleapis", re.IGNORECASE
)
CREDENTIAL_PATH_PATTERN = re.compile(
    r"credentials\.json|service[-_]account.*\.json|adc\.json", re.IGNORECASE
)
CYBERBIZ_PATTERN = re.compile(r"cyberbiz", re.IGNORECASE)

_FAILURES: list[str] = []


def check(label: str, ok: bool, detail: str = "") -> None:
    """Print a PASS/FAIL line for one check and record failures for the final summary."""
    status = "PASS" if ok else "FAIL"
    print(f"[{status}] {label}" + (f" -- {detail}" if detail and not ok else ""))
    if not ok:
        _FAILURES.append(label)


def _iter_source_files() -> list[Path]:
    """Collect all project source files (per SOURCE_GLOBS), excluding this validator itself."""
    files: list[Path] = []
    for pattern in SOURCE_GLOBS:
        files.extend(PROJECT_ROOT.glob(pattern))
    return [f for f in files if f.resolve() != THIS_FILE]


def check_required_files() -> None:
    """Verify every file in REQUIRED_FILES exists in the project tree."""
    missing = [f for f in REQUIRED_FILES if not (PROJECT_ROOT / f).is_file()]
    check("Required project files exist", not missing, f"missing: {missing}")


def check_scenario_data_safe() -> None:
    """Verify every scenario's generated events and reporting contract pass assert_safe."""
    from demo.shared.safety import SafetyViolation
    from demo.shared.scenario_models import ScenarioName
    from demo.shared.synthetic_events import generate_scenario_events, get_expected_reporting_contract

    try:
        for scenario in ScenarioName:
            generate_scenario_events(scenario, run_id="validator-check-run")
            get_expected_reporting_contract(scenario)
        check("All scenario data is safe (no forbidden keys)", True)
    except SafetyViolation as exc:
        check("All scenario data is safe (no forbidden keys)", False, str(exc))


def check_response_models_safe() -> None:
    """Verify no public pydantic response model field name matches a forbidden key substring."""
    from demo.shared.safety import FORBIDDEN_KEY_SUBSTRINGS
    import demo.app.api_models as api_models
    import demo.app.cloud_evidence_models as cloud_evidence_models
    from pydantic import BaseModel

    offending: list[str] = []
    for module in (api_models, cloud_evidence_models):
        for name in dir(module):
            obj = getattr(module, name)
            if isinstance(obj, type) and issubclass(obj, BaseModel) and obj is not BaseModel:
                for field_name in obj.model_fields:
                    lowered = field_name.lower()
                    if lowered in ("scenario", "name", "job_name", "namespace"):
                        continue
                    for banned in FORBIDDEN_KEY_SUBSTRINGS:
                        if banned in lowered:
                            offending.append(f"{module.__name__}.{name}.{field_name}")
    check("No forbidden keys in public response models", not offending, str(offending))


#: The read-only Dataflow evidence service (and the gated stop service
#: that cancels an application-owned job) are the sanctioned places
#: allowed to hardcode Google Cloud API endpoint URLs -- both use direct
#: authenticated HTTP calls (ADC + AuthorizedSession) rather than a
#: dedicated client library, per design. Every URL in these files must
#: still resolve to an official Google Cloud host.
_URL_FILE_EXCEPTIONS = {"demo/app/dataflow_evidence_service.py", "demo/app/dataflow_stop_service.py"}
_ALLOWED_URL_HOSTS = re.compile(
    r"^https://(dataflow\.googleapis\.com|console\.cloud\.google\.com)/", re.IGNORECASE
)


def check_no_external_urls() -> None:
    """Verify no source file references an external URL, except allow-listed Google Cloud hosts."""
    offenders = []
    for path in _iter_source_files():
        relative = str(path.relative_to(PROJECT_ROOT)).replace("\\", "/")
        text = path.read_text(encoding="utf-8", errors="ignore")
        urls = URL_PATTERN.findall(text)
        if not urls:
            continue
        if relative in _URL_FILE_EXCEPTIONS:
            disallowed = [u for u in urls if not _ALLOWED_URL_HOSTS.match(u)]
            if disallowed:
                offenders.append(f"{relative} (unapproved hosts: {disallowed})")
            continue
        offenders.append(relative)
    check("No source file references an unapproved external URL", not offenders, str(offenders))


def check_no_direct_cloud_api_in_browser_code() -> None:
    """Verify app.js never references a Google Cloud API host directly (browser must stay backend-only)."""
    js_path = PROJECT_ROOT / "demo" / "app" / "static" / "app.js"
    text = js_path.read_text(encoding="utf-8", errors="ignore") if js_path.is_file() else ""
    matched = bool(CLOUD_API_HOST_PATTERN.search(text))
    check("Browser code never references Cloud APIs directly", not matched)


def check_no_credential_paths() -> None:
    """Verify no source file embeds a credentials/service-account/ADC file path."""
    offenders = []
    for path in _iter_source_files():
        text = path.read_text(encoding="utf-8", errors="ignore")
        if CREDENTIAL_PATH_PATTERN.search(text):
            offenders.append(str(path.relative_to(PROJECT_ROOT)))
    check("No credential file path is embedded in source", not offenders, str(offenders))


def check_no_cloud_command_executed() -> None:
    """Verify no Dataflow job marker file exists under runtime/ (i.e. no real job was submitted)."""
    marker_files = list((PROJECT_ROOT / "runtime").glob("*dataflow_job*"))
    check("No evidence of a Dataflow job submission in runtime/", not marker_files)


def check_no_cyberbiz_reference_in_code() -> None:
    """Docstrings/comments/README may explain what this sandbox is NOT
    connected to (that disclaimer is required elsewhere in this project).
    This check instead guards pure configuration/data files, where a real
    Cyberbiz reference would mean an actual leaked identifier, not prose."""
    offenders = []
    code_globs = [
        "demo/config/*.yaml",
        ".env.example",
        "requirements.txt",
        "requirements.lock.txt",
    ]
    for pattern in code_globs:
        for path in PROJECT_ROOT.glob(pattern):
            if path.resolve() == THIS_FILE:
                continue
            text = path.read_text(encoding="utf-8", errors="ignore")
            if CYBERBIZ_PATTERN.search(text):
                offenders.append(str(path.relative_to(PROJECT_ROOT)))
    check("No real Cyberbiz reference in sandbox source/config", not offenders, str(offenders))


#: Timer targets that are intentionally exempt from the "must call fetch"
#: rule below, with the reason why -- e.g. historical replay deliberately
#: paces the *presentation* of already-fetched real evidence and must not
#: contact the backend again while replaying (it is explicitly labeled
#: HISTORICAL REPLAY in the UI, never LIVE).
_TIMER_TARGET_EXCEPTIONS = {
    "playNext": "historical replay paces already-fetched evidence; must not re-fetch",
}


def check_live_demo_ui_has_no_fake_progress_timer() -> None:
    """The live-demo control panel's timers must poll the real backend
    (fetch a fact) rather than advance displayed state on a bare
    interval. Every ``setInterval``/``setTimeout`` target function in
    app.js must itself reference a ``fetch``-based call, unless it is an
    explicitly documented exception (see ``_TIMER_TARGET_EXCEPTIONS``)."""
    js_path = PROJECT_ROOT / "demo" / "app" / "static" / "app.js"
    text = js_path.read_text(encoding="utf-8", errors="ignore")

    timer_targets = set(re.findall(r"set(?:Interval|Timeout)\(\s*(\w+)\s*,", text))
    offenders = []
    for name in timer_targets:
        if name in _TIMER_TARGET_EXCEPTIONS:
            continue
        match = re.search(rf"function\s+{re.escape(name)}\s*\([^)]*\)\s*\{{", text)
        if not match:
            offenders.append(f"{name} (definition not found)")
            continue
        # Grab a generous slice of the function body to search for a fetch
        # call -- either directly, or one level removed through a known
        # data-fetching helper (this is a shallow, one-hop call-graph
        # check, not full JS analysis).
        body = text[match.end() : match.end() + 2000]
        fetch_indicators = (
            "fetch",
            "refreshCloudStatus(",
            "loadRunEvidence(",
            "refreshLiveDemoEvidence(",
            "pollLiveDemoStatus(",
            "loadCloudRuns(",
        )
        if not any(indicator in body for indicator in fetch_indicators):
            offenders.append(f"{name} (no fetch-based call found)")
    check(
        "Live-demo UI timers are poll-driven, not fake-progress timers",
        not offenders,
        str(offenders),
    )


def main() -> int:
    """Run all sandbox safety checks and exit non-zero if any failed."""
    check_required_files()
    check_scenario_data_safe()
    check_response_models_safe()
    check_no_external_urls()
    check_no_direct_cloud_api_in_browser_code()
    check_no_credential_paths()
    check_no_cloud_command_executed()
    check_no_cyberbiz_reference_in_code()
    check_live_demo_ui_has_no_fake_progress_timer()

    print()
    if _FAILURES:
        print(f"{len(_FAILURES)} check(s) FAILED: {_FAILURES}")
        return 1
    print("All sandbox safety checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
