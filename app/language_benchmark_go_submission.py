"""Subprocess-based submission of the Go leg of the Language Benchmark.

Shells out to ``go run ./cmd/languagebenchmark`` against the standalone Go
module in ``pipeline-go/``. Only ever called from
``app.language_benchmark_submission_service.submit_language_benchmark_job``,
and only after ``shared.safety.assert_cloud_gates_open`` has already passed
on the Python side.

``--async`` is required: without it, the Go Dataflow runner blocks until
the (streaming, never-ending) job reaches a terminal state, which would
hang this subprocess forever. With it, the SDK submits and returns
immediately, printing our own explicit ``LANGUAGE_BENCHMARK_JOB_ID=...``
sentinel line (see ``pipeline-go/cmd/languagebenchmark/main.go``) -- never
parsed from the SDK's own log text, which is not a stable contract.

No local Docker build is required: the Go SDK cross-compiles a Linux/amd64
worker binary itself (``dataflowlib.Execute``'s "cross-compile as last
resort" path) since this backend never passes ``--worker_binary``.
"""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

from app.settings import PROJECT_ROOT, Settings

PIPELINE_GO_DIR = Path(PROJECT_ROOT) / "pipeline-go"

_JOB_ID_PATTERN = re.compile(r"^LANGUAGE_BENCHMARK_JOB_ID=(\S+)$", re.MULTILINE)

#: Cross-compiling the worker binary plus real Dataflow submission can take
#: a few minutes on a cold Go module cache -- bounded generously so a
#: genuinely hung subprocess is still eventually treated as failed.
_SUBMISSION_TIMEOUT_SECONDS = 15 * 60


class GoSubmissionFailed(RuntimeError):
    """Raised when the Go subprocess exits non-zero or prints no job id."""


def submit_language_benchmark_job_go(
    *,
    project: str,
    region: str,
    staging_location: str,
    temp_location: str,
    input_subscription: str,
    output_table: str,
    service_account_email: str,
    job_name: str,
    max_num_workers: int,
    settings: Settings,
) -> dict[str, str]:
    """Runs ``go run ./cmd/languagebenchmark`` against ``pipeline-go/``,
    submitting exactly one real DataflowRunner streaming job. Returns
    ``{"job_id": ..., "job_name": ...}``.

    ``input_subscription`` must be the BARE subscription name (not a full
    ``projects/.../subscriptions/...`` path) -- ``pubsubio.Read`` takes the
    project and subscription name as separate arguments, unlike the
    Python/Java pipelines' fully-qualified subscription string.
    """
    go_executable = settings.language_benchmark_go_executable or "go"
    command = [
        go_executable,
        "run",
        "./cmd/languagebenchmark",
        "--runner=dataflow",
        "--async",
        f"--project={project}",
        f"--region={region}",
        f"--staging_location={staging_location}",
        f"--temp_location={temp_location}",
        f"--input_subscription={input_subscription}",
        f"--output_table={output_table}",
        f"--service_account_email={service_account_email}",
        f"--job_name={job_name}",
        f"--max_num_workers={max_num_workers}",
    ]

    try:
        result = subprocess.run(
            command,
            cwd=PIPELINE_GO_DIR,
            capture_output=True,
            text=True,
            timeout=_SUBMISSION_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise GoSubmissionFailed("Could not run the Go submission subprocess.") from exc

    if result.returncode != 0:
        raise GoSubmissionFailed(f"go run exited with code {result.returncode}.")

    job_id_match = _JOB_ID_PATTERN.search(result.stdout)
    if job_id_match is None:
        raise GoSubmissionFailed("Go subprocess did not print a recognizable job id.")

    return {"job_id": job_id_match.group(1), "job_name": job_name}
