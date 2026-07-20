"""Subprocess-based submission of the Java leg of the Language Benchmark.

Shells out to ``mvn compile exec:java`` against the standalone Maven
project in ``pipeline-java/`` (never part of this Python project's own
build/import graph). Only ever called from
``app.language_benchmark_submission_service.submit_language_benchmark_job``,
and only after ``shared.safety.assert_cloud_gates_open`` has already
passed on the Python side -- this module performs no gating of its own,
same convention as ``pipeline.throughput_benchmark.run_cloud_throughput_benchmark``.

The real Dataflow job id is parsed from this program's own explicit,
greppable stdout sentinel line (``LANGUAGE_BENCHMARK_JOB_ID=...``), printed
by ``LanguageBenchmarkJava.main`` -- never from Beam's own log text, which
is not a stable contract to parse against.
"""
from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

from app.settings import PROJECT_ROOT, Settings

PIPELINE_JAVA_DIR = Path(PROJECT_ROOT) / "pipeline-java"

_JOB_ID_PATTERN = re.compile(r"^LANGUAGE_BENCHMARK_JOB_ID=(\S+)$", re.MULTILINE)
_JOB_NAME_PATTERN = re.compile(r"^LANGUAGE_BENCHMARK_JOB_NAME=(\S+)$", re.MULTILINE)

#: Compiling + submitting a real Dataflow job over `mvn exec:java` can
#: reasonably take a few minutes (dependency resolution on a cold local
#: repo, JVM startup, pipeline graph staging) -- bounded generously so a
#: genuinely hung subprocess is still eventually treated as failed.
_SUBMISSION_TIMEOUT_SECONDS = 15 * 60


class JavaSubmissionFailed(RuntimeError):
    """Raised when the Java subprocess exits non-zero or prints no job id."""


def submit_language_benchmark_job_java(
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
    """Runs ``mvn compile exec:java`` against ``pipeline-java/``, submitting
    exactly one real DataflowRunner streaming job. Returns
    ``{"job_id": ..., "job_name": ...}``.

    ``input_subscription`` must already be the fully-qualified
    ``projects/<project>/subscriptions/<sub>`` path (matches
    ``PubsubIO.readMessagesWithAttributes().fromSubscription(...)``'s
    expected format). Never accepts a project, region, bucket, topic,
    subscription, table, or worker count from a caller other than
    ``app.language_benchmark_submission_service`` -- all of that
    ultimately traces back to server-side ``Settings`` only.
    """
    mvn_executable = settings.language_benchmark_mvn_executable or "mvn"
    exec_args = " ".join(
        [
            f"--project={project}",
            f"--region={region}",
            f"--stagingLocation={staging_location}",
            f"--tempLocation={temp_location}",
            f"--inputSubscription={input_subscription}",
            f"--outputTable={output_table}",
            f"--serviceAccount={service_account_email}",
            f"--jobName={job_name}",
            f"--maxNumWorkers={max_num_workers}",
        ]
    )
    command = [mvn_executable, "-q", "compile", "exec:java", f"-Dexec.args={exec_args}"]

    env = dict(os.environ)
    if settings.language_benchmark_java_home:
        env["JAVA_HOME"] = settings.language_benchmark_java_home

    try:
        result = subprocess.run(
            command,
            cwd=PIPELINE_JAVA_DIR,
            env=env,
            capture_output=True,
            text=True,
            timeout=_SUBMISSION_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise JavaSubmissionFailed("Could not run the Java submission subprocess.") from exc

    if result.returncode != 0:
        raise JavaSubmissionFailed(f"mvn exec:java exited with code {result.returncode}.")

    job_id_match = _JOB_ID_PATTERN.search(result.stdout)
    if job_id_match is None:
        raise JavaSubmissionFailed("Java subprocess did not print a recognizable job id.")

    job_name_match = _JOB_NAME_PATTERN.search(result.stdout)
    return {
        "job_id": job_id_match.group(1),
        "job_name": job_name_match.group(1) if job_name_match else job_name,
    }
