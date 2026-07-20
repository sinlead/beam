"""Cost-estimate constants for the Throughput Benchmark tab.

Every function here returns either a real number computed from cited,
verifiable constants, or ``None`` -- this module never fabricates a price.
The estimated cost shown in the dashboard is always labeled as an
estimate: Dataflow does not expose real per-job billing via any API, so
this is ``(Dataflow's own reported billable vCPU-seconds / memory
MB-seconds for the job) x published $/vCPU-hour and $/GB-hour rates`` --
close to Dataflow's real billing basis, but not a real invoice line.

Two separate kinds of constant live here, and they are NOT equally
trustworthy:

* ``MACHINE_TYPE_SPECS`` -- stable, published GCE machine *specifications*
  (vCPU count, memory GB per machine type), used only as a best-effort
  reverse lookup to produce a human-readable machine-type label from a
  job's real, observed vCPU/memory usage (see
  app.throughput_benchmark_evidence_service._infer_machine_type_label).
  Runner v2 / Streaming Engine jobs -- what this pipeline always submits
  -- choose their VM shape dynamically via Auto VM Selection and never
  report a machine type name directly, so this is a label only, never
  asserted as the job's actual configuration. These specs do not change
  with billing/pricing updates and are safe to hardcode -- see Google
  Compute Engine's general-purpose machine family documentation.
* ``DATAFLOW_WORKER_VCPU_HOUR_USD`` / ``DATAFLOW_WORKER_MEMORY_GB_HOUR_USD``
  -- actual dollar *rates*, which vary by region and change over time.
  These are deliberately left as ``None`` in source control. Filling them
  in is a manual, later, cited step (see
  docs/throughput_benchmark_runbook.md) -- never guessed or hardcoded from
  training data here, since a wrong number shown next to "Est. Cost (USD)"
  in front of your senior would be worse than showing "unavailable".
"""
from __future__ import annotations

from typing import Optional

#: vCPU count and memory (GB) for common Dataflow default worker machine
#: types. Used only for the best-effort display-label reverse lookup
#: described above -- add an entry here if a real job's observed
#: (vcpu_count, memory_gb) doesn't match anything listed; never guess a
#: label for an unmapped shape (the lookup simply returns None).
MACHINE_TYPE_SPECS: dict[str, tuple[int, float]] = {
    "n1-standard-1": (1, 3.75),
    "n1-standard-2": (2, 7.5),
    "n1-standard-4": (4, 15.0),
    "e2-medium": (2, 4.0),
    "e2-standard-2": (2, 8.0),
    "e2-standard-4": (4, 16.0),
}

#: Dollars per vCPU-hour and per GB-memory-hour for standard (non-FlexRS)
#: Dataflow Streaming Engine workers in the sandbox's region
#: (northamerica-northeast2). MUST be filled in manually from Google
#: Cloud's live Dataflow pricing page before this feature is armed for a
#: real run -- record the snapshot date in the comment when you do. Left
#: unset here deliberately: while ``None``, every cost estimate in the
#: dashboard reads "unavailable" rather than showing a number that was
#: never actually verified against GCP's current pricing.
DATAFLOW_WORKER_VCPU_HOUR_USD: Optional[float] = None
DATAFLOW_WORKER_MEMORY_GB_HOUR_USD: Optional[float] = None


def estimate_cost_from_resource_seconds_usd(
    total_vcpu_seconds: float, total_memory_mb_seconds: float
) -> Optional[float]:
    """Returns a dollar estimate from Dataflow's own reported cumulative
    billable resource usage for a job -- the ``TotalVcpuTime`` /
    ``TotalMemoryUsage`` system metrics (``Service-cpu_num_seconds`` /
    ``Service-mem_mb_seconds`` in the raw API response), which is the same
    basis Dataflow itself bills from. Returns None if the published rate
    constants above have not yet been filled in.
    """
    if DATAFLOW_WORKER_VCPU_HOUR_USD is None or DATAFLOW_WORKER_MEMORY_GB_HOUR_USD is None:
        return None
    vcpu_hours = total_vcpu_seconds / 3600.0
    memory_gb_hours = (total_memory_mb_seconds / 1024.0) / 3600.0
    return (
        vcpu_hours * DATAFLOW_WORKER_VCPU_HOUR_USD
        + memory_gb_hours * DATAFLOW_WORKER_MEMORY_GB_HOUR_USD
    )
