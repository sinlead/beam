"""Builds the sanitized local run manifest written to runtime/<run_id>/run_manifest.json."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Optional

from shared.safety import assert_safe


@dataclass
class RunManifest:
    run_id: str
    scenario: str
    mode: str
    runner: str
    synthetic_shop_id: int
    metric_date: str
    started_at: str
    completed_at: Optional[str]
    status: str
    metric_row_count: int
    invalid_record_count: int

    def to_dict(self) -> dict:
        data = asdict(self)
        assert_safe(data)
        return data
