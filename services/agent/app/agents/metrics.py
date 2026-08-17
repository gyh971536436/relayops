"""Metrics Specialist：只查询指标证据。"""

from .base import ReadOnlySpecialist, SpecialistSpec


class MetricsSpecialist(ReadOnlySpecialist):
    def __init__(self) -> None:
        super().__init__(SpecialistSpec("metrics", "query_metrics", "metric"))
