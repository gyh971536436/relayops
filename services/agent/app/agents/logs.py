"""Logs Specialist：只查询结构化日志证据。"""

from .base import ReadOnlySpecialist, SpecialistSpec


class LogsSpecialist(ReadOnlySpecialist):
    def __init__(self) -> None:
        super().__init__(SpecialistSpec("logs", "query_logs", "log"))
