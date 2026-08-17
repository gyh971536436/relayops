"""Runbook Specialist：只检索已审核处置手册。"""

from .base import ReadOnlySpecialist, SpecialistSpec


class RunbookSpecialist(ReadOnlySpecialist):
    def __init__(self) -> None:
        super().__init__(SpecialistSpec(
            "runbook", "search_runbooks", "runbook", query_suffix="rollback dependency database"
        ))
