"""Topology Specialist：只查询服务依赖和 Trace 调用边。"""

from .base import ReadOnlySpecialist, SpecialistSpec


class TopologySpecialist(ReadOnlySpecialist):
    def __init__(self) -> None:
        super().__init__(SpecialistSpec("topology", "query_topology", "topology"))
