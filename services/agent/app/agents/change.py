"""Change Specialist：只查询发布和配置变更证据。"""

from .base import ReadOnlySpecialist, SpecialistSpec


class ChangeSpecialist(ReadOnlySpecialist):
    def __init__(self) -> None:
        # 对外保留历史 deploy agent_name，内部路由概念称为 Change Specialist。
        super().__init__(SpecialistSpec("deploy", "query_deployments", "deployment", reasoner_name="deploy"))
