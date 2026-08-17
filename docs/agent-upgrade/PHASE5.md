# 阶段 5：Runbook 与历史 Incident Hybrid RAG

## 本阶段目标

将阶段 3/4 的 Runbook 工具从内存轻量检索升级为可追溯的知识检索闭环：文档可版本化、导入幂等、检索先做权限过滤、结果可引用，并在 pgvector 不可用时降级到 PostgreSQL FTS。

## 实现结果

### 1. 知识模型与幂等导入

新增 `services/agent/app/knowledge.py` 和 Core 迁移
`020_knowledge_hybrid_rag.sql`：

- `knowledge_documents` 保存 tenant、document、version、source、service、environment、incident_type、verified、content_hash；
- `knowledge_chunks` 保存 chunk_index、content_hash、64 维向量和 PostgreSQL `tsvector`；
- 文档按段落确定性切 Chunk，Chunk ID 由 document/version/index/content hash 生成；
- 同一 tenant/document/version/content_hash 重复导入直接复用已有 Chunk，不产生重复数据；
- Compose Agent 默认连接同一 PostgreSQL/pgvector 实例，不引入 Milvus。

### 2. Hybrid Retrieval 与权限边界

`PostgresKnowledgeRepository` 支持：

```text
tenant/service/environment/verified/source 前置过滤
  -> PostgreSQL FTS lexical score
  -> pgvector cosine score
  -> metadata + verified + recency boost
  -> Top-K
  -> Runbook Evidence / Citation
```

权重通过 `RetrievalWeights` 配置，不在代码中宣称固定收益。结果包含 document_id、chunk_id、version、content_hash、source_uri、score breakdown 和 citation_text。

pgvector 运算失败时，Repository 自动切换到 PostgreSQL FTS；数据库整体不可用时，`RunbookSearch` 只回退到已审核的本地 Fixture。没有匹配知识时返回空结果，由 Specialist 输出知识缺失，不生成虚构 Runbook。

### 3. 离线 Retrieval Eval

新增 `services/agent/evals/retrieval_dataset.json` 和 `evals/retrieval.py`，Validation/Holdout 都输出：

- Precision@K；
- Recall@K；
- MRR；
- Citation Accuracy。

当前可复现实测结果（`K=3`，确定性 64 维 embedding）：

| Split | Precision@3 | Recall@3 | MRR | Citation Accuracy |
| --- | ---: | ---: | ---: | ---: |
| Validation（4 cases） | 0.4167 | 1.0000 | 1.0000 | 1.0000 |
| Holdout（2 cases） | 0.3333 | 1.0000 | 1.0000 | 1.0000 |

报告：

- `services/agent/evals/reports/retrieval-phase5-validation.json`
- `services/agent/evals/reports/retrieval-phase5-holdout.json`

Precision@3 较低是因为多数 Case 只有一个 gold 文档而 K 固定为 3；Recall/MRR 和 Citation 均为 1.0，不能把这个小数据集结果外推为生产质量。

## 验收结果

- Agent 全量测试：`88 passed`；
- Core Go：`go test ./...` 通过；
- demo-order Go：`go test ./...` 通过；
- 重复导入不增加 Chunk；
- tenant/service/environment/verified 过滤在排序前执行；
- 无权限和无匹配知识返回空结果；
- Runbook Evidence 可定位到具体 Chunk 和内容哈希；
- pgvector 降级路径和 FTS SQL 已覆盖测试契约。

## 阶段边界

本阶段仍使用确定性哈希向量保证离线可复现，并未声称接入真实 embedding 模型。后续可替换 embedding provider、增加增量索引和 rerank；只有规模、延迟或数据隔离需求证明必要时，才评估独立向量数据库。
