# 06 RAG 与上下文工程

## 1. 三层记忆

- 工作记忆：当前 Incident 最近消息、计划、工具结果和预算。
- 情景记忆：历史 Incident 的症状、根因、有效/无效操作。
- 语义知识：Runbook、架构文档、服务手册。

不把所有聊天自动写成长期记忆；记忆写入需要分类、去重、脱敏、权限范围和有效期。

## 2. 文档摄取

```text
解析 Markdown/PDF
-> 保留标题层级
-> 按语义段落切分
-> 附加 metadata
-> 生成 embedding
-> 写入 PostgreSQL/pgvector
```

Metadata 至少包括：`workspace_id, service_name, environment, document_type, version, source_uri, permission_scope, updated_at`。

## 3. 混合检索

### 全文/关键词检索

擅长错误码、日志原文、服务名、配置键。

### 向量检索

擅长意义相近但表达不同的问题，如“获取连接超时”与“pool acquire timeout”。

### 融合与重排

第一版用 RRF 融合两路排名，再选 Top-K。有明确评测需求后再增加 Cross-Encoder Reranker。

## 4. 权限过滤必须在检索阶段执行

不能先全局检索再让模型“忽略无权文档”。SQL 和向量查询必须包含 workspace/服务/权限 Metadata Filter，并用测试验证跨租户文档永不进入 Context。

## 5. Context Builder

模型输入由程序确定性组装：

```text
System Policy
+ Incident 结构化摘要
+ 最近 N 条关键消息
+ 当前假设和计划
+ 已取得证据
+ 检索到的带引用文档
+ 可用工具
+ 剩余 Deadline/Token/Step Budget
```

超出预算时先去重、结构化压缩和摘要，不是粗暴截取尾部。

## 6. 证据引用

Agent 结论需引用 `document_id/chunk_id` 或 `event_id/metric_query_id/log_query_id`。前端能回到原始证据。无引用的高置信结论应被评测系统降分。

## 7. RAG 评测

- Recall@K：正确 Runbook 是否被召回。
- Precision@K：返回内容中有多少真正相关。
- MRR：第一个正确结果的排名。
- Citation Correctness：结论是否真被引用支持。
- Tenant Isolation：跨空间泄漏必须为 0。

