-- 阶段 6：把 Agent 提案快照和审批绑定落在 Core，LangGraph 只保存暂停位置。
ALTER TABLE tool_calls ADD COLUMN IF NOT EXISTS proposal_json JSONB NOT NULL DEFAULT '{}'::jsonb;
CREATE INDEX IF NOT EXISTS tool_calls_proposal_hash_idx ON tool_calls((proposal_json->>'proposal_hash'));

-- 同一提案版本只能绑定一个审批快照；旧数据的空 JSON 保持向后兼容。
CREATE UNIQUE INDEX IF NOT EXISTS tool_calls_proposal_version_idx
    ON tool_calls((proposal_json->>'proposal_id'), ((proposal_json->>'version')::int))
    WHERE proposal_json <> '{}'::jsonb;

-- 审批决定必须带同一版本的哈希，避免修改参数后复用旧批准。
ALTER TABLE approvals ADD COLUMN IF NOT EXISTS proposal_hash TEXT;
UPDATE approvals a SET proposal_hash = tc.proposal_json->>'proposal_hash'
FROM tool_calls tc WHERE tc.id = a.tool_call_id AND a.proposal_hash IS NULL
    AND tc.proposal_json <> '{}'::jsonb;
CREATE INDEX IF NOT EXISTS approvals_proposal_hash_idx ON approvals(proposal_hash);
