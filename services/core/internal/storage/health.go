// health.go 持久化服务心跳，并检查长驻 Worker 的心跳新鲜度，识别“端口能响应但业务停滞”。
package storage

import (
	"context"
	"encoding/json"
	"time"
)

// UpsertHeartbeat 记录长驻进程的工作进度；写入 PostgreSQL 便于其他实例发现进程失活。
func (s *Store) UpsertHeartbeat(ctx context.Context, service, instance, status string, metadata map[string]any) error {
	if service == "" || instance == "" {
		return nil
	}
	if status == "" {
		status = "RUNNING"
	}
	payload, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `INSERT INTO service_heartbeats(service_name,instance_id,status,last_seen,metadata_json)
		VALUES($1,$2,$3,now(),$4)
		ON CONFLICT(service_name,instance_id) DO UPDATE SET status=EXCLUDED.status,last_seen=EXCLUDED.last_seen,metadata_json=EXCLUDED.metadata_json`, service, instance, status, payload)
	return err
}

// CheckHeartbeat 在实例超过新鲜度窗口未上报时返回错误；调用方应传入有界 context。
func (s *Store) CheckHeartbeat(ctx context.Context, service, instance string, freshness time.Duration) error {
	if freshness <= 0 {
		freshness = 30 * time.Second
	}
	var lastSeen time.Time
	var status string
	err := s.pool.QueryRow(ctx, `SELECT last_seen,status FROM service_heartbeats WHERE service_name=$1 AND instance_id=$2`, service, instance).Scan(&lastSeen, &status)
	if err != nil {
		return err
	}
	if status != "RUNNING" || time.Since(lastSeen) > freshness {
		return context.DeadlineExceeded
	}
	return nil
}

// CheckServiceHeartbeat 检查指定服务是否存在任意新鲜实例，适用于实例 ID 启动时动态生成的 Worker 池。
func (s *Store) CheckServiceHeartbeat(ctx context.Context, service string, freshness time.Duration) error {
	if freshness <= 0 {
		freshness = 30 * time.Second
	}
	var status string
	err := s.pool.QueryRow(ctx, `SELECT status FROM service_heartbeats WHERE service_name=$1 AND last_seen>now()-$2::interval ORDER BY last_seen DESC LIMIT 1`, service, freshness.String()).Scan(&status)
	if err != nil || status != "RUNNING" {
		if err != nil {
			return err
		}
		return context.DeadlineExceeded
	}
	return nil
}
