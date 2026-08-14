// policy.go 定义不依赖数据库的准入、过载分级和带 aging 的优先级规则。
package scheduler

import "time"

type Policy struct {
	GlobalActive       int
	TenantActive       int
	GlobalQueue        int
	TenantQueue        int
	AgingInterval      time.Duration
	DegradedPercentage int
	CriticalPercentage int
}

type Snapshot struct {
	GlobalActive int
	TenantActive int
	GlobalQueued int
	TenantQueued int
}

type Decision struct {
	Admitted bool
	Level    string
	Reason   string
}

// Normalize 补齐调度策略默认值，避免零值把队列容量算成拒绝一切。
func Normalize(policy Policy) Policy {
	if policy.GlobalActive < 1 {
		policy.GlobalActive = 100
	}
	if policy.TenantActive < 1 {
		policy.TenantActive = 20
	}
	if policy.GlobalQueue < policy.GlobalActive {
		policy.GlobalQueue = policy.GlobalActive * 5
	}
	if policy.TenantQueue < policy.TenantActive {
		policy.TenantQueue = policy.TenantActive * 5
	}
	if policy.AgingInterval <= 0 {
		policy.AgingInterval = 30 * time.Second
	}
	if policy.DegradedPercentage < 1 {
		policy.DegradedPercentage = 70
	}
	if policy.CriticalPercentage <= policy.DegradedPercentage {
		policy.CriticalPercentage = 90
	}
	return policy
}

// Admit 根据全局/租户队列与过载级别决定是否准入 Agent Task。
func Admit(policy Policy, severity string, snapshot Snapshot) Decision {
	policy = Normalize(policy)
	load := snapshot.GlobalActive * 100 / policy.GlobalActive
	level := "NORMAL"
	if load >= policy.CriticalPercentage {
		level = "CRITICAL"
	} else if load >= policy.DegradedPercentage {
		level = "DEGRADED"
	}
	if snapshot.GlobalQueued >= policy.GlobalQueue {
		return Decision{false, "CRITICAL", "global queue capacity exhausted"}
	}
	if snapshot.TenantQueued >= policy.TenantQueue {
		return Decision{false, level, "tenant queue capacity exhausted"}
	}
	if level == "CRITICAL" && (severity == "SEV3" || severity == "SEV4") {
		return Decision{false, level, "low severity investigation rejected during critical overload"}
	}
	return Decision{true, level, "capacity available"}
}

// BasePriority 把严重级别映射为初始优先级，SEV1 最高。
func BasePriority(severity string) int {
	switch severity {
	case "SEV1":
		return 10
	case "SEV2":
		return 20
	case "SEV4":
		return 40
	default:
		return 30
	}
}

// EffectivePriority 按排队时长做 aging，防止低优先级任务永久饥饿。
func EffectivePriority(base int, queuedFor, aging time.Duration) int {
	if aging <= 0 {
		aging = 30 * time.Second
	}
	value := base - int(queuedFor/aging)
	if value < 1 {
		return 1
	}
	return value
}
