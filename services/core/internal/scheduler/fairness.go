// fairness.go 是数据库公平排序的纯函数参考模型，用于固定热点租户验收标准。
package scheduler

import "time"

type Candidate struct {
	TenantID       string
	Severity       string
	EnqueuedAt     time.Time
	VirtualRuntime float64
	Weight         float64
}

func Pick(candidates []Candidate, now time.Time, aging time.Duration) int {
	best := -1
	for index := range candidates {
		if best < 0 || candidateLess(candidates[index], candidates[best], now, aging) {
			best = index
		}
	}
	return best
}

func candidateLess(left, right Candidate, now time.Time, aging time.Duration) bool {
	leftPriority := EffectivePriority(BasePriority(left.Severity), now.Sub(left.EnqueuedAt), aging)
	rightPriority := EffectivePriority(BasePriority(right.Severity), now.Sub(right.EnqueuedAt), aging)
	if leftPriority != rightPriority {
		return leftPriority < rightPriority
	}
	if left.VirtualRuntime != right.VirtualRuntime {
		return left.VirtualRuntime < right.VirtualRuntime
	}
	return left.TenantID < right.TenantID
}

func Advance(candidate Candidate) Candidate {
	weight := candidate.Weight
	if weight <= 0 {
		weight = 1
	}
	candidate.VirtualRuntime += 1 / weight
	return candidate
}
