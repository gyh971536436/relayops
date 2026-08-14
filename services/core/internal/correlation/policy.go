// policy.go 提供不依赖数据库的确定性 Group Key、事件时间和状态决策。
package correlation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
)

type Key struct {
	Hash      string
	Canonical string
	Features  json.RawMessage
}

func NormalizePolicy(policy domain.CorrelationPolicy) domain.CorrelationPolicy {
	if policy.StrategyVersion == "" {
		policy.StrategyVersion = "deterministic-v1"
	}
	if policy.GroupWait <= 0 {
		policy.GroupWait = 5 * time.Second
	}
	if policy.GroupInterval <= 0 {
		policy.GroupInterval = 5 * time.Minute
	}
	if policy.RepeatInterval <= 0 {
		policy.RepeatInterval = 4 * time.Hour
	}
	if policy.TopologyWindow <= 0 {
		policy.TopologyWindow = 10 * time.Minute
	}
	labels := append([]string(nil), policy.SelectedLabels...)
	for index := range labels {
		labels[index] = strings.ToLower(strings.TrimSpace(labels[index]))
	}
	sort.Strings(labels)
	policy.SelectedLabels = labels
	return policy
}

func BuildGroupKey(input domain.AlertEnvelopeV1, policy domain.CorrelationPolicy) Key {
	policy = NormalizePolicy(policy)
	selected := make(map[string]string)
	for _, label := range policy.SelectedLabels {
		if value, exists := input.Labels[label]; exists {
			selected[label] = scalar(value)
		}
	}
	features := map[string]any{"tenant_id": input.TenantID, "environment": input.Environment, "region": input.Region,
		"service": input.Service, "alert_class": input.AlertClass, "labels": selected, "strategy_version": policy.StrategyVersion}
	body, _ := json.Marshal(features)
	canonical := strings.Join([]string{input.TenantID, input.Environment, input.Region, input.Service, input.AlertClass, string(body)}, "|")
	sum := sha256.Sum256([]byte(canonical))
	return Key{Hash: hex.EncodeToString(sum[:]), Canonical: canonical, Features: body}
}

func EffectiveAt(input domain.AlertEnvelopeV1) time.Time {
	if input.Status == "RESOLVED" && input.EndsAt != nil {
		return input.EndsAt.UTC()
	}
	return input.StartsAt.UTC()
}

func InitialState(input domain.AlertEnvelopeV1) string {
	if input.Status == "RESOLVED" {
		return "RESOLVED"
	}
	return "OPEN"
}

func NextState(current string, stateChangedAt time.Time, input domain.AlertEnvelopeV1) (string, time.Time, bool) {
	effective := EffectiveAt(input)
	if effective.Before(stateChangedAt) {
		return current, stateChangedAt, true
	}
	if input.Status == "RESOLVED" {
		return "RESOLVED", effective, false
	}
	if current == "RESOLVED" {
		return "OPEN", effective, false
	}
	if current == "OPEN" {
		return "OPEN", effective, false
	}
	return "FIRING", effective, false
}

func DecisionHash(eventID, groupID, decisionType, strategyVersion string) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{eventID, groupID, decisionType, strategyVersion}, "|")))
	return hex.EncodeToString(sum[:])
}

func scalar(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case float64, float32, int, int64, int32, bool:
		body, _ := json.Marshal(typed)
		return string(body)
	default:
		return ""
	}
}
