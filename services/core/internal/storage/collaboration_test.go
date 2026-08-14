package storage

import "testing"

func TestCanManageParticipants(t *testing.T) {
	tests := []struct {
		name, systemRole, participantRole string
		want                              bool
	}{
		{name: "管理员", systemRole: "ADMIN", participantRole: "OBSERVER", want: true},
		{name: "事故指挥官", systemRole: "RESPONDER", participantRole: "COMMANDER", want: true},
		{name: "普通响应者", systemRole: "RESPONDER", participantRole: "RESPONDER", want: false},
		{name: "只读观察者", systemRole: "VIEWER", participantRole: "OBSERVER", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CanManageParticipants(tt.systemRole, tt.participantRole); got != tt.want {
				t.Fatalf("CanManageParticipants()=%v, want %v", got, tt.want)
			}
		})
	}
}

func TestParticipantRolesAreClosedSet(t *testing.T) {
	for _, role := range []string{"COMMANDER", "RESPONDER", "OBSERVER"} {
		if !validParticipantRole(role) {
			t.Fatalf("合法角色 %s 被拒绝", role)
		}
	}
	for _, role := range []string{"ADMIN", "MEMBER", ""} {
		if validParticipantRole(role) {
			t.Fatalf("非法 Incident 角色 %s 被接受", role)
		}
	}
}
