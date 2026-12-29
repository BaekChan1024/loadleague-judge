package problem

import (
	"strings"
	"testing"
)

func valid() Meta {
	return Meta{
		ID: "999-test", Version: 1, Title: "t",
		App:              App{Instances: 1, CPUs: 0.5, MemoryMB: 256, Port: 8080, HealthPath: "/health", StartTimeoutSec: 60},
		RequestTimeoutMs: 2000, MaxInFlight: 100,
		Rules:  []Rule{{ID: "R1", Text: "규칙"}},
		Levels: []Level{{Level: 1, Rate: 10, DurationSec: 5, MinSuccessRate: 0.999, MaxP99Ms: 100}},
	}
}

func TestValidate(t *testing.T) {
	if err := valid().Validate(); err != nil {
		t.Fatalf("올바른 값인데 오류가 났다: %v", err)
	}
	cases := map[string]func(*Meta){
		"version":          func(m *Meta) { m.Version = 0 },
		"app.instances":    func(m *Meta) { m.App.Instances = 0 },
		"app.cpus":         func(m *Meta) { m.App.CPUs = 0 },
		"app.port":         func(m *Meta) { m.App.Port = 70000 },
		"levels":           func(m *Meta) { m.Levels = nil },
		"level":            func(m *Meta) { m.Levels[0].Level = 2 },
		"min_success_rate": func(m *Meta) { m.Levels[0].MinSuccessRate = 1.5 },
		"max_p99_ms":       func(m *Meta) { m.Levels[0].MaxP99Ms = 0 },
		"rules":            func(m *Meta) { m.Rules = append(m.Rules, Rule{ID: "R1", Text: "겹침"}) },
	}
	for want, breakIt := range cases {
		m := valid()
		breakIt(&m)
		if err := m.Validate(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s 를 틀리게 했는데 오류가 %v 이다", want, err)
		}
	}
}

// 채점기가 흉내 내는 외부 서비스는 이름과 포트가 서로 달라야 하고, 부품이나 서버의 포트와도 겹치면 안 된다.
func TestValidateStubs(t *testing.T) {
	m := valid()
	m.Parts = []Part{{Name: "db", Kind: KindPostgres, Image: "postgres:17-alpine", CPUs: 0.5, MemoryMB: 512}}
	m.Stubs = []Stub{{Name: "origin", Title: "원본 서버", Port: 9001}, {Name: "pay-backup", Title: "보조 결제사", Port: 9002}}
	if err := m.Validate(); err != nil {
		t.Fatalf("올바른 값인데 오류가 났다: %v", err)
	}
	cases := map[string]func(*Meta){
		"이름이 비었다":       func(m *Meta) { m.Stubs[0].Name = "" },
		"이름이 서로 겹친다":    func(m *Meta) { m.Stubs[1].Name = "origin" },
		"이름이 부품과 겹친다":   func(m *Meta) { m.Stubs[0].Name = "db" },
		"포트가 서로 겹친다":    func(m *Meta) { m.Stubs[1].Port = 9001 },
		"포트가 서버와 겹친다":   func(m *Meta) { m.Stubs[0].Port = 8080 },
		"포트가 너무 작다":     func(m *Meta) { m.Stubs[0].Port = 80 },
		"포트가 범위를 넘는다":   func(m *Meta) { m.Stubs[0].Port = 70000 },
		"사람이 읽는 이름이 없다": func(m *Meta) { m.Stubs[0].Title = "" },
	}
	for name, breakIt := range cases {
		bad := valid()
		bad.Parts = append([]Part(nil), m.Parts...)
		bad.Stubs = append([]Stub(nil), m.Stubs...)
		breakIt(&bad)
		if err := bad.Validate(); err == nil || !strings.Contains(err.Error(), "stubs") {
			t.Errorf("%s: 오류가 %v 이다", name, err)
		}
	}
}

func TestStubEnv(t *testing.T) {
	got := StubEnv(Stub{Name: "pay-backup", Port: 9002})
	if len(got) != 1 || got[0] != "PAY_BACKUP_URL=http://pay-backup:9002" {
		t.Fatalf("%v", got)
	}
}

func TestRuleText(t *testing.T) {
	m := valid()
	if m.RuleText("R1") != "규칙" || m.RuleText("R9") != "" {
		t.Fatalf("규칙 문장을 번호로 찾지 못했다")
	}
}
