// Package problem 은 문제 하나가 채점기에 알려 줘야 하는 것을 정한다.
//
// 문제는 problems/<번호-이름>/ 폴더 하나에 모여 있다.
//   - problem.json : 자원 제한, 규칙, 단계. 설계서에 적힌 수치의 기준이다.
//   - judge.go     : 어떤 요청을 보내고 응답이 맞는지 어떻게 확인하는지.
//   - PROBLEM.md   : 참가자가 읽는 설계서.
//   - starter/     : 출발용 서버.
package problem

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// Meta 는 problem.json 의 내용이다.
type Meta struct {
	ID               string  `json:"id"`
	Version          int     `json:"version"`
	Title            string  `json:"title"`
	App              App     `json:"app"`
	Parts            []Part  `json:"parts"`
	Stubs            []Stub  `json:"stubs,omitempty"`
	RequestTimeoutMs int     `json:"request_timeout_ms"`
	MaxInFlight      int     `json:"max_in_flight"`
	Rules            []Rule  `json:"rules"`
	Levels           []Level `json:"levels"`
}

// App 은 제출한 서버를 어떤 조건으로 띄우는지다. 자원 제한은 서버 한 대 기준이다.
type App struct {
	Instances       int     `json:"instances"`
	CPUs            float64 `json:"cpus"`
	MemoryMB        int     `json:"memory_mb"`
	Port            int     `json:"port"`
	HealthPath      string  `json:"health_path"`
	StartTimeoutSec int     `json:"start_timeout_sec"`
}

// Part 는 채점기가 제출 서버와 함께 띄워 주는 부품이다. 지금은 PostgreSQL 만 있다.
// 서버는 같은 네트워크 안에서 Name 으로 부품을 찾는다. 접속 정보는 환경 변수로도 전달된다(PartEnv).
type Part struct {
	Name     string  `json:"name"`
	Kind     string  `json:"kind"`
	Image    string  `json:"image"`
	CPUs     float64 `json:"cpus"`
	MemoryMB int     `json:"memory_mb"`
}

const KindPostgres = "postgres"

// Stub 은 채점기가 직접 흉내 내는 외부 서비스다(원본 서버, 결제 대행사, 이벤트를 받는 쪽 같은 것).
// 컨테이너를 따로 띄우지 않고 채점기 안에서 돈다. 그래서 자원 제한이 없고, 무엇을 받았는지 채점기가 그대로 안다.
// 서버는 같은 네트워크 안에서 Name 으로 찾는다. 주소는 환경 변수로도 전달된다(StubEnv).
// 동작은 문제의 LevelRun 이 정한다(StubProvider).
type Stub struct {
	Name  string `json:"name"`
	Title string `json:"title"` // 사람이 읽는 이름. 예: "원본 서버"
	Port  int    `json:"port"`
}

// StubEnv 는 외부 서비스의 주소를 제출 서버에 넘길 환경 변수로 만든다.
// 이름이 origin 이고 포트가 9001 이면 ORIGIN_URL=http://origin:9001 이다.
func StubEnv(st Stub) []string {
	prefix := strings.ToUpper(strings.ReplaceAll(st.Name, "-", "_"))
	return []string{fmt.Sprintf("%s_URL=http://%s:%d", prefix, st.Name, st.Port)}
}

// PostgreSQL 부품의 접속 정보는 문제와 상관없이 같다. 단계마다 빈 데이터베이스로 새로 뜬다.
const (
	PostgresPort     = 5432
	PostgresDatabase = "app"
	PostgresUser     = "app"
	PostgresPassword = "app"
)

// Rule 은 서버가 지켜야 하는 규칙 하나다.
type Rule struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// Level 은 단계 하나다. 초당 Rate 건을 DurationSec 초 동안 보낸다.
// Burst 가 있으면 그 앞에 아주 짧은 시간 동안 그만큼을 몰아서 먼저 보낸다(정각에 사람이 몰리는 모양).
// WarmupSec 동안은 같은 속도로 먼저 보내되 결과를 세지 않는다.
type Level struct {
	Level          int     `json:"level"`
	Burst          int     `json:"burst,omitempty"`
	Rate           int     `json:"rate"`
	DurationSec    int     `json:"duration_sec"`
	WarmupSec      int     `json:"warmup_sec"`
	MinSuccessRate float64 `json:"min_success_rate"`
	MaxP99Ms       int     `json:"max_p99_ms"`
	// Params 는 문제마다 단계에 따라 달라지는 값이다(예: 쿠폰 수량). 뜻은 문제의 설계서에 적는다.
	Params map[string]int `json:"params,omitempty"`
}

// Validate 는 problem.json 에 빠지거나 틀린 값이 없는지 본다.
func (m Meta) Validate() error {
	switch {
	case m.ID == "":
		return errors.New("id 가 비어 있다")
	case m.Version < 1:
		return errors.New("version 은 1 이상이어야 한다")
	case m.App.Instances < 1:
		return errors.New("app.instances 는 1 이상이어야 한다")
	case m.App.CPUs <= 0 || m.App.MemoryMB <= 0:
		return errors.New("app.cpus 와 app.memory_mb 는 0보다 커야 한다")
	case m.App.Port < 1 || m.App.Port > 65535:
		return errors.New("app.port 가 올바르지 않다")
	case m.App.HealthPath == "" || m.App.StartTimeoutSec < 1:
		return errors.New("app.health_path 와 app.start_timeout_sec 가 필요하다")
	case m.RequestTimeoutMs < 1 || m.MaxInFlight < 1:
		return errors.New("request_timeout_ms 와 max_in_flight 는 1 이상이어야 한다")
	case len(m.Levels) == 0:
		return errors.New("levels 가 비어 있다")
	}
	names := map[string]bool{}
	for _, pt := range m.Parts {
		switch {
		case pt.Name == "" || names[pt.Name]:
			return fmt.Errorf("parts 에 이름이 비었거나 겹치는 항목이 있다: %q", pt.Name)
		case pt.Kind != KindPostgres:
			return fmt.Errorf("parts 의 kind 는 %q 만 쓸 수 있다: %q", KindPostgres, pt.Kind)
		case pt.Image == "" || pt.CPUs <= 0 || pt.MemoryMB <= 0:
			return fmt.Errorf("parts 의 %s 에 image, cpus, memory_mb 가 필요하다", pt.Name)
		}
		names[pt.Name] = true
	}
	ports := map[int]bool{m.App.Port: true}
	for _, st := range m.Stubs {
		switch {
		case st.Name == "" || names[st.Name]:
			return fmt.Errorf("stubs 에 이름이 비었거나 parts·stubs 와 겹치는 항목이 있다: %q", st.Name)
		case st.Title == "":
			return fmt.Errorf("stubs 의 %s 에 title 이 필요하다", st.Name)
		case st.Port < 1024 || st.Port > 65535 || ports[st.Port]:
			return fmt.Errorf("stubs 의 %s 에 1024 이상이고 서로 다른 port 가 필요하다", st.Name)
		}
		names[st.Name], ports[st.Port] = true, true
	}
	seen := map[string]bool{}
	for _, r := range m.Rules {
		if r.ID == "" || r.Text == "" || seen[r.ID] {
			return fmt.Errorf("rules 에 비었거나 겹치는 항목이 있다: %q", r.ID)
		}
		seen[r.ID] = true
	}
	for i, lv := range m.Levels {
		switch {
		case lv.Level != i+1:
			return fmt.Errorf("levels[%d].level 은 %d 이어야 한다", i, i+1)
		case lv.Rate < 1 || lv.DurationSec < 1 || lv.WarmupSec < 0:
			return fmt.Errorf("%d단계의 rate, duration_sec, warmup_sec 를 확인해야 한다", lv.Level)
		case lv.Burst < 0 || lv.Burst > m.MaxInFlight:
			return fmt.Errorf("%d단계의 burst 는 0 이상이고 max_in_flight 이하여야 한다", lv.Level)
		case lv.MinSuccessRate <= 0 || lv.MinSuccessRate > 1:
			return fmt.Errorf("%d단계의 min_success_rate 는 0보다 크고 1 이하여야 한다", lv.Level)
		case lv.MaxP99Ms < 1:
			return fmt.Errorf("%d단계의 max_p99_ms 는 1 이상이어야 한다", lv.Level)
		}
	}
	return nil
}

// RuleText 는 규칙 번호에 해당하는 문장을 돌려준다.
func (m Meta) RuleText(id string) string {
	for _, r := range m.Rules {
		if r.ID == id {
			return r.Text
		}
	}
	return ""
}

// Request 는 채점기가 서버에 보내는 요청 하나다.
type Request struct {
	Instance    int    // 보낼 서버 번호(0부터). -1이면 채점기가 번갈아 고른다.
	Method      string // 비어 있으면 GET
	Path        string
	Body        []byte
	ContentType string
	Header      map[string]string // 더 보낼 헤더. 없으면 nil
	Data        any               // 문제가 Classify 에서 다시 꺼내 쓰는 값
}

// Response 는 서버의 응답이다. 응답을 받지 못했으면 Err 가 채워진다.
type Response struct {
	Status int
	Header http.Header // 응답 헤더. 3xx 응답은 따라가지 않고 그대로 돌려준다(Location 을 여기서 읽는다)
	Body   []byte      // 앞부분 64KB 까지
	Err    error
	// 부하 구간에서 보낸 요청이면 구간 시작부터 잰 시각이 들어 있다. 두 요청의 앞뒤를 가릴 때 쓴다.
	// A 의 DoneAt 이 B 의 SentAt 보다 앞이면, 서버는 B 를 받기 전에 A 의 답을 이미 내보낸 것이다.
	SentAt time.Duration
	DoneAt time.Duration
}

// Kind 는 응답 하나에 대한 판정이다.
type Kind uint8

const (
	OK       Kind = iota // 설계서대로 답했다
	Failed               // 답하지 못했다. 성공률에서 빠진다
	Violated             // 답은 했지만 규칙과 다르다. 한 건이라도 있으면 그 단계는 떨어진다
)

// Verdict 는 Classify 의 결과다.
type Verdict struct {
	Kind     Kind
	Rule     string // Violated 일 때 깨진 규칙 번호
	Evidence string // Violated 일 때 근거. 무엇을 보냈고 무엇을 받았는지만 적는다
}

func Pass() Verdict { return Verdict{Kind: OK} }
func Fail() Verdict { return Verdict{Kind: Failed} }
func Break(rule, evidence string) Verdict {
	return Verdict{Kind: Violated, Rule: rule, Evidence: evidence}
}

// Violation 은 부하가 끝난 뒤 Verify 가 찾아낸 규칙 위반이다.
// Rule 이 비어 있으면 규칙 위반이 아니라, 서버가 답하지 않아 규칙을 지켰는지 확인하지 못했다는 뜻이다.
type Violation struct {
	Rule     string
	Evidence string
	// HostFault 가 참이면, 채점한 PC 에 생긴 일 때문에 판정할 수 없다는 뜻이다(채점하는 동안 PC 의 시계가 크게 바뀌었다).
	// 서버의 잘못이 아니므로 그 단계는 실패가 아니라 무효이고, 다시 잰다. Rule 은 비워 두고 Evidence 는 완성된 문장으로 적는다.
	HostFault bool
}

// Env 는 부하 구간 밖에서 문제가 서버를 다룰 때 쓴다.
type Env interface {
	Instances() int
	// Do 는 요청 하나를 보낸다. 채점 구간이 시작한 뒤라면 응답의 SentAt, DoneAt 이 같은 기준으로 채워진다.
	Do(ctx context.Context, r Request) Response
	// DoAll 은 요청 여러 개를 나눠 보내고, 같은 순서로 응답을 돌려준다. 상태를 확인할 때 쓴다.
	DoAll(ctx context.Context, rs []Request) []Response
	// RestartApp 은 서버를 모두 정상 종료시킨 뒤 다시 띄우고 준비될 때까지 기다린다. 부품은 그대로 둔다.
	RestartApp(ctx context.Context) error
	// CrashApp 은 서버를 모두 강제로 끈 뒤(SIGKILL) 다시 띄우고 준비될 때까지 기다린다.
	// 정상 종료와 달리 서버가 하던 일을 마무리할 틈이 없다. 부품은 그대로 둔다.
	// 다른 고루틴이 Do 로 요청을 보내는 도중에 불러도 된다. 꺼지는 순간에 서버가 처리하고 있던 요청은 응답 없이 끝난다.
	CrashApp(ctx context.Context) error
}

// PartEnv 는 부품의 접속 정보를 제출 서버에 넘길 환경 변수로 만든다.
// 부품 이름이 db 이면 DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD 가 된다.
func PartEnv(pt Part) []string {
	prefix := strings.ToUpper(strings.ReplaceAll(pt.Name, "-", "_"))
	return []string{
		prefix + "_HOST=" + pt.Name,
		fmt.Sprintf("%s_PORT=%d", prefix, PostgresPort),
		prefix + "_NAME=" + PostgresDatabase,
		prefix + "_USER=" + PostgresUser,
		prefix + "_PASSWORD=" + PostgresPassword,
	}
}

// Problem 은 문제 하나다.
type Problem interface {
	Meta() Meta
	// NewLevelRun 은 단계 하나를 채점할 때마다 새로 불린다. 같은 seed 면 같은 요청이 나와야 한다.
	NewLevelRun(level Level, seed uint64) LevelRun
}

// LevelRun 은 단계 하나의 채점 내용이다.
type LevelRun interface {
	// Setup 은 서버가 준비된 뒤, 부하를 넣기 전에 한 번 불린다.
	Setup(ctx context.Context, env Env) error
	// Warmup 은 결과를 세지 않는 준비 구간의 i번째 요청이다. 채점 대상 상태를 건드리면 안 된다.
	Warmup(i int) Request
	// Next 는 채점 구간의 i번째 요청이다. 순서대로 한 번씩 불린다.
	Next(i int) Request
	// Classify 는 응답 하나를 판정한다. 여러 고루틴에서 동시에 불린다.
	Classify(req Request, resp Response) Verdict
	// Verify 는 부하가 끝난 뒤 서버의 상태가 규칙에 맞는지 확인한다.
	Verify(ctx context.Context, env Env) []Violation
}

// Tracker 는 LevelRun 이 골라서 구현한다. 채점 구간에서 응답을 받지 못한 요청을 알려 준다.
// 그런 요청은 Classify 로 오지 않는다. 서버가 처리했는지 알 수 없으므로, 처리됐을 수도 있다고 보고 판단해야 하는 문제는
// 이것으로 그 요청을 챙긴다.
type Tracker interface {
	// Missed 는 요청 하나가 응답 없이 끝났을 때 불린다. resp.Err 에 이유가 있고 SentAt, DoneAt 이 채워져 있다.
	// 채점기가 요청을 아예 보내지 못했으면(응답을 기다리는 요청이 한도를 넘었다) resp.Err 가 ErrNotSent 다.
	// 여러 고루틴에서 동시에 불린다.
	Missed(req Request, resp Response)
}

// VerifyWorkers 는 Env.DoAll 이 동시에 보내는 요청 수다. 부하가 아니라 준비와 확인이 목적이라 작게 둔다.
// 설계서에 동시 요청 수를 적을 때는 이 값을 쓴다.
const VerifyWorkers = 16

// ErrNotSent 는 채점기가 요청을 보내지 못했다는 뜻이다. 서버는 이 요청을 받은 적이 없다.
var ErrNotSent = errors.New("요청을 보내지 못했습니다")

// Clocked 는 LevelRun 이 골라서 구현한다. 채점 구간이 시작하는 순간에 Started 가 한 번 불린다.
// 그 시각이 Response 의 SentAt 과 DoneAt 의 기준(0)이다. 부하가 끝난 뒤 Env 로 보낸 요청의 응답도 같은 기준으로 시각이 채워진다.
// 외부 서비스(StubProvider)가 받은 요청의 시각을 응답들과 견주려면 이 기준으로 재야 한다.
type Clocked interface {
	Started(at time.Time)
}

// StubProvider 는 LevelRun 이 골라서 구현한다. problem.json 의 stubs 에 적은 이름마다 그 외부 서비스의 동작을 돌려준다.
// 채점기는 서버를 띄우기 전에 이 동작들을 받아 두고, 단계가 끝날 때까지 서비스한다. 여러 요청이 동시에 들어온다.
type StubProvider interface {
	Stubs() map[string]http.Handler
}

// Pairer 는 LevelRun 이 골라서 구현한다. Together(i) 가 참이면 채점 구간의 i번째 요청을
// 바로 앞 요청과 같은 시각에 보낸다(버튼을 연달아 두 번 누른 경우처럼).
type Pairer interface {
	Together(i int) bool
}

var (
	mu       sync.RWMutex
	registry = map[string]Problem{}
)

// Register 는 문제를 등록한다. 각 문제 패키지의 init 에서 부른다.
func Register(p Problem) {
	m := p.Meta()
	if err := m.Validate(); err != nil {
		panic(fmt.Sprintf("문제 %q 의 problem.json 이 올바르지 않다: %v", m.ID, err))
	}
	mu.Lock()
	defer mu.Unlock()
	if _, dup := registry[m.ID]; dup {
		panic(fmt.Sprintf("문제 %q 가 두 번 등록됐다", m.ID))
	}
	registry[m.ID] = p
}

// Get 은 번호-이름으로 문제를 찾는다.
func Get(id string) (Problem, bool) {
	mu.RLock()
	defer mu.RUnlock()
	p, ok := registry[id]
	return p, ok
}

// All 은 등록된 문제를 번호순으로 돌려준다.
func All() []Problem {
	mu.RLock()
	defer mu.RUnlock()
	out := make([]Problem, 0, len(registry))
	for _, p := range registry {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Meta().ID < out[j].Meta().ID })
	return out
}

// Requests 는 이 단계에서 보내는 요청의 수다.
func (lv Level) Requests() int { return lv.Burst + lv.Rate*lv.DurationSec }
