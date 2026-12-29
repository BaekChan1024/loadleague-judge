package engine

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// FormatVersion 은 결과 파일 형식의 버전이다. 필드의 뜻이 바뀌면 올린다.
const FormatVersion = 3

const (
	VerdictPassed  = "passed"
	VerdictFailed  = "failed"
	VerdictInvalid = "invalid" // 채점기가 부하를 제때 만들지 못했거나 PC 에 생긴 일 때문에 판정할 수 없다
)

// Result 는 채점 한 번의 결과 파일이다.
type Result struct {
	Format      int           `json:"format"`
	Judge       JudgeInfo     `json:"judge"`
	Problem     ProblemInfo   `json:"problem"`
	Submission  Submission    `json:"submission"`
	Machine     Machine       `json:"machine"`
	Limits      Limits        `json:"limits"`
	Calibration Calibration   `json:"calibration"`
	Seed        uint64        `json:"seed"`
	StartedAt   time.Time     `json:"started_at"`
	FinishedAt  time.Time     `json:"finished_at"`
	PassedLevel int           `json:"passed_level"`
	Levels      []LevelResult `json:"levels"`
}

type JudgeInfo struct {
	Version string `json:"version"`
}

type ProblemInfo struct {
	ID      string `json:"id"`
	Version int    `json:"version"`
}

type Submission struct {
	Image       string   `json:"image"`
	ImageID     string   `json:"image_id"`
	RepoDigests []string `json:"repo_digests"`
}

// Machine 은 채점한 PC 의 사양이다. Docker Desktop 에서는 Docker 에 배정된 CPU 와 메모리가 적힌다.
type Machine struct {
	OS       string `json:"os"`
	Arch     string `json:"arch"`
	CPUs     int    `json:"cpus"`
	MemoryMB int64  `json:"memory_mb"`
	Kernel   string `json:"kernel"`
	Docker   string `json:"docker"`
	Note     string `json:"note"`
}

// Calibration 은 채점 전에 잰 이 PC 의 빠르기와, 그에 따라 CPU 제한에 곱한 값이다.
//
//   - reference_cost_us: 기준 PC(Apple M1 Pro, Docker Desktop)에서 기준 서버가 요청 하나에 쓰는 CPU 시간
//   - host_cost_us, samples_us: 이 PC 에서 구간마다 잰 값과 그 가운데 가장 작은 값
//   - recheck_cost_us: 채점이 끝난 뒤 다시 잰 값. 이 값으로 정했을 CPU 제한이 건 제한보다 15% 넘게 작으면 결과를 남기지 않는다
//   - speed: reference_cost_us / host_cost_us. 1보다 크면 기준보다 빠르다
//   - factor: CPU 제한에 곱한 값. speed 가 1.05 이하면 1, 그보다 빠르면 1/speed(0.25 아래로는 줄이지 않는다)
//   - stable: 구간마다 잰 값의 차이가 가장 작은 값의 25% 이하였는가
type Calibration struct {
	Version         int     `json:"version"`
	ReferenceCostUs int     `json:"reference_cost_us"`
	HostCostUs      int     `json:"host_cost_us"`
	SamplesUs       []int   `json:"samples_us"`
	RecheckCostUs   int     `json:"recheck_cost_us"`
	Speed           float64 `json:"speed"`
	Factor          float64 `json:"factor"`
	Stable          bool    `json:"stable"`
}

// Limits 는 채점기가 컨테이너에 건 자원 제한이다. 문제에 적힌 값이 아니라, 컨테이너를 만든 뒤 Docker 에
// 다시 물어 읽은 값이다. CPU 는 문제에 적힌 값에 보정의 factor 를 곱한 것이고, 그와 다르면 채점하지 않는다.
type Limits struct {
	App   AppLimits    `json:"app"`
	Parts []PartLimits `json:"parts"`
}

// AppLimits 의 CPU 와 메모리는 서버 한 대 기준이다.
type AppLimits struct {
	Instances int     `json:"instances"`
	CPUs      float64 `json:"cpus"`
	MemoryMB  int     `json:"memory_mb"`
}

type PartLimits struct {
	Name     string  `json:"name"`
	CPUs     float64 `json:"cpus"`
	MemoryMB int     `json:"memory_mb"`
}

// LevelResources 는 부하 구간(준비 구간은 빼고) 동안 컨테이너마다 쓴 자원이다. 재지 못한 값은 null 이다.
type LevelResources struct {
	App   []InstanceUse `json:"app"`
	Parts []PartUse     `json:"parts"`
}

// InstanceUse 의 cpu_avg 는 구간 동안 평균으로 쓴 CPU 개수, cpu_throttled_ms 는 제한에 걸려 기다린 시간,
// memory_peak_mb 는 1초마다 읽은 메모리 사용량(파일 캐시 제외) 가운데 가장 큰 값이다.
type InstanceUse struct {
	Instance       int      `json:"instance"`
	CPUAvg         *float64 `json:"cpu_avg"`
	CPUThrottledMs *int64   `json:"cpu_throttled_ms"`
	MemoryPeakMB   *float64 `json:"memory_peak_mb"`
}

type PartUse struct {
	Name           string   `json:"name"`
	CPUAvg         *float64 `json:"cpu_avg"`
	CPUThrottledMs *int64   `json:"cpu_throttled_ms"`
	MemoryPeakMB   *float64 `json:"memory_peak_mb"`
}

type LevelResult struct {
	Level       int             `json:"level"`
	Burst       int             `json:"burst"` // 처음 0.2초 동안 몰아서 보낸 요청 수. 없으면 0
	Rate        int             `json:"rate"`
	DurationSec int             `json:"duration_sec"`
	Verdict     string          `json:"verdict"`
	Attempts    int             `json:"attempts"` // 무효가 나와 다시 잰 횟수까지 포함한 시도 수
	Reasons     []string        `json:"reasons"`
	StartupMs   int64           `json:"startup_ms"`
	Requests    *RequestCounts  `json:"requests,omitempty"`
	LatencyMs   *Latency        `json:"latency_ms,omitempty"`
	LagMs       *Lag            `json:"lag_ms,omitempty"`
	Resources   *LevelResources `json:"resources,omitempty"` // 부하까지 가지 못한 단계에는 없다
	Violations  []RuleViolation `json:"violations"`
	Timeline    []TimelinePoint `json:"timeline,omitempty"`
}

type RequestCounts struct {
	Planned      int     `json:"planned"`
	OK           int     `json:"ok"`
	Failed       int     `json:"failed"`
	Violated     int     `json:"violated"`
	Shed         int     `json:"shed"`
	Timeouts     int     `json:"timeouts"`
	ConnErrors   int     `json:"conn_errors"`
	ServerErrors int     `json:"server_errors"`
	OtherErrors  int     `json:"other_errors"`
	SuccessRate  float64 `json:"success_rate"`
}

type Latency struct {
	P50 float64 `json:"p50"`
	P90 float64 `json:"p90"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type Lag struct {
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type RuleViolation struct {
	Rule     string   `json:"rule"`
	Text     string   `json:"text"`
	Count    int      `json:"count"`
	Evidence []string `json:"evidence"`
}

type TimelinePoint struct {
	Second  int     `json:"t"`
	Planned int     `json:"planned"`
	OK      int     `json:"ok"`
	Failed  int     `json:"failed"`
	P50Ms   float64 `json:"p50_ms"`
	P99Ms   float64 `json:"p99_ms"`
}

// ms 는 밀리초 단위로 바꾸고 소수 둘째 자리까지만 남긴다.
func ms(d time.Duration) float64 {
	return math.Round(float64(d)/float64(time.Millisecond)*100) / 100
}

func fillStats(lr *LevelResult, st levelStats) {
	lr.Requests = &RequestCounts{
		Planned: st.planned, OK: st.ok, Failed: st.failed, Violated: st.violated, Shed: st.shed,
		Timeouts: st.timeouts, ConnErrors: st.connErrors, ServerErrors: st.serverErrors, OtherErrors: st.otherErrors,
		SuccessRate: math.Round(st.successRate*1e6) / 1e6,
	}
	lr.LatencyMs = &Latency{P50: ms(st.p50), P90: ms(st.p90), P99: ms(st.p99), Max: ms(st.max)}
	lr.LagMs = &Lag{P99: ms(st.lagP99), Max: ms(st.lagMax)}
	lr.Timeline = make([]TimelinePoint, len(st.timeline))
	for i, t := range st.timeline {
		lr.Timeline[i] = TimelinePoint{Second: t.second, Planned: t.planned, OK: t.ok, Failed: t.failed, P50Ms: ms(t.p50), P99Ms: ms(t.p99)}
	}
}

// writeResult 는 결과를 dir 아래에 파일 두 개로 남기고 그 경로를 돌려준다.
//
//   - <문제>-<시각>.json : 채점할 때마다 하나씩 쌓인다.
//   - <문제>.json        : 가장 최근 결과의 사본이다. 랭킹에 올릴 때 이름을 바꾸지 않고 그대로 쓴다.
func writeResult(dir string, r *Result) (path, latest string, err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", "", err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", "", err
	}
	b = append(b, '\n')
	path = filepath.Join(dir, fmt.Sprintf("%s-%s.json", r.Problem.ID, r.StartedAt.UTC().Format("20060102T150405Z")))
	latest = filepath.Join(dir, r.Problem.ID+".json")
	for _, p := range []string{path, latest} {
		if err := os.WriteFile(p, b, 0o644); err != nil {
			return "", "", err
		}
		// 채점기는 컨테이너 안에서 root 로 돈다. 리눅스에서는 결과 파일도 root 소유가 되어 지우기 번거로우니,
		// 결과 폴더의 주인에게 파일을 넘긴다. 실패해도 채점 결과에는 영향이 없다.
		if fi, err := os.Stat(dir); err == nil {
			if st, ok := fi.Sys().(*syscall.Stat_t); ok {
				_ = os.Chown(p, int(st.Uid), int(st.Gid))
			}
		}
	}
	return path, latest, nil
}
