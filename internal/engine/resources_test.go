package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"loadleague/internal/docker"
	"loadleague/internal/problem"
)

func TestCheckLimitSupportRefusesDockerWithoutLimits(t *testing.T) {
	if err := checkLimitSupport(docker.Info{CPUCfsQuota: true, MemoryLimit: true}); err != nil {
		t.Fatalf("제한을 걸 수 있으면 통과해야 한다: %v", err)
	}
	want := "이 PC 의 Docker 는 CPU·메모리 제한을 걸 수 없습니다. 제한 없이 잰 결과는 쓸 수 없어 채점하지 않습니다."
	for _, info := range []docker.Info{{CPUCfsQuota: false, MemoryLimit: true}, {CPUCfsQuota: true, MemoryLimit: false}, {}} {
		if err := checkLimitSupport(info); err == nil || err.Error() != want {
			t.Errorf("%+v: err=%v", info, err)
		}
	}
}

// 가짜 Docker 가 제한을 걸 수 없다고 답하면, 컨테이너를 하나도 만들지 않고 결과 파일도 남기지 않는다.
func TestRunRefusesWhenDockerCannotLimit(t *testing.T) {
	problem.Register(testProblem{})
	sock := filepath.Join(t.TempDir(), "d.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		switch r.URL.Path {
		case "/version":
			io.WriteString(w, `{"Version":"27.0.0"}`)
		case "/info":
			io.WriteString(w, `{"NCPU":4,"MemTotal":8589934592,"CpuCfsQuota":false,"MemoryLimit":true}`)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	})}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })

	dir := filepath.Join(t.TempDir(), "results")
	_, _, err = Run(context.Background(), Options{ProblemID: "999-limits-test", Image: "x", ResultsDir: dir, Socket: sock, Out: io.Discard})
	if err == nil || !strings.Contains(err.Error(), "CPU·메모리 제한을 걸 수 없습니다") {
		t.Fatalf("err=%v", err)
	}
	if strings.Join(paths, ",") != "/version,/info" {
		t.Fatalf("제한을 확인한 뒤에는 Docker 에 더 요청하지 않아야 한다: %v", paths)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("결과 폴더가 생기면 안 된다: %v", err)
	}
}

type testProblem struct{}

func (testProblem) Meta() problem.Meta {
	return problem.Meta{
		ID: "999-limits-test", Version: 1, Title: "test",
		App:              problem.App{Instances: 1, CPUs: 1, MemoryMB: 256, Port: 8080, HealthPath: "/health", StartTimeoutSec: 1},
		RequestTimeoutMs: 1000, MaxInFlight: 1,
		Levels: []problem.Level{{Level: 1, Rate: 1, DurationSec: 1, MinSuccessRate: 1, MaxP99Ms: 1}},
	}
}

func (testProblem) NewLevelRun(problem.Level, uint64) problem.LevelRun { return nil }

func TestCheckAppliedComparesWithProblem(t *testing.T) {
	const mb = 1 << 20
	ok := []struct {
		hc   docker.HostConfig
		cpus float64
		mem  int
	}{
		{docker.HostConfig{NanoCPUs: 1e9, Memory: 256 * mb, MemorySwap: 256 * mb}, 1, 256},
		{docker.HostConfig{NanoCPUs: 5e8, Memory: 384 * mb, MemorySwap: 384 * mb}, 0.5, 384},
		// --cpu-quota 로 건 경우
		{docker.HostConfig{CPUQuota: 50000, CPUPeriod: 100000, Memory: 512 * mb, MemorySwap: 512 * mb}, 0.5, 512},
	}
	for _, c := range ok {
		cpus, mem, err := checkApplied("ll-x-app-1", c.hc, c.cpus, c.mem)
		if err != nil || cpus != c.cpus || mem != c.mem {
			t.Errorf("%+v: cpus=%v mem=%v err=%v", c.hc, cpus, mem, err)
		}
	}

	bad := []struct {
		hc   docker.HostConfig
		want string
	}{
		{docker.HostConfig{NanoCPUs: 2e9, Memory: 256 * mb, MemorySwap: 256 * mb}, "(ll-x-app-1: CPU 2개, 메모리 256MB)"},
		{docker.HostConfig{Memory: 256 * mb, MemorySwap: 256 * mb}, "(ll-x-app-1: CPU 0개, 메모리 256MB)"},
		{docker.HostConfig{NanoCPUs: 1e9, Memory: 512 * mb, MemorySwap: 512 * mb}, "(ll-x-app-1: CPU 1개, 메모리 512MB)"},
		{docker.HostConfig{NanoCPUs: 1e9}, "(ll-x-app-1: CPU 1개, 메모리 0MB)"},
		// 스왑을 쓸 수 있으면 메모리 제한을 넘겨도 버틴다.
		{docker.HostConfig{NanoCPUs: 1e9, Memory: 256 * mb, MemorySwap: 512 * mb}, "(ll-x-app-1: CPU 1개, 메모리 256MB)"},
		{docker.HostConfig{NanoCPUs: 1e9, Memory: 256 * mb, MemorySwap: -1}, "(ll-x-app-1: CPU 1개, 메모리 256MB)"},
	}
	for _, c := range bad {
		_, _, err := checkApplied("ll-x-app-1", c.hc, 1, 256)
		want := "Docker 가 자원 제한을 문제에 적힌 대로 걸지 않았습니다" + c.want + ". 채점하지 않습니다."
		if err == nil || err.Error() != want {
			t.Errorf("%+v: err=%v", c.hc, err)
		}
	}
}

func u64(v uint64) *uint64 { return &v }

func TestUsageBetweenDeltas(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	mb := float64(1 << 20)
	begin := statPoint{read: t0, cpu: u64(5e9), throttled: u64(1e9), memory: ptr(100 * mb)}
	end := statPoint{read: t0.Add(10 * time.Second), cpu: u64(5e9 + 4.3e9), throttled: u64(1e9 + 120.4e6), memory: ptr(150 * mb)}
	u := usageBetween(begin, end, ptr(181.24*mb))
	if u.cpuAvg == nil || *u.cpuAvg != 0.43 {
		t.Errorf("cpu_avg = %v", deref(u.cpuAvg))
	}
	if u.throttledMs == nil || *u.throttledMs != 120 {
		t.Errorf("cpu_throttled_ms = %v", u.throttledMs)
	}
	if u.memoryPeak == nil || *u.memoryPeak != 181.2 {
		t.Errorf("memory_peak_mb = %v", deref(u.memoryPeak))
	}

	// 구간 중에 읽지 못했으면 양 끝 가운데 큰 값이다.
	if u := usageBetween(begin, end, nil); u.memoryPeak == nil || *u.memoryPeak != 150 {
		t.Errorf("memory_peak_mb = %v", deref(u.memoryPeak))
	}
}

func TestUsageBetweenLeavesMissingValuesNull(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	full := statPoint{read: t0, cpu: u64(1e9), throttled: u64(0), memory: ptr(1 << 20)}

	// 끝을 읽지 못했다.
	u := usageBetween(full, statPoint{}, nil)
	if u.cpuAvg != nil || u.throttledMs != nil {
		t.Errorf("끝 값이 없으면 CPU 는 null 이어야 한다: %+v", u)
	}
	if u.memoryPeak == nil || *u.memoryPeak != 1 {
		t.Errorf("읽은 메모리 값은 남아야 한다: %v", deref(u.memoryPeak))
	}

	// 아무것도 읽지 못했다.
	if u := usageBetween(statPoint{}, statPoint{}, nil); u.cpuAvg != nil || u.throttledMs != nil || u.memoryPeak != nil {
		t.Errorf("%+v", u)
	}

	// 제한 시간 값이 없는 Docker.
	end := statPoint{read: t0.Add(time.Second), cpu: u64(2e9)}
	if u := usageBetween(full, end, nil); u.cpuAvg == nil || *u.cpuAvg != 1 || u.throttledMs != nil {
		t.Errorf("%+v", u)
	}

	// 컨테이너가 다시 떠서 누적값이 줄었다.
	end = statPoint{read: t0.Add(time.Second), cpu: u64(1e8), throttled: u64(0)}
	if u := usageBetween(full, end, nil); u.cpuAvg != nil {
		t.Errorf("누적값이 줄면 null 이어야 한다: %v", deref(u.cpuAvg))
	}

	// 시각이 거꾸로다.
	end = statPoint{read: t0.Add(-time.Second), cpu: u64(2e9), throttled: u64(0)}
	if u := usageBetween(full, end, nil); u.cpuAvg != nil || u.throttledMs != nil {
		t.Errorf("%+v", u)
	}
}

func TestPointOfSubtractsFileCache(t *testing.T) {
	read := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	stats := func(raw string) docker.Stats {
		var s docker.Stats
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	// cgroup v2: inactive_file 을 뺀다.
	p := pointOf(stats(`{"read":"2026-12-23T10:00:00Z","cpu_stats":{"cpu_usage":{"total_usage":7},"throttling_data":{"throttled_time":3}},
		"memory_stats":{"usage":3000,"stats":{"anon":2000,"file":1000,"inactive_file":800}}}`))
	if !p.read.Equal(read) || *p.cpu != 7 || *p.throttled != 3 || *p.memory != 2200 {
		t.Errorf("v2: %+v", p)
	}
	// cgroup v1: cache 를 뺀다.
	p = pointOf(stats(`{"read":"2026-12-23T10:00:00Z","memory_stats":{"usage":3000,"stats":{"cache":1000,"inactive_file":800,"total_inactive_file":800}}}`))
	if *p.memory != 2000 || p.cpu != nil || p.throttled != nil {
		t.Errorf("v1: %+v", p)
	}
	// 캐시가 사용량보다 크게 적혀 와도 0 아래로 내려가지 않는다.
	p = pointOf(stats(`{"read":"2026-12-23T10:00:00Z","memory_stats":{"usage":500,"stats":{"inactive_file":800}}}`))
	if *p.memory != 0 {
		t.Errorf("%v", *p.memory)
	}
	// 캐시 값이 없으면 사용량 그대로다.
	p = pointOf(stats(`{"read":"2026-12-23T10:00:00Z","memory_stats":{"usage":500}}`))
	if *p.memory != 500 {
		t.Errorf("%v", *p.memory)
	}
	// 메모리 값이 없다.
	p = pointOf(stats(`{"read":"2026-12-23T10:00:00Z","memory_stats":{}}`))
	if p.memory != nil {
		t.Errorf("%v", *p.memory)
	}
	// 꺼진 컨테이너는 시각이 비어 온다. 아무 값도 쓰지 않는다.
	p = pointOf(stats(`{"read":"0001-01-01T00:00:00Z","cpu_stats":{"cpu_usage":{"total_usage":0}},"memory_stats":{}}`))
	if !p.read.IsZero() || p.cpu != nil || p.memory != nil {
		t.Errorf("%+v", p)
	}
}

func TestLevelResourcesAndConsoleLines(t *testing.T) {
	uses := []use{
		{cpuAvg: ptr(0.31), throttledMs: i64(0), memoryPeak: ptr(150.4)},
		{cpuAvg: ptr(0.43), throttledMs: i64(120), memoryPeak: ptr(181.2)},
		{cpuAvg: ptr(0.21), throttledMs: i64(0), memoryPeak: ptr(95.7)},
	}
	r := levelResources(2, []string{"db"}, uses)
	if len(r.App) != 2 || r.App[1].Instance != 2 || len(r.Parts) != 1 || r.Parts[0].Name != "db" || *r.Parts[0].CPUAvg != 0.21 {
		t.Fatalf("%+v", r)
	}
	lim := Limits{App: AppLimits{Instances: 2, CPUs: 0.5, MemoryMB: 384}, Parts: []PartLimits{{Name: "db", CPUs: 0.5, MemoryMB: 512}}}
	var b bytes.Buffer
	printResources(&b, lim, r)
	want := "  자원(가장 많이 쓴 서버): CPU 평균 0.43개 / 제한 0.5개, 메모리 최대 181MB / 제한 384MB\n" +
		"  자원(db): CPU 평균 0.21개 / 제한 0.5개, 메모리 최대 96MB / 제한 512MB\n"
	if b.String() != want {
		t.Errorf("\n%s\n%s", b.String(), want)
	}

	// 서버가 한 대이고 값을 읽지 못했다.
	b.Reset()
	r = levelResources(1, nil, []use{{}})
	printResources(&b, Limits{App: AppLimits{Instances: 1, CPUs: 1, MemoryMB: 256}}, r)
	if want := "  자원(서버): CPU 평균 - / 제한 1개, 메모리 최대 - / 제한 256MB\n"; b.String() != want {
		t.Errorf("%q", b.String())
	}
	raw, _ := json.Marshal(r)
	if string(raw) != `{"app":[{"instance":1,"cpu_avg":null,"cpu_throttled_ms":null,"memory_peak_mb":null}],"parts":[]}` {
		t.Errorf("%s", raw)
	}

	// 부하까지 가지 못한 단계에는 적지 않는다.
	b.Reset()
	printResources(&b, lim, nil)
	if b.Len() != 0 {
		t.Errorf("%q", b.String())
	}
}

func TestLimitsInResultFile(t *testing.T) {
	r := Result{Limits: Limits{App: AppLimits{Instances: 1, CPUs: 1, MemoryMB: 256}, Parts: []PartLimits{}}}
	raw, _ := json.Marshal(r)
	if !strings.Contains(string(raw), `"limits":{"app":{"instances":1,"cpus":1,"memory_mb":256},"parts":[]}`) {
		t.Errorf("%s", raw)
	}
}

func ptr(v float64) *float64 { return &v }
func i64(v int64) *int64     { return &v }

func deref(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

// slowDocker 는 사용량을 한 번 읽는 데 delay 만큼 걸리는 가짜 Docker 다. 값은 답하는 순간의 것이다(실제 Docker 가 그렇다).
// 컨테이너는 부하 구간 동안 CPU 를 1개씩 쓰고, 부하가 끝난 뒤(idle 이 닫힌 뒤)에는 쓰지 않는다.
func slowDocker(t *testing.T, delay time.Duration, idle <-chan struct{}) *docker.Client {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "d.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	var once sync.Once
	var stoppedAt time.Time
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		now := time.Now()
		used := now.Sub(began)
		select {
		case <-idle:
			once.Do(func() { stoppedAt = now })
			used = stoppedAt.Sub(began)
		default:
		}
		fmt.Fprintf(w, `{"read":%q,"cpu_stats":{"cpu_usage":{"total_usage":%d},"throttling_data":{"throttled_time":0}},"memory_stats":{"usage":%d,"stats":{"inactive_file":0}}}`,
			now.UTC().Format(time.RFC3339Nano), used.Nanoseconds(), 100<<20)
	})}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })
	return docker.New(sock)
}

// 부하가 끝나면 사용량을 새로 읽지 않고 바로 돌아온다. 기다리면 그만큼 상태 확인이 늦어지고, 서버를 강제로 끄는 문제에서는
// 서버가 하던 일을 다 마친 뒤에 끄게 된다.
func TestMeterFinishesWithoutWaitingForDocker(t *testing.T) {
	defer func(d time.Duration) { meterInterval = d }(meterInterval)
	meterInterval = 100 * time.Millisecond
	idle := make(chan struct{})
	dc := slowDocker(t, 300*time.Millisecond, idle)
	m := startMeter(context.Background(), dc, []string{"a", "b", "c"})
	time.Sleep(1500 * time.Millisecond) // 부하 구간
	close(idle)
	began := time.Now()
	uses := m.finish()
	if took := time.Since(began); took > 100*time.Millisecond {
		t.Fatalf("finish 가 %v 걸렸다. 읽는 중이던 것(0.3초)을 기다리면 안 된다", took)
	}
	for i, u := range uses {
		if u.cpuAvg == nil || *u.cpuAvg < 0.9 || *u.cpuAvg > 1.1 {
			t.Errorf("%d번: 구간 동안 CPU 를 1개 썼는데 평균이 %v 이다", i, u.cpuAvg)
		}
		if u.memoryPeak == nil || *u.memoryPeak != 100 {
			t.Errorf("%d번: 메모리 최댓값이 %v 이다", i, u.memoryPeak)
		}
	}
}

// 끝난 뒤에 돌아온 값은 쓰지 않는다. 한 번도 읽지 못했으면 0 이 아니라 "재지 못함"이다.
func TestMeterDropsReadingsThatArriveAfterTheLoad(t *testing.T) {
	defer func(d time.Duration) { meterInterval = d }(meterInterval)
	meterInterval = 10 * time.Millisecond
	idle := make(chan struct{})
	dc := slowDocker(t, 400*time.Millisecond, idle)
	m := startMeter(context.Background(), dc, []string{"a"})
	time.Sleep(100 * time.Millisecond) // 첫 읽기가 아직 돌아오지 않았다
	uses := m.finish()
	time.Sleep(500 * time.Millisecond)
	if uses[0].cpuAvg != nil || uses[0].throttledMs != nil {
		t.Fatalf("읽지 못했는데 값이 있다: %+v", uses[0])
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.last[0].read.IsZero() {
		t.Fatal("부하가 끝난 뒤에 돌아온 값을 적었다")
	}
}

// 서버 두 대를 강제로 끌 때는 한꺼번에 끈다. 한 대씩 끄면 먼저 꺼진 서버의 일을 다른 서버가 이어받을 틈이 생긴다.
func TestCrashKillsEveryServerAtOnce(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "d.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var killing, most atomic.Int32
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/kill") {
			w.WriteHeader(http.StatusInternalServerError) // 끄는 것만 본다. 다시 띄우는 데서 멈춘다
			io.WriteString(w, `{"message":"여기까지"}`)
			return
		}
		if n := killing.Add(1); n > most.Load() {
			most.Store(n)
		}
		time.Sleep(200 * time.Millisecond)
		killing.Add(-1)
		w.WriteHeader(http.StatusNoContent)
	})}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })

	s := &stack{dc: docker.New(sock), apps: []instance{{id: "a"}, {id: "b"}}}
	if _, err := s.crashApps(context.Background()); err == nil || !strings.Contains(err.Error(), "다시 시작하지 못했습니다") {
		t.Fatalf("err=%v", err)
	}
	if most.Load() != 2 {
		t.Fatalf("동시에 끈 서버가 %d대다. 두 대를 한꺼번에 꺼야 한다", most.Load())
	}
}

// 요청을 보내는 도중에 서버를 껐다 켜면, 서버의 주소를 읽는 일과 다시 적는 일이 겹친다. 경쟁이 있으면 -race 가 알려 준다.
func TestRequestsMayFlyWhileServersRestart(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	defer app.Close()
	_, port, err := net.SplitHostPort(app.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(t.TempDir(), "d.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/json") {
			io.WriteString(w, `{"State":{"Running":true},"NetworkSettings":{"Networks":{"net":{"IPAddress":"127.0.0.1"}}}}`)
			return
		}
		w.WriteHeader(http.StatusNoContent) // 끄고 띄우는 것은 늘 된다
	})}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })

	meta := testProblem{}.Meta()
	if _, err := fmt.Sscan(port, &meta.App.Port); err != nil {
		t.Fatal(err)
	}
	env := &liveEnv{
		st:      &stack{dc: docker.New(sock), meta: meta, netName: "net", apps: []instance{{id: "a", ip: "127.0.0.1"}, {id: "b", ip: "127.0.0.1"}}},
		hc:      app.Client(),
		timeout: time.Second,
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					env.Do(context.Background(), problem.Request{Instance: -1, Path: "/"})
				}
			}
		}()
	}
	for range 5 {
		if err := env.CrashApp(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if resp := env.Do(context.Background(), problem.Request{Instance: 1, Path: "/"}); resp.Status != http.StatusOK {
		t.Fatalf("다시 뜬 서버에 보낸 요청이 %d, %v 로 끝났다", resp.Status, resp.Err)
	}
}
