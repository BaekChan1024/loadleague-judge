package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"loadleague/internal/docker"
	"loadleague/internal/problem"
)

// 채점기가 만든 컨테이너와 네트워크에는 이 라벨을 붙인다. 지울 때도 이 라벨이 붙은 것만 지운다.
const (
	labelMark = "loadleague"
	labelRun  = "loadleague.run"
)

const (
	partStartTimeout = 90 * time.Second
	stopWaitSec      = 10 // 재시작할 때 서버가 스스로 끝나기를 기다리는 시간
)

type instance struct {
	id, name, ip string
}

// stack 은 채점 한 번 동안 쓰는 네트워크와, 그 위에 띄운 부품과 제출 서버들이다.
type stack struct {
	dc      *docker.Client
	meta    problem.Meta
	image   string
	runID   string
	netName string
	netID   string
	selfID  string // 채점기 자신의 컨테이너. 컨테이너 밖에서 돌리면 비어 있다
	parts   []instance
	apps    []instance
	addrMu  sync.RWMutex // apps 의 ip 를 지킨다. 서버를 껐다 켜는 동안에도 다른 고루틴이 요청을 보낼 수 있다
	applied Limits       // 컨테이너를 만든 뒤 Docker 에 다시 물어 읽은 제한
	factor  float64      // 보정: 문제에 적힌 CPU 개수에 곱하는 값
}

// cpus 는 문제에 적힌 CPU 개수에 보정을 곱한 값이다. 컨테이너에 이 값을 건다.
func (s *stack) cpus(problemCPUs float64) float64 {
	return problemCPUs * s.factor
}

func nanoCPUs(cpus float64) int64 { return int64(math.Round(cpus * 1e9)) }

func (s *stack) labels() map[string]string {
	return map[string]string{labelMark: "1", labelRun: s.runID}
}

// cleanupStale 은 지난 채점이 중간에 끊겨 남은 컨테이너와 네트워크를 지운다.
func cleanupStale(ctx context.Context, dc *docker.Client) int {
	n := 0
	if cs, err := dc.ContainerList(ctx, labelMark+"=1"); err == nil {
		for _, c := range cs {
			if dc.ContainerRemove(ctx, c.ID) == nil {
				n++
			}
		}
	}
	if ns, err := dc.NetworkList(ctx, labelMark+"=1"); err == nil {
		for _, nw := range ns {
			if dc.NetworkRemove(ctx, nw.ID) == nil {
				n++
			}
		}
	}
	return n
}

func newStack(ctx context.Context, dc *docker.Client, m problem.Meta, image, runID string) (*stack, error) {
	s := &stack{dc: dc, meta: m, image: image, runID: runID, netName: "ll-" + runID, applied: Limits{Parts: []PartLimits{}}, factor: 1}
	id, err := dc.NetworkCreate(ctx, s.netName, s.labels())
	if err != nil {
		return nil, fmt.Errorf("채점용 네트워크를 만들지 못했습니다: %w", err)
	}
	s.netID = id

	// 채점기는 제출 서버와 같은 네트워크 안에서 요청을 보낸다. 그래서 자기 컨테이너를 그 네트워크에 붙인다.
	// 컨테이너의 호스트 이름은 따로 바꾸지 않았다면 컨테이너 ID 의 앞부분이다.
	if host, _ := os.Hostname(); host != "" {
		if c, err := dc.ContainerInspect(ctx, host); err == nil {
			s.selfID = c.ID
		}
	}
	// 문제에 채점기가 흉내 내는 외부 서비스가 있으면, 서버가 그 이름으로 채점기를 찾을 수 있게 별칭을 붙인다.
	var aliases []string
	for _, sb := range m.Stubs {
		aliases = append(aliases, sb.Name)
	}
	switch {
	case s.selfID != "":
		if err := dc.NetworkConnect(ctx, s.netID, s.selfID, aliases); err != nil {
			_ = dc.NetworkRemove(ctx, s.netID)
			return nil, fmt.Errorf("채점기를 채점용 네트워크에 붙이지 못했습니다: %w", err)
		}
	case insideContainer():
		_ = dc.NetworkRemove(ctx, s.netID)
		return nil, errors.New("채점기 컨테이너 자신을 찾지 못했습니다. docker run 에 --hostname 을 주었다면 빼고 실행해 주세요")
	}
	return s, nil
}

func insideContainer() bool {
	_, err := os.Stat("/.dockerenv")
	return err == nil
}

// startParts 는 문제에 적힌 부품을 띄우고 접속을 받을 때까지 기다린다.
// 부품이 뜨지 않는 것은 제출 서버의 잘못이 아니므로 채점 결과가 아니라 오류로 돌려준다.
func (s *stack) startParts(ctx context.Context) error {
	s.applied.Parts = []PartLimits{}
	for _, pt := range s.meta.Parts {
		if _, err := s.dc.ImageInspect(ctx, pt.Image); docker.IsNotFound(err) {
			if perr := s.dc.ImagePull(ctx, pt.Image); perr != nil {
				return fmt.Errorf("%s 이미지(%s)를 내려받지 못했습니다: %w", pt.Name, pt.Image, perr)
			}
		}
		name := fmt.Sprintf("ll-%s-%s", s.runID, pt.Name)
		id, err := s.dc.ContainerCreate(ctx, docker.ContainerSpec{
			Name:  name,
			Image: pt.Image,
			Env: []string{
				"POSTGRES_DB=" + problem.PostgresDatabase,
				"POSTGRES_USER=" + problem.PostgresUser,
				"POSTGRES_PASSWORD=" + problem.PostgresPassword,
			},
			Labels:      s.labels(),
			Network:     s.netName,
			Aliases:     []string{pt.Name},
			NanoCPUs:    nanoCPUs(s.cpus(pt.CPUs)),
			MemoryBytes: int64(pt.MemoryMB) << 20,
			PidsLimit:   4096,
		})
		if err != nil {
			return fmt.Errorf("%s 컨테이너를 만들지 못했습니다: %w", pt.Name, err)
		}
		part := instance{id: id, name: pt.Name}
		s.parts = append(s.parts, part)
		cpus, mem, err := s.checkLimits(ctx, id, name, s.cpus(pt.CPUs), pt.MemoryMB)
		if err != nil {
			return err
		}
		s.applied.Parts = append(s.applied.Parts, PartLimits{Name: pt.Name, CPUs: cpus, MemoryMB: mem})
		if err := s.dc.ContainerStart(ctx, id); err != nil {
			return fmt.Errorf("%s 컨테이너를 시작하지 못했습니다: %w", pt.Name, err)
		}
		c, err := s.dc.ContainerInspect(ctx, id)
		if err != nil {
			return err
		}
		addr := fmt.Sprintf("%s:%d", c.NetworkSettings.Networks[s.netName].IPAddress, problem.PostgresPort)
		deadline := time.Now().Add(partStartTimeout)
		for !postgresReady(ctx, addr) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("%s 가 %d초 안에 준비되지 않았습니다. 마지막 로그:\n%s",
					pt.Name, int(partStartTimeout.Seconds()), s.tailLogs(ctx, part))
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	return nil
}

// postgresReady 는 PostgreSQL 이 접속을 받는지 본다. 포트가 열려 있어도 "시작하는 중"일 수 있어서,
// 접속 요청을 보내고 인증을 요구하는 답('R')이 오는지 확인한다. 로그인까지는 하지 않는다.
func postgresReady(ctx context.Context, addr string) bool {
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	params := "user\x00" + problem.PostgresUser + "\x00database\x00" + problem.PostgresDatabase + "\x00\x00"
	var msg bytes.Buffer
	_ = binary.Write(&msg, binary.BigEndian, int32(8+len(params)))
	_ = binary.Write(&msg, binary.BigEndian, int32(3<<16)) // 프로토콜 3.0
	msg.WriteString(params)
	if _, err := conn.Write(msg.Bytes()); err != nil {
		return false
	}
	var kind [1]byte
	if _, err := io.ReadFull(conn, kind[:]); err != nil {
		return false
	}
	return kind[0] == 'R'
}

// startApps 는 제출 이미지를 문제에 적힌 대수와 자원 제한으로 띄운다.
func (s *stack) startApps(ctx context.Context) error {
	m := s.meta
	for i := 1; i <= m.App.Instances; i++ {
		env := []string{
			fmt.Sprintf("PORT=%d", m.App.Port),
			fmt.Sprintf("INSTANCE=%d", i),
		}
		for _, pt := range m.Parts {
			env = append(env, problem.PartEnv(pt)...)
		}
		for _, sb := range m.Stubs {
			env = append(env, problem.StubEnv(sb)...)
		}
		name := fmt.Sprintf("ll-%s-app-%d", s.runID, i)
		id, err := s.dc.ContainerCreate(ctx, docker.ContainerSpec{
			Name:        name,
			Image:       s.image,
			Env:         env,
			Labels:      s.labels(),
			Network:     s.netName,
			Aliases:     []string{fmt.Sprintf("app-%d", i)},
			NanoCPUs:    nanoCPUs(s.cpus(m.App.CPUs)),
			MemoryBytes: int64(m.App.MemoryMB) << 20,
			PidsLimit:   4096,
		})
		if err != nil {
			return fmt.Errorf("제출 서버 컨테이너를 만들지 못했습니다: %w", err)
		}
		s.apps = append(s.apps, instance{id: id, name: name})
		cpus, mem, err := s.checkLimits(ctx, id, name, s.cpus(m.App.CPUs), m.App.MemoryMB)
		if err != nil {
			return err
		}
		s.applied.App = AppLimits{Instances: i, CPUs: cpus, MemoryMB: mem}
		if err := s.dc.ContainerStart(ctx, id); err != nil {
			return fmt.Errorf("제출 서버 컨테이너를 시작하지 못했습니다: %w", err)
		}
	}
	return s.refreshAppAddrs(ctx)
}

// checkLimits 는 만든 컨테이너를 다시 읽어, Docker 가 건 제한이 문제에 적힌 것과 같은지 본다.
func (s *stack) checkLimits(ctx context.Context, id, name string, cpus float64, memoryMB int) (float64, int, error) {
	c, err := s.dc.ContainerInspect(ctx, id)
	if err != nil {
		return 0, 0, err
	}
	return checkApplied(name, c.HostConfig, cpus, memoryMB)
}

// containerIDs 는 서버들, 부품들 순서의 컨테이너 ID 다. 사용량을 읽을 때 쓴다.
func (s *stack) containerIDs() []string {
	var ids []string
	for _, a := range s.apps {
		ids = append(ids, a.id)
	}
	for _, p := range s.parts {
		ids = append(ids, p.id)
	}
	return ids
}

func (s *stack) partNames() []string {
	var names []string
	for _, p := range s.parts {
		names = append(names, p.name)
	}
	return names
}

func (s *stack) refreshAppAddrs(ctx context.Context) error {
	for i := range s.apps {
		c, err := s.dc.ContainerInspect(ctx, s.apps[i].id)
		if err != nil {
			return err
		}
		s.addrMu.Lock()
		s.apps[i].ip = c.NetworkSettings.Networks[s.netName].IPAddress
		s.addrMu.Unlock()
	}
	return nil
}

func (s *stack) targets() []string {
	s.addrMu.RLock()
	defer s.addrMu.RUnlock()
	out := make([]string, len(s.apps))
	for i, a := range s.apps {
		out[i] = fmt.Sprintf("http://%s:%d", a.ip, s.meta.App.Port)
	}
	return out
}

// addrs 는 서버들의 "주소:포트" 다.
func (s *stack) addrs() []string {
	s.addrMu.RLock()
	defer s.addrMu.RUnlock()
	out := make([]string, len(s.apps))
	for i, a := range s.apps {
		out[i] = fmt.Sprintf("%s:%d", a.ip, s.meta.App.Port)
	}
	return out
}

// startFailure 는 제출 서버가 준비되지 못했거나 꺼진 이유다. 채점기의 오류가 아니라 채점 결과다.
type startFailure struct {
	reason string
	logs   string
}

// waitHealthy 는 모든 서버의 준비 확인 경로가 200 을 줄 때까지 기다린다.
func (s *stack) waitHealthy(ctx context.Context) (time.Duration, *startFailure, error) {
	m := s.meta
	hc := &http.Client{Timeout: time.Second}
	defer hc.CloseIdleConnections()
	start := time.Now()
	deadline := start.Add(time.Duration(m.App.StartTimeoutSec) * time.Second)
	ready := make([]bool, len(s.apps))
	lastStateCheck := start
	for {
		all := true
		for i, a := range s.apps {
			if ready[i] {
				continue
			}
			if a.ip != "" && healthOK(ctx, hc, fmt.Sprintf("http://%s:%d%s", a.ip, m.App.Port, m.App.HealthPath)) {
				ready[i] = true
				continue
			}
			all = false
		}
		if all {
			return time.Since(start), nil, nil
		}
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		if time.Since(lastStateCheck) >= time.Second {
			lastStateCheck = time.Now()
			if f := s.stopped(ctx, "시작하는 중에"); f != nil {
				return time.Since(start), f, nil
			}
		}
		if time.Now().After(deadline) {
			f := &startFailure{reason: fmt.Sprintf("서버가 %d초 안에 준비되지 않았습니다(%s 가 200 을 주지 않음)", m.App.StartTimeoutSec, m.App.HealthPath)}
			for i, a := range s.apps {
				if !ready[i] {
					f.logs = s.tailLogs(ctx, a)
					break
				}
			}
			return time.Since(start), f, nil
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func healthOK(ctx context.Context, hc *http.Client, url string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := hc.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode == http.StatusOK
}

// stopped 는 꺼진 서버가 있으면 그 이유를 돌려준다.
func (s *stack) stopped(ctx context.Context, when string) *startFailure {
	for i, a := range s.apps {
		c, err := s.dc.ContainerInspect(ctx, a.id)
		if err != nil || c.State.Running {
			continue
		}
		reason := fmt.Sprintf("서버 %d이 %s 종료됐습니다(종료 코드 %d)", i+1, when, c.State.ExitCode)
		if c.State.OOMKilled {
			reason = fmt.Sprintf("서버 %d이 %s 메모리 제한을 넘어 강제로 종료됐습니다", i+1, when)
		}
		return &startFailure{reason: reason, logs: s.tailLogs(ctx, a)}
	}
	return nil
}

// restartApps 는 서버를 모두 정상 종료시킨 뒤 다시 띄운다. 부품은 건드리지 않으므로 DB 의 내용은 남는다.
// 서버가 메모리에만 들고 있던 것은 여기서 사라진다.
func (s *stack) restartApps(ctx context.Context) (*startFailure, error) {
	for _, a := range s.apps {
		if err := s.dc.ContainerStop(ctx, a.id, stopWaitSec); err != nil {
			return nil, fmt.Errorf("서버를 멈추지 못했습니다: %w", err)
		}
	}
	for _, a := range s.apps {
		if err := s.dc.ContainerStart(ctx, a.id); err != nil {
			return nil, fmt.Errorf("서버를 다시 시작하지 못했습니다: %w", err)
		}
	}
	if err := s.refreshAppAddrs(ctx); err != nil {
		return nil, err
	}
	_, fail, err := s.waitHealthy(ctx)
	return fail, err
}

// crashApps 는 서버를 모두 강제로 끈 뒤 다시 띄운다. 서버는 하던 일을 마무리하지 못한다.
// 끄는 일은 서버마다 0.1초 남짓 걸린다. 한 대가 꺼지는 동안 다른 서버가 일을 이어받지 않게 한꺼번에 끈다.
func (s *stack) crashApps(ctx context.Context) (*startFailure, error) {
	errs := make([]error, len(s.apps))
	var wg sync.WaitGroup
	for i, a := range s.apps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = s.dc.ContainerKill(ctx, a.id)
		}()
	}
	wg.Wait()
	for i, a := range s.apps {
		if errs[i] == nil {
			continue
		}
		// 이미 꺼져 있는 서버는 끌 수 없다고 Docker 가 오류를 준다. 그것은 끄려던 대로 된 것이다.
		if c, ierr := s.dc.ContainerInspect(ctx, a.id); ierr == nil && !c.State.Running {
			continue
		}
		return nil, fmt.Errorf("서버를 강제로 끄지 못했습니다: %w", errs[i])
	}
	for _, a := range s.apps {
		if err := s.dc.ContainerStart(ctx, a.id); err != nil {
			return nil, fmt.Errorf("서버를 다시 시작하지 못했습니다: %w", err)
		}
	}
	if err := s.refreshAppAddrs(ctx); err != nil {
		return nil, err
	}
	_, fail, err := s.waitHealthy(ctx)
	return fail, err
}

func (s *stack) tailLogs(ctx context.Context, a instance) string {
	logs, err := s.dc.ContainerLogs(ctx, a.id, 15)
	if err != nil {
		return ""
	}
	return strings.TrimRight(logs, "\n")
}

// removeAll 은 서버와 부품을 지운다. 단계마다 불러서 다음 단계가 빈 상태에서 시작하게 한다.
func (s *stack) removeAll(ctx context.Context) {
	for _, a := range s.apps {
		_ = s.dc.ContainerRemove(ctx, a.id)
	}
	for _, p := range s.parts {
		_ = s.dc.ContainerRemove(ctx, p.id)
	}
	s.apps, s.parts = nil, nil
}

func (s *stack) close(ctx context.Context) {
	s.removeAll(ctx)
	if s.selfID != "" {
		_ = s.dc.NetworkDisconnect(ctx, s.netID, s.selfID)
	}
	_ = s.dc.NetworkRemove(ctx, s.netID)
}

// liveEnv 는 부하 구간 밖에서 문제가 서버를 다룰 때 쓰는 통로다.
type liveEnv struct {
	st      *stack
	hc      *http.Client
	timeout time.Duration
	base    time.Time     // 채점 구간이 시작한 시각. 그 전에는 비어 있고, 응답에 시각을 채우지 않는다
	turn    atomic.Uint64 // Do 로 보낸 요청의 차례. 서버를 정하지 않은 요청을 번갈아 보내는 데 쓴다

	mu    sync.Mutex
	infra error // 서버를 껐다 켜는 일이 Docker 쪽에서 실패했을 때의 오류. 서버의 잘못이 아니다
}

// broke 는 서버가 아니라 채점 환경(Docker) 쪽에서 난 오류를 적어 둔다. 단계를 판정하지 않고 채점을 멈추는 데 쓴다.
func (e *liveEnv) broke(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.infra == nil {
		e.infra = err
	}
}

// infraErr 는 broke 로 적어 둔 오류다. 없으면 nil 이다.
func (e *liveEnv) infraErr() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.infra
}

// stamped 는 요청을 보내고, 채점 구간이 시작한 뒤라면 응답에 보낸 시각과 받은 시각을 채운다.
func (e *liveEnv) stamped(ctx context.Context, target string, r problem.Request) problem.Response {
	if e.base.IsZero() {
		return send(ctx, e.hc, target, r, e.timeout)
	}
	sentAt := time.Since(e.base)
	resp := send(ctx, e.hc, target, r, e.timeout)
	resp.SentAt, resp.DoneAt = sentAt, time.Since(e.base)
	return resp
}

func (e *liveEnv) Instances() int { return len(e.st.apps) }

// Do 는 요청 하나를 보낸다. 서버를 정하지 않은 요청(Instance 가 -1)은 부를 때마다 서버를 번갈아 고른다.
// 한 건씩 이어서 보내는 확인 요청이 서버 한 대로만 몰리지 않고, "앞 요청은 이 서버, 뒤 요청은 저 서버"인 경우도 나온다.
func (e *liveEnv) Do(ctx context.Context, r problem.Request) problem.Response {
	targets := e.st.targets()
	return e.stamped(ctx, targets[e.pick(r.Instance, len(targets))], r)
}

// pick 은 Do 로 보내는 요청이 갈 서버의 번호다. n 은 서버 수다.
func (e *liveEnv) pick(instance, n int) int {
	seq := int((e.turn.Add(1) - 1) % uint64(n))
	return pickTarget(instance, seq, n)
}

func (e *liveEnv) DoAll(ctx context.Context, rs []problem.Request) []problem.Response {
	out := make([]problem.Response, len(rs))
	targets := e.st.targets()
	// 서버를 정하지 않은 요청은 순서대로 서버를 번갈아 간다. 요청이 하나뿐이면 Do 처럼 부를 때마다 다음 서버로 간다.
	// 한 건짜리 조회를 되풀이하는 확인이 늘 같은 서버로만 가지 않게 한다.
	base := 0
	if len(rs) == 1 {
		base = int((e.turn.Add(1) - 1) % uint64(len(targets)))
	}
	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)
	for w := 0; w < problem.VerifyWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= len(rs) {
					return
				}
				if ctx.Err() != nil {
					out[i] = problem.Response{Err: ctx.Err()}
					continue
				}
				out[i] = e.stamped(ctx, targets[pickTarget(rs[i].Instance, base+i, len(targets))], rs[i])
			}
		}()
	}
	wg.Wait()
	return out
}

// RestartApp 과 CrashApp 이 돌려주는 오류는 두 가지다. 서버가 다시 준비되지 않았다면 서버의 잘못이고, 문제가 그것을
// 규칙 위반으로 적는다. Docker 가 컨테이너를 멈추거나 띄우지 못했다면 서버의 잘못이 아니다. 그때는 오류를 적어 두고
// (broke), 단계를 판정하지 않는다(runLevel).
func (e *liveEnv) RestartApp(ctx context.Context) error {
	e.hc.CloseIdleConnections()
	fail, err := e.st.restartApps(ctx)
	if err != nil {
		e.broke(err)
		return err
	}
	if fail != nil {
		return errors.New(fail.reason)
	}
	return nil
}

func (e *liveEnv) CrashApp(ctx context.Context) error {
	e.hc.CloseIdleConnections()
	fail, err := e.st.crashApps(ctx)
	if err != nil {
		e.broke(err)
		return err
	}
	if fail != nil {
		return errors.New(fail.reason)
	}
	return nil
}
