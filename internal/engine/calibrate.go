package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"loadleague/internal/docker"
)

// 같은 "CPU 1개"라도 PC 마다 빠르기가 다르다. 채점기는 채점 전에 기준 서버(채점기 이미지의 reference 명령)를 CPU 1개로 띄워
// 요청 하나에 CPU 시간이 얼마나 드는지 재고, 기준보다 빠른 PC 에서는 그만큼 CPU 제한을 줄여서 서버를 띄운다.
//
// 기준 서버는 스레드 하나로 돌고 요청을 하나씩 받는다. 여러 스레드로 돌리면 PC 의 코어 수에 따라 CPU 를 더 쓰게 되어, 재려는
// 것(코어 하나의 빠르기)에 다른 것이 섞인다.
//
// 잰 값은 걸린 시간이 아니라 CPU 시간이다. 요청을 하나씩 쉬지 않고 이어서 보내 기준 서버가 CPU 를 다 쓰게 하고, 구간 앞뒤의 누적
// CPU 시간 차이를 끝난 요청 수로 나눈다.
//
// 채점이 끝나면 한 번 더 잰다. 처음 잰 값으로 CPU 제한을 정했으므로, 그 뒤에 PC 가 눈에 띄게 빨라졌다면(처음 잴 때 다른 프로그램이
// CPU 를 쓰고 있었다면) 서버는 받아야 할 것보다 많은 CPU 를 받은 것이다. 다시 잰 값으로 정했을 제한보다 15% 넘게 넉넉했으면 그
// 결과는 남기지 않는다.

const (
	// calibrationVersion 은 보정 방법의 버전이다. 기준 서버의 일, 재는 방법, 기준값 가운데 하나라도 바뀌면 올린다.
	calibrationVersion = 1

	// referenceCostMicros 는 기준 PC 에서 기준 서버가 요청 하나에 쓰는 CPU 시간(마이크로초)이다. 이 값보다 적게 드는 PC 가 기준보다
	// 빠른 PC 다. 기준 PC 는 문제의 단계를 정할 때 쓴 PC 다: Apple M1 Pro, Docker Desktop. 2026-12-24 에 PC 가 한가할 때
	// 여섯 번 재서 1,053~1,100, 다른 작업이 조금 돌 때 1,150 안팎이었다. 그 사이의 값으로 잡았다.
	referenceCostMicros = 1100

	// sameSpeedBand 는 기준과 같은 빠르기로 보는 폭이다. 같은 PC 에서도 잴 때마다 몇 % 는 달라지므로, 빠르기가 1.05배 이하면
	// CPU 제한을 그대로 둔다.
	sameSpeedBand = 0.05

	refCPUs          = 1.0
	refMemoryMB      = 256
	refPort          = 8080
	refStartTimeout  = 30 * time.Second
	refWarmup        = time.Second
	refWindow        = 2 * time.Second
	refWindows       = 3    // 한 번에 재는 구간 수. 값이 흔들리면 같은 수만큼 더 잰다
	refConnections   = 1    // 요청을 하나씩 이어 보낸다. 여럿을 겹쳐 보내면 PC 의 코어 수가 값에 섞인다
	maxSpread        = 0.25 // (최대 - 최소) / 최소가 이보다 크면 흔들린 것으로 본다. 한가한 PC 에서도 구간마다 5~15% 는 달랐다
	maxSpeedup       = 0.15 // 끝난 뒤 다시 잰 값으로 정했을 CPU 제한이 건 제한보다 이 비율 넘게 작으면 결과를 남기지 않는다
	minFactor        = 0.25
	refRequestLimit  = 5 * time.Second
	refStatsDeadline = 5 * time.Second
)

// fastest 는 가장 작은 값이다. 다른 프로그램이 끼어들면 값은 커지기만 한다. 그래서 가장 작은 값이 이 PC 의 빠르기에 가장 가깝다.
func fastest(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	lo := v[0]
	for _, x := range v {
		lo = math.Min(lo, x)
	}
	return lo
}

// spread 는 (최대 - 최소) / 최소다.
func spread(v []float64) float64 {
	lo := fastest(v)
	if lo <= 0 {
		return math.Inf(1)
	}
	hi := v[0]
	for _, x := range v {
		hi = math.Max(hi, x)
	}
	return (hi - lo) / lo
}

func round2(v float64) float64 { return math.Round(v*100) / 100 }

// speedAndFactor 는 기준값과 이 PC 에서 잰 값으로 빠르기와 CPU 제한에 곱할 값을 낸다.
// 기준보다 느리거나 비슷하면(1.05배 이하) 제한을 그대로 둔다. 느린 PC 의 제한을 늘려 줄 수는 없다. 빨라도 0.25 아래로는 줄이지 않는다.
func speedAndFactor(referenceUs, hostUs float64) (speed, factor float64) {
	speed = round2(referenceUs / hostUs)
	if !fasterThanReference(speed) {
		return speed, 1
	}
	return speed, math.Max(minFactor, round2(1/speed))
}

// 빠르기는 소수 둘째 자리까지라서 100을 곱한 정수로 견준다.
func fasterThanReference(speed float64) bool {
	return int(math.Round(speed*100)) > int(math.Round((1+sameSpeedBand)*100))
}

func slowerThanReference(speed float64) bool {
	return int(math.Round(speed*100)) < int(math.Round((1-sameSpeedBand)*100))
}

// summarize 는 구간마다 잰 값으로 보정을 정한다. 처음 잰 값이 흔들렸으면 more 로 같은 수만큼 더 잰다. 이 PC 의 값은 잰 것 가운데
// 가장 작은 값이다. 잰 값들도 함께 돌려준다.
func summarize(first []float64, more func() ([]float64, error)) (Calibration, []float64, error) {
	samples := first
	if spread(samples) > maxSpread {
		extra, err := more()
		if err != nil {
			return Calibration{}, nil, err
		}
		samples = append(append([]float64(nil), first...), extra...)
	}
	host := math.Round(fastest(samples))
	speed, factor := speedAndFactor(referenceCostMicros, host)
	c := Calibration{
		Version:         calibrationVersion,
		ReferenceCostUs: referenceCostMicros,
		HostCostUs:      int(host),
		SamplesUs:       make([]int, len(samples)),
		Speed:           speed,
		Factor:          factor,
		Stable:          spread(samples) <= maxSpread,
	}
	for i, s := range samples {
		c.SamplesUs[i] = int(math.Round(s))
	}
	return c, samples, nil
}

// calibrationText 는 보정의 결과를 채점기 출력의 줄들로 적는다.
func calibrationText(c Calibration, samples []float64) []string {
	var lines []string
	switch {
	case c.Factor < 1:
		lines = append(lines, fmt.Sprintf("보정: 이 PC 는 기준보다 %.2f배 빠릅니다. CPU 제한을 %.2f배로 줄입니다.", c.Speed, c.Factor))
	case slowerThanReference(c.Speed):
		lines = append(lines, fmt.Sprintf("보정: 이 PC 는 기준보다 느립니다(%.2f배). CPU 제한을 그대로 둡니다.", c.Speed))
	default:
		lines = append(lines, fmt.Sprintf("보정: 이 PC 는 기준과 비슷한 빠르기입니다(%.2f배). CPU 제한을 그대로 둡니다.", c.Speed))
	}
	if !c.Stable {
		lines = append(lines, fmt.Sprintf("보정: 잴 때마다 값이 달랐습니다(최대 %.0f%% 차이). PC 에서 다른 작업을 멈추면 더 정확합니다.", spread(samples)*100))
	}
	return lines
}

// tooGenerous 는 건 CPU 제한이, 채점이 끝난 뒤 다시 잰 값으로 정했을 제한보다 눈에 띄게 넉넉했는지 본다. 그렇다면 처음 잴 때 PC 가
// 제 빠르기를 내지 못한 것이다. 처음에도 끝에도 기준보다 빠르지 않았다면 제한은 어차피 그대로라서 해당하지 않는다.
func tooGenerous(factor float64, againUs int) bool {
	_, again := speedAndFactor(referenceCostMicros, float64(againUs))
	return again < factor*(1-maxSpeedup)
}

// slowedDown 은 반대로 채점하는 동안 PC 가 눈에 띄게 느려졌는지 본다. 서버가 손해를 본 쪽이라 결과는 그대로 남긴다.
func slowedDown(firstUs, againUs int) bool {
	return float64(firstUs) < float64(againUs)*(1-maxSpeedup)
}

// reference 는 띄워 둔 기준 서버다.
type reference struct {
	id   string
	base string
	hc   *http.Client
	seed atomic.Int64
}

// startReference 는 기준 서버를 띄우고 잠깐 데운다. 돌려준 함수는 기준 서버를 지운다.
func (s *stack) startReference(ctx context.Context) (*reference, func(), error) {
	if s.selfID == "" {
		return nil, nil, errors.New("채점기 컨테이너를 찾지 못했습니다")
	}
	self, err := s.dc.ContainerInspect(ctx, s.selfID)
	if err != nil {
		return nil, nil, err
	}
	name := fmt.Sprintf("ll-%s-reference", s.runID)
	id, err := s.dc.ContainerCreate(ctx, docker.ContainerSpec{
		Name:        name,
		Image:       self.Image,
		Cmd:         []string{"reference"},
		Labels:      s.labels(),
		Network:     s.netName,
		Aliases:     []string{"reference"},
		NanoCPUs:    int64(refCPUs * 1e9),
		MemoryBytes: int64(refMemoryMB) << 20,
		PidsLimit:   4096,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("기준 서버 컨테이너를 만들지 못했습니다: %w", err)
	}
	ref := &reference{id: id, hc: &http.Client{
		Timeout:   refRequestLimit,
		Transport: &http.Transport{MaxIdleConnsPerHost: refConnections, DisableCompression: true},
	}}
	stop := func() {
		ref.hc.CloseIdleConnections()
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = s.dc.ContainerRemove(cctx, id)
	}
	if _, _, err := s.checkLimits(ctx, id, name, refCPUs, refMemoryMB); err != nil {
		stop()
		return nil, nil, err
	}
	if err := s.dc.ContainerStart(ctx, id); err != nil {
		stop()
		return nil, nil, fmt.Errorf("기준 서버 컨테이너를 시작하지 못했습니다: %w", err)
	}
	c, err := s.dc.ContainerInspect(ctx, id)
	if err != nil {
		stop()
		return nil, nil, err
	}
	ref.base = fmt.Sprintf("http://%s:%d", c.NetworkSettings.Networks[s.netName].IPAddress, refPort)
	deadline := time.Now().Add(refStartTimeout)
	for !healthOK(ctx, ref.hc, ref.base+"/health") {
		if err := ctx.Err(); err != nil {
			stop()
			return nil, nil, err
		}
		if time.Now().After(deadline) {
			stop()
			return nil, nil, fmt.Errorf("기준 서버가 %d초 안에 준비되지 않았습니다", int(refStartTimeout.Seconds()))
		}
		time.Sleep(200 * time.Millisecond)
	}
	closedLoop(ctx, ref.hc, ref.base, refWarmup, &ref.seed)
	return ref, stop, nil
}

// costs 는 구간 n 개를 이어서 재고, 구간마다 요청 하나에 든 CPU 시간(마이크로초)을 낸다.
func (s *stack) costs(ctx context.Context, ref *reference, n int) ([]float64, error) {
	out := make([]float64, 0, n)
	for i := 0; i < n; i++ {
		cost, err := s.window(ctx, ref)
		if err != nil {
			return nil, err
		}
		out = append(out, cost)
	}
	return out, nil
}

// calibrate 는 기준 서버를 띄워 이 PC 의 빠르기를 재고, 끝나면 기준 서버를 지운다.
func (s *stack) calibrate(ctx context.Context) (Calibration, []float64, error) {
	ref, stop, err := s.startReference(ctx)
	if err != nil {
		return Calibration{}, nil, err
	}
	defer stop()
	first, err := s.costs(ctx, ref, refWindows)
	if err != nil {
		return Calibration{}, nil, err
	}
	return summarize(first, func() ([]float64, error) { return s.costs(ctx, ref, refWindows) })
}

// recheck 는 채점이 끝난 뒤 같은 방법으로 한 번 더 재서, 가장 작은 값(마이크로초)을 낸다.
func (s *stack) recheck(ctx context.Context) (int, error) {
	ref, stop, err := s.startReference(ctx)
	if err != nil {
		return 0, err
	}
	defer stop()
	costs, err := s.costs(ctx, ref, refWindows)
	if err != nil {
		return 0, err
	}
	return int(math.Round(fastest(costs))), nil
}

// window 는 한 구간 동안 요청을 쉬지 않고 이어 보내고, 요청 하나에 든 CPU 시간(마이크로초)을 낸다.
// 구간이 끝나면 새 요청을 보내지 않고 보낸 요청이 다 끝나기를 기다린 뒤에 사용량을 읽는다. 그래서 앞뒤로 읽은 사용량의 차이에는
// 센 요청의 일만 들어 있다.
func (s *stack) window(ctx context.Context, ref *reference) (float64, error) {
	before, err := s.cpuUsage(ctx, ref.id)
	if err != nil {
		return 0, err
	}
	done := closedLoop(ctx, ref.hc, ref.base, refWindow, &ref.seed)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	after, err := s.cpuUsage(ctx, ref.id)
	if err != nil {
		return 0, err
	}
	if done == 0 {
		return 0, errors.New("기준 서버가 요청을 하나도 끝내지 못했습니다")
	}
	if after <= before {
		return 0, errors.New("기준 서버의 사용량을 읽지 못했습니다")
	}
	return float64(after-before) / float64(done) / 1e3, nil
}

func (s *stack) cpuUsage(ctx context.Context, id string) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, refStatsDeadline)
	defer cancel()
	st, err := s.dc.ContainerStats(ctx, id)
	if err != nil {
		return 0, fmt.Errorf("기준 서버의 사용량을 읽지 못했습니다: %w", err)
	}
	if st.CPUStats.CPUUsage.TotalUsage == nil {
		return 0, errors.New("기준 서버의 사용량을 읽지 못했습니다")
	}
	return *st.CPUStats.CPUUsage.TotalUsage, nil
}

// closedLoop 는 연결 refConnections 개로 d 동안 /work 요청을 쉬지 않고 이어 보내고, 200 으로 끝난 요청 수를 돌려준다.
func closedLoop(ctx context.Context, hc *http.Client, base string, d time.Duration, seed *atomic.Int64) int {
	var (
		wg   sync.WaitGroup
		done atomic.Int64
	)
	stop := time.Now().Add(d)
	for w := 0; w < refConnections; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stop) && ctx.Err() == nil {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/work?seed=%d", base, seed.Add(1)), nil)
				if err != nil {
					return
				}
				resp, err := hc.Do(req)
				if err != nil {
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					done.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	return int(done.Load())
}
