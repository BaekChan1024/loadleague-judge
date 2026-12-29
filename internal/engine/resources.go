package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"loadleague/internal/docker"
)

// 자원 제한은 Docker 가 컨테이너에 건다. 채점기는 제한을 건 뒤 Docker 에 다시 물어 문제에 적힌 값과 같은지
// 확인하고, 부하 구간 동안 컨테이너가 실제로 쓴 CPU 와 메모리를 결과 파일에 남긴다.

// checkLimitSupport 는 Docker 가 CPU 와 메모리 제한을 걸 수 있는지 본다. 걸 수 없으면 제한을 줘도 무시되어
// 서버가 PC 의 자원을 다 쓰게 되므로 채점하지 않는다.
func checkLimitSupport(info docker.Info) error {
	if !info.CPUCfsQuota || !info.MemoryLimit {
		return errors.New("이 PC 의 Docker 는 CPU·메모리 제한을 걸 수 없습니다. 제한 없이 잰 결과는 쓸 수 없어 채점하지 않습니다.")
	}
	return nil
}

// appliedCPUs 는 Docker 가 건 CPU 제한을 CPU 개수로 돌려준다. --cpus 로 걸면 NanoCpus 에,
// --cpu-quota 로 걸면 CpuQuota/CpuPeriod 에 들어 있다. 제한이 없으면 0 이다.
func appliedCPUs(hc docker.HostConfig) float64 {
	if hc.NanoCPUs > 0 {
		return float64(hc.NanoCPUs) / 1e9
	}
	if hc.CPUQuota > 0 && hc.CPUPeriod > 0 {
		return float64(hc.CPUQuota) / float64(hc.CPUPeriod)
	}
	return 0
}

// checkApplied 는 Docker 가 컨테이너에 건 제한이 문제에 적힌 것과 같은지 본다. 스왑은 메모리 제한과 같아야
// 한다(스왑을 쓰지 못한다). 같으면 건 값을 돌려준다.
func checkApplied(container string, hc docker.HostConfig, wantCPUs float64, wantMemoryMB int) (float64, int, error) {
	cpus := appliedCPUs(hc)
	if math.Abs(cpus-wantCPUs) > 1e-6 || hc.Memory != int64(wantMemoryMB)<<20 || hc.MemorySwap != hc.Memory {
		return 0, 0, fmt.Errorf("Docker 가 자원 제한을 문제에 적힌 대로 걸지 않았습니다(%s: CPU %s개, 메모리 %sMB). 채점하지 않습니다.",
			container, trimFloat(cpus), trimFloat(float64(hc.Memory)/(1<<20)))
	}
	return cpus, int(hc.Memory >> 20), nil
}

// statPoint 는 컨테이너 하나의 사용량을 한 번 읽은 값이다. 읽지 못한 값은 nil 이다.
type statPoint struct {
	read      time.Time
	cpu       *uint64  // 누적 CPU 시간(나노초)
	throttled *uint64  // 제한에 걸려 기다린 누적 시간(나노초)
	memory    *float64 // 쓰고 있는 메모리(바이트). 다시 읽어 올 수 있는 파일 캐시는 뺀다
}

func pointOf(s docker.Stats) statPoint {
	if s.Read.IsZero() || s.Read.Year() < 2000 {
		// 꺼진 컨테이너는 빈 값을 준다.
		return statPoint{}
	}
	return statPoint{
		read:      s.Read,
		cpu:       s.CPUStats.CPUUsage.TotalUsage,
		throttled: s.CPUStats.ThrottlingData.ThrottledTime,
		memory:    workingSet(s.MemoryStats.Usage, s.MemoryStats.Stats),
	}
}

// workingSet 은 메모리 사용량에서 파일 캐시를 뺀다. docker stats 가 보여 주는 값과 같은 계산이다.
// cgroup v2 에서는 inactive_file 을, cgroup v1 에서는 cache 를 뺀다. cache 는 v1 에만 있다.
func workingSet(usage *uint64, stats map[string]uint64) *float64 {
	if usage == nil {
		return nil
	}
	var cache uint64
	if v, ok := stats["cache"]; ok {
		cache = v
	} else {
		cache = stats["inactive_file"]
	}
	v := 0.0
	if *usage > cache {
		v = float64(*usage - cache)
	}
	return &v
}

// use 는 컨테이너 하나가 부하 구간 동안 쓴 자원이다. 재지 못한 값은 nil 이다.
type use struct {
	cpuAvg      *float64 // CPU 개수
	throttledMs *int64
	memoryPeak  *float64 // MB
}

// usageBetween 은 부하 직전에 읽은 값과 구간 안에서 마지막으로 읽은 값, 그리고 구간 중에 읽은 메모리의 최댓값으로
// 사용량을 낸다. cgroup v2 에는 메모리의 최댓값이 없어서 구간 중에 1초마다 읽어 그중 큰 값을 쓴다.
func usageBetween(begin, end statPoint, peakDuring *float64) use {
	var u use
	if elapsed := end.read.Sub(begin.read); !begin.read.IsZero() && !end.read.IsZero() && elapsed > 0 {
		if begin.cpu != nil && end.cpu != nil && *end.cpu >= *begin.cpu {
			v := math.Round(float64(*end.cpu-*begin.cpu)/float64(elapsed)*100) / 100
			u.cpuAvg = &v
		}
		if begin.throttled != nil && end.throttled != nil && *end.throttled >= *begin.throttled {
			v := int64(math.Round(float64(*end.throttled-*begin.throttled) / 1e6))
			u.throttledMs = &v
		}
	}
	peak := maxOf(maxOf(peakDuring, begin.memory), end.memory)
	if peak != nil {
		v := math.Round(*peak/(1<<20)*10) / 10
		u.memoryPeak = &v
	}
	return u
}

func maxOf(a, b *float64) *float64 {
	switch {
	case a == nil:
		return b
	case b == nil || *a >= *b:
		return a
	}
	return b
}

const statsTimeout = 3 * time.Second

// meterInterval 은 부하 구간 중에 사용량을 읽는 간격이다. 테스트에서 줄인다.
var meterInterval = time.Second

// meter 는 부하 구간 동안 컨테이너의 사용량을 읽는다. 부하를 만드는 쪽과 따로 도는 고루틴에서
// Docker 소켓에 요청을 보낼 뿐이라, 요청을 보내는 시각에는 끼어들지 않는다.
type meter struct {
	dc    *docker.Client
	ids   []string
	begin []statPoint
	quit  context.CancelFunc

	mu    sync.Mutex
	ended bool        // 부하가 끝났다. 그 뒤에 읽힌 값은 쓰지 않는다
	last  []statPoint // 구간 안에서 마지막으로 읽은 값
	peaks []*float64  // 바이트
}

// startMeter 는 부하 직전의 값을 읽고, 구간 중에 1초마다 컨테이너마다 따로 읽기 시작한다.
func startMeter(ctx context.Context, dc *docker.Client, ids []string) *meter {
	ctx, quit := context.WithCancel(ctx)
	m := &meter{dc: dc, ids: ids, quit: quit, last: make([]statPoint, len(ids)), peaks: make([]*float64, len(ids))}
	m.begin = m.readAll(ctx)
	for i, id := range ids {
		go m.watch(ctx, i, id)
	}
	return m
}

func (m *meter) watch(ctx context.Context, i int, id string) {
	t := time.NewTicker(meterInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		p := m.read(ctx, id)
		m.mu.Lock()
		if !m.ended && !p.read.IsZero() {
			m.last[i] = p
			m.peaks[i] = maxOf(m.peaks[i], p.memory)
		}
		m.mu.Unlock()
	}
}

// finish 는 읽기를 멈추고, 부하 직전부터 구간 안에서 마지막으로 읽은 값까지의 사용량을 낸다. ids 와 같은 순서다.
//
// 아무것도 기다리지 않는다. Docker 에 따라 한 번 읽는 데 1초쯤 걸리고 값도 요청한 지 1초 뒤의 것이라, 여기서 새로 읽으면
// 두 가지가 어긋난다. 부하가 끝난 뒤의 한가한 시간이 평균에 섞이고, 상태 확인(Verify)이 그만큼 늦게 시작한다.
// 부하가 끝나는 순간에 서버를 강제로 끄는 문제에서는 그 틈에 서버가 하던 일을 다 마쳐 버린다.
func (m *meter) finish() []use {
	m.quit()
	out := make([]use, len(m.ids))
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ended = true
	for i := range m.ids {
		out[i] = usageBetween(m.begin[i], m.last[i], m.peaks[i])
	}
	return out
}

// readAll 은 컨테이너들을 한꺼번에 읽는다. 읽는 시각이 컨테이너마다 벌어지지 않게 동시에 보낸다.
func (m *meter) readAll(ctx context.Context) []statPoint {
	out := make([]statPoint, len(m.ids))
	var wg sync.WaitGroup
	for i, id := range m.ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = m.read(ctx, id)
		}()
	}
	wg.Wait()
	return out
}

// read 는 실패해도 빈 값을 돌려줄 뿐이다. 사용량을 못 읽었다고 단계를 떨어뜨리지 않는다.
func (m *meter) read(ctx context.Context, id string) statPoint {
	ctx, cancel := context.WithTimeout(ctx, statsTimeout)
	defer cancel()
	s, err := m.dc.ContainerStats(ctx, id)
	if err != nil {
		return statPoint{}
	}
	return pointOf(s)
}

// levelResources 는 컨테이너마다 낸 사용량을 결과 파일의 모양으로 바꾼다. uses 는 서버들, 부품들 순서다.
func levelResources(apps int, parts []string, uses []use) *LevelResources {
	r := &LevelResources{App: []InstanceUse{}, Parts: []PartUse{}}
	for i := 0; i < apps && i < len(uses); i++ {
		u := uses[i]
		r.App = append(r.App, InstanceUse{Instance: i + 1, CPUAvg: u.cpuAvg, CPUThrottledMs: u.throttledMs, MemoryPeakMB: u.memoryPeak})
	}
	for j, name := range parts {
		if apps+j >= len(uses) {
			break
		}
		u := uses[apps+j]
		r.Parts = append(r.Parts, PartUse{Name: name, CPUAvg: u.cpuAvg, CPUThrottledMs: u.throttledMs, MemoryPeakMB: u.memoryPeak})
	}
	return r
}

// printResources 는 서버(여러 대면 CPU 를 가장 많이 쓴 서버)와 부품마다 쓴 자원을 제한과 함께 한 줄씩 적는다.
func printResources(out io.Writer, lim Limits, r *LevelResources) {
	if r == nil {
		return
	}
	if len(r.App) > 0 {
		busiest := 0
		for i, a := range r.App {
			if a.CPUAvg != nil && (r.App[busiest].CPUAvg == nil || *a.CPUAvg > *r.App[busiest].CPUAvg) {
				busiest = i
			}
		}
		label := "서버"
		if len(r.App) > 1 {
			label = "가장 많이 쓴 서버"
		}
		a := r.App[busiest]
		fmt.Fprintf(out, "  자원(%s): %s\n", label, useText(a.CPUAvg, a.MemoryPeakMB, lim.App.CPUs, lim.App.MemoryMB))
	}
	for _, p := range r.Parts {
		var cpus float64
		var memoryMB int
		for _, l := range lim.Parts {
			if l.Name == p.Name {
				cpus, memoryMB = l.CPUs, l.MemoryMB
			}
		}
		fmt.Fprintf(out, "  자원(%s): %s\n", p.Name, useText(p.CPUAvg, p.MemoryPeakMB, cpus, memoryMB))
	}
}

func useText(cpuAvg, memoryPeak *float64, cpus float64, memoryMB int) string {
	cpu, mem := "-", "-"
	if cpuAvg != nil {
		cpu = trimFloat(*cpuAvg) + "개"
	}
	if memoryPeak != nil {
		mem = fmt.Sprintf("%.0fMB", math.Round(*memoryPeak))
	}
	return fmt.Sprintf("CPU 평균 %s / 제한 %s개, 메모리 최대 %s / 제한 %dMB", cpu, trimFloat(cpus), mem, memoryMB)
}
