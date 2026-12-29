package engine

import (
	"errors"
	"math"
	"strings"
	"testing"

	"loadleague/internal/docker"
)

func TestSpeedAndFactor(t *testing.T) {
	for _, c := range []struct {
		ref, host     float64
		speed, factor float64
	}{
		{1100, 846, 1.3, 0.77},   // 빠르다: 1/1.3 = 0.769 → 0.77
		{1100, 1100, 1, 1},       // 같다
		{1100, 1150, 0.96, 1},    // 비슷하다
		{1100, 1060, 1.04, 1},    // 비슷하다: 잴 때마다 이만큼은 달라진다
		{1100, 1048, 1.05, 1},    // 1.05배까지는 그대로 둔다
		{1100, 1038, 1.06, 0.94}, // 그보다 빠르면 줄인다
		{1100, 1700, 0.65, 1},    // 느리다: 늘려 줄 수 없다
		{1100, 226, 4.87, 0.25},  // 아주 빠르다: 0.21 → 0.25 아래로는 줄이지 않는다
		{1100, 275, 4, 0.25},     // 1/4 = 0.25 그대로
		{1100, 550, 2, 0.5},
	} {
		speed, factor := speedAndFactor(c.ref, c.host)
		if speed != c.speed || factor != c.factor {
			t.Errorf("speedAndFactor(%v, %v) = %v, %v; %v, %v 여야 한다", c.ref, c.host, speed, factor, c.speed, c.factor)
		}
	}
	// 기준보다 5% 넘게 느려야 느린 PC 다.
	for speed, want := range map[float64]bool{0.94: true, 0.95: false, 1: false, 1.05: false, 0.63: true} {
		if slowerThanReference(speed) != want {
			t.Errorf("slowerThanReference(%v) = %v", speed, !want)
		}
	}
}

func TestFastestAndSpread(t *testing.T) {
	if m := fastest([]float64{1210, 1198, 1203}); m != 1198 {
		t.Errorf("fastest = %v", m)
	}
	if m := fastest(nil); m != 0 {
		t.Errorf("빈 값의 fastest = %v", m)
	}
	if s := spread([]float64{100, 105, 120}); math.Abs(s-0.2) > 1e-9 {
		t.Errorf("spread = %v", s)
	}
	if s := spread([]float64{0, 0, 0}); !math.IsInf(s, 1) {
		t.Errorf("가장 작은 값이 0 이면 흔들린 것으로 본다: %v", s)
	}
}

func TestSummarizeMeasuresMoreOnlyWhenTheValuesSpread(t *testing.T) {
	calls := 0
	more := func() ([]float64, error) { calls++; return []float64{853, 855, 857}, nil }

	c, samples, err := summarize([]float64{846, 852, 863}, more)
	if err != nil || calls != 0 {
		t.Fatalf("흔들리지 않았으면 더 재지 않는다: calls=%d err=%v", calls, err)
	}
	// 이 PC 의 값은 가장 작은 값이다. 다른 프로그램이 끼어들면 값은 커지기만 한다.
	if c.HostCostUs != 846 || !c.Stable || c.Speed != 1.3 || c.Factor != 0.77 || len(c.SamplesUs) != 3 || len(samples) != 3 ||
		c.Version != 1 || c.ReferenceCostUs != 1100 || c.RecheckCostUs != 0 {
		t.Errorf("%+v", c)
	}

	// 846 ~ 2540: 세 배 가까이 벌어져 세 번 더 잰다. 여섯 값 가운데 가장 작은 846 을 쓴다.
	c, samples, err = summarize([]float64{2540, 846, 1968}, more)
	if err != nil || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
	if c.HostCostUs != 846 || len(c.SamplesUs) != 6 || len(samples) != 6 || c.Stable {
		t.Errorf("%+v", c)
	}

	// 더 잰 값까지 모아도 벌어져 있으면 흔들린 것이다. (1110-853)/853 = 30%.
	c, _, _ = summarize([]float64{870, 1110, 880}, more)
	if c.Stable {
		t.Errorf("%+v", c)
	}
	// (1055-846)/846 = 24.7% 는 안정이다. 한가한 PC 에서도 구간마다 5~15% 는 다르다.
	c, _, _ = summarize([]float64{846, 1055, 860}, more)
	if !c.Stable || calls != 2 {
		t.Errorf("calls=%d %+v", calls, c)
	}

	if _, _, err := summarize([]float64{1, 2, 9}, func() ([]float64, error) { return nil, errors.New("x") }); err == nil {
		t.Error("더 재다가 실패하면 실패다")
	}
}

// 채점이 끝난 뒤 다시 잰 값으로 정했을 CPU 제한이 건 제한보다 15% 넘게 작으면, 서버가 CPU 를 더 받은 것이다.
func TestTooGenerous(t *testing.T) {
	for _, c := range []struct {
		firstUs, againUs int
		want             bool
	}{
		{846, 846, false},
		{846, 822, false},   // 0.77 → 0.75
		{846, 730, false},   // 0.77 → 0.66: 0.77 × 0.85 = 0.6545 보다 크다
		{846, 714, true},    // 0.77 → 0.65
		{2200, 846, true},   // 처음 잴 때 다른 프로그램이 CPU 를 쓰고 있어서 제한을 그대로 뒀다. 실제로는 0.77 을 걸었어야 했다
		{1300, 1090, false}, // 처음에도 끝에도 기준보다 빠르지 않았다. 제한은 어차피 그대로다
		{1300, 987, false},  // 1 → 0.90
		{1130, 917, true},   // 1 → 0.83
		{846, 1230, false},  // 느려진 쪽은 서버가 손해를 본 것이다
	} {
		_, factor := speedAndFactor(referenceCostMicros, float64(c.firstUs))
		if got := tooGenerous(factor, c.againUs); got != c.want {
			t.Errorf("처음 %d(곱한 값 %v), 다시 %d: %v", c.firstUs, factor, c.againUs, got)
		}
	}
}

func TestSlowedDown(t *testing.T) {
	for _, c := range []struct {
		firstUs, againUs int
		want             bool
	}{
		{1100, 1100, false},
		{1100, 1230, false},
		{1190, 1400, false}, // 1400 × 0.85 = 1190
		{1190, 1401, true},
		{1100, 2765, true},
		{1300, 1090, false},
	} {
		if got := slowedDown(c.firstUs, c.againUs); got != c.want {
			t.Errorf("처음 %d, 다시 %d: %v", c.firstUs, c.againUs, got)
		}
	}
}

func TestCalibrationText(t *testing.T) {
	for _, c := range []struct {
		cal     Calibration
		samples []float64
		want    string
	}{
		{Calibration{Speed: 1.3, Factor: 0.77, Stable: true}, nil,
			"보정: 이 PC 는 기준보다 1.30배 빠릅니다. CPU 제한을 0.77배로 줄입니다."},
		{Calibration{Speed: 0.85, Factor: 1, Stable: true}, nil,
			"보정: 이 PC 는 기준보다 느립니다(0.85배). CPU 제한을 그대로 둡니다."},
		{Calibration{Speed: 1, Factor: 1, Stable: true}, nil,
			"보정: 이 PC 는 기준과 비슷한 빠르기입니다(1.00배). CPU 제한을 그대로 둡니다."},
		{Calibration{Speed: 0.97, Factor: 1, Stable: true}, nil,
			"보정: 이 PC 는 기준과 비슷한 빠르기입니다(0.97배). CPU 제한을 그대로 둡니다."},
		{Calibration{Speed: 1.05, Factor: 1, Stable: true}, nil,
			"보정: 이 PC 는 기준과 비슷한 빠르기입니다(1.05배). CPU 제한을 그대로 둡니다."},
		{Calibration{Speed: 1.3, Factor: 0.77}, []float64{1400, 1500, 1500, 1500, 1500, 1652},
			"보정: 이 PC 는 기준보다 1.30배 빠릅니다. CPU 제한을 0.77배로 줄입니다.\n" +
				"보정: 잴 때마다 값이 달랐습니다(최대 18% 차이). PC 에서 다른 작업을 멈추면 더 정확합니다."},
	} {
		if got := strings.Join(calibrationText(c.cal, c.samples), "\n"); got != c.want {
			t.Errorf("\n%s\n%s", got, c.want)
		}
	}
}

func TestCPUTextShowsTheScaledLimit(t *testing.T) {
	if got := cpuText(1, 0.77); got != "1개 → 0.77개" {
		t.Error(got)
	}
	if got := cpuText(0.5, 0.77); got != "0.5개 → 0.39개" {
		t.Error(got)
	}
	if got := cpuText(0.5, 1); got != "0.5개" {
		t.Error(got)
	}
}

// 보정으로 줄인 CPU 를 건다. Docker 가 건 값은 줄인 값과 같아야 하고, 문제에 적힌 값 그대로면 다르다.
func TestScaledLimitIsWhatIsAppliedAndChecked(t *testing.T) {
	s := &stack{factor: 0.77}
	for _, problemCPUs := range []float64{1, 0.5} {
		want := s.cpus(problemCPUs)
		hc := docker.HostConfig{NanoCPUs: nanoCPUs(want), Memory: 256 << 20, MemorySwap: 256 << 20}
		cpus, _, err := checkApplied("ll-x-app-1", hc, want, 256)
		if err != nil || math.Abs(cpus-problemCPUs*0.77) > 1e-9 {
			t.Errorf("%v: cpus=%v err=%v", problemCPUs, cpus, err)
		}
		unscaled := docker.HostConfig{NanoCPUs: nanoCPUs(problemCPUs), Memory: 256 << 20, MemorySwap: 256 << 20}
		if _, _, err := checkApplied("ll-x-app-1", unscaled, want, 256); err == nil {
			t.Errorf("%v: 줄이지 않은 제한을 받아들였다", problemCPUs)
		}
	}
	if got := nanoCPUs(0.5 * 0.77); got != 385_000_000 {
		t.Errorf("nanoCPUs = %d", got)
	}
	if (&stack{factor: 1}).cpus(0.5) != 0.5 {
		t.Error("보정이 1 이면 그대로다")
	}
}
