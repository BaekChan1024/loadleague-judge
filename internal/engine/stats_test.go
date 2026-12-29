package engine

import (
	"strings"
	"testing"
	"time"

	"loadleague/internal/problem"
)

func TestPercentilePicksARealValue(t *testing.T) {
	var v []time.Duration
	for i := 1; i <= 100; i++ {
		v = append(v, time.Duration(i)*time.Millisecond)
	}
	for p, want := range map[float64]time.Duration{50: 50 * time.Millisecond, 90: 90 * time.Millisecond, 99: 99 * time.Millisecond, 100: 100 * time.Millisecond} {
		if got := percentile(v, p); got != want {
			t.Errorf("p%v = %v, %v 여야 한다", p, got, want)
		}
	}
	if got := percentile([]time.Duration{7 * time.Millisecond}, 99); got != 7*time.Millisecond {
		t.Errorf("값이 하나면 그 값이어야 한다: %v", got)
	}
	if got := percentile(nil, 99); got != 0 {
		t.Errorf("값이 없으면 0 이어야 한다: %v", got)
	}
}

func TestComputeStatsCountsAndTimeline(t *testing.T) {
	o := loadOutcome{planned: 6, samples: []sample{
		{intended: 0, latency: 10 * time.Millisecond, kind: kindOK},
		{intended: 100 * time.Millisecond, latency: 20 * time.Millisecond, kind: kindOK},
		{intended: 900 * time.Millisecond, latency: 2 * time.Second, kind: kindFailed, cause: causeTimeout},
		{intended: time.Second, latency: 30 * time.Millisecond, kind: kindViolated},
		{intended: 1500 * time.Millisecond, lag: 5 * time.Millisecond, kind: kindShed},
		{intended: 1900 * time.Millisecond, latency: 40 * time.Millisecond, kind: kindFailed, cause: causeServerError},
	}}
	st := computeStats(o, 2)

	if st.ok != 2 || st.failed != 2 || st.violated != 1 || st.shed != 1 || st.timeouts != 1 || st.serverErrors != 1 {
		t.Fatalf("건수가 틀리다: %+v", st)
	}
	if st.successRate != 2.0/6.0 {
		t.Fatalf("성공률은 성공 건수를 보내기로 한 건수로 나눈 값이다: %v", st.successRate)
	}
	// 보내지 못한 요청에는 응답 시간이 없으므로 5건으로 계산한다.
	if st.max != 2*time.Second || st.p50 != 30*time.Millisecond {
		t.Fatalf("응답 시간이 틀리다: p50=%v max=%v", st.p50, st.max)
	}
	if st.lagMax != 5*time.Millisecond {
		t.Fatalf("보내기 지연의 최댓값이 틀리다: %v", st.lagMax)
	}
	if len(st.timeline) != 2 || st.timeline[0].planned != 3 || st.timeline[0].ok != 2 || st.timeline[0].failed != 1 ||
		st.timeline[1].planned != 3 || st.timeline[1].ok != 0 || st.timeline[1].failed != 3 {
		t.Fatalf("초 단위 기록이 틀리다: %+v", st.timeline)
	}
}

func TestComputeStatsCountsUnhandledRequestsAgainstSuccess(t *testing.T) {
	// 채점이 중간에 멈춰 4건 중 2건만 다뤘다.
	o := loadOutcome{planned: 4, samples: []sample{{kind: kindOK}, {kind: kindOK}}}
	st := computeStats(o, 1)
	if st.successRate != 0.5 || st.handled != 2 {
		t.Fatalf("successRate=%v handled=%d", st.successRate, st.handled)
	}
}

var level = problem.Level{Level: 1, Rate: 100, DurationSec: 10, MinSuccessRate: 0.999, MaxP99Ms: 200}

func good() levelStats {
	return levelStats{planned: 1000, handled: 1000, ok: 1000, successRate: 1, p99: 50 * time.Millisecond, lagP99: time.Millisecond}
}

func TestDecidePasses(t *testing.T) {
	verdict, reasons, again := decide(level, good(), nil, nil, nil)
	if verdict != VerdictPassed || len(reasons) != 0 || again != retryNone {
		t.Fatalf("%s %v", verdict, reasons)
	}
}

func TestDecideFailsOnSuccessRateAndP99(t *testing.T) {
	st := good()
	st.ok, st.failed, st.timeouts, st.successRate = 990, 10, 10, 0.99
	st.p99 = 300 * time.Millisecond
	verdict, reasons, again := decide(level, st, nil, nil, nil)
	if verdict != VerdictFailed || len(reasons) != 2 || again != retryNone {
		t.Fatalf("%s %v", verdict, reasons)
	}
	if !strings.Contains(reasons[0], "성공률 99%") || !strings.Contains(reasons[0], "시간 초과 10") {
		t.Errorf("성공률 이유에 수치와 실패 내역이 있어야 한다: %s", reasons[0])
	}
	if !strings.Contains(reasons[1], "300.0ms") {
		t.Errorf("응답 시간 이유에 잰 값이 있어야 한다: %s", reasons[1])
	}
}

func TestDecideIsInvalidWhenJudgeCouldNotKeepUp(t *testing.T) {
	st := good()
	st.lagP99 = maxLagP99 + time.Millisecond
	st.p99 = 5 * time.Second // 판정하지 않으므로 이유에 나오면 안 된다
	verdict, reasons, again := decide(level, st, nil, nil, nil)
	if verdict != VerdictInvalid || again != retryInvalid || len(reasons) != 1 || strings.Contains(reasons[0], "기준 200ms") {
		t.Fatalf("%s %v", verdict, reasons)
	}
}

func TestDecideFailsOnViolationWithoutRemeasuring(t *testing.T) {
	v := []RuleViolation{{Rule: "R1", Text: "규칙 문장", Count: 3}}
	verdict, reasons, again := decide(level, good(), v, nil, nil)
	if verdict != VerdictFailed || again != retryNone || len(reasons) != 1 || !strings.Contains(reasons[0], "규칙 R1 위반 3건: 규칙 문장") {
		t.Fatalf("%s %v", verdict, reasons)
	}
}

// 채점기가 늦은 단계에서는 시각이 어긋난다. 그때 보인 규칙 위반은 판정에 쓰지 않고 다시 잰다.
func TestDecideIsInvalidWhenJudgeLaggedEvenIfRulesLookBroken(t *testing.T) {
	st := good()
	st.lagP99 = time.Second
	v := []RuleViolation{{Rule: "R2", Text: "규칙 문장", Count: 3}, {Rule: "R6", Text: "다른 규칙", Count: 1}}
	verdict, reasons, again := decide(level, st, v, nil, nil)
	if verdict != VerdictInvalid || again != retryInvalid || len(reasons) != 2 {
		t.Fatalf("%s %v", verdict, reasons)
	}
	if !strings.Contains(reasons[0], "판정하지 않습니다") || !strings.Contains(reasons[1], "R2 3건, R6 1건") {
		t.Errorf("무효인 이유와 보인 위반의 수가 있어야 한다: %v", reasons)
	}
}

func TestDecideFailsWhenServerStopped(t *testing.T) {
	verdict, reasons, again := decide(level, good(), nil, []string{"서버 1이 부하를 받는 중에 종료됐습니다"}, nil)
	if verdict != VerdictFailed || again != retryNone || len(reasons) != 1 {
		t.Fatalf("%s %v", verdict, reasons)
	}
}

// 서버가 꺼진 것은 채점기가 늦었어도 실패다. 다시 재지 않는다.
func TestDecideFailsWhenServerStoppedEvenWhenJudgeLagged(t *testing.T) {
	st := good()
	st.lagP99 = time.Second
	v := []RuleViolation{{Rule: "R1", Text: "규칙 문장", Count: 2}}
	verdict, reasons, again := decide(level, st, v, []string{"서버 1이 부하를 받는 중에 종료됐습니다"}, nil)
	if verdict != VerdictFailed || again != retryNone || len(reasons) != 2 {
		t.Fatalf("%s %v", verdict, reasons)
	}
}

// 채점한 PC 의 시계가 바뀌어 판정할 수 없는 단계는 실패가 아니라 무효다. 서버의 잘못이 아니므로 다시 잰다.
func TestDecideIsInvalidWhenTheHostIsAtFault(t *testing.T) {
	fault := []string{"채점하는 동안 PC 의 시계가 3.50초 바뀌어, 정한 시각에 보냈는지 확인하지 못했습니다"}
	verdict, reasons, again := decide(level, good(), nil, nil, fault)
	if verdict != VerdictInvalid || again != retryInvalid || len(reasons) != 1 || !strings.Contains(reasons[0], "시계가 3.50초 바뀌어") {
		t.Fatalf("%s %v", verdict, reasons)
	}
	v := []RuleViolation{{Rule: "R4", Text: "규칙 문장", Count: 3}}
	verdict, reasons, again = decide(level, good(), v, nil, fault)
	if verdict != VerdictInvalid || again != retryInvalid || len(reasons) != 2 || !strings.Contains(reasons[1], "R4 3건") {
		t.Fatalf("%s %v", verdict, reasons)
	}
	// 서버가 꺼졌다면 그것은 서버의 일이다.
	verdict, _, again = decide(level, good(), nil, []string{"서버 1이 부하를 받는 중에 종료됐습니다"}, fault)
	if verdict != VerdictFailed || again != retryNone {
		t.Fatalf("%s", verdict)
	}
}

// seconds 는 초마다 100건씩 보낸 기록을 만든다. slow 에 든 초만 p99 가 기준을 넘는다.
func seconds(n int, slow ...int) []secondStats {
	out := make([]secondStats, n)
	for i := range out {
		out[i] = secondStats{second: i, planned: 100, ok: 100, p99: 50 * time.Millisecond}
	}
	for _, i := range slow {
		out[i].p99 = 700 * time.Millisecond
	}
	return out
}

func TestDecideRemeasuresWhenOnlyAFewSecondsWereSlow(t *testing.T) {
	st := good()
	st.p99 = 690 * time.Millisecond
	st.timeline = seconds(10, 6, 7, 8) // 10초 중 3초만 느렸다
	verdict, reasons, again := decide(level, st, nil, nil, nil)
	if verdict != VerdictFailed || again != retryTransient {
		t.Fatalf("잠깐 느려진 것은 다시 재야 한다: %s again=%v %v", verdict, again, reasons)
	}
	if !strings.Contains(reasons[len(reasons)-1], "10초 가운데 7초는 기준을 지켰고 3초가 느렸습니다") {
		t.Errorf("몇 초가 느렸는지 이유에 있어야 한다: %v", reasons)
	}
}

func TestDecideDoesNotRemeasureWhenSlowMostOfTheTime(t *testing.T) {
	st := good()
	st.p99 = 690 * time.Millisecond
	st.timeline = seconds(10, 3, 4, 5, 6, 7, 8, 9) // 10초 중 7초가 느렸다
	if verdict, _, again := decide(level, st, nil, nil, nil); verdict != VerdictFailed || again != retryNone {
		t.Fatalf("계속 느린 서버는 다시 재지 않는다: %s again=%v", verdict, again)
	}
}

func TestSteadySecondsLooksAtSuccessRateToo(t *testing.T) {
	st := good()
	st.timeline = seconds(4)
	st.timeline[2].ok = 90 // 응답은 빨랐지만 10건이 실패한 초
	if steady, total, firstSlow := steadySeconds(level, st); steady != 3 || total != 4 || firstSlow {
		t.Fatalf("steady=%d total=%d firstSlow=%v", steady, total, firstSlow)
	}
}

// 요청이 몰리는 구간이 느린 것은 서버가 그 요청을 처리한 결과다. 잠깐 느려진 것으로 보고 다시 재지 않는다.
func TestDecideDoesNotTreatASlowBurstAsTransient(t *testing.T) {
	burstLevel := level
	burstLevel.Burst = 500
	st := good()
	st.p99 = 1600 * time.Millisecond // 기준 200ms 의 8배
	st.timeline = seconds(21, 0)
	verdict, reasons, again := decide(burstLevel, st, nil, nil, nil)
	if verdict != VerdictFailed || again != retryNone {
		t.Fatalf("몰린 구간이 크게 느린 것은 다시 재지 않는다: %s again=%v", verdict, again)
	}
	if !strings.Contains(reasons[len(reasons)-1], "요청이 몰린 처음 1초를 포함한 1초가 느렸고, 나머지 20초는 기준을 지켰습니다") {
		t.Errorf("느린 곳이 몰린 구간이라는 것이 이유에 있어야 한다: %v", reasons)
	}

	// 같은 단계라도 몰린 구간은 괜찮고 뒤의 몇 초만 느렸다면 다시 잰다.
	st.timeline = seconds(21, 9, 10)
	if _, _, again := decide(burstLevel, st, nil, nil, nil); again != retryTransient {
		t.Fatalf("몰린 구간이 아닌 곳이 잠깐 느려진 것은 다시 재야 한다: %v", again)
	}
	// 몰리는 구간이 없는 단계에서는 첫 1초가 느려도 다른 초와 똑같이 본다.
	st.timeline = seconds(21, 0)
	if _, _, again := decide(level, st, nil, nil, nil); again != retryTransient {
		t.Fatalf("몰리는 구간이 없는 단계의 첫 1초는 잠깐 느려진 것으로 본다: %v", again)
	}
}

// 기준을 조금 넘긴 것은 PC 의 상태로도 갈릴 수 있는 차이라 다시 잰다. 크게 넘긴 것은 다시 재지 않는다.
func TestDecideRemeasuresWhenTheMissIsSmall(t *testing.T) {
	burstLevel := problem.Level{Level: 2, Burst: 200, Rate: 100, DurationSec: 20, MinSuccessRate: 0.999, MaxP99Ms: 1000}
	slowBurst := func(p99 time.Duration) levelStats {
		st := good()
		st.p99 = p99
		st.timeline = seconds(21)
		st.timeline[0].p99 = p99
		return st
	}
	cases := []struct {
		name string
		st   levelStats
		want retry
	}{
		{"기준을 14ms 넘김", slowBurst(1014 * time.Millisecond), retryMarginal},
		{"기준의 1.5배", slowBurst(1500 * time.Millisecond), retryMarginal},
		{"기준의 1.6배", slowBurst(1600 * time.Millisecond), retryNone},
	}
	// failing 은 초마다 100건 가운데 perSecond 건이 실패한 기록을 n 초에 걸쳐 넣는다.
	failing := func(st *levelStats, n, perSecond int) {
		st.timeline = seconds(10)
		for i := 0; i < n; i++ {
			st.timeline[i].ok = 100 - perSecond
		}
	}
	almost := good()
	almost.ok, almost.failed, almost.successRate = 996, 4, 0.996 // 기준 99.9% 에서 0.3%p 모자람
	failing(&almost, 4, 1)
	cases = append(cases, struct {
		name string
		st   levelStats
		want retry
	}{"성공률이 조금 모자람", almost, retryMarginal})
	short := good()
	short.ok, short.failed, short.successRate = 980, 20, 0.98 // 1.9%p 모자람
	failing(&short, 10, 2)
	cases = append(cases, struct {
		name string
		st   levelStats
		want retry
	}{"성공률이 크게 모자람", short, retryNone})

	for _, c := range cases {
		verdict, _, again := decide(burstLevel, c.st, nil, nil, nil)
		if verdict != VerdictFailed || again != c.want {
			t.Errorf("%s: %s again=%v, %v 여야 한다", c.name, verdict, again, c.want)
		}
	}
}

func TestFormatting(t *testing.T) {
	for in, want := range map[float64]string{1: "100", 0.999: "99.9", 0.99996: "99.99", 0.5: "50", 0: "0"} {
		if got := pct(in); got != want {
			t.Errorf("pct(%v) = %q, %q 여야 한다", in, got, want)
		}
	}
	for in, want := range map[int]string{0: "0", 999: "999", 1000: "1,000", 1234567: "1,234,567"} {
		if got := comma(in); got != want {
			t.Errorf("comma(%d) = %q, %q 여야 한다", in, got, want)
		}
	}
	if got := ms(1234567 * time.Nanosecond); got != 1.23 {
		t.Errorf("ms = %v, 1.23 이어야 한다", got)
	}
}

// 서버를 정하지 않은 확인 요청은 부를 때마다 서버를 번갈아 간다. 서버를 정한 요청은 그 서버로 간다.
func TestEnvAlternatesServersForSingleRequests(t *testing.T) {
	env := &liveEnv{}
	var got []int
	for range 4 {
		got = append(got, env.pick(-1, 2))
	}
	if got[0] == got[1] || got[0] != got[2] || got[1] != got[3] {
		t.Fatalf("번갈아 가야 하는데 %v 로 갔다", got)
	}
	if env.pick(1, 2) != 1 || env.pick(0, 2) != 0 {
		t.Fatal("서버를 정한 요청은 그 서버로 가야 한다")
	}
	if one := (&liveEnv{}); one.pick(-1, 1) != 0 || one.pick(-1, 1) != 0 {
		t.Fatal("서버가 한 대면 언제나 그 서버다")
	}
}

// 문제가 "확인하지 못함"으로 넘긴 것을 이유 한 줄로 적는다. 답이 없던 요청과, 문제가 문장으로 적은 사정을 가려 적는다.
func TestUnverifiedReasonTellsRequestsFromSentences(t *testing.T) {
	only := unverifiedReason([]string{"GET /accounts/a-000001", "/ranking/top (서버를 껐다 켠 뒤)"})
	if !strings.Contains(only, "요청 2건에 서버가 답하지 않아") || !strings.Contains(only, "예: GET /accounts/a-000001") {
		t.Errorf("답이 없던 요청만 있을 때: %s", only)
	}
	said := unverifiedReason([]string{"남은 작업을 180.0초 동안 비웠는데 아직 작업이 나옵니다"})
	if strings.Contains(said, "답하지 않아") || !strings.HasSuffix(said, "확인하지 못했습니다: 남은 작업을 180.0초 동안 비웠는데 아직 작업이 나옵니다") {
		t.Errorf("문제가 문장으로 적었을 때는 그 문장을 그대로 둔다: %s", said)
	}
	both := unverifiedReason([]string{"POST /payments (키 k1)", "서버가 다시 준비되지 않았습니다"})
	if !strings.Contains(both, ": 서버가 다시 준비되지 않았습니다. ") || !strings.Contains(both, "요청 1건에 서버가 답하지 않아") {
		t.Errorf("둘 다 있을 때: %s", both)
	}
}
