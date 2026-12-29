package engine

import (
	"math"
	"sort"
	"time"
)

type levelStats struct {
	planned  int // 보내기로 한 요청 수
	handled  int // 채점기가 실제로 다룬 요청 수. 중간에 멈추지 않았다면 planned 와 같다
	ok       int
	failed   int
	violated int
	shed     int

	timeouts     int
	connErrors   int
	serverErrors int
	otherErrors  int

	successRate float64 // ok / planned

	// 응답 시간은 실제로 보낸 요청 전부(성공, 실패, 규칙 위반)에 대해 잰다.
	p50, p90, p99, max time.Duration
	lagP99, lagMax     time.Duration

	timeline []secondStats
}

type secondStats struct {
	second  int
	planned int
	ok      int
	failed  int // 실패 + 규칙 위반 + 보내지 못함
	p50     time.Duration
	p99     time.Duration
}

func computeStats(o loadOutcome, durationSec int) levelStats {
	st := levelStats{planned: o.planned, handled: len(o.samples)}
	lat := make([]time.Duration, 0, len(o.samples))
	lag := make([]time.Duration, 0, len(o.samples))
	perSec := make([][]time.Duration, durationSec)
	st.timeline = make([]secondStats, durationSec)
	for i := range st.timeline {
		st.timeline[i].second = i
	}
	for _, s := range o.samples {
		sec := int(s.intended / time.Second)
		if sec >= durationSec {
			sec = durationSec - 1
		}
		st.timeline[sec].planned++
		lag = append(lag, s.lag)
		switch s.kind {
		case kindOK:
			st.ok++
			st.timeline[sec].ok++
		case kindFailed:
			st.failed++
			st.timeline[sec].failed++
			switch s.cause {
			case causeTimeout:
				st.timeouts++
			case causeConnect:
				st.connErrors++
			case causeServerError:
				st.serverErrors++
			default:
				st.otherErrors++
			}
		case kindViolated:
			st.violated++
			st.timeline[sec].failed++
		case kindShed:
			st.shed++
			st.timeline[sec].failed++
			continue // 보내지 못한 요청에는 응답 시간이 없다
		}
		lat = append(lat, s.latency)
		perSec[sec] = append(perSec[sec], s.latency)
	}
	if st.planned > 0 {
		st.successRate = float64(st.ok) / float64(st.planned)
	}
	sortDurations(lat)
	sortDurations(lag)
	st.p50, st.p90, st.p99, st.max = percentile(lat, 50), percentile(lat, 90), percentile(lat, 99), percentile(lat, 100)
	st.lagP99, st.lagMax = percentile(lag, 99), percentile(lag, 100)
	for i, v := range perSec {
		sortDurations(v)
		st.timeline[i].p50, st.timeline[i].p99 = percentile(v, 50), percentile(v, 99)
	}
	return st
}

func sortDurations(v []time.Duration) {
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
}

// percentile 은 정렬된 값에서 p번째 백분위수를 고른다. 사이 값을 만들어 내지 않고,
// "전체의 p% 이상이 이 값 이하"인 가장 작은 실제 값을 돌려준다.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
