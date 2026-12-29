// Package check 는 문제의 채점 코드들이 함께 쓰는 도구다.
//
// 채점기는 서버 밖에서 본 것만으로 판단한다. 그래서 틀렸다고 말하려면 "서버가 무엇을 어떤 순서로 처리했든 설명되지 않는다"는
// 것이 확실해야 한다. 여기의 도구는 그 판단을 같은 방법으로 하게 돕는다.
//
//   - 요청 하나는 보낸 시각과 응답을 다 받은 시각 사이의 어느 순간에 처리됐다(Span). 두 요청의 구간이 겹치면 어느 쪽이 먼저였는지
//     알 수 없다. 앞 요청의 응답을 받은 뒤에 뒤 요청을 보냈을 때만 순서가 확실하다.
//   - 응답을 받지 못했거나 5xx 를 받은 요청은 처리됐는지 알 수 없다. 처리됐다고도, 안 됐다고도 가정하지 않는다.
package check

import (
	"context"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"loadleague/internal/problem"
)

// Span 은 요청 하나가 나가서 응답이 다 들어오기까지의 구간이다. 채점 구간 시작부터 잰 시각이다.
type Span struct {
	Sent time.Duration
	Done time.Duration
}

// SpanOf 는 응답에서 구간을 꺼낸다.
func SpanOf(r problem.Response) Span { return Span{Sent: r.SentAt, Done: r.DoneAt} }

// Before 는 a 가 b 보다 확실히 먼저였는지다. a 의 응답을 받은 뒤에 b 를 보냈을 때만 참이다.
func (a Span) Before(b Span) bool { return a.Done < b.Sent }

// Overlaps 는 두 요청의 구간이 겹치는지다. 겹치면 서버가 어느 쪽을 먼저 처리했는지 알 수 없다.
func (a Span) Overlaps(b Span) bool { return !a.Before(b) && !b.Before(a) }

// Answered 는 서버가 뜻이 있는 답을 했는지다. 응답이 없거나 5xx 면 그 요청이 처리됐는지 알 수 없다.
func Answered(r problem.Response) bool { return r.Err == nil && r.Status < 500 }

// Secs 는 시각을 "12.345" 처럼 초로 적는다. 근거 문장에 쓴다.
func Secs(d time.Duration) string { return fmt.Sprintf("%.3f", d.Seconds()) }

// Clip 은 긴 글자열의 앞부분만 남긴다. 근거 문장에 응답 본문을 옮길 때 쓴다.
func Clip(s string, n int) string {
	rs := []rune(s)
	if len(rs) <= n {
		return s
	}
	return string(rs[:n]) + "…"
}

// Reply 는 조회 요청 하나에 대한 판단이다.
type Reply uint8

const (
	NoReply Reply = iota // 응답이 없거나 5xx 였다. 규칙 위반이 아니라 확인하지 못한 것이다
	Broken               // 답은 했지만 설계서의 형식이 아니다
	Read                 // 읽었다. 값은 read 함수가 따로 챙긴다
)

// 부하가 막 끝났을 때는 서버가 밀린 요청을 아직 처리하고 있을 수 있다. 조회 요청에 답이 없으면
// 잠깐 기다렸다가 답이 없던 것만 다시 묻는다.
const askRounds = 3

// AskPause 는 다시 묻기 전에 기다리는 시간이다. 테스트에서 줄일 수 있게 변수로 둔다.
var AskPause = 2 * time.Second

// Ask 는 조회 요청들을 나눠 보내고, 답이 온 것마다 read 를 부른다. read 는 형식이 맞으면 Read, 아니면 Broken 을 돌려준다.
// 응답이 없거나 5xx 인 요청은 몇 번 더 묻고, 끝내 답이 없으면 NoReply 로 남긴다. 결과는 reqs 와 같은 순서다.
func Ask(ctx context.Context, env problem.Env, reqs []problem.Request, read func(i int, resp problem.Response) Reply) []Reply {
	out := make([]Reply, len(reqs))
	pending := make([]int, len(reqs))
	for i := range reqs {
		pending[i] = i
	}
	for round := 0; round < askRounds && len(pending) > 0 && ctx.Err() == nil; round++ {
		if round > 0 {
			select {
			case <-time.After(AskPause):
			case <-ctx.Done():
				return out
			}
		}
		batch := make([]problem.Request, len(pending))
		for j, i := range pending {
			batch[j] = reqs[i]
		}
		var again []int
		for j, resp := range env.DoAll(ctx, batch) {
			i := pending[j]
			if !Answered(resp) {
				again = append(again, i)
				continue
			}
			out[i] = read(i, resp)
		}
		pending = again
	}
	return out
}

// Sleep 은 d 만큼 기다린다. 채점이 중단되면 바로 돌아오고 거짓을 돌려준다.
func Sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}

// MaxWithin 은 구간들 가운데 길이 window 안에 통째로 들어가는 것이 가장 많은 경우의 개수와, 그때의 시작 시각을 돌려준다.
// 구간이 통째로 들어간다는 것은 그 요청들이 모두 그 시간 안에 처리됐다는 뜻이다. 한도를 넘겨 통과시켰는지 볼 때 쓴다.
func MaxWithin(spans []Span, window time.Duration) (int, time.Duration) {
	if len(spans) == 0 {
		return 0, 0
	}
	bySent := append([]Span(nil), spans...)
	sort.Slice(bySent, func(i, j int) bool { return bySent[i].Sent < bySent[j].Sent })
	best, at := 0, time.Duration(0)
	// 시작을 어떤 요청의 보낸 시각에 맞춘 구간만 보면 된다. 그보다 뒤에서 시작하면 그 요청이 빠질 뿐이다.
	for i, first := range bySent {
		end := first.Sent + window
		n := 0
		for _, s := range bySent[i:] {
			if s.Sent > end {
				break
			}
			if s.Done <= end {
				n++
			}
		}
		if n > best {
			best, at = n, first.Sent
		}
	}
	return best, at
}

// Tally 는 시각이 붙은 변화들을 모아 두고 "이 시각까지 확실히 반영된 합"과 "반영됐을 수 있는 합"을 답한다.
// 잔액이나 점수처럼 더해지는 값을, 읽은 시각의 범위와 맞춰 볼 때 쓴다.
//
//   - 확실히 반영: 답을 받은 변화 가운데, 읽기 요청을 보내기 전에 응답까지 받은 것.
//   - 반영됐을 수 있음: 읽기의 응답을 받기 전에 보낸 변화 전부. 답을 받지 못한 것도 넣는다.
type Tally struct {
	sure, maybe       []change // 적은 그대로. sure 는 답을 받은 변화(Done 시각), maybe 는 보낸 변화 전부(Sent 시각)
	sureSum, maybeSum []change // 시각순으로 늘어놓은 누적 합
	ready             bool
}

type change struct {
	at    time.Duration
	delta int64
}

// Add 는 변화 하나를 적는다. answered 가 거짓이면 서버가 처리했는지 알 수 없는 변화다.
func (t *Tally) Add(span Span, delta int64, answered bool) {
	if answered {
		t.sure = append(t.sure, change{span.Done, delta})
	}
	t.maybe = append(t.maybe, change{span.Sent, delta})
	t.ready = false
}

func (t *Tally) prepare() {
	if t.ready {
		return
	}
	t.sureSum, t.maybeSum = running(t.sure), running(t.maybe)
	t.ready = true
}

// running 은 변화들을 시각순으로 늘어놓고 값을 그때까지의 합으로 바꾼 사본을 돌려준다.
func running(list []change) []change {
	out := append([]change(nil), list...)
	sort.Slice(out, func(i, j int) bool { return out[i].at < out[j].at })
	var sum int64
	for i := range out {
		sum += out[i].delta
		out[i].delta = sum
	}
	return out
}

func sumBefore(list []change, at time.Duration) int64 {
	// at 보다 앞선 것들의 합
	n := sort.Search(len(list), func(i int) bool { return list[i].at >= at })
	if n == 0 {
		return 0
	}
	return list[n-1].delta
}

// Sure 는 at 시각보다 앞서 응답까지 받은 변화의 합이다. 변화가 모두 0 이상일 때, 읽은 값은 이보다 작을 수 없다.
// Add 를 모두 마친 뒤에 부른다. 여러 고루틴에서 동시에 불러도 되려면 그 전에 한 번 불러 둔다.
func (t *Tally) Sure(at time.Duration) int64 {
	t.prepare()
	return sumBefore(t.sureSum, at)
}

// Maybe 는 at 시각보다 앞서 보낸 변화의 합이다. 변화가 모두 0 이상일 때, 읽은 값은 이보다 클 수 없다.
func (t *Tally) Maybe(at time.Duration) int64 {
	t.prepare()
	return sumBefore(t.maybeSum, at)
}

// Clock 은 채점 구간이 시작한 시각을 기준으로 지금 시각을 잰다. 응답의 SentAt, DoneAt 과 같은 기준이다.
// LevelRun 의 Started 에서 Start 를 부르고, 외부 서비스가 요청을 받은 시각처럼 응답 밖에서 생긴 일의 시각을 Now 로 잰다.
// 여러 고루틴에서 함께 써도 된다.
type Clock struct {
	base atomic.Pointer[time.Time] // 기준 시각. nil 이면 아직 시작하지 않았다
}

// NotStarted 는 채점 구간이 시작하기 전에 Now 가 돌려주는 값이다. 어떤 응답의 시각보다도 앞이다.
const NotStarted = -24 * time.Hour

func (c *Clock) Start(at time.Time) { c.base.Store(&at) }

// Now 는 채점 구간이 시작한 뒤로 흐른 시간이다. 시작하기 전이면 NotStarted 다.
// 응답의 시각처럼 time.Since 로 잰다. 채점하는 동안 PC 의 시계가 고쳐져도(시각 동기화) 두 시각이 어긋나지 않는다.
func (c *Clock) Now() time.Duration {
	base := c.base.Load()
	if base == nil {
		return NotStarted
	}
	return time.Since(*base)
}
