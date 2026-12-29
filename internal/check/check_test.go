package check

import (
	"context"
	"errors"
	"testing"
	"time"

	"loadleague/internal/problem"
)

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func TestSpanOrderIsCertainOnlyWithoutOverlap(t *testing.T) {
	a, b := Span{ms(0), ms(10)}, Span{ms(11), ms(20)}
	if !a.Before(b) || b.Before(a) || a.Overlaps(b) {
		t.Error("a 의 응답을 받은 뒤에 b 를 보냈으면 a 가 먼저다")
	}
	// 응답을 받은 시각과 보낸 시각이 같으면 순서를 단정하지 않는다.
	c := Span{ms(10), ms(30)}
	if a.Before(c) || !a.Overlaps(c) {
		t.Error("경계가 같으면 겹친 것으로 본다")
	}
	d := Span{ms(5), ms(8)}
	if !a.Overlaps(d) || !d.Overlaps(a) {
		t.Error("안에 들어 있는 구간은 겹친다")
	}
}

func TestAnswered(t *testing.T) {
	if !Answered(problem.Response{Status: 200}) || !Answered(problem.Response{Status: 409}) {
		t.Error("2xx 와 4xx 는 답이다")
	}
	if Answered(problem.Response{Status: 503}) || Answered(problem.Response{Err: errors.New("timeout")}) {
		t.Error("5xx 와 응답 없음은 처리됐는지 알 수 없다")
	}
}

type fakeEnv struct {
	calls   int
	respond func(call int, r problem.Request) problem.Response
}

func (e *fakeEnv) Instances() int { return 2 }
func (e *fakeEnv) Do(_ context.Context, r problem.Request) problem.Response {
	return e.respond(e.calls, r)
}
func (e *fakeEnv) DoAll(_ context.Context, rs []problem.Request) []problem.Response {
	e.calls++
	out := make([]problem.Response, len(rs))
	for i, r := range rs {
		out[i] = e.respond(e.calls, r)
	}
	return out
}
func (e *fakeEnv) RestartApp(context.Context) error { return nil }
func (e *fakeEnv) CrashApp(context.Context) error   { return nil }

func TestAskRetriesOnlyTheUnanswered(t *testing.T) {
	old := AskPause
	AskPause = time.Millisecond
	defer func() { AskPause = old }()

	env := &fakeEnv{respond: func(call int, r problem.Request) problem.Response {
		switch r.Path {
		case "/ok":
			return problem.Response{Status: 200, Body: []byte("1")}
		case "/bad":
			return problem.Response{Status: 404}
		case "/late": // 두 번째에 답한다
			if call < 2 {
				return problem.Response{Status: 503}
			}
			return problem.Response{Status: 200, Body: []byte("2")}
		}
		return problem.Response{Err: errors.New("no answer")}
	}}
	seen := map[int]int{}
	got := Ask(context.Background(), env, []problem.Request{{Path: "/ok"}, {Path: "/bad"}, {Path: "/late"}, {Path: "/never"}},
		func(i int, resp problem.Response) Reply {
			seen[i]++
			if resp.Status != 200 {
				return Broken
			}
			return Read
		})
	want := []Reply{Read, Broken, Read, NoReply}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%d번째: %v, want %v", i, got[i], want[i])
		}
	}
	if env.calls != 3 {
		t.Errorf("세 번까지 묻는다: %d", env.calls)
	}
	// 답을 받은 요청은 다시 묻지 않는다.
	if seen[0] != 1 || seen[1] != 1 || seen[2] != 1 || seen[3] != 0 {
		t.Errorf("read 가 불린 횟수: %v", seen)
	}
}

func TestMaxWithinCountsOnlySpansFullyInside(t *testing.T) {
	spans := []Span{
		{ms(0), ms(100)}, {ms(50), ms(400)}, {ms(300), ms(900)}, {ms(950), ms(990)},
		{ms(1000), ms(1100)}, {ms(1200), ms(1900)}, {ms(1950), ms(2100)},
	}
	// [0, 1000] 안에 통째로 들어가는 것은 앞의 넷이다. 다섯째는 1100 에 끝나 들어가지 않는다.
	n, at := MaxWithin(spans, time.Second)
	if n != 4 || at != 0 {
		t.Errorf("n=%d at=%v", n, at)
	}
	if n, _ := MaxWithin(nil, time.Second); n != 0 {
		t.Errorf("빈 목록: %d", n)
	}
	// 구간이 window 보다 길면 어디에도 들어가지 않는다.
	if n, _ := MaxWithin([]Span{{ms(0), ms(1500)}}, time.Second); n != 0 {
		t.Errorf("긴 구간: %d", n)
	}
}

func TestTallyBoundsWhatAReadMaySee(t *testing.T) {
	var tl Tally
	tl.Add(Span{ms(0), ms(10)}, 5, true)
	tl.Add(Span{ms(20), ms(40)}, 7, true)
	tl.Add(Span{ms(30), ms(35)}, 100, false) // 답을 받지 못했다
	tl.Add(Span{ms(60), ms(70)}, 1, true)

	// 45 에 보내 50 에 받은 읽기: 확실한 것은 5+7, 있을 수 있는 것은 거기에 답 없는 100 까지.
	if lo, hi := tl.Sure(ms(45)), tl.Maybe(ms(50)); lo != 12 || hi != 112 {
		t.Errorf("lo=%d hi=%d", lo, hi)
	}
	// 25 에 보내 65 에 받은 읽기: 확실한 것은 5, 있을 수 있는 것은 전부.
	if lo, hi := tl.Sure(ms(25)), tl.Maybe(ms(65)); lo != 5 || hi != 113 {
		t.Errorf("lo=%d hi=%d", lo, hi)
	}
	// 응답을 받은 시각과 읽기를 보낸 시각이 같으면 확실하다고 하지 않는다.
	if lo := tl.Sure(ms(10)); lo != 0 {
		t.Errorf("경계: %d", lo)
	}
	if hi := tl.Maybe(ms(0)); hi != 0 {
		t.Errorf("경계: %d", hi)
	}
	// 더 적은 뒤에도 다시 물을 수 있다.
	tl.Add(Span{ms(80), ms(90)}, 2, true)
	if lo := tl.Sure(ms(100)); lo != 15 {
		t.Errorf("다시 물었을 때: %d", lo)
	}
}

func TestSleepStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if Sleep(ctx, time.Minute) {
		t.Error("중단됐으면 거짓이다")
	}
	if !Sleep(context.Background(), time.Millisecond) {
		t.Error("다 기다렸으면 참이다")
	}
}

func TestClockMeasuresFromTheStartOfTheRun(t *testing.T) {
	var c Clock
	if c.Now() != NotStarted {
		t.Error("시작하기 전에는 NotStarted 다")
	}
	c.Start(time.Now().Add(-3 * time.Second))
	if got := c.Now(); got < 3*time.Second || got > 4*time.Second {
		t.Errorf("3초 전에 시작했는데 %v", got)
	}
}
