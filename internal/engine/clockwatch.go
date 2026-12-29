package engine

import (
	"sort"
	"sync"
	"time"
)

// 서버는 대개 벽시계로 시간을 잰다("2초 동안 유효", "정한 시각부터"). 채점기는 흐른 시간으로 잰다. 채점하는 동안 시각 동기화나
// 절전으로 PC 의 벽시계가 고쳐지면, 맞는 서버가 규칙을 어긴 것처럼 보인다. 드문 일이 아니다. Docker Desktop 의 가상 머신에서는
// 벽시계가 한 번에 2초쯤 뛰기도 한다.
//
// 그래서 단계를 재는 동안 두 시계를 견줘 둔다. 벽시계가 바뀌었고 규칙 위반으로 보이는 것이 있으면, 서버의 잘못인지 시계 탓인지
// 가릴 수 없으므로 판정하지 않고 다시 잰다(decide). 위반이 없으면 벽시계가 바뀌었어도 상관이 없다.

const (
	clockEvery = 500 * time.Millisecond // 두 시계를 견주는 간격
	// clockJump 를 넘게 바뀌면 시계가 고쳐진 것으로 본다. 시각 동기화가 시계를 조금씩 늦추거나 당기는 폭(한 단계에 수십 ms)보다 크다.
	clockJump = 50 * time.Millisecond
)

// clockWatch 는 벽시계가 흐른 시간보다 얼마나 앞서 있는지를 되풀이해 재고, 그 값의 범위를 남긴다.
type clockWatch struct {
	wall    func() time.Time     // 벽시계
	elapsed func() time.Duration // 지켜보기 시작한 뒤로 흐른 시간
	start   time.Time            // 지켜보기 시작한 때의 벽시계

	quit chan struct{}
	done chan struct{}
	once sync.Once

	mu     sync.Mutex
	lo, hi time.Duration
}

func watchClock() *clockWatch {
	base := time.Now()
	w := &clockWatch{
		wall:    func() time.Time { return time.Now().Round(0) }, // Round(0) 은 흐른 시간을 떼고 벽시계만 남긴다
		elapsed: func() time.Duration { return time.Since(base) },
		start:   base.Round(0),
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	go w.run()
	return w
}

func (w *clockWatch) run() {
	defer close(w.done)
	t := time.NewTicker(clockEvery)
	defer t.Stop()
	for {
		select {
		case <-w.quit:
			return
		case <-t.C:
			w.look()
		}
	}
}

// look 은 지금 두 시계가 얼마나 어긋나 있는지 잰다. 두 시계를 읽는 사이에 채점기가 멈칫하면 어긋난 것처럼 보이므로,
// 세 번 읽어 가운데 값을 쓴다.
func (w *clockWatch) look() {
	var got [3]time.Duration
	for i := range got {
		got[i] = w.wall().Sub(w.start) - w.elapsed()
	}
	sort.Slice(got[:], func(i, j int) bool { return got[i] < got[j] })
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lo, w.hi = min(w.lo, got[1]), max(w.hi, got[1])
}

// stop 은 지켜보기를 끝내고, 그동안 벽시계가 흐른 시간과 가장 크게 어긋난 폭을 돌려준다. 여러 번 불러도 된다.
func (w *clockWatch) stop() time.Duration {
	w.once.Do(func() {
		close(w.quit)
		<-w.done
		w.look()
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.hi - w.lo
}
