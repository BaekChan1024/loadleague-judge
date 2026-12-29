package engine

import (
	"testing"
	"time"
)

// 바뀌지 않은 시계는 바뀌었다고 하지 않는다.
func TestClockWatchSeesNothingOnASteadyClock(t *testing.T) {
	w := watchClock()
	time.Sleep(1200 * time.Millisecond)
	if jump := w.stop(); jump > clockJump {
		t.Fatalf("시계를 고치지 않았는데 %v 바뀌었다고 한다", jump)
	}
}

// 고쳐졌다가 되돌아온 것도 놓치지 않는다. 처음과 끝만 견주면 0 이다.
func TestClockWatchSeesAJumpThatCameBack(t *testing.T) {
	start := time.Now().Round(0)
	var passed, shift time.Duration
	w := &clockWatch{
		wall:    func() time.Time { return start.Add(passed + shift) },
		elapsed: func() time.Duration { return passed },
		start:   start,
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	close(w.done) // 이 테스트에서는 직접 look 을 부른다
	for _, step := range []struct{ passed, shift time.Duration }{
		{time.Second, 0}, {2 * time.Second, -2 * time.Second}, {3 * time.Second, 40 * time.Millisecond}, {4 * time.Second, 0},
	} {
		passed, shift = step.passed, step.shift
		w.look()
	}
	if jump := w.stop(); jump != 2040*time.Millisecond {
		t.Fatalf("2.04초 바뀌었는데 %v 라고 한다", jump)
	}
}
