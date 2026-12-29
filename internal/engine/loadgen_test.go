package engine

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"loadleague/internal/problem"
)

func testClient(maxInFlight int, timeout time.Duration) *http.Client {
	hc, _ := newHTTPClient(maxInFlight, timeout)
	return hc
}

func plan(url string, rate int, d time.Duration) loadPlan {
	return loadPlan{
		rate: rate, duration: d, timeout: 2 * time.Second, maxInFlight: 1000,
		targets:  []string{url},
		next:     func(int) problem.Request { return problem.Request{Instance: -1, Path: "/"} },
		classify: func(problem.Request, problem.Response) problem.Verdict { return problem.Pass() },
	}
}

func TestRunLoadSendsEveryPlannedRequest(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()

	began := time.Now()
	out := runLoad(context.Background(), testClient(1000, 2*time.Second), plan(srv.URL, 200, time.Second))
	wall := time.Since(began)

	if out.planned != 200 || len(out.samples) != 200 || hits.Load() != 200 {
		t.Fatalf("planned=%d samples=%d hits=%d, 모두 200 이어야 한다", out.planned, len(out.samples), hits.Load())
	}
	if wall < 950*time.Millisecond || wall > 1500*time.Millisecond {
		t.Fatalf("200건을 1초에 걸쳐 보내야 하는데 %v 걸렸다", wall)
	}
	for i, s := range out.samples {
		if want := time.Duration(i) * 5 * time.Millisecond; s.intended != want {
			t.Fatalf("%d번째 요청을 보내기로 한 시각이 %v 이다. %v 여야 한다", i, s.intended, want)
		}
		if s.kind != kindOK {
			t.Fatalf("%d번째 요청이 성공으로 세어지지 않았다: %v", i, s.kind)
		}
	}
}

// 서버가 느려도 다음 요청은 정해진 시각에 나가야 한다. 요청마다 0.3초가 걸리는 서버에
// 초당 100건을 보내면, 응답을 기다리며 줄을 서는 방식에서는 1초 동안 몇 건밖에 못 보낸다.
func TestRunLoadKeepsScheduleWhenServerIsSlow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()

	out := runLoad(context.Background(), testClient(1000, 2*time.Second), plan(srv.URL, 100, time.Second))
	st := computeStats(out, 1)

	if st.ok != 100 {
		t.Fatalf("100건 모두 응답을 받아야 하는데 %d건이다", st.ok)
	}
	if st.lagP99 > 50*time.Millisecond {
		t.Fatalf("서버가 느려도 제때 보내야 하는데 보내기 지연 p99 가 %v 이다", st.lagP99)
	}
	if st.p50 < 300*time.Millisecond || st.p50 > 600*time.Millisecond {
		t.Fatalf("응답 시간 p50 이 %v 이다. 서버가 0.3초를 쓰므로 그 근처여야 한다", st.p50)
	}
}

func TestRunLoadShedsWhenTooManyRequestsAreWaiting(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(400 * time.Millisecond)
	}))
	defer srv.Close()

	p := plan(srv.URL, 50, time.Second)
	p.maxInFlight = 2
	st := computeStats(runLoad(context.Background(), testClient(2, 2*time.Second), p), 1)

	if st.shed == 0 || st.ok == 0 || st.ok+st.shed != 50 {
		t.Fatalf("ok=%d shed=%d. 둘 다 있어야 하고 합은 50 이어야 한다", st.ok, st.shed)
	}
	if got, want := st.successRate, float64(st.ok)/50; got != want {
		t.Fatalf("보내지 못한 요청도 성공률의 분모에 들어가야 한다: %v != %v", got, want)
	}
}

func TestRunLoadCountsTimeouts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()

	p := plan(srv.URL, 20, time.Second)
	p.timeout = 50 * time.Millisecond
	st := computeStats(runLoad(context.Background(), testClient(1000, p.timeout), p), 1)

	if st.timeouts != 20 || st.ok != 0 {
		t.Fatalf("timeouts=%d ok=%d. 20건 모두 시간 초과여야 한다", st.timeouts, st.ok)
	}
}

func TestRunLoadCountsRefusedConnections(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close() // 아무도 듣지 않는 포트

	st := computeStats(runLoad(context.Background(), testClient(1000, time.Second), plan("http://"+addr, 20, time.Second)), 1)
	if st.connErrors != 20 {
		t.Fatalf("connErrors=%d. 20건 모두 연결 실패여야 한다 (timeouts=%d other=%d)", st.connErrors, st.timeouts, st.otherErrors)
	}
}

func TestRunLoadCollectsViolationsWithLimitedEvidence(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	p := plan(srv.URL, 50, time.Second)
	p.classify = func(problem.Request, problem.Response) problem.Verdict {
		return problem.Break("R1", "근거")
	}
	out := runLoad(context.Background(), testClient(1000, time.Second), p)
	h := out.violations["R1"]
	if h == nil || h.count != 50 || len(h.evidence) != maxEvidencePerRule {
		t.Fatalf("위반 50건을 세고 근거는 %d개만 남겨야 한다: %+v", maxEvidencePerRule, h)
	}
	if st := computeStats(out, 1); st.violated != 50 || st.ok != 0 {
		t.Fatalf("violated=%d ok=%d", st.violated, st.ok)
	}
}

func TestRunLoadServerErrorsAreFailures(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	p := plan(srv.URL, 20, time.Second)
	p.classify = func(_ problem.Request, resp problem.Response) problem.Verdict {
		if resp.Status >= 500 {
			return problem.Fail()
		}
		return problem.Pass()
	}
	st := computeStats(runLoad(context.Background(), testClient(1000, time.Second), p), 1)
	if st.serverErrors != 20 || st.failed != 20 {
		t.Fatalf("serverErrors=%d failed=%d. 20건 모두 서버 오류여야 한다", st.serverErrors, st.failed)
	}
}

func TestRunLoadStopsWhenCancelled(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(300*time.Millisecond, cancel)
	began := time.Now()
	out := runLoad(ctx, testClient(1000, time.Second), plan(srv.URL, 100, 5*time.Second))

	if time.Since(began) > 2*time.Second {
		t.Fatalf("멈추라고 했는데 %v 동안 계속 보냈다", time.Since(began))
	}
	if len(out.samples) >= out.planned || out.planned != 500 {
		t.Fatalf("중간에 멈췄으면 다룬 요청(%d)이 계획(%d)보다 적어야 한다", len(out.samples), out.planned)
	}
}

func TestRunLoadSpreadsRequestsAcrossInstances(t *testing.T) {
	var a, b atomic.Int64
	s1 := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { a.Add(1) }))
	defer s1.Close()
	s2 := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { b.Add(1) }))
	defer s2.Close()

	p := plan(s1.URL, 100, time.Second)
	p.targets = []string{s1.URL, s2.URL}
	runLoad(context.Background(), testClient(1000, time.Second), p)
	if a.Load() != 50 || b.Load() != 50 {
		t.Fatalf("두 서버에 번갈아 보내야 하는데 %d건, %d건이 갔다", a.Load(), b.Load())
	}
}

func TestRunLoadSendsBurstFirst(t *testing.T) {
	var now, peak atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := now.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(300 * time.Millisecond)
		now.Add(-1)
	}))
	defer srv.Close()

	p := plan(srv.URL, 10, time.Second)
	p.burst = 50
	out := runLoad(context.Background(), testClient(1000, 2*time.Second), p)

	if out.planned != 60 || len(out.samples) != 60 {
		t.Fatalf("몰아서 50건 + 초당 10건 × 1초 = 60건이어야 하는데 %d건이다", len(out.samples))
	}
	// 앞의 50건은 0.2초 안에 고르게(4ms 간격), 그 뒤는 0.2초부터 0.1초 간격이다.
	if out.samples[0].intended != 0 || out.samples[1].intended != 4*time.Millisecond || out.samples[49].intended != 196*time.Millisecond {
		t.Fatalf("몰리는 구간의 시각이 틀리다: %v, %v, %v", out.samples[0].intended, out.samples[1].intended, out.samples[49].intended)
	}
	if out.samples[50].intended != BurstWindow || out.samples[51].intended != BurstWindow+100*time.Millisecond {
		t.Fatalf("그 뒤는 일정한 간격이어야 한다: %v, %v", out.samples[50].intended, out.samples[51].intended)
	}
	if peak.Load() < 45 {
		t.Fatalf("0.2초 안에 50건을 보냈다면 서버가 동시에 받은 요청이 50건 가까이여야 하는데 %d건이다", peak.Load())
	}
	if st := computeStats(out, 2); st.lagP99 > 30*time.Millisecond {
		t.Fatalf("몰리는 구간도 정해진 시각에 보내야 한다. 보내기 지연 p99 가 %v 이다", st.lagP99)
	}
}

func TestPreconnectedConnectionsAreUsedForTheBurst(t *testing.T) {
	var conns atomic.Int64
	// 본문 없이 답하는 서버. 이런 서버에서도 미리 맺은 연결이 쓰여야 한다.
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	hc, pool := newHTTPClient(1000, 2*time.Second)
	defer pool.close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	if got := pool.preconnect(context.Background(), []string{addr}, 30); got != 30 {
		t.Fatalf("연결 30개를 맺어야 하는데 %d개다", got)
	}
	time.Sleep(50 * time.Millisecond)
	if conns.Load() != 30 {
		t.Fatalf("서버가 받은 연결이 %d개다. 30개여야 한다", conns.Load())
	}

	p := plan(srv.URL, 1, time.Second)
	p.burst = 30
	st := computeStats(runLoad(context.Background(), hc, p), 1)
	if st.ok != 31 {
		t.Fatalf("31건 모두 성공해야 하는데 %d건이다", st.ok)
	}
	if extra := conns.Load() - 30; extra > 1 {
		t.Fatalf("한꺼번에 보낸 30건은 미리 맺은 연결을 써야 하는데 %d개가 새로 열렸다", extra)
	}
}

func TestRunLoadSendsPairsAtTheSameTime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()

	p := plan(srv.URL, 10, time.Second)
	p.burst = 20
	p.together = func(i int) bool { return i < 20 && i%10 == 9 }
	out := runLoad(context.Background(), testClient(1000, 2*time.Second), p)

	// 20건이 0.2초에 고르게(10ms 간격). 9번째는 8번째와, 19번째는 18번째와 같은 시각이다.
	if out.samples[9].intended != out.samples[8].intended || out.samples[19].intended != out.samples[18].intended {
		t.Fatalf("짝이 같은 시각이 아니다: %v/%v, %v/%v",
			out.samples[8].intended, out.samples[9].intended, out.samples[18].intended, out.samples[19].intended)
	}
	if out.samples[8].intended != 80*time.Millisecond || out.samples[10].intended != 100*time.Millisecond {
		t.Fatalf("다른 요청의 시각은 그대로여야 한다: %v, %v", out.samples[8].intended, out.samples[10].intended)
	}
}

// 문제가 적은 헤더가 요청에 실려 가고, 응답의 헤더를 문제가 읽을 수 있다. 3xx 응답은 따라가지 않는다.
func TestSendCarriesHeadersAndDoesNotFollowRedirects(t *testing.T) {
	var followed atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/go":
			w.Header().Set("Location", "/landed")
			w.Header().Set("X-Key", r.Header.Get("Idempotency-Key"))
			w.WriteHeader(http.StatusFound)
		default:
			followed.Add(1)
		}
	}))
	defer srv.Close()

	resp := send(context.Background(), testClient(10, time.Second), srv.URL, problem.Request{
		Path:   "/go",
		Header: map[string]string{"Idempotency-Key": "k-1"},
	}, time.Second)
	if resp.Err != nil || resp.Status != http.StatusFound {
		t.Fatalf("status=%d err=%v, 302 를 그대로 받아야 한다", resp.Status, resp.Err)
	}
	if resp.Header.Get("Location") != "/landed" || resp.Header.Get("X-Key") != "k-1" {
		t.Fatalf("헤더: %v", resp.Header)
	}
	if followed.Load() != 0 {
		t.Fatal("302 를 따라가서 요청을 한 번 더 보냈다")
	}
}

// 응답을 받지 못한 요청은 Classify 로 가지 않는다. 대신 따로 알려 준다. 서버가 처리했는지 알 수 없는 요청이다.
// 한도를 넘어 아예 보내지 못한 요청은 ErrNotSent 로 구분한다.
//
// 다섯 건 가운데 앞의 세 건을 같은 순간에 보낸다. 응답을 기다릴 수 있는 자리가 둘뿐이라 셋째 건은 보내지 못한다.
// 나간 두 건은 답을 받지 못하고 0.3초에 시간 초과가 된다. 0.6초와 0.8초의 두 건은 답을 받는다.
func TestRunLoadReportsRequestsWithoutAnAnswer(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hang" {
			<-block
		}
	}))
	defer srv.Close()
	defer close(block)

	var (
		mu       sync.Mutex
		timedOut []problem.Response
		notSent  []int
		answered atomic.Int64
	)
	p := loadPlan{
		rate: 5, duration: time.Second, timeout: 300 * time.Millisecond, maxInFlight: 2,
		targets: []string{srv.URL},
		next: func(i int) problem.Request {
			if i < 2 {
				return problem.Request{Instance: -1, Path: "/hang", Data: i}
			}
			return problem.Request{Instance: -1, Path: "/", Data: i}
		},
		together: func(i int) bool { return i == 1 || i == 2 },
		classify: func(problem.Request, problem.Response) problem.Verdict { answered.Add(1); return problem.Pass() },
		missed: func(req problem.Request, resp problem.Response) {
			mu.Lock()
			defer mu.Unlock()
			if errors.Is(resp.Err, problem.ErrNotSent) {
				notSent = append(notSent, req.Data.(int))
				return
			}
			timedOut = append(timedOut, resp)
		},
		start: time.Now(),
	}
	out := runLoad(context.Background(), testClient(2, 300*time.Millisecond), p)

	if out.planned != 5 || len(timedOut) != 2 || len(notSent) != 1 || notSent[0] != 2 || answered.Load() != 2 {
		t.Fatalf("계획 %d건, 시간 초과 %d건, 보내지 못한 것 %v, 답을 받은 것 %d건", out.planned, len(timedOut), notSent, answered.Load())
	}
	for _, resp := range timedOut {
		if resp.Err == nil || resp.SentAt < 0 || resp.SentAt > 100*time.Millisecond || resp.DoneAt-resp.SentAt < 280*time.Millisecond {
			t.Errorf("시간 초과한 요청의 시각이 이상하다: sent=%v done=%v err=%v", resp.SentAt, resp.DoneAt, resp.Err)
		}
	}
}

// 서버가 여러 대면 연결을 동시에 미리 맺는다. 요청이 나가지 않는 틈이 서버 수만큼 길어지지 않는다.
func TestPreconnectDialsEveryServerAtTheSameTime(t *testing.T) {
	var servers []*httptest.Server
	var addrs []string
	for range 4 {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
		defer srv.Close()
		servers = append(servers, srv)
		addrs = append(addrs, strings.TrimPrefix(srv.URL, "http://"))
	}
	_, pool := newHTTPClient(1000, 2*time.Second)
	defer pool.close()

	began := time.Now()
	if got := pool.preconnect(context.Background(), addrs, 100); got != 400 {
		t.Fatalf("연결 400개를 맺어야 하는데 %d개다", got)
	}
	took := time.Since(began)
	// 한 대에 100개를 1ms 에 하나씩 맺으면 0.1초 남짓이다. 네 대를 차례로 맺으면 0.4초를 넘는다.
	if took > 300*time.Millisecond {
		t.Errorf("네 대에 연결을 맺는 데 %v 걸렸다. 동시에 맺으면 한 대만큼만 걸려야 한다", took)
	}
	pool.mu.Lock()
	defer pool.mu.Unlock()
	for _, addr := range addrs {
		if len(pool.ready[addr]) != 100 {
			t.Errorf("%s 에 맺어 둔 연결이 %d개다", addr, len(pool.ready[addr]))
		}
	}
}

// 연결을 받지 않는 서버를 끝까지 기다리지 않는다. 몇 번 맺지 못하면 그 서버는 그만두고, 다른 서버의 연결은 그대로 맺는다.
func TestPreconnectGivesUpOnAServerThatDoesNotAccept(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	defer srv.Close()
	good := strings.TrimPrefix(srv.URL, "http://")
	// 아무도 듣지 않는 주소: 잡았다가 바로 놓은 포트.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	_ = ln.Close()

	_, pool := newHTTPClient(1000, 2*time.Second)
	defer pool.close()
	began := time.Now()
	got := pool.preconnect(context.Background(), []string{good, dead}, 50)
	if got != 50 {
		t.Errorf("받아 주는 서버의 연결 50개만 맺어야 하는데 %d개다", got)
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("받지 않는 서버 때문에 %v 를 기다렸다", took)
	}
}

// 미리 맺어 둔 연결을 닫은 뒤에는 새 연결을 맺는다. 죽은 연결을 요청에 건네지 않는다.
func TestClosedSpareConnectionsAreNotHandedOut(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")
	hc, pool := newHTTPClient(1000, 2*time.Second)
	defer hc.CloseIdleConnections()
	if got := pool.preconnect(context.Background(), []string{addr}, 5); got != 5 {
		t.Fatalf("연결 5개를 맺어야 하는데 %d개다", got)
	}
	// 서버가 맺어 둔 연결을 모두 끊는다(서버를 껐다 켠 것과 같다).
	srv.CloseClientConnections()
	time.Sleep(50 * time.Millisecond)

	pool.close()
	for i := 0; i < 5; i++ {
		resp := send(context.Background(), hc, srv.URL, problem.Request{Path: "/"}, 2*time.Second)
		if resp.Err != nil || resp.Status != 200 {
			t.Fatalf("%d번째 요청: 상태 %d, 오류 %v", i+1, resp.Status, resp.Err)
		}
	}
	pool.mu.Lock()
	left := len(pool.ready[addr])
	pool.mu.Unlock()
	if left != 0 {
		t.Errorf("닫은 뒤에도 맺어 둔 연결이 %d개 남아 있다", left)
	}
}
