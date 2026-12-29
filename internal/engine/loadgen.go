package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"loadleague/internal/problem"
)

// 부하는 "초당 N건"을 고정해서 넣는다. i번째 요청을 보낼 시각은 시작 시각 + i/N 초로 미리 정해져 있고,
// 요청마다 따로 보내므로 서버가 느려져도 다음 요청은 정해진 시각에 나간다. 서버가 밀릴 때 요청이
// 줄어들어 지연이 가려지는 일이 없다.
//
// 시간은 둘로 나눠 잰다.
//   - 응답 시간(latency): 실제로 보낸 순간부터 응답을 다 받은 순간까지. 서버의 몫이다.
//   - 보내기 지연(lag): 보내기로 한 시각보다 얼마나 늦게 보냈는가. 채점기와 PC 의 몫이다.
// 보내기 지연이 크면 정해진 부하를 만들지 못한 것이라 그 단계를 판정하지 않는다(run.go 의 maxLagP99).

type sampleKind uint8

const (
	kindOK sampleKind = iota
	kindFailed
	kindViolated
	kindShed // 응답을 기다리는 요청이 한도를 넘어, 이 요청은 보내지 못했다
)

type failCause uint8

const (
	causeNone failCause = iota
	causeTimeout
	causeConnect
	causeServerError
	causeOther
)

type sample struct {
	intended time.Duration // 구간 시작부터 보내기로 한 시각
	lag      time.Duration // 실제로 보낸 시각 - 보내기로 한 시각
	latency  time.Duration // 응답을 다 받은 시각 - 실제로 보낸 시각
	kind     sampleKind
	cause    failCause
}

type ruleHits struct {
	count    int
	evidence []string
}

const (
	maxEvidencePerRule = 3
	maxBodyBytes       = 64 << 10
)

// BurstWindow 는 몰리는 구간의 길이다. 단계에 burst 가 있으면 그만큼의 요청을 이 시간 안에 고르게 보낸다.
//
// "한순간에 전부"가 아니라 길이를 정해 둔 이유: 한순간에 보내라고 하면 실제로 얼마나 촘촘히 나가는지가
// 채점하는 PC 의 속도에 달리고, 요청마다 보내기로 한 시각이 없어서 제때 보냈는지도 확인할 수 없다.
const BurstWindow = 200 * time.Millisecond

type loadPlan struct {
	burst       int // 처음 BurstWindow 동안 보내는 요청 수. 그 뒤에 rate 로 duration 동안 이어서 보낸다
	rate        int
	duration    time.Duration
	timeout     time.Duration
	maxInFlight int
	targets     []string // "http://주소:포트"
	next        func(i int) problem.Request
	classify    func(problem.Request, problem.Response) problem.Verdict // nil 이면 판정하지 않는다
	missed      func(problem.Request, problem.Response)                 // 응답을 받지 못한 요청을 알린다. nil 가능
	together    func(i int) bool                                        // 참이면 i번째를 바로 앞 요청과 같은 시각에 보낸다. nil 가능
	start       time.Time                                               // 구간이 시작하는 시각. 비어 있으면 runLoad 가 부른 순간이다
}

type loadOutcome struct {
	samples    []sample // 실제로 다룬 요청만 들어 있다. 중간에 멈추면 계획보다 짧다
	planned    int
	violations map[string]*ruleHits
}

// dialPool 은 미리 맺어 둔 연결을 들고 있다가, HTTP 클라이언트가 새 연결을 달라고 할 때 먼저 건네준다.
//
// 한꺼번에 몰리는 요청을 연결부터 새로 맺게 하면, 잰 시간에 서버가 요청을 처리한 시간이 아니라 운영체제가
// 연결을 받아 준 시간이 섞인다. 받지 못한 연결은 1초 뒤에야 다시 시도되어 차이가 크다. 그래서 연결은 미리
// 조금씩 나눠 맺어 두고, 채점 구간에서는 그 연결로 요청만 보낸다.
type dialPool struct {
	dialer net.Dialer
	mu     sync.Mutex
	ready  map[string][]net.Conn // "주소:포트" 별로 미리 맺어 둔 연결
}

func (p *dialPool) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	p.mu.Lock()
	if conns := p.ready[addr]; len(conns) > 0 {
		c := conns[len(conns)-1]
		p.ready[addr] = conns[:len(conns)-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()
	return p.dialer.DialContext(ctx, network, addr)
}

// preconnect 는 주소마다 연결을 perAddr 개씩 맺어 둔다. 맺은 수를 돌려준다.
//
// 한 서버에는 1ms 에 하나씩 나눠 맺는다(한꺼번에 맺으면 서버가 받지 못하는 연결이 생긴다). 서버가 여러 대면 동시에 맺는다.
// 맺는 동안에는 요청이 나가지 않으므로, 준비 구간과 채점 구간 사이의 이 틈이 서버 수만큼 길어지지 않게 한다.
//
// 서버가 연결을 받지 않으면 연결 하나를 맺는 데 제한 시간(2초)이 다 걸린다. 그런 서버를 끝까지 기다리지 않는다:
// 연결을 잇달아 preconnectGiveUp 번 맺지 못한 서버는 거기서 그만둔다. 맺지 못한 연결은 채점 구간에서 새로 맺게 된다.
func (p *dialPool) preconnect(ctx context.Context, addrs []string, perAddr int) int {
	var n atomic.Int64
	var wg sync.WaitGroup
	for _, addr := range addrs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			failed := 0
			for i := 0; i < perAddr && ctx.Err() == nil && failed < preconnectGiveUp; i++ {
				c, err := p.dialer.DialContext(ctx, "tcp", addr)
				if err != nil {
					failed++
					continue
				}
				failed = 0
				p.mu.Lock()
				p.ready[addr] = append(p.ready[addr], c)
				p.mu.Unlock()
				n.Add(1)
				time.Sleep(time.Millisecond)
			}
		}()
	}
	wg.Wait()
	return int(n.Load())
}

// preconnectGiveUp 은 한 서버에 연결을 잇달아 이만큼 맺지 못하면 미리 맺기를 그만두는 횟수다.
const preconnectGiveUp = 3

// close 는 쓰이지 않고 남은 연결을 닫는다.
func (p *dialPool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for addr, conns := range p.ready {
		for _, c := range conns {
			_ = c.Close()
		}
		delete(p.ready, addr)
	}
}

func newHTTPClient(maxInFlight int, timeout time.Duration) (*http.Client, *dialPool) {
	pool := &dialPool{
		dialer: net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second},
		ready:  map[string][]net.Conn{},
	}
	return &http.Client{
		Transport: &http.Transport{
			DialContext:           pool.DialContext,
			MaxIdleConnsPerHost:   maxInFlight,
			IdleConnTimeout:       60 * time.Second,
			DisableCompression:    true,
			ResponseHeaderTimeout: timeout,
		},
		// 3xx 응답은 따라가지 않는다. 서버가 어디로 보내라고 답했는지를 문제가 그대로 본다.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, pool
}

func runLoad(ctx context.Context, hc *http.Client, p loadPlan) loadOutcome {
	total := p.burst + p.rate*int(p.duration/time.Second)
	// i번째 요청을 보내기로 한 시각. 앞의 burst 개는 BurstWindow 안에 고르게, 그 뒤는 일정한 간격이다.
	offset := func(i int) time.Duration {
		for i > 0 && p.together != nil && p.together(i) {
			i-- // 앞 요청과 같은 시각
		}
		if i < p.burst {
			return time.Duration(float64(i) * float64(BurstWindow) / float64(p.burst))
		}
		after := time.Duration(0)
		if p.burst > 0 {
			after = BurstWindow
		}
		return after + time.Duration(float64(i-p.burst)*float64(time.Second)/float64(p.rate))
	}
	out := loadOutcome{
		samples:    make([]sample, total),
		planned:    total,
		violations: map[string]*ruleHits{},
	}
	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		sem = make(chan struct{}, p.maxInFlight)
	)
	start := p.start
	if start.IsZero() {
		start = time.Now()
	}

	dispatch := func(i int) {
		s := &out.samples[i]
		s.intended = offset(i)
		req := p.next(i)
		select {
		case sem <- struct{}{}:
		default:
			now := time.Since(start)
			s.kind, s.lag = kindShed, now-s.intended
			if p.missed != nil {
				p.missed(req, problem.Response{Err: problem.ErrNotSent, SentAt: now, DoneAt: now})
			}
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			target := p.targets[pickTarget(req.Instance, i, len(p.targets))]
			sentAt := time.Since(start)
			s.lag = sentAt - s.intended
			resp := send(ctx, hc, target, req, p.timeout)
			doneAt := time.Since(start)
			s.latency = doneAt - sentAt
			resp.SentAt, resp.DoneAt = sentAt, doneAt
			if resp.Err != nil {
				s.kind, s.cause = kindFailed, causeOf(resp.Err)
				if p.missed != nil {
					p.missed(req, resp)
				}
				return
			}
			if p.classify == nil {
				return
			}
			switch v := p.classify(req, resp); v.Kind {
			case problem.OK:
			case problem.Failed:
				s.kind, s.cause = kindFailed, causeOther
				if resp.Status >= 500 {
					s.cause = causeServerError
				}
			case problem.Violated:
				s.kind = kindViolated
				mu.Lock()
				h := out.violations[v.Rule]
				if h == nil {
					h = &ruleHits{}
					out.violations[v.Rule] = h
				}
				h.count++
				if len(h.evidence) < maxEvidencePerRule {
					h.evidence = append(h.evidence, v.Evidence)
				}
				mu.Unlock()
			}
		}()
	}

	// 깰 때마다 그 시각까지 보냈어야 하는 요청을 모두 보내고, 다음 요청의 시각까지 다시 잔다.
	done := 0
	for done < total && ctx.Err() == nil {
		for now := time.Since(start); done < total && offset(done) <= now; done++ {
			dispatch(done)
		}
		if done < total {
			sleepUntil(start, offset(done))
		}
	}
	wg.Wait()
	out.samples = out.samples[:done]
	return out
}

// sleepUntil 은 구간 시작으로부터 offset 이 지날 때까지 잔다.
//
// 한 번에 길게 자면 늦게 깬다. 가상 머신 위의 Docker 에서 재 보니 20ms 를 자면 100번에 한 번은 7ms 넘게
// 늦었다. 그래서 0.5ms 씩 끊어 잔다. 같은 조건에서 짧게 잘 때는 1ms 안쪽으로 늦었다.
// 자지 않고 계속 확인하며 기다리는 방식은 더 정확해 보이지만 쓰지 않는다. 채점기가 CPU 두 개를 다 쓰고도
// 초당 1,000~5,000건에서 보내기 지연 p99 가 0.1ms 에서 38ms 까지 들쭉날쭉했다.
func sleepUntil(start time.Time, offset time.Duration) {
	for {
		r := offset - time.Since(start)
		if r <= 0 {
			return
		}
		if r > 500*time.Microsecond {
			r = 500 * time.Microsecond
		}
		time.Sleep(r)
	}
}

func pickTarget(want, seq, n int) int {
	if want >= 0 && want < n {
		return want
	}
	return seq % n
}

func send(ctx context.Context, hc *http.Client, base string, r problem.Request, timeout time.Duration) problem.Response {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	method := r.Method
	if method == "" {
		method = http.MethodGet
	}
	var body io.Reader
	if len(r.Body) > 0 {
		body = bytes.NewReader(r.Body)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+r.Path, body)
	if err != nil {
		return problem.Response{Err: err}
	}
	if r.ContentType != "" {
		req.Header.Set("Content-Type", r.ContentType)
	}
	for k, v := range r.Header {
		req.Header.Set(k, v)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return problem.Response{Err: err}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return problem.Response{Status: resp.StatusCode, Header: resp.Header, Body: b, Err: err}
	}
	// 남은 본문을 비워야 같은 연결을 다음 요청에 다시 쓸 수 있다.
	_, _ = io.Copy(io.Discard, resp.Body)
	return problem.Response{Status: resp.StatusCode, Header: resp.Header, Body: b}
}

func causeOf(err error) failCause {
	var ne net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return causeTimeout
	case errors.As(err, &ne) && ne.Timeout():
		return causeTimeout
	case errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.ECONNRESET),
		errors.Is(err, syscall.EPIPE), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return causeConnect
	default:
		return causeOther
	}
}
