// Package orderevents 는 주문 이벤트 전달 문제(011-order-events)의 채점 내용이다.
//
// 채점기는 주문을 만들고, 조금 뒤에 결제하거나 취소한다. 주문 열 건 가운데 한 건은 결제와 취소를 같은 순간에
// 서로 다른 서버로 보낸다. 서버는 주문이 바뀔 때마다 이벤트를 받는 쪽에 보내야 하는데, 받는 쪽은 채점기가 흉내 낸다.
// 받는 쪽은 단계마다 정해진 시각에 죽거나 느려진다.
//
// 규칙은 두 가지 기록을 맞춰 보며 확인한다.
//   - 요청 기록: 어떤 주문에 무엇을 보냈고 언제 무엇이라고 답을 받았는지.
//   - 받는 쪽의 기록: 어떤 이벤트가 언제 왔고 무엇이라고 답했는지.
//
// 응답을 받지 못한 변경은 처리됐는지 알 수 없으므로, 그 이벤트는 와도 되고 안 와도 된다고 본다.
package orderevents

import (
	"container/heap"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"loadleague/internal/check"
	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat  = "R1"
	ruleDeliver = "R2"
	ruleGhost   = "R3"
	ruleOrder   = "R4"
	ruleID      = "R5"
	ruleRetry   = "R6"
)

const receiverName = "receiver"

// 받는 쪽의 시각표. 채점 구간 시작부터의 시각이다.
//
// 죽음과 느림은 앞쪽에 몰아 둔다. 빠른 전달(R2)은 받는 쪽이 calmBefore 넘게 정상이던 때의 변경에만 보는데, 장애가 뒤쪽에
// 있으면 그런 변경이 채점 구간의 맨 앞에만 있고, 장애를 겪은 뒤의 서버는 보지 못한다. 지금 값으로는 죽음이 5초, 느림이 9초에
// 끝나므로, 느림이 없는 1단계는 10초, 2단계부터는 14초에 보낸 변경부터 다시 본다. 3단계부터는 그 기한(응답 + 2.2초)이
// 받는 쪽이 다시 죽는 crashAt 앞에 와야 하므로, 15.8초 전에 응답을 받은 변경까지다.
const (
	downAt  = 3 * time.Second  // 이때부터 params.down_sec 초 동안 죽는다
	slowAt  = 6 * time.Second  // 이때부터 params.slow_sec 초 동안 느리다
	crashAt = 18 * time.Second // params.crash 가 1 이면 이때부터 Verify 가 정상으로 돌릴 때까지 죽는다
)

// 받는 쪽이 답하기까지 걸리는 시간.
const (
	normalDelay = 20 * time.Millisecond
	slowDelay   = 2 * time.Second
)

const (
	settle     = 10 * time.Second       // 받는 쪽이 정상이 된 뒤(서버가 다시 뜬 뒤) 기다리는 시간
	settleWait = 500 * time.Millisecond // 도착은 답한 뒤에야 적히므로 기한보다 조금 더 기다린다
	calmBefore = 5 * time.Second        // 빠른 전달을 보려면 변경 요청을 보내기 이만큼 전부터 기한까지 정상이어야 한다
	fastWithin = 2 * time.Second        // 받는 쪽이 정상이면 변경의 응답을 받은 뒤 이 안에 전달돼야 한다
	fastSlack  = 200 * time.Millisecond // 설계서에 적힌 여유
	pollEvery  = 100 * time.Millisecond // 기다리는 동안 다 전달됐는지 보는 간격
	maxBody    = 64 << 10
)

// 같은 이벤트를 다시 보내는 한도(R6): 1초에 3번까지다. 서버가 정하는 것은 보낸 시각인데 채점기가 아는 것은 받는 쪽에 도착한
// 시각이라, 여유만큼 좁혀서 본다. 같은 이벤트가 retryWindow-retrySlack 안에 4번 도착했을 때만 위반이다.
const (
	retryWindow = time.Second
	retrySlack  = 200 * time.Millisecond // 설계서에 적힌 여유
)

// 상태 확인에서 주문을 하나씩 물어보는 수의 한도. 넘으면 그만큼만 골라서 본다.
const maxOrderChecks = 500

// 채점기가 정하는 주문의 앞날. 백분율이다.
const (
	payShare    = 60
	cancelShare = 25
	pairShare   = 10 // 결제와 취소를 같은 순간에 서로 다른 서버로
	resendEvery = 20 // 결제나 취소가 끝난 주문 이만큼에 한 건은 한 번 더 보낸다
)

type orderEvents struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("011-order-events/problem.json 을 읽지 못했다: " + err.Error())
	}
	if len(m.Stubs) != 1 || m.Stubs[0].Name != receiverName {
		panic("011-order-events: stubs 에 receiver 하나가 있어야 한다")
	}
	for _, lv := range m.Levels {
		if lv.Burst != 0 || lv.DurationSec < 20 || m.App.Instances < 2 {
			panic(fmt.Sprintf("011-order-events %d단계: burst 없이 20초 이상, 서버 두 대 이상이어야 한다(시각표가 그렇게 정해져 있다)", lv.Level))
		}
	}
	problem.Register(&orderEvents{meta: m})
}

func (p *orderEvents) Meta() problem.Meta { return p.meta }

func (p *orderEvents) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	r := &run{
		rng:      rand.New(rand.NewPCG(seed, uint64(lv.Level))),
		loadEnd:  time.Duration(lv.DurationSec) * time.Second,
		downFor:  time.Duration(lv.Params["down_sec"]) * time.Second,
		slowFor:  time.Duration(lv.Params["slow_sec"]) * time.Second,
		crash:    lv.Params["crash"] == 1,
		byID:     map[string]*order{},
		together: make([]bool, lv.Requests()+1),
	}
	r.healedAt.Store(-1)
	r.now = r.clock.Now
	r.pause = check.Sleep
	return r
}

// ── 주문과 요청의 기록 ─────────────────────────────────────────────

type kind uint8

const (
	create kind = iota
	pay
	cancel
)

// eventType 은 그 변경이 만드는 이벤트의 type 이다.
func (k kind) eventType() string {
	switch k {
	case pay:
		return "ORDER_PAID"
	case cancel:
		return "ORDER_CANCELLED"
	}
	return "ORDER_CREATED"
}

func (k kind) seq() int {
	if k == create {
		return 1
	}
	return 2
}

func (k kind) label() string {
	switch k {
	case pay:
		return "결제"
	case cancel:
		return "취소"
	}
	return "주문 만들기"
}

// status 는 그 변경이 끝난 뒤 GET /orders/{id} 가 돌려줘야 하는 상태다.
func (k kind) status() string {
	switch k {
	case pay:
		return "PAID"
	case cancel:
		return "CANCELLED"
	}
	return "CREATED"
}

type outcome uint8

const (
	pending  outcome = iota // 보냈고 아직 결과를 모른다
	notSent                 // 채점기가 보내지 못했다. 서버는 받은 적이 없다
	unknown                 // 응답이 없거나 5xx 였다. 처리됐는지 모른다
	done                    // 성공(201, 200)
	rejected                // 409
)

// change 는 주문 하나에 보낸 요청 하나다.
type change struct {
	kind   kind
	result outcome
	span   check.Span
	paired bool // 결제와 취소를 같은 순간에 보낸 것의 한쪽이다
	resend bool // 이미 끝난 주문에 한 번 더 보낸 것이다
}

// order 는 채점기가 만든 주문 하나다.
type order struct {
	id     string
	amount int64
	warm   bool // 준비 구간의 주문. 만들기 요청의 결과를 모른다

	// 만들 때 미리 정해 둔 앞날
	next        kind // 결제나 취소. none 이면 아무것도 하지 않는다
	none        bool
	pair        bool
	after       time.Duration
	resend      bool
	resendKind  kind
	resendAfter time.Duration

	resendQueued bool
	changes      []change // [0] 은 만들기
}

func (o *order) created() *change { return &o.changes[0] }

// succeeded 는 성공 응답을 받은 결제·취소다. 없으면 nil.
func (o *order) succeeded() *change {
	for i := 1; i < len(o.changes); i++ {
		if o.changes[i].result == done {
			return &o.changes[i]
		}
	}
	return nil
}

// followUp 은 정해진 시각에 보낼 결제·취소다.
type followUp struct {
	due   time.Duration
	o     *order
	kinds []kind // 둘이면 같은 순간에 서로 다른 서버로 보낸다
	again bool
}

type followHeap []followUp

func (h followHeap) Len() int           { return len(h) }
func (h followHeap) Less(i, j int) bool { return h[i].due < h[j].due }
func (h followHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *followHeap) Push(x any)        { *h = append(*h, x.(followUp)) }
func (h *followHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// ref 는 요청이 어느 주문의 몇 번째 변경인지다(Request.Data).
type ref struct {
	o *order
	c int
}

// ── 받는 쪽의 기록 ────────────────────────────────────────────────

type state uint8

const (
	normal state = iota
	down
	slow
)

// event 는 받는 쪽에 온 이벤트의 본문이다.
type event struct {
	EventID string `json:"eventId"`
	OrderID string `json:"orderId"`
	Seq     int    `json:"seq"`
	Type    string `json:"type"`
	Amount  int64  `json:"amount"`
}

// arrival 은 받는 쪽이 받은 요청 하나다. status 가 0 이면 받는 쪽이 느릴 때 보낸 쪽이 답을 기다리지 않고 연결을 끊었다.
type arrival struct {
	at, reply time.Duration
	status    int
	ev        event
	bad       string // 본문을 읽지 못한 까닭. 비어 있으면 읽었다
}

type eventKey struct {
	order string
	seq   int
	typ   string
}

type run struct {
	rng              *rand.Rand
	loadEnd          time.Duration
	downFor, slowFor time.Duration
	crash            bool
	clock            check.Clock
	now              func() time.Duration                            // 채점 구간 시작부터의 시각. 테스트에서 바꾼다
	pause            func(ctx context.Context, d time.Duration) bool // 기다린다. 테스트에서 바꾼다

	mu       sync.Mutex
	orders   []*order // 채점 구간의 주문, 만든 순서대로
	warm     []*order
	byID     map[string]*order
	queue    followHeap
	together []bool // Next 한 고루틴만 쓴다
	second   *problem.Request

	healedAt atomic.Int64 // Verify 가 받는 쪽을 정상으로 돌린 시각. 음수면 아직이다

	amu      sync.Mutex
	arrivals []arrival
}

func (r *run) Started(at time.Time) { r.clock.Start(at) }

func (r *run) Stubs() map[string]http.Handler {
	return map[string]http.Handler{receiverName: http.HandlerFunc(r.serveReceiver)}
}

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func (r *run) newOrder(id string, warm bool) *order {
	o := &order{id: id, amount: 1000 + int64(r.rng.IntN(99_001)), warm: warm}
	switch n := r.rng.IntN(100); {
	case n < payShare:
		o.next = pay
	case n < payShare+cancelShare:
		o.next = cancel
	case n < payShare+cancelShare+pairShare:
		o.pair = true
		o.next = pay
		if r.rng.IntN(2) == 0 {
			o.next = cancel // 먼저 내보내는 쪽
		}
	default:
		o.none = true
	}
	o.after = 300*time.Millisecond + time.Duration(r.rng.Int64N(int64(1200*time.Millisecond)))
	o.resend = !o.none && r.rng.IntN(resendEvery) == 0
	o.resendKind = pay
	if r.rng.IntN(2) == 0 {
		o.resendKind = cancel
	}
	o.resendAfter = 500*time.Millisecond + time.Duration(r.rng.Int64N(int64(500*time.Millisecond)))
	o.changes = []change{{kind: create}}
	if warm {
		o.changes[0].result = unknown
	}
	r.mu.Lock()
	r.byID[id] = o
	r.mu.Unlock()
	return o
}

func createRequest(o *order, data any) problem.Request {
	return problem.Request{
		Instance:    -1,
		Method:      "POST",
		Path:        "/orders",
		Body:        []byte(fmt.Sprintf(`{"orderId":%q,"amount":%d}`, o.id, o.amount)),
		ContentType: "application/json",
		Data:        data,
	}
}

func changeRequest(o *order, k kind, c, instance int) problem.Request {
	action := "pay"
	if k == cancel {
		action = "cancel"
	}
	return problem.Request{Instance: instance, Method: "POST", Path: "/orders/" + o.id + "/" + action, Data: ref{o, c}}
}

// Warmup 은 준비 구간의 주문을 만든다. 뒤따르는 요청은 없다.
func (r *run) Warmup(i int) problem.Request {
	o := r.newOrder(fmt.Sprintf("w-%06d", i), true)
	r.warm = append(r.warm, o)
	return createRequest(o, nil)
}

// Next 는 보낼 때가 된 결제·취소가 있으면 그것을, 없으면 새 주문을 보낸다.
func (r *run) Next(i int) problem.Request {
	if r.second != nil {
		req := *r.second
		r.second = nil
		r.mu.Lock()
		rf := req.Data.(ref)
		rf.o.changes = append(rf.o.changes, change{kind: kindOf(req.Path), paired: true})
		r.mu.Unlock()
		return req
	}
	now := r.now()
	r.mu.Lock()
	if len(r.queue) > 0 && r.queue[0].due <= now {
		f := heap.Pop(&r.queue).(followUp)
		o := f.o
		c := len(o.changes)
		if len(f.kinds) == 2 {
			o.changes = append(o.changes, change{kind: f.kinds[0], paired: true})
			second := changeRequest(o, f.kinds[1], c+1, 1)
			r.second = &second
			r.together[i+1] = true
			r.mu.Unlock()
			return changeRequest(o, f.kinds[0], c, 0)
		}
		o.changes = append(o.changes, change{kind: f.kinds[0], resend: f.again})
		r.mu.Unlock()
		return changeRequest(o, f.kinds[0], c, -1)
	}
	r.mu.Unlock()
	o := r.newOrder(fmt.Sprintf("o-%06d", len(r.orders)), false)
	r.orders = append(r.orders, o)
	return createRequest(o, ref{o, 0})
}

func kindOf(path string) kind {
	if strings.HasSuffix(path, "/cancel") {
		return cancel
	}
	return pay
}

// Together 는 같은 순간에 보내는 결제·취소의 뒤쪽을 앞 요청과 같은 시각에 보내게 한다.
func (r *run) Together(i int) bool { return i < len(r.together) && r.together[i] }

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	rf, ok := req.Data.(ref)
	if !ok {
		return problem.Pass()
	}
	var body struct {
		Result string `json:"result"`
		Error  string `json:"error"`
	}
	_ = json.Unmarshal(resp.Body, &body)

	r.mu.Lock()
	defer r.mu.Unlock()
	o := rf.o
	c := &o.changes[rf.c]
	c.span = check.SpanOf(resp)
	c.result = unknown
	if resp.Status >= 500 {
		return problem.Fail()
	}
	if c.kind == create {
		switch {
		case resp.Status == 201 && body.Result == "CREATED":
			c.result = done
			if !o.none {
				f := followUp{due: resp.DoneAt + o.after, o: o, kinds: []kind{o.next}}
				if o.pair {
					f.kinds = append(f.kinds, otherOf(o.next))
				}
				heap.Push(&r.queue, f)
			}
			return problem.Pass()
		case resp.Status == 409:
			return problem.Break(ruleFormat, fmt.Sprintf(
				"POST /orders 로 주문 %s 를 처음 보냈는데 상태 409, 본문 %q 로 답했습니다(채점기는 같은 주문을 두 번 만들지 않습니다)",
				o.id, check.Clip(string(resp.Body), 60)))
		}
		return problem.Break(ruleFormat, fmt.Sprintf(
			"POST /orders (%s) 에 상태 %d, 본문 %q 로 답했습니다(상태 201 과 {\"result\":\"CREATED\"} 여야 합니다)",
			o.id, resp.Status, check.Clip(string(resp.Body), 60)))
	}
	switch {
	case resp.Status == 200 && body.Result == c.kind.status():
		c.result = done
	case resp.Status == 409 && body.Error == "INVALID_STATE":
		c.result = rejected
	default:
		return problem.Break(ruleFormat, fmt.Sprintf(
			"%s %s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 {\"result\":%q}, 또는 상태 409 와 {\"error\":\"INVALID_STATE\"} 여야 합니다)",
			req.Method, req.Path, resp.Status, check.Clip(string(resp.Body), 60), c.kind.status()))
	}
	if o.resend && !o.resendQueued && !c.resend {
		o.resendQueued = true
		heap.Push(&r.queue, followUp{due: resp.DoneAt + o.resendAfter, o: o, kinds: []kind{o.resendKind}, again: true})
	}
	return problem.Pass()
}

func otherOf(k kind) kind {
	if k == pay {
		return cancel
	}
	return pay
}

// Missed 는 응답을 받지 못한 요청을 적는다. 서버가 처리했을 수도 있다.
func (r *run) Missed(req problem.Request, resp problem.Response) {
	rf, ok := req.Data.(ref)
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	c := &rf.o.changes[rf.c]
	c.span = check.SpanOf(resp)
	c.result = unknown
	if resp.Err == problem.ErrNotSent {
		c.result = notSent
	}
}

// ── 받는 쪽 ──────────────────────────────────────────────────────

// stateAt 은 t 시각에 받는 쪽이 어떤 상태인지다. 채점 구간이 시작하기 전과 Verify 가 정상으로 돌린 뒤에는 정상이다.
func (r *run) stateAt(t time.Duration) state {
	healed := time.Duration(r.healedAt.Load())
	switch {
	case t < 0 || (healed >= 0 && t >= healed):
		return normal
	case r.crash && t >= crashAt:
		return down
	case t >= downAt && t < downAt+r.downFor:
		return down
	case t >= slowAt && t < slowAt+r.slowFor:
		return slow
	}
	return normal
}

// calm 은 [from, to] 내내 받는 쪽이 정상이었는지다. 부하가 끝난 뒤로 넘어가면 판단하지 않는다(거짓).
func (r *run) calm(from, to time.Duration) bool {
	if to > r.loadEnd {
		return false
	}
	overlaps := func(at, length time.Duration) bool { return length > 0 && from < at+length && to >= at }
	return !overlaps(downAt, r.downFor) && !overlaps(slowAt, r.slowFor) && !(r.crash && to >= crashAt)
}

// admit 은 받는 쪽에 도착한 본문을 읽고 어떻게 답할지 정한다.
func (r *run) admit(at time.Duration, body []byte) (a arrival, delay time.Duration) {
	a = arrival{at: at}
	if err := json.Unmarshal(body, &a.ev); err != nil {
		a.status, a.bad = http.StatusBadRequest, "본문이 JSON 이 아닙니다"
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			a.bad = fmt.Sprintf("본문의 %s 형식이 맞지 않습니다", typeErr.Field)
			if typeErr.Field == "" {
				// 본문 전체가 배열이나 글자열, 수처럼 객체가 아닌 값이다. 짚을 필드 이름이 없다.
				a.bad = "본문이 JSON 객체가 아닙니다"
			}
		}
		return a, 0
	}
	switch r.stateAt(at) {
	case down:
		a.status = http.StatusServiceUnavailable
		return a, 0
	case slow:
		a.status = http.StatusOK
		return a, slowDelay
	}
	a.status = http.StatusOK
	return a, normalDelay
}

func (r *run) logArrival(a arrival) {
	r.amu.Lock()
	r.arrivals = append(r.arrivals, a)
	r.amu.Unlock()
}

func (r *run) serveReceiver(w http.ResponseWriter, req *http.Request) {
	at := r.now()
	if req.Method != http.MethodPost || req.URL.Path != "/events" {
		http.NotFound(w, req)
		return
	}
	body, err := io.ReadAll(io.LimitReader(req.Body, maxBody))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	a, delay := r.admit(at, body)
	if delay > 0 {
		// 정상일 때는 보낸 쪽이 연결을 어떻게 다루든 정해진 시간 뒤에 답하고, 답한 대로 적는다. 요청을 보낸 뒤 쓰기 쪽만 닫고
		// 답을 기다리는 쪽에서도 요청의 context 는 취소되기 때문에, 취소를 "떠났다"로 읽으면 200 을 받은 서버를 받지 못했다고 적게 된다.
		// 보낸 쪽이 정말 떠났다면 이 답은 버려진다. 그 서버는 200 을 보지 못했으니 다시 보낼 것이고, 전달된 것으로 적힌 시각은
		// 기한과 순서를 볼 때 서버에 유리한 쪽으로만 쓰인다.
		// 느릴 때만 보낸 쪽이 기다리다 끊는 것을 본다.
		var gone <-chan struct{}
		if delay == slowDelay {
			gone = req.Context().Done()
		}
		select {
		case <-time.After(delay):
		case <-gone:
			// 보낸 쪽이 기다리지 않고 끊었다. 답을 받지 못했으므로 전달되지 않은 것이다.
			// 여기서 그냥 돌아가면 net/http 가 빈 200 을 내보내서, 쓰기 쪽만 닫고 기다리던 쪽은 200 을 받는다.
			// 적은 것과 보낸 쪽이 본 것이 같도록, 답 없이 연결을 끊는다.
			a.status, a.reply = 0, r.now()
			r.logArrival(a)
			panic(http.ErrAbortHandler)
		}
	}
	// 답한 시각은 답을 내보내기 직전에 잰다. 보낸 쪽이 이 답을 받은 것은 반드시 그 뒤다.
	a.reply = r.now()
	r.logArrival(a)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(a.status)
	switch a.status {
	case http.StatusOK:
		_, _ = io.WriteString(w, `{"result":"OK"}`)
	case http.StatusServiceUnavailable:
		_, _ = io.WriteString(w, `{"error":"DOWN"}`)
	default:
		_, _ = io.WriteString(w, `{"error":"BAD_REQUEST"}`)
	}
}

func (r *run) snapshot(from int) []arrival {
	r.amu.Lock()
	defer r.amu.Unlock()
	return append([]arrival(nil), r.arrivals[from:]...)
}

// ── 확인 ─────────────────────────────────────────────────────────

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// 3단계부터는 받는 쪽이 죽어 있는 동안 서버를 강제로 껐다 켠다.
	restarted := true
	if r.crash {
		if err := env.CrashApp(ctx); err != nil {
			if ctx.Err() != nil {
				return vs
			}
			restarted = false
			add("", "서버를 강제로 껐다 켠 뒤 다시 준비되지 않아, 이벤트가 모두 전달되는지와 주문의 상태를 확인하지 못했습니다(%v)", err)
		}
	}
	healed := r.now()
	r.healedAt.Store(int64(healed))

	// 성공한 변경의 이벤트가 모두 전달되거나 settle 이 지날 때까지 기다린다.
	need := r.required()
	cursor := 0
	for len(need) > 0 && r.now() < healed+settle+settleWait {
		for _, a := range r.snapshot(cursor) {
			cursor++
			if a.status == http.StatusOK && a.bad == "" {
				delete(need, eventKey{a.ev.OrderID, a.ev.Seq, a.ev.Type})
			}
		}
		if len(need) == 0 || !r.pause(ctx, pollEvery) {
			break
		}
	}
	if ctx.Err() != nil {
		return vs
	}

	arrivals := r.snapshot(0)
	sort.SliceStable(arrivals, func(i, j int) bool { return arrivals[i].at < arrivals[j].at })
	r.checkEvents(arrivals, restarted, add)
	r.checkResponses(add)
	// 서버가 다시 준비되지 않았으면 주문을 물어볼 곳이 없다. 답이 오지 않을 조회를 되풀이하며 기다리지 않는다.
	// 확인하지 못했다는 것은 위에서 이미 알렸다.
	if restarted {
		r.checkOrders(ctx, env, add)
	}
	return vs
}

// required 는 성공 응답을 받아서 반드시 전달돼야 하는 이벤트들이다.
func (r *run) required() map[eventKey]bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	need := map[eventKey]bool{}
	for _, o := range r.orders {
		for _, c := range o.changes {
			if c.result == done {
				need[eventKey{o.id, c.kind.seq(), c.kind.eventType()}] = true
			}
		}
	}
	return need
}

// perOrder 는 받는 쪽의 기록을 주문별로 모은 것이다.
type perOrder struct {
	firstOK      map[eventKey]time.Duration // 처음 200 으로 답한 시각
	hasSeq2      bool
	seq2At       time.Duration            // seq 2 가 처음 도착한 시각. 채점 구간 전이면 check.NotStarted
	seq2Types    map[string]time.Duration // seq 2 로 온 type 과 처음 도착한 시각
	reportedOrd  bool
	reportedType bool
}

type addFunc func(rule, format string, args ...any)

func (r *run) checkEvents(arrivals []arrival, restarted bool, add addFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()

	idOf := map[[2]string]string{}   // (주문, seq) → 처음 본 eventId
	whatOf := map[string][2]string{} // eventId → 처음 본 (주문, seq)
	times := map[string][]time.Duration{}
	orders := map[string]*perOrder{}
	reported := map[string]bool{} // 같은 까닭으로 여러 번 적지 않는다
	once := func(key string) bool {
		if reported[key] {
			return false
		}
		reported[key] = true
		return true
	}
	badBodies := 0

	for _, a := range arrivals {
		ev := a.ev
		if a.bad != "" {
			badBodies++
			if badBodies == 1 {
				add(ruleFormat, "받는 쪽에 %s 온 POST /events 의 %s", when(a.at), a.bad)
			}
			continue
		}
		o := r.byID[ev.OrderID]
		switch {
		case o == nil || o.created().result == notSent:
			if once("order:" + ev.OrderID) {
				add(ruleFormat, "채점기가 만든 적이 없는 주문 %q 의 이벤트가 %s 왔습니다", check.Clip(ev.OrderID, 40), when(a.at))
			}
			continue
		case ev.EventID == "":
			if once("noid:" + ev.OrderID) {
				add(ruleFormat, "%s 의 이벤트(seq %d, %s)가 eventId 없이 %s 왔습니다", ev.OrderID, ev.Seq, ev.Type, when(a.at))
			}
			continue
		}
		valid := (ev.Seq == 1 && ev.Type == "ORDER_CREATED") || (ev.Seq == 2 && (ev.Type == "ORDER_PAID" || ev.Type == "ORDER_CANCELLED"))
		if !valid {
			if once("pair:" + ev.EventID) {
				add(ruleFormat, "%s 의 이벤트 %s 가 seq %d, type %q 로 왔습니다(seq 1 은 ORDER_CREATED, seq 2 는 ORDER_PAID 나 ORDER_CANCELLED 입니다)",
					ev.OrderID, check.Clip(ev.EventID, 40), ev.Seq, check.Clip(ev.Type, 30))
			}
			continue
		}
		if ev.Amount != o.amount && once("amount:"+ev.EventID) {
			add(ruleFormat, "%s 의 금액은 %d 인데 이벤트 %s(%s)의 amount 가 %d 입니다", o.id, o.amount, check.Clip(ev.EventID, 40), ev.Type, ev.Amount)
		}

		// R5: (주문, seq) 와 eventId 는 하나씩 짝이 맞아야 한다.
		what := [2]string{ev.OrderID, strconv.Itoa(ev.Seq)}
		if id, ok := idOf[what]; !ok {
			idOf[what] = ev.EventID
		} else if id != ev.EventID && once("ids:"+what[0]+what[1]) {
			add(ruleID, "%s 의 seq %d 이벤트가 eventId %s 와 %s 로 왔습니다", ev.OrderID, ev.Seq, check.Clip(id, 40), check.Clip(ev.EventID, 40))
		}
		if w, ok := whatOf[ev.EventID]; !ok {
			whatOf[ev.EventID] = what
		} else if w != what && once("same:"+ev.EventID) {
			add(ruleID, "eventId %s 가 서로 다른 이벤트에 쓰였습니다(%s 의 seq %s, %s 의 seq %d)", check.Clip(ev.EventID, 40), w[0], w[1], ev.OrderID, ev.Seq)
		}
		// 채점 구간 전에 온 것은 시각을 모르므로(check.NotStarted) R6 에서 뺀다.
		if a.at >= 0 {
			times[ev.EventID] = append(times[ev.EventID], a.at)
		}

		po := orders[o.id]
		if po == nil {
			po = &perOrder{firstOK: map[eventKey]time.Duration{}, seq2Types: map[string]time.Duration{}}
			orders[o.id] = po
		}
		key := eventKey{o.id, ev.Seq, ev.Type}
		if a.status == http.StatusOK {
			if t, ok := po.firstOK[key]; !ok || a.reply < t {
				po.firstOK[key] = a.reply
			}
		}
		if ev.Seq == 2 {
			if !po.hasSeq2 || a.at < po.seq2At {
				po.hasSeq2, po.seq2At = true, a.at
			}
			if _, ok := po.seq2Types[ev.Type]; !ok {
				po.seq2Types[ev.Type] = a.at
			}
		}
	}
	if badBodies > 1 {
		add(ruleFormat, "받는 쪽이 본문을 읽지 못한 POST /events 가 모두 %d건입니다", badBodies)
	}

	// R6: 같은 eventId 는 1초에 3번까지 올 수 있다. 도착한 시각으로 재므로 여유를 두고, 0.8초 안에 4번 왔을 때만 위반으로 본다.
	within := retryWindow - retrySlack
	ids := make([]string, 0, len(times))
	for id := range times {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		ts := times[id]
		for i := 0; i+3 < len(ts); i++ {
			if took := ts[i+3] - ts[i]; took < within {
				w := whatOf[id]
				// 걸린 시간은 ms 아래를 버려서 적는다. 반올림하면 0.7996초가 0.800초로 찍혀 위반이 아닌 것처럼 읽힌다.
				add(ruleRetry, "%s 의 seq %s 이벤트(eventId %s)가 %s초부터 %s초 사이에 4번 왔습니다(%s초 동안. %g초 안에 4번 오면 위반입니다)",
					w[0], w[1], check.Clip(id, 40), check.Secs(ts[i]), check.Secs(ts[i+3]),
					check.Secs(took.Truncate(time.Millisecond)), within.Seconds())
				break
			}
		}
	}

	all := append(append([]*order(nil), r.warm...), r.orders...)
	for _, o := range all {
		po := orders[o.id]
		if po != nil {
			r.checkOrderEvents(o, po, add)
		}
		if o.warm || !restarted {
			continue
		}
		r.checkDelivered(o, po, add)
	}
}

// checkOrderEvents 는 주문 하나의 seq 2 이벤트가 일어난 변경과 맞는지(R3), seq 1 다음에 왔는지(R4) 본다.
func (r *run) checkOrderEvents(o *order, po *perOrder, add addFunc) {
	if !po.hasSeq2 {
		return
	}
	// R4
	first, ok := po.firstOK[eventKey{o.id, 1, "ORDER_CREATED"}]
	switch {
	case !ok:
		add(ruleOrder, "%s 의 seq 2 이벤트가 %s 왔는데, seq 1 은 한 번도 상태 200 으로 전달되지 않았습니다", o.id, when(po.seq2At))
	case po.seq2At < first && first >= 0:
		add(ruleOrder, "%s 의 seq 1 은 %s 처음 상태 200 을 받았는데, seq 2 가 그 전인 %s 왔습니다", o.id, when(first), when(po.seq2At))
	}

	// R3
	if len(po.seq2Types) > 1 {
		add(ruleGhost, "%s 에 ORDER_PAID 와 ORDER_CANCELLED 가 모두 왔습니다(%s, %s)",
			o.id, when(po.seq2Types["ORDER_PAID"]), when(po.seq2Types["ORDER_CANCELLED"]))
		return
	}
	won := o.succeeded()
	for typ, at := range po.seq2Types {
		k := pay
		if typ == "ORDER_CANCELLED" {
			k = cancel
		}
		if won != nil && won.kind != k {
			add(ruleGhost, "%s 의 %s 요청이 상태 200 을 받았는데(%s초), %s 이벤트가 %s 왔습니다",
				o.id, won.kind.label(), check.Secs(won.span.Done), typ, when(at))
			continue
		}
		maybe, sent, refused := false, false, 0
		for _, c := range o.changes[1:] {
			if c.kind != k || c.result == notSent {
				continue
			}
			sent = true
			switch c.result {
			case rejected:
				refused++
			default:
				maybe = true
			}
		}
		switch {
		case maybe:
		case !sent:
			add(ruleGhost, "채점기가 %s 에 %s를 요청한 적이 없는데 %s 이벤트가 %s 왔습니다", o.id, k.label(), typ, when(at))
		default:
			add(ruleGhost, "%s 의 %s 요청 %d건에 모두 409 로 답했는데 %s 이벤트가 %s 왔습니다", o.id, k.label(), refused, typ, when(at))
		}
	}
}

// checkDelivered 는 성공 응답을 받은 변경마다 그 이벤트가 전달됐는지, 받는 쪽이 정상이었다면 제때 전달됐는지 본다(R2).
func (r *run) checkDelivered(o *order, po *perOrder, add addFunc) {
	firstOK := func(k eventKey) (time.Duration, bool) {
		if po == nil {
			return 0, false
		}
		t, ok := po.firstOK[k]
		return t, ok
	}
	created := o.created()
	calmCreate := created.result == done && r.calm(created.span.Sent-calmBefore, created.span.Done+fastWithin+fastSlack)
	for _, c := range o.changes {
		if c.result != done {
			continue
		}
		answer := "201"
		if c.kind != create {
			answer = "200"
		}
		k := eventKey{o.id, c.kind.seq(), c.kind.eventType()}
		t, ok := firstOK(k)
		if !ok {
			add(ruleDeliver, "%s 의 %s 요청이 %s초에 상태 %s 을 받았는데, %s 이벤트가 받는 쪽에 상태 200 으로 전달되지 않았습니다",
				o.id, c.kind.label(), check.Secs(c.span.Done), answer, k.typ)
			continue
		}
		fast := r.calm(c.span.Sent-calmBefore, c.span.Done+fastWithin+fastSlack) && (c.kind == create || calmCreate)
		if limit := c.span.Done + fastWithin + fastSlack; fast && t > limit {
			add(ruleDeliver, "%s 의 %s 요청이 %s초에 상태 %s 을 받았고 받는 쪽은 그 앞 5초부터 내내 정상이었는데, %s 이벤트는 %s초에 처음 전달됐습니다(%s초까지여야 합니다)",
				o.id, c.kind.label(), check.Secs(c.span.Done), answer, k.typ, check.Secs(t), check.Secs(limit))
		}
	}
}

// checkResponses 는 주문 하나의 결제·취소 응답들이 서로 맞는지 본다(R1).
func (r *run) checkResponses(add addFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.orders {
		if o.created().result != done || len(o.changes) < 2 {
			continue
		}
		var won []change
		allRefused := true
		for _, c := range o.changes[1:] {
			switch c.result {
			case done:
				won = append(won, c)
			case notSent:
				continue
			}
			if c.result != rejected {
				allRefused = false
			}
		}
		if len(won) > 1 {
			add(ruleFormat, "%s 의 %s 요청(%s초에 보냄)과 %s 요청(%s초에 보냄)이 모두 성공했습니다",
				o.id, won[0].kind.label(), check.Secs(won[0].span.Sent), won[1].kind.label(), check.Secs(won[1].span.Sent))
		}
		// 만들기 응답을 받은 뒤에 보낸 첫 결제·취소는 CREATED 인 주문에 닿는다. 모두 409 면 하나도 성공하지 못한 것이다.
		if allRefused && hasSent(o.changes[1:]) {
			add(ruleFormat, "%s 의 만들기 요청이 %s초에 201 을 받은 뒤 보낸 결제·취소 요청에 모두 409 로 답했습니다", o.id, check.Secs(o.created().span.Done))
		}
	}
}

func hasSent(cs []change) bool {
	for _, c := range cs {
		if c.result != notSent {
			return true
		}
	}
	return false
}

// checkOrders 는 주문 몇 건을 골라 GET /orders/{id} 가 받은 응답들과 맞는지 본다(R1).
func (r *run) checkOrders(ctx context.Context, env problem.Env, add addFunc) {
	r.mu.Lock()
	var picked []*order
	for _, o := range r.orders {
		if o.created().result == done {
			picked = append(picked, o)
		}
	}
	if len(picked) > maxOrderChecks {
		r.rng.Shuffle(len(picked), func(i, j int) { picked[i], picked[j] = picked[j], picked[i] })
		picked = picked[:maxOrderChecks]
	}
	allowed := make([]map[string]bool, len(picked))
	for i, o := range picked {
		allowed[i] = map[string]bool{}
		if won := o.succeeded(); won != nil {
			allowed[i][won.kind.status()] = true
			continue
		}
		allowed[i]["CREATED"] = true
		for _, c := range o.changes[1:] {
			if c.result == unknown || c.result == pending {
				allowed[i][c.kind.status()] = true
			}
		}
	}
	r.mu.Unlock()

	reqs := make([]problem.Request, len(picked))
	for i, o := range picked {
		reqs[i] = problem.Request{Instance: -1, Path: "/orders/" + o.id}
	}
	replies := check.Ask(ctx, env, reqs, func(i int, resp problem.Response) check.Reply {
		o := picked[i]
		var body struct {
			Status *string `json:"status"`
			Amount *int64  `json:"amount"`
		}
		if resp.Status == http.StatusNotFound {
			add(ruleFormat, "%s 의 만들기 요청이 201 을 받았는데 GET /orders/%s 가 404 로 답했습니다", o.id, o.id)
			return check.Read
		}
		if resp.Status != http.StatusOK || json.Unmarshal(resp.Body, &body) != nil || body.Status == nil || body.Amount == nil {
			add(ruleFormat, "GET /orders/%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 글자열 status, 정수 amount 가 있어야 합니다)",
				o.id, resp.Status, check.Clip(string(resp.Body), 60))
			return check.Broken
		}
		if !allowed[i][*body.Status] {
			add(ruleFormat, "GET /orders/%s 의 status 가 %q 인데, 받은 응답으로는 %s 여야 합니다", o.id, check.Clip(*body.Status, 20), choices(allowed[i]))
		}
		if *body.Amount != o.amount {
			add(ruleFormat, "GET /orders/%s 의 amount 가 %d 인데, 만들 때 보낸 금액은 %d 입니다", o.id, *body.Amount, o.amount)
		}
		return check.Read
	})
	for i, rep := range replies {
		if rep == check.NoReply && ctx.Err() == nil {
			add("", "GET /orders/%s", picked[i].id)
		}
	}
}

func choices(m map[string]bool) string {
	var s []string
	for k := range m {
		s = append(s, k)
	}
	sort.Strings(s)
	return strings.Join(s, " 나 ")
}

// when 은 받는 쪽에 기록된 시각을 근거 문장에 적는다. 채점 구간 전이면 시각 대신 "준비 구간에"라고 적는다.
func when(d time.Duration) string {
	if d < 0 {
		return "준비 구간에"
	}
	return check.Secs(d) + "초에"
}
