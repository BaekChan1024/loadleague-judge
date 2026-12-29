// Package waitingroom 은 대기열 문제(005-waiting-room)의 채점 내용이다.
//
// 처음에 사람들이 한꺼번에 줄을 서고, 그 뒤로도 조금씩 온다. 기다리는 사람은 자기 번호표를 되풀이해서 묻고,
// 들어간 사람은 0.3초쯤 머문 뒤에 나간다. 그래서 다음에 보낼 요청이 앞 요청의 응답에 따라 달라진다.
//
// 서버 안에서 언제 무엇이 바뀌었는지는 볼 수 없다. 응답마다 "보낸 시각과 받은 시각 사이 어딘가에서 이 상태였다"는 것만 안다.
// 그래서 모든 관측을 적어 두었다가 부하가 끝난 뒤 한꺼번에 견준다. 판정은 "서버가 어떤 순서로 처리했든 설명되지 않는 것"만 위반으로 본다.
//   - 순서는 앞 요청의 응답을 받은 뒤에 뒤 요청을 보냈을 때만 확실하다.
//   - 답 없는 줄 서기 요청은 번호표가 생겼을 수도 있다. 그 번호표는 자리를 차지하거나 앞에서 기다리고 있을 수 있다고 본다.
//   - 답 없는 나가기 요청은 나갔는지 알 수 없다. 자리를 계속 차지하고 있을 수 있다고 본다.
package waitingroom

import (
	"container/heap"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"net/url"
	"sort"
	"sync"
	"time"

	"loadleague/internal/check"
	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat   = "R1"
	ruleCapacity = "R2"
	ruleOrder    = "R3"
	ruleIdle     = "R4"
	ruleAhead    = "R5"
	ruleRestart  = "R6"
)

const (
	mainQueue      = "main"   // 채점하는 대기열
	warmupQueue    = "warmup" // 준비 구간에서만 쓰는 대기열
	warmupCapacity = 5
)

// 시간에 관한 값. 테스트에서 줄일 수 있게 변수로 둔다.
var (
	stayFor      = 300 * time.Millisecond // 들어간 사람이 머무는 시간
	idleGrace    = time.Second            // 자리가 난 뒤 맨 앞사람이 들어가기까지 기다려 주는 시간(설계서의 1초)
	idleSlack    = 200 * time.Millisecond // 거기에 채점기가 더 두는 여유(설계서의 0.2초)
	restartGrace = time.Second            // 서버가 다시 준비됐다고 답한 뒤, 자리가 비어 있어도 세지 않는 시간(설계서의 1초)
	recheckAfter = time.Second            // 부하가 끝난 뒤의 대기열 조회가 맞지 않을 때, 다시 묻기까지 기다리는 시간(설계서의 1초)
	closedLoop   = 5 * time.Second        // 서버를 껐다 켠 뒤 줄을 움직여 보는 시간
	closedEvery  = 200 * time.Millisecond // 그동안 나가기와 조회를 한 차례 보내는 간격
	frontEvery   = 100 * time.Millisecond // 앞쪽 번호표 목록을 다시 정하는 간격
)

const (
	frontFactor  = 3   // 앞쪽에서 돌아가며 묻는 번호표 수는 capacity 의 이 배수다
	behindEvery  = 4   // 조회 몇 번에 한 번 뒤쪽 번호표를 묻는지
	queueEvery   = 4   // 조회 차례 몇 번에 한 번 대기열 조회를 보내는지
	doneChecks   = 200 // 서버를 껐다 켠 뒤 다시 묻는 DONE 번호표 수의 한도
	keepActive   = 3   // 서버를 껐다 켜는 동안 들어가 있는 채로 두는 번호표 수
	extraRetries = 1   // 부하가 끝난 뒤 세우는 줄 서기에 답이 없어도 다음 사람으로 넘어가 주는 횟수
	askChunk     = 64  // 줄을 다 움직인 뒤 기다리는 번호표를 모두 물을 때, 한 번에 묻는 수
)

// idleFor 는 자리가 난 것이 확실한 때부터 이만큼 지난 뒤에도 기다리고 있으면 R4 위반으로 보는 시간이다.
func idleFor() time.Duration { return idleGrace + idleSlack }

const forever = time.Duration(math.MaxInt64)

type waitingRoom struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("005-waiting-room/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		people, capacity := lv.Params["people"], lv.Params["capacity"]
		if capacity < 1 || people < lv.Burst || people > lv.Requests()/2 {
			panic(fmt.Sprintf("005-waiting-room %d단계: capacity >= 1, burst <= people <= 요청 수의 절반 이어야 한다", lv.Level))
		}
	}
	problem.Register(&waitingRoom{meta: m})
}

func (w *waitingRoom) Meta() problem.Meta { return w.meta }

func (w *waitingRoom) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	people, capacity := lv.Params["people"], lv.Params["capacity"]
	extra := 2 * frontFactor * capacity // 부하가 끝난 뒤 줄이 비어 있으면 더 세우는 사람 수의 한도
	return &run{
		capacity: capacity,
		people:   people,
		burst:    lv.Burst,
		total:    lv.Requests(),
		rng:      rand.New(rand.NewPCG(seed, uint64(lv.Level))),
		tickets:  make([]ticket, people+extra),
		byID:     map[string]int32{},
		restart:  forever,
		ready:    forever,
	}
}

// state 는 번호표의 상태다. 값이 클수록 뒤의 상태다.
type state uint8

const (
	waiting state = iota + 1
	active
	done
)

func (s state) String() string {
	switch s {
	case waiting:
		return "WAITING"
	case active:
		return "ACTIVE"
	case done:
		return "DONE"
	}
	return "?"
}

func parseState(s string) state {
	switch s {
	case "WAITING":
		return waiting
	case "ACTIVE":
		return active
	case "DONE":
		return done
	}
	return 0
}

type source uint8

const (
	fromIssue source = iota // 줄 서기의 응답
	fromPoll                // 번호표 조회의 응답
	fromLeave               // 나가기가 LEFT 를 받았다. 그 구간 어딘가에서 DONE 이 됐다
)

// obs 는 번호표 하나를 본 것 하나다. span 안의 어느 순간에 st 였다.
type obs struct {
	span  check.Span
	st    state
	ahead int32
	src   source
}

type issueState uint8

const (
	issueNone     issueState = iota // 아직 줄을 서지 않았다
	issuePending                    // 보냈고 답을 기다린다
	issueAnswered                   // 번호표를 받았다
	issueUnknown                    // 답이 없거나 형식이 틀렸다. 번호표가 생겼을 수도 있다
	issueNotSent                    // 채점기가 보내지 못했다. 서버는 받은 적이 없다
)

type leaveState uint8

const (
	leaveNone    leaveState = iota // 보내지 않았다
	leavePending                   // 보냈고 답을 기다린다
	leaveLeft                      // LEFT 를 받았다
	leaveUnknown                   // 답이 없거나 형식이 틀렸다
)

// ticket 은 한 사람의 기록이다. 시각은 채점 구간 시작부터 잰 값이다.
type ticket struct {
	issued issueState
	issue  check.Span // 줄 서기 요청. 답이 없으면 Done 은 의미가 없다
	id     string
	obs    []obs
	seen   bool // ACTIVE 나 DONE 을 본 적이 있다
	queued bool // 나가기를 보낼 차례를 기다리고 있다
	left   leaveState
	leave  check.Span    // 나가기 요청
	key    int           // 줄 안의 위치를 어림한 값. 조회할 번호표를 고를 때만 쓴다
	keyAt  time.Duration // key 를 정한 응답의 시각
}

type kind uint8

const (
	kindIssue kind = iota
	kindPoll
	kindLeave
	kindQueue
	kindCount // 종류의 수
)

// tag 는 요청에 붙여 두는 값이다. 응답이 오면 이것으로 누구의 무엇이었는지 찾는다.
type tag struct {
	kind kind
	t    int32
}

type run struct {
	capacity int
	people   int
	burst    int
	total    int
	rng      *rand.Rand
	clock    check.Clock

	mu      sync.Mutex
	tickets []ticket // 사람 번호 순. 뒤쪽 자리는 부하가 끝난 뒤에 세우는 사람이다
	byID    map[string]int32
	joined  int       // 줄 서기를 보낸 사람 수
	due     leaveHeap // 나가기를 보낼 차례
	left    int       // LEFT 를 받은 수
	missed  int       // 보냈는데 답을 받지 못한 요청 수
	broken  int       // 형식이 틀린 답의 수

	front   []int32 // 앞쪽에서 돌아가며 묻는 번호표
	behind  []int32 // 그 뒤에서 기다리는 번호표
	nearAt  int     // front 의 맨 앞 capacity 장에서 다음에 물을 자리
	farAt   int     // front 의 나머지에서 다음에 물을 자리
	builtAt time.Duration
	built   bool
	polls   int // 번호표 조회 수
	asked   int // 조회 차례 수(대기열 조회 포함)

	restart time.Duration // 서버를 껐다 켜기 시작한 시각. 아직이면 forever
	ready   time.Duration // 다시 준비된 시각
	breaks  []problem.Violation

	brokeBefore [kindCount]bool // 서버를 껐다 켜기 전에 이미 형식이 틀린 답을 받은 요청의 종류
}

func userID(n int32) string { return fmt.Sprintf("u-%06d", n) }

func (r *run) name(t int32) string {
	tk := &r.tickets[t]
	if tk.id == "" {
		return userID(t)
	}
	return fmt.Sprintf("%s(번호표 %s)", userID(t), check.Clip(tk.id, 40))
}

func (r *run) Started(at time.Time) { r.clock.Start(at) }

func jsonRequest(method, path, body string, data any) problem.Request {
	req := problem.Request{Instance: -1, Method: method, Path: path, Data: data}
	if body != "" {
		req.Body, req.ContentType = []byte(body), "application/json"
	}
	return req
}

func (r *run) Setup(ctx context.Context, env problem.Env) error {
	for _, q := range []struct {
		id       string
		capacity int
	}{{mainQueue, r.capacity}, {warmupQueue, warmupCapacity}} {
		req := jsonRequest("PUT", "/queues/"+q.id, fmt.Sprintf(`{"capacity":%d}`, q.capacity), nil)
		req.Instance = 0
		resp := env.Do(ctx, req)
		if resp.Err != nil {
			return fmt.Errorf("PUT /queues/%s 에 응답이 없습니다", q.id)
		}
		if resp.Status/100 != 2 {
			return fmt.Errorf("PUT /queues/%s 에 상태 %d 로 답했습니다(2xx 여야 합니다)", q.id, resp.Status)
		}
	}
	return nil
}

// Warmup 은 준비 구간의 요청이다. 응답을 보지 않으므로 번호표 조회 대신 대기열 조회를 섞는다.
func (r *run) Warmup(i int) problem.Request {
	if i%4 == 0 {
		return jsonRequest("POST", "/queues/"+warmupQueue+"/tickets", fmt.Sprintf(`{"userId":"w-%06d"}`, i/4), nil)
	}
	return jsonRequest("GET", "/queues/"+warmupQueue, "", nil)
}

func (r *run) issueRequest(t int32) problem.Request {
	return jsonRequest("POST", "/queues/"+mainQueue+"/tickets", `{"userId":"`+userID(t)+`"}`, tag{kindIssue, t})
}

func (r *run) pollRequest(t int32) problem.Request {
	return jsonRequest("GET", "/queues/"+mainQueue+"/tickets/"+url.PathEscape(r.tickets[t].id), "", tag{kindPoll, t})
}

func (r *run) leaveRequest(t int32) problem.Request {
	return jsonRequest("POST", "/queues/"+mainQueue+"/tickets/"+url.PathEscape(r.tickets[t].id)+"/leave", "", tag{kindLeave, t})
}

func queueRequest() problem.Request {
	return jsonRequest("GET", "/queues/"+mainQueue, "", tag{kind: kindQueue})
}

// arrivalSlot 은 몰리는 구간 뒤에 오는 j번째 사람이 줄을 설 요청 순번이다. 남은 요청에 고르게 나눈다.
func (r *run) arrivalSlot(j int) int {
	rest := r.people - r.burst
	return r.burst + int(int64(j-r.burst)*int64(r.total-r.burst)/int64(rest))
}

// join 은 다음 사람을 줄 세운다. 잠근 채로 부른다.
func (r *run) join() problem.Request {
	t := int32(r.joined)
	r.joined++
	r.tickets[t].issued = issuePending
	return r.issueRequest(t)
}

// Next 는 차례가 된 나가기, 올 때가 된 사람의 줄 서기, 조회 순으로 고른다.
func (r *run) Next(i int) problem.Request {
	r.mu.Lock()
	defer r.mu.Unlock()
	if i < r.burst {
		return r.join()
	}
	if r.joined < r.people && r.total-i <= r.people-r.joined {
		return r.join() // 남은 요청을 모두 줄 서기에 써야 한다
	}
	now := r.clock.Now()
	for len(r.due) > 0 && r.due[0].at <= now {
		t := heap.Pop(&r.due).(dueLeave).t
		tk := &r.tickets[t]
		tk.queued = false
		if tk.left == leaveNone {
			tk.left = leavePending
			return r.leaveRequest(t)
		}
	}
	if r.joined < r.people && i >= r.arrivalSlot(r.joined) {
		return r.join()
	}
	if !r.built || now-r.builtAt >= frontEvery {
		r.buildFront()
		r.builtAt, r.built = now, true
	}
	r.asked++
	if r.asked%queueEvery == 0 {
		return queueRequest()
	}
	if t, ok := r.pick(); ok {
		return r.pollRequest(t)
	}
	return queueRequest()
}

// waitingKnown 은 번호표를 받았고 아직 들어간 것을 보지 못한 사람인지다.
func (tk *ticket) waitingKnown() bool {
	return tk.issued == issueAnswered && !tk.seen && tk.left == leaveNone
}

// buildFront 는 기다리는 번호표를 줄 안의 어림 위치 순으로 늘어놓고 앞쪽과 뒤쪽으로 나눈다. 잠근 채로 부른다.
// 어림 위치는 응답의 ahead 와 그때까지 채점기가 본 나가기 수로 정한다. 어떤 번호표를 물을지 고를 때만 쓰고 판정에는 쓰지 않는다.
func (r *run) buildFront() {
	var list []int32
	for t := range r.tickets[:r.joinedAll()] {
		if r.tickets[t].waitingKnown() {
			list = append(list, int32(t))
		}
	}
	sort.Slice(list, func(a, b int) bool {
		x, y := &r.tickets[list[a]], &r.tickets[list[b]]
		if x.key != y.key {
			return x.key < y.key
		}
		return x.issue.Sent < y.issue.Sent
	})
	n := min(len(list), frontFactor*r.capacity)
	r.front, r.behind = list[:n], list[n:]
}

// joinedAll 은 줄 서기를 보낸 사람 수다. 부하가 끝난 뒤에 세운 사람도 넣는다.
func (r *run) joinedAll() int {
	n := r.joined
	for n < len(r.tickets) && r.tickets[n].issued != issueNone {
		n++
	}
	return n
}

// pick 은 다음에 조회할 번호표를 고른다. 잠근 채로 부른다.
// 네 번에 두 번은 맨 앞 capacity 장, 한 번은 그 뒤의 앞쪽, 한 번은 더 뒤에서 기다리는 번호표 하나를 묻는다.
// 고른 자리에 물을 번호표가 없으면 다른 자리에서 찾는다.
func (r *run) pick() (int32, bool) {
	near := r.front[:min(len(r.front), r.capacity)]
	far := r.front[len(near):]
	turn := r.polls % behindEvery
	r.polls++
	if turn == 1 && len(r.behind) > 0 {
		t := r.behind[r.rng.IntN(len(r.behind))]
		if r.tickets[t].waitingKnown() {
			return t, true
		}
	}
	if turn == 3 {
		if t, ok := r.roundRobin(far, &r.farAt); ok {
			return t, true
		}
	}
	if t, ok := r.roundRobin(near, &r.nearAt); ok {
		return t, true
	}
	return r.roundRobin(far, &r.farAt)
}

func (r *run) roundRobin(list []int32, at *int) (int32, bool) {
	for range list {
		*at %= len(list)
		t := list[*at]
		*at++
		if r.tickets[t].waitingKnown() {
			return t, true
		}
	}
	return 0, false
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	tg := req.Data.(tag)
	if resp.Status >= 500 {
		r.lost(tg, resp)
		return problem.Fail()
	}
	return r.record(tg, resp)
}

func (r *run) Missed(req problem.Request, resp problem.Response) {
	if tg, ok := req.Data.(tag); ok {
		r.lost(tg, resp)
	}
}

// lost 는 답을 받지 못한 요청을 적는다.
func (r *run) lost(tg tag, resp problem.Response) {
	r.mu.Lock()
	defer r.mu.Unlock()
	tk := &r.tickets[tg.t]
	if resp.Err == problem.ErrNotSent {
		// 서버가 받은 적이 없다. 줄 서기는 없던 일이고, 나가기는 다시 보낼 수 있다.
		switch tg.kind {
		case kindIssue:
			tk.issued = issueNotSent
		case kindLeave:
			tk.left = leaveNone
			r.schedule(tg.t, resp.DoneAt)
		}
		return
	}
	r.missed++
	switch tg.kind {
	case kindIssue:
		tk.issued, tk.issue = issueUnknown, check.Span{Sent: resp.SentAt, Done: forever}
	case kindLeave:
		tk.left, tk.leave = leaveUnknown, check.SpanOf(resp)
	}
}

// schedule 은 들어간 것을 본 번호표의 나가기를 at 에 보내도록 적어 둔다. 잠근 채로 부른다.
func (r *run) schedule(t int32, at time.Duration) {
	tk := &r.tickets[t]
	if tk.queued || tk.left != leaveNone {
		return
	}
	tk.queued = true
	heap.Push(&r.due, dueLeave{at: at, t: t})
}

type ticketBody struct {
	TicketID *string `json:"ticketId"`
	State    *string `json:"state"`
	Ahead    *int    `json:"ahead"`
	Result   *string `json:"result"`
	Capacity *int    `json:"capacity"`
	Active   *int    `json:"active"`
	Waiting  *int    `json:"waiting"`
}

// record 는 답을 받은 요청 하나를 적고, 응답 하나만 보고 알 수 있는 형식 위반을 돌려준다.
func (r *run) record(tg tag, resp problem.Response) problem.Verdict {
	var b ticketBody
	parsed := json.Unmarshal(resp.Body, &b) == nil
	body := check.Clip(string(resp.Body), 80)
	span := check.SpanOf(resp)

	r.mu.Lock()
	defer r.mu.Unlock()
	tk := &r.tickets[tg.t]
	switch tg.kind {
	case kindIssue:
		st := waiting
		if parsed && b.State != nil {
			st = parseState(*b.State)
		}
		ok := resp.Status == 200 && parsed && b.TicketID != nil && *b.TicketID != "" && b.State != nil &&
			(st == active || (st == waiting && b.Ahead != nil && *b.Ahead >= 0))
		if !ok {
			tk.issued, tk.issue = issueUnknown, check.Span{Sent: span.Sent, Done: forever}
			return r.formatBreak(tg.kind, span.Sent, fmt.Sprintf(
				"%s 의 줄 서기에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 ticketId, state 가 ACTIVE 또는 WAITING, WAITING 이면 0 이상의 ahead 가 있어야 합니다)",
				userID(tg.t), resp.Status, body))
		}
		if other, dup := r.byID[*b.TicketID]; dup {
			r.broken++
			tk.issued, tk.issue = issueUnknown, check.Span{Sent: span.Sent, Done: forever}
			return problem.Break(ruleFormat, fmt.Sprintf("%s 와 %s 에게 같은 번호표 %q 를 주었습니다",
				userID(other), userID(tg.t), check.Clip(*b.TicketID, 40)))
		}
		r.byID[*b.TicketID] = tg.t
		tk.issued, tk.issue, tk.id = issueAnswered, span, *b.TicketID
		r.observe(tg.t, obs{span: span, st: st, ahead: aheadOf(b), src: fromIssue})
		return problem.Pass()

	case kindPoll:
		st := state(0)
		if parsed && b.State != nil {
			st = parseState(*b.State)
		}
		if resp.Status == 404 && r.restart != forever && span.Sent > r.restart {
			r.broken++
			return problem.Break(ruleRestart, fmt.Sprintf(
				"서버를 껐다 켠 뒤 %s초에 %s 를 조회하니 상태 404 로 답했습니다", check.Secs(span.Sent), r.name(tg.t)))
		}
		if resp.Status != 200 || st == 0 || (st == waiting && (b.Ahead == nil || *b.Ahead < 0)) {
			return r.formatBreak(tg.kind, span.Sent, fmt.Sprintf(
				"%s 의 조회에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 state, WAITING 이면 0 이상의 ahead 가 있어야 합니다)",
				r.name(tg.t), resp.Status, body))
		}
		r.observe(tg.t, obs{span: span, st: st, ahead: aheadOf(b), src: fromPoll})
		return problem.Pass()

	case kindLeave:
		if resp.Status != 200 || !parsed || b.Result == nil || *b.Result != "LEFT" {
			tk.left, tk.leave = leaveUnknown, span
			return r.formatBreak(tg.kind, span.Sent, fmt.Sprintf(
				"%s 의 나가기에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 result 가 LEFT 여야 합니다)",
				r.name(tg.t), resp.Status, body))
		}
		tk.left, tk.leave = leaveLeft, span
		r.left++
		r.observe(tg.t, obs{span: span, st: done, src: fromLeave})
		return problem.Pass()
	}

	// 대기열 조회
	if resp.Status != 200 || !parsed || b.Capacity == nil || b.Active == nil || b.Waiting == nil ||
		*b.Capacity != r.capacity || *b.Active < 0 || *b.Waiting < 0 {
		return r.formatBreak(kindQueue, span.Sent, fmt.Sprintf(
			"GET /queues/%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 capacity %d, 0 이상의 active, waiting 이 있어야 합니다)",
			mainQueue, resp.Status, body, r.capacity))
	}
	if *b.Active > r.capacity {
		return problem.Break(ruleCapacity, fmt.Sprintf("capacity 는 %d명인데 %s초에 보낸 GET /queues/%s 에 active %d 로 답했습니다",
			r.capacity, check.Secs(span.Sent), mainQueue, *b.Active))
	}
	return problem.Pass()
}

// formatBreak 은 설계서의 형식이 아닌 답 하나를 위반으로 만든다. 잠근 채로 부른다.
// 서버를 껐다 켜기 전에는 그 요청에 형식대로 답하던 서버가 껐다 켠 뒤에 보낸 요청에 달리 답했다면, 껐다 켜면서 잃은 것이
// 있다는 뜻이므로 R6 으로 알린다(등록한 대기열이나 번호표를 찾지 못하는 것이 여기에 든다).
func (r *run) formatBreak(k kind, sent time.Duration, evidence string) problem.Verdict {
	r.broken++
	if !r.afterRestart(sent) {
		r.brokeBefore[k] = true
		return problem.Break(ruleFormat, evidence)
	}
	if r.brokeBefore[k] {
		return problem.Break(ruleFormat, evidence)
	}
	return problem.Break(ruleRestart, fmt.Sprintf("서버를 껐다 켠 뒤 %s초에 보낸 %s", check.Secs(sent), evidence))
}

func aheadOf(b ticketBody) int32 {
	if b.Ahead == nil {
		return 0
	}
	return int32(min(*b.Ahead, math.MaxInt32))
}

// observe 는 관측 하나를 더하고, 나가기를 보낼 차례와 어림 위치를 고친다. 잠근 채로 부른다.
func (r *run) observe(t int32, o obs) {
	tk := &r.tickets[t]
	tk.obs = append(tk.obs, o)
	switch o.st {
	case waiting:
		if o.span.Done >= tk.keyAt {
			tk.key, tk.keyAt = int(o.ahead)+r.left, o.span.Done
		}
	case active, done:
		tk.seen = true
		if o.st == active {
			r.schedule(t, o.span.Done+stayFor)
		}
	}
}

// ── 부하가 끝난 뒤 ─────────────────────────────────────────────

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// 줄이 거의 비었으면 몇 사람을 더 세운다. 서버를 껐다 켠 뒤 남은 줄이 순서대로 들어가는지 보려는 것이다.
	// 앞 사람의 답을 받은 뒤에 다음 사람을 보내므로 이 사람들의 순서는 확실하다.
	//
	// 답이 없으면 그 사람은 두고 다음 사람으로 넘어간다. 같은 사람으로 다시 보내지는 않는다(한 사람은 번호표를 한 번만
	// 받는다). 답 없는 줄 서기도 번호표를 만들었을 수 있는데, 그것은 부하 구간의 답 없는 줄 서기와 똑같이 다룬다: 뒤에 선
	// 사람의 앞에 있을 수도, 자리를 차지하고 있을 수도 있다고 보고, 번호표 수를 맞춰 보는 확인(4번)은 하지 않는다.
	// 답이 없는 것이 extraRetries 번을 넘으면 멈춘다. 서버가 답하지 않는데 한 명씩 기다리면 확인이 끝나지 않는다.
	extra := r.extraPeople()
	unanswered := 0
	for k, t := range extra {
		if ctx.Err() != nil {
			return vs
		}
		r.exchange(ctx, env, []problem.Request{r.issueRequest(t)})
		if r.answered(t) {
			continue
		}
		if unanswered++; unanswered <= extraRetries {
			continue
		}
		if ctx.Err() == nil {
			add("", "POST /queues/%s/tickets (부하가 끝난 뒤 %s 의 줄 서기)", mainQueue, userID(t))
		}
		r.unjoin(extra[k+1:])
		break
	}

	// 1. 들어간 것을 본 번호표를 내보낸다. 몇 장은 들어가 있는 채로 두고, 서버를 껐다 켠 뒤에도 ACTIVE 인지 본다.
	r.exchange(ctx, env, r.leaveAll(keepActive))
	if ctx.Err() != nil {
		return vs
	}

	// 2. 서버를 껐다 켜고, 앞에서 본 상태가 그대로인지 묻는다.
	r.mu.Lock()
	r.restart = r.clock.Now()
	r.mu.Unlock()
	err := env.RestartApp(ctx)
	r.mu.Lock()
	r.ready = r.clock.Now()
	settled := r.countFrom() + idleFor()
	r.mu.Unlock()
	if ctx.Err() != nil {
		return vs
	}
	quiet := false           // 줄을 다 움직인 뒤에 아무것도 보내지 않고 기다렸는지. 그랬을 때만 4번에서 빈자리를 따진다
	var lastAt time.Duration // 그 전에 마지막으로 보낸 요청들의 응답을 다 받은 시각
	if err != nil {
		add(ruleRestart, "서버를 껐다 켰더니 다시 준비되지 않아 번호표가 그대로인지 확인하지 못했습니다(%v)", err)
	} else if !r.responsive(ctx, env) {
		// 서버가 답하지 않으면 번호표를 하나씩 묻지 않는다. 묻는 만큼 시간 초과를 기다리게 된다.
		if ctx.Err() == nil {
			add("", "GET /queues/%s (서버를 껐다 켠 뒤)", mainQueue)
		}
	} else {
		reqs := r.restartChecks()
		replies := check.Ask(ctx, env, reqs, func(i int, resp problem.Response) check.Reply {
			if v := r.record(reqs[i].Data.(tag), resp); v.Kind == problem.Violated {
				r.addBreak(v)
				return check.Broken
			}
			return check.Read
		})
		for i, rep := range replies {
			if rep == check.NoReply && ctx.Err() == nil {
				add("", "GET %s (서버를 껐다 켠 뒤)", reqs[i].Path)
			}
		}

		// 껐다 켜기 전에 난 자리를 채웠는지 본다. 아직 아무도 더 내보내지 않았으므로, 그 자리가 비어 있다면 맨 앞에서
		// 기다리던 사람의 조회에 그대로 보인다. 다시 준비됐다고 답한 때부터 restartGrace 는 세지 않으므로, 거기서
		// idleFor 가 지난 뒤(settled)에 앞쪽 번호표를 한 번 묻는다. 그 전에 물은 것은 R4 로 따지지 않는다(judgeCounts).
		if len(r.frontPolls()) > 0 {
			if wait := settled - r.clock.Now(); wait > 0 && !check.Sleep(ctx, wait) {
				return vs
			}
			r.exchange(ctx, env, r.frontPolls())
		}

		// 3. 줄을 움직여 본다. 들어간 사람은 바로 내보내고, 그 뒤에 앞쪽 번호표를 묻는다.
		end := r.clock.Now() + closedLoop
		for ctx.Err() == nil && r.clock.Now() < end {
			round := r.clock.Now()
			r.exchange(ctx, env, r.leaveAll(0))
			r.exchange(ctx, env, r.frontPolls())
			quiet = true
			if wait := round + closedEvery - r.clock.Now(); wait > 0 && !check.Sleep(ctx, wait) {
				return vs
			}
		}
		// 줄을 움직이는 것은 여기까지다. 끝으로 기다리는 번호표를 모두 한 번씩 묻는다. 앞쪽 목록은 어림이라, 마지막 나가기 뒤에
		// 맨 앞에 선 사람이 거기에 빠져 있을 수도 있다. 그 응답까지 다 받은 뒤로 idleFor 동안은 아무것도 보내지 않는다.
		// 맞는 서버라면 그 사이에 줄이 다 움직인다: 마지막 나가기로 난 자리가 채워진다.
		// 답을 받지 못한 요청이나 형식이 틀린 답이 이미 있었다면 4번에서 따지지 않으므로, 묻지도 기다리지도 않는다.
		if _, clean := r.notDone(); quiet && clean {
			r.askWaiting(ctx, env)
			lastAt = r.clock.Now()
			if !check.Sleep(ctx, idleFor()) {
				return vs
			}
		} else {
			quiet = false
		}
	}
	if ctx.Err() != nil {
		return vs
	}

	// 4. 대기열 조회로 확인한다. 맞지 않으면 recheckAfter 뒤에 한 번 더 묻고, 두 번 다 맞지 않는 것만 위반으로 본다.
	// 답을 받지 못한 요청이나 형식이 틀린 답이 있었으면 따지지 않는다. 그런 요청은 번호표를 만들었을 수도, 자리를 비웠을
	// 수도 있고, 그 일이 채점기가 모르는 사이에 늦게 일어났을 수도 있다.
	first, reply := r.askQueue(ctx, env)
	switch reply {
	case check.NoReply:
		if ctx.Err() == nil {
			add("", "GET /queues/%s", mainQueue)
		}
	case check.Read:
		notDone, clean := r.notDone()
		if clean && len(quietBreaks(r.capacity, notDone, quiet, lastAt, first, first)) > 0 {
			if !check.Sleep(ctx, recheckAfter) {
				return vs
			}
			second, reply := r.askQueue(ctx, env)
			switch reply {
			case check.NoReply:
				if ctx.Err() == nil {
					add("", "GET /queues/%s", mainQueue)
				}
			case check.Read:
				if notDone, clean := r.notDone(); clean {
					vs = append(vs, quietBreaks(r.capacity, notDone, quiet, lastAt, first, second)...)
				}
			}
		}
	}

	// 5. 모든 관측을 한꺼번에 견준다.
	r.mu.Lock()
	defer r.mu.Unlock()
	vs = append(vs, r.breaks...)
	return append(vs, r.judge()...)
}

// queueRead 는 대기열 조회 한 번의 답이다.
type queueRead struct {
	sent            time.Duration // 요청을 보낸 시각
	waiting, active int
}

// quietBreaks 는 부하가 끝난 뒤의 대기열 조회 두 번을 보고 위반을 돌려준다. 두 번 다 맞지 않는 것만 위반이다.
// 한 번만 물었을 때는 같은 답을 두 번 넘겨, 다시 물을 것이 있는지를 본다.
//   - R1: waiting + active 가 아직 나가지 않은 번호표 수(notDone)와 다르다.
//   - R4: 기다리는 사람이 있는데 들어가 있는 사람이 capacity 보다 적다. 채점기가 마지막 나가기와 그 뒤에 보낸 번호표 조회의
//     응답을 lastAt 에 다 받고 idleFor 넘게 아무것도 보내지 않은 뒤에 물었을 때(quiet)만 본다. 그동안 자리를 비울 요청도,
//     새로 줄을 서는 요청도 없었으므로 그 자리는 idleFor 넘게 비어 있었다.
func quietBreaks(capacity, notDone int, quiet bool, lastAt time.Duration, a, b queueRead) []problem.Violation {
	var vs []problem.Violation
	off := func(q queueRead) bool { return q.waiting+q.active != notDone }
	idle := func(q queueRead) bool { return quiet && q.waiting > 0 && q.active < capacity }
	if off(a) && off(b) {
		vs = append(vs, problem.Violation{Rule: ruleFormat, Evidence: fmt.Sprintf(
			"나가지 않은 번호표가 %d장인데 GET /queues/%s 가 %s초에 물었을 때 waiting %d, active %d 로, %s초에 다시 물었을 때 waiting %d, active %d 로 답했습니다",
			notDone, mainQueue, check.Secs(a.sent), a.waiting, a.active, check.Secs(b.sent), b.waiting, b.active)})
	}
	if idle(a) && idle(b) {
		vs = append(vs, problem.Violation{Rule: ruleIdle, Evidence: fmt.Sprintf(
			"기다리는 사람이 %d명인데 들어가 있는 사람은 %d명입니다(capacity %d명). 채점기가 마지막 나가기와 번호표 조회의 응답을 %s초에 다 받고 "+
				"아무것도 보내지 않다가 %s초에 보낸 GET /queues/%s 의 답입니다. %s초에 다시 물었을 때도 waiting %d, active %d 였습니다",
			a.waiting, a.active, capacity, check.Secs(lastAt), check.Secs(a.sent), mainQueue, check.Secs(b.sent), b.waiting, b.active)})
	}
	return vs
}

// askQueue 는 대기열 조회를 보내고 답을 다른 응답처럼 적는다. 형식이 맞으면 그 답을 돌려준다.
func (r *run) askQueue(ctx context.Context, env problem.Env) (queueRead, check.Reply) {
	var q queueRead
	reply := check.Ask(ctx, env, []problem.Request{queueRequest()}, func(_ int, resp problem.Response) check.Reply {
		if v := r.record(tag{kind: kindQueue}, resp); v.Kind == problem.Violated {
			r.addBreak(v)
			return check.Broken
		}
		var b ticketBody
		_ = json.Unmarshal(resp.Body, &b) // record 가 받아들인 본문이라 waiting 과 active 가 있다
		q = queueRead{sent: resp.SentAt, waiting: *b.Waiting, active: *b.Active}
		return check.Read
	})[0]
	return q, reply
}

// notDone 은 아직 나가지 않은 번호표 수와, 그 수를 서버의 답과 견줘도 되는지를 돌려준다.
// 답을 받지 못한 요청이나 형식이 틀린 답이 한 건이라도 있었으면 견주지 않는다.
func (r *run) notDone() (int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for t := range r.tickets {
		if tk := &r.tickets[t]; tk.issued == issueAnswered && tk.left != leaveLeft {
			n++
		}
	}
	return n, r.missed == 0 && r.broken == 0
}

// frontPolls 는 앞쪽 번호표 목록을 다시 정하고, 그 번호표들의 조회 요청을 만든다.
func (r *run) frontPolls() []problem.Request {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buildFront()
	polls := make([]problem.Request, 0, len(r.front))
	for _, t := range r.front {
		polls = append(polls, r.pollRequest(t))
	}
	return polls
}

// askWaiting 은 번호표를 받았고 아직 들어간 것을 보지 못한 사람 모두의 번호표를 한 번씩 묻는다.
// 한 번에 askChunk 장씩 묻고, 답을 받지 못한 요청이 나오면 거기서 그만둔다. 서버가 답하지 않는데 남은 번호표를 다 물으면
// 묻는 만큼 시간 초과를 기다리게 된다.
func (r *run) askWaiting(ctx context.Context, env problem.Env) {
	r.mu.Lock()
	var polls []problem.Request
	for t := range r.tickets {
		if r.tickets[t].waitingKnown() {
			polls = append(polls, r.pollRequest(int32(t)))
		}
	}
	r.mu.Unlock()
	for len(polls) > 0 && ctx.Err() == nil {
		n := min(len(polls), askChunk)
		r.exchange(ctx, env, polls[:n])
		polls = polls[n:]
		if _, clean := r.notDone(); !clean {
			return
		}
	}
}

// responsive 는 서버가 대기열 조회에 답하는지 본다. 답은 다른 응답처럼 적는다.
func (r *run) responsive(ctx context.Context, env problem.Env) bool {
	_, reply := r.askQueue(ctx, env)
	return reply != check.NoReply
}

func (r *run) addBreak(v problem.Verdict) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.breaks = append(r.breaks, problem.Violation{Rule: v.Rule, Evidence: v.Evidence})
}

// exchange 는 요청들을 보내고 응답을 부하 구간의 응답과 똑같이 적는다.
func (r *run) exchange(ctx context.Context, env problem.Env, reqs []problem.Request) {
	if len(reqs) == 0 {
		return
	}
	for i, resp := range env.DoAll(ctx, reqs) {
		tg := reqs[i].Data.(tag)
		if !check.Answered(resp) {
			if ctx.Err() == nil {
				r.lost(tg, resp)
			}
			continue
		}
		if v := r.record(tg, resp); v.Kind == problem.Violated {
			r.addBreak(v)
		}
	}
}

// extraPeople 은 부하가 끝난 뒤 더 세울 사람을 정한다. 기다리는 번호표가 앞쪽 목록의 두 배가 되도록 채운다.
func (r *run) extraPeople() []int32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	known := 0
	for t := range r.tickets[:r.joined] {
		if r.tickets[t].waitingKnown() {
			known++
		}
	}
	var out []int32
	for t := r.people; t < len(r.tickets) && known+len(out) < 2*frontFactor*r.capacity; t++ {
		r.tickets[t].issued = issuePending
		out = append(out, int32(t))
	}
	return out
}

// answered 는 줄 서기에 답을 받았는지다.
func (r *run) answered(t int32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tickets[t].issued == issueAnswered
}

// unjoin 은 보내지 않은 줄 서기를 없던 일로 한다.
func (r *run) unjoin(ts []int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, t := range ts {
		r.tickets[t].issued = issueNone
	}
}

// leaveAll 은 들어간 것을 보았고 아직 내보내지 않은 번호표의 나가기 요청을 만든다. 앞의 keep 장은 남겨 둔다.
func (r *run) leaveAll(keep int) []problem.Request {
	r.mu.Lock()
	defer r.mu.Unlock()
	var reqs []problem.Request
	for t := range r.tickets {
		tk := &r.tickets[t]
		if tk.issued == issueAnswered && tk.seen && tk.left == leaveNone && tk.lastState() == active {
			if keep > 0 {
				keep--
				continue
			}
			tk.left = leavePending
			reqs = append(reqs, r.leaveRequest(int32(t)))
		}
	}
	return reqs
}

func (tk *ticket) lastState() state {
	var st state
	for _, o := range tk.obs {
		st = max(st, o.st)
	}
	return st
}

// restartChecks 는 서버를 껐다 켠 뒤 물어볼 번호표를 고른다: 앞쪽에서 기다리던 번호표, 들어가 있던 번호표, DONE 이었던 번호표 일부.
func (r *run) restartChecks() []problem.Request {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buildFront()
	var reqs []problem.Request
	for _, t := range r.front {
		reqs = append(reqs, r.pollRequest(t))
	}
	var finished []int32
	for t := range r.tickets {
		tk := &r.tickets[t]
		if tk.issued != issueAnswered || !tk.seen {
			continue
		}
		if tk.left == leaveLeft {
			finished = append(finished, int32(t))
		} else if tk.left == leaveNone {
			reqs = append(reqs, r.pollRequest(int32(t)))
		}
	}
	if len(finished) > doneChecks {
		r.rng.Shuffle(len(finished), func(i, j int) { finished[i], finished[j] = finished[j], finished[i] })
		finished = finished[:doneChecks]
	}
	for _, t := range finished {
		reqs = append(reqs, r.pollRequest(t))
	}
	return reqs
}

// ── 판정 ─────────────────────────────────────────────────────

// facts 는 번호표 하나에 대해 관측에서 뽑은 값이다.
type facts struct {
	t        int32
	is, id   time.Duration // 줄 서기를 보낸 시각, 답을 받은 시각(답이 없으면 forever)
	activeAt time.Duration // ACTIVE 나 DONE 을 본 가장 이른 응답의 Done. 없으면 forever
	doneAt   time.Duration // DONE 을 본(나가기가 LEFT 를 받은) 가장 이른 응답의 Done. 없으면 forever
	lastWait time.Duration // WAITING 을 본 가장 늦은 요청의 Sent. 없으면 -1
}

// judge 는 모든 관측을 견준다. 잠근 채로 부른다.
func (r *run) judge() []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// 번호표가 생겼을 수 있는 사람만 본다. 채점기가 보내지 못한 줄 서기는 서버가 받은 적이 없다.
	var all []facts
	for t := range r.tickets {
		tk := &r.tickets[t]
		if tk.issued != issueAnswered && tk.issued != issueUnknown {
			continue
		}
		f := facts{t: int32(t), is: tk.issue.Sent, id: forever, activeAt: forever, doneAt: forever, lastWait: -1}
		if tk.issued == issueAnswered {
			f.id = tk.issue.Done
		}
		for _, o := range tk.obs {
			switch o.st {
			case waiting:
				f.lastWait = max(f.lastWait, o.span.Sent)
			case active:
				f.activeAt = min(f.activeAt, o.span.Done)
			case done:
				f.activeAt = min(f.activeAt, o.span.Done)
				f.doneAt = min(f.doneAt, o.span.Done)
			}
		}
		all = append(all, f)
	}

	r.judgeEach(add)
	r.judgeCapacity(all, add)
	r.judgeOrder(all, add)
	r.judgeCounts(all, add)
	return vs
}

func (r *run) afterRestart(at time.Duration) bool { return r.restart != forever && at > r.restart }

// countFrom 은 서버를 껐다 켠 뒤 R4 의 시간을 세기 시작하는 시각이다. 다시 준비됐다고 답한 때에서 restartGrace 가 지난 때다.
// 그 전부터 비어 있던 자리도 이때 난 것으로 친다. 잠근 채로 부른다.
func (r *run) countFrom() time.Duration {
	if r.ready == forever {
		return forever
	}
	return r.ready + restartGrace
}

// judgeEach 는 번호표 하나의 관측끼리 견준다(R1, R5 의 "같거나 줄어든다").
func (r *run) judgeEach(add func(rule, format string, args ...any)) {
	for t := range r.tickets {
		tk := &r.tickets[t]
		if tk.issued != issueAnswered || len(tk.obs) < 2 {
			continue
		}
		byDone := make([]int, len(tk.obs))
		for i := range byDone {
			byDone[i] = i
		}
		sort.Slice(byDone, func(a, b int) bool { return tk.obs[byDone[a]].span.Done < tk.obs[byDone[b]].span.Done })
		// 앞쪽 접두의 가장 뒤 상태와 가장 작은 ahead
		maxSt, minAhead := make([]int, len(byDone)), make([]int, len(byDone))
		for k, i := range byDone {
			maxSt[k], minAhead[k] = i, -1
			if k > 0 {
				maxSt[k], minAhead[k] = maxSt[k-1], minAhead[k-1]
				if tk.obs[i].st > tk.obs[maxSt[k]].st {
					maxSt[k] = i
				}
			}
			if tk.obs[i].st == waiting && (minAhead[k] < 0 || tk.obs[i].ahead < tk.obs[minAhead[k]].ahead) {
				minAhead[k] = i
			}
		}
		backward, grew := false, false
		for _, o := range tk.obs {
			// o 를 보내기 전에 응답까지 받은 관측들
			k := sort.Search(len(byDone), func(k int) bool { return tk.obs[byDone[k]].span.Done >= o.span.Sent }) - 1
			if k < 0 {
				continue
			}
			if p := tk.obs[maxSt[k]]; !backward && p.st > o.st {
				backward = true
				rule := ruleFormat
				if r.afterRestart(o.span.Sent) && !r.afterRestart(p.span.Done) {
					rule = ruleRestart
				}
				add(rule, "%s 는 %s초에 받은 응답에서 %s 였는데, 그 뒤 %s초에 보낸 조회에 %s 라고 답했습니다",
					r.name(int32(t)), check.Secs(p.span.Done), describe(p), check.Secs(o.span.Sent), o.st)
			}
			if o.st != waiting || minAhead[k] < 0 || grew {
				continue
			}
			if p := tk.obs[minAhead[k]]; o.ahead > p.ahead {
				grew = true
				rule := ruleAhead
				if r.afterRestart(o.span.Sent) && !r.afterRestart(p.span.Done) {
					rule = ruleRestart
				}
				add(rule, "%s 는 %s초에 받은 응답에서 ahead %d 였는데, 그 뒤 %s초에 보낸 조회에 ahead %d 라고 답했습니다",
					r.name(int32(t)), check.Secs(p.span.Done), p.ahead, check.Secs(o.span.Sent), o.ahead)
			}
		}
		// 나가기를 보내기도 전에 DONE 이라고 답했다면 나가지 않은 사람을 내보낸 것이다.
		for _, o := range tk.obs {
			if o.src != fromPoll || o.st != done {
				continue
			}
			if tk.left == leaveNone || o.span.Done < tk.leave.Sent {
				rule := ruleFormat
				if r.afterRestart(o.span.Sent) {
					rule = ruleRestart
				}
				add(rule, "%s 의 나가기를 보내기 전인 %s초에 받은 조회 응답이 DONE 이었습니다", r.name(int32(t)), check.Secs(o.span.Done))
				break
			}
		}
	}
}

func describe(o obs) string {
	switch {
	case o.src == fromLeave:
		return "나가기가 LEFT"
	case o.st == waiting:
		return fmt.Sprintf("WAITING(ahead %d)", o.ahead)
	}
	return o.st.String()
}

// judgeCapacity 는 확실히 들어가 있던 사람이 한순간에 capacity 를 넘었는지 본다(R2).
// 확실히 들어가 있는 구간은 ACTIVE 를 본 응답을 받은 때부터 채점기가 나가기를 보낸 때까지다.
func (r *run) judgeCapacity(all []facts, add func(rule, format string, args ...any)) {
	type edge struct {
		at    time.Duration
		delta int
	}
	var edges []edge
	for _, f := range all {
		if f.activeAt == forever {
			continue
		}
		tk := &r.tickets[f.t]
		end := forever
		if tk.left == leaveLeft || tk.left == leaveUnknown {
			end = tk.leave.Sent
		}
		if f.activeAt < end {
			edges = append(edges, edge{f.activeAt, 1}, edge{end, -1})
		}
	}
	// 같은 시각이면 나가는 것을 먼저 센다.
	sort.Slice(edges, func(a, b int) bool {
		if edges[a].at != edges[b].at {
			return edges[a].at < edges[b].at
		}
		return edges[a].delta < edges[b].delta
	})
	now, most, at := 0, 0, time.Duration(0)
	for _, e := range edges {
		now += e.delta
		if now > most {
			most, at = now, e.at
		}
	}
	if most <= r.capacity {
		return
	}
	var who []string
	for _, f := range all {
		tk := &r.tickets[f.t]
		end := forever
		if tk.left == leaveLeft || tk.left == leaveUnknown {
			end = tk.leave.Sent
		}
		if f.activeAt <= at && at < end && len(who) < 3 {
			who = append(who, fmt.Sprintf("%s(%s초에 ACTIVE 를 받음)", r.name(f.t), check.Secs(f.activeAt)))
		}
	}
	add(ruleCapacity, "capacity 는 %d명인데 %s초에 확실히 들어가 있던 사람이 %d명입니다(ACTIVE 응답을 받았고 나가기를 아직 보내지 않은 사람. 예: %v)",
		r.capacity, check.Secs(at), most, who)
}

// judgeOrder 는 확실히 나중에 온 사람이 들어간 뒤에도 먼저 온 사람이 기다리고 있었는지 본다(R3).
func (r *run) judgeOrder(all []facts, add func(rule, format string, args ...any)) {
	var as []facts // 번호표를 받았고 WAITING 을 본 적이 있는 사람. 받은 시각 순
	for _, f := range all {
		if f.id != forever && f.lastWait >= 0 {
			as = append(as, f)
		}
	}
	sort.Slice(as, func(a, b int) bool { return as[a].id < as[b].id })
	best := make([]int, len(as)) // 앞쪽 접두에서 lastWait 가 가장 늦은 사람
	for k := range as {
		best[k] = k
		if k > 0 && as[best[k-1]].lastWait > as[k].lastWait {
			best[k] = best[k-1]
		}
	}
	for _, b := range all {
		if b.activeAt == forever {
			continue
		}
		k := sort.Search(len(as), func(k int) bool { return as[k].id >= b.is }) - 1
		if k < 0 {
			continue
		}
		a := as[best[k]]
		if a.lastWait <= b.activeAt {
			continue
		}
		rule := ruleOrder
		if r.afterRestart(a.lastWait) {
			rule = ruleRestart
		}
		add(rule, "%s 는 %s초에 번호표를 받았고 %s 는 그 뒤 %s초에 줄을 섰습니다. %s 가 %s초에 ACTIVE 로 보였는데, 그 뒤 %s초에 보낸 조회에서 %s 는 아직 WAITING 이었습니다",
			r.name(a.t), check.Secs(a.id), r.name(b.t), check.Secs(b.is), r.name(b.t), check.Secs(b.activeAt), check.Secs(a.lastWait), r.name(a.t))
	}
}

// judgeCounts 는 "앞에 있었을 수 있는 사람"과 "확실히 앞에서 기다리는 사람"을 세어 R4 와 R5 를 본다.
// 사람마다 하나하나 견주면 요청 수의 제곱이 되므로, 질문을 시각순으로 늘어놓고 펜윅 트리로 센다.
func (r *run) judgeCounts(all []facts, add func(rule, format string, args ...any)) {
	n := len(all)
	// 줄 서기를 보낸 시각 순위. "T.is <= v 인 T 의 수"를 세는 데 쓴다.
	byIs := make([]int, n)
	for i := range byIs {
		byIs[i] = i
	}
	sort.Slice(byIs, func(a, b int) bool { return all[byIs[a]].is < all[byIs[b]].is })
	rankIs := make([]int, n)
	isSorted := make([]time.Duration, n)
	for k, i := range byIs {
		rankIs[i], isSorted[k] = k, all[i].is
	}
	countIsUpTo := func(v time.Duration) int { // is <= v 인 수
		return sort.Search(n, func(k int) bool { return isSorted[k] > v })
	}

	type query struct {
		at    time.Duration // 이 시각보다 앞선 것을 넣은 뒤에 센다
		f     int           // all 의 자리
		o     int           // 관측의 자리
		ahead int32
		x, x2 time.Duration // 관측 요청의 Sent, Done
	}
	var idle, upper, lower []query
	for fi, f := range all {
		if f.id == forever {
			continue
		}
		tk := &r.tickets[f.t]
		for oi, o := range tk.obs {
			if o.st != waiting {
				continue
			}
			q := query{f: fi, o: oi, ahead: o.ahead, x: o.span.Sent, x2: o.span.Done}
			q.at = o.span.Sent
			upper = append(upper, q)
			q.at = o.span.Done
			lower = append(lower, q)
			// 자리가 난 것이 확실한 때(th)부터 이 조회를 보낸 때까지가 idleFor 다. 서버가 떠 있던 동안만 따지고,
			// 서버를 껐다 켠 뒤에는 countFrom 부터 센다.
			th := o.span.Sent - idleFor()
			if o.src == fromPoll && f.id < th && (!r.afterRestart(o.span.Sent) || th >= r.countFrom()) {
				q.at = th
				idle = append(idle, q)
			}
		}
	}

	// sweep 은 at 이 커지는 순으로 질문을 늘어놓고, 질문마다 "is 가 앞선 사람 가운데 when(T) < at 인 수"를 넘겨준다.
	sweep := func(qs []query, when func(f facts) time.Duration, visit func(q query, total, passed int)) {
		sort.Slice(qs, func(a, b int) bool { return qs[a].at < qs[b].at })
		order := make([]int, 0, n)
		for i := range all {
			if when(all[i]) != forever {
				order = append(order, i)
			}
		}
		sort.Slice(order, func(a, b int) bool { return when(all[order[a]]) < when(all[order[b]]) })
		fw := newFenwick(n)
		next := 0
		for _, q := range qs {
			for next < len(order) && when(all[order[next]]) < q.at {
				fw.add(rankIs[order[next]])
				next++
			}
			a := all[q.f]
			k := countIsUpTo(a.id)
			passed := fw.sum(k)
			if when(a) < q.at {
				passed-- // 자기 자신
			}
			visit(q, k-1, passed)
		}
	}

	// R4: 앞에 있었을 수 있는 사람 가운데 idleFor 전에 나간 것이 확실하지 않은 수가 capacity 보다 적은데 기다리게 했다.
	flagged := map[int]bool{}
	sweep(idle, func(f facts) time.Duration { return f.doneAt }, func(q query, total, passed int) {
		if s := total - passed; s < r.capacity && !flagged[q.f] {
			flagged[q.f] = true
			a := all[q.f]
			note := ""
			if r.afterRestart(q.x) {
				note = fmt.Sprintf(". 서버를 껐다 켠 뒤이고, 다시 준비됐다고 답한 %s초부터 %g초는 세지 않았습니다", check.Secs(r.ready), restartGrace.Seconds())
			}
			add(ruleIdle, "%s 는 %s초에 번호표를 받았습니다. 그보다 먼저 줄을 섰을 수 있는 사람 가운데 %s초까지 나간 것이 확실한 사람을 빼면 %d명뿐인데(capacity %d명), 그 뒤 %g초(여유 %g초 포함)가 지난 %s초에 보낸 조회에도 WAITING 이었습니다%s",
				r.name(a.t), check.Secs(a.id), check.Secs(q.at), s, r.capacity, idleFor().Seconds(), idleSlack.Seconds(), check.Secs(q.x), note)
		}
	})

	// R5 위쪽 한계: 앞에 있을 수 있고 아직 들어가지 않았을 수 있는 사람보다 많다고 답했다.
	flagged = map[int]bool{}
	sweep(upper, func(f facts) time.Duration { return f.activeAt }, func(q query, total, passed int) {
		if u := total - passed; int(q.ahead) > u && !flagged[q.f] {
			flagged[q.f] = true
			a := all[q.f]
			add(ruleAhead, "%s 의 %s초에 보낸 요청에 ahead %d 로 답했는데, 그보다 먼저 줄을 섰을 수 있고 그때 들어가지 않았을 수 있는 사람은 %d명뿐입니다",
				r.name(a.t), check.Secs(q.x), q.ahead, u)
		}
	})

	// R5 아래쪽 한계: 확실히 앞에 있고 그 뒤에도 기다리던 사람보다 적다고 답했다.
	byID := make([]int, 0, n)
	for i := range all {
		if all[i].id != forever {
			byID = append(byID, i)
		}
	}
	sort.Slice(byID, func(a, b int) bool { return all[byID[a]].id < all[byID[b]].id })
	rankID := make([]int, n)
	idSorted := make([]time.Duration, len(byID))
	for k, i := range byID {
		rankID[i], idSorted[k] = k, all[i].id
	}
	sort.Slice(lower, func(a, b int) bool { return lower[a].at > lower[b].at })
	order := make([]int, 0, len(byID))
	for _, i := range byID {
		if all[i].lastWait >= 0 {
			order = append(order, i)
		}
	}
	sort.Slice(order, func(a, b int) bool { return all[order[a]].lastWait > all[order[b]].lastWait })
	fw := newFenwick(len(byID))
	next := 0
	flagged = map[int]bool{}
	for _, q := range lower {
		for next < len(order) && all[order[next]].lastWait > q.at {
			fw.add(rankID[order[next]])
			next++
		}
		a := all[q.f]
		k := sort.Search(len(idSorted), func(k int) bool { return idSorted[k] >= a.is })
		if l := fw.sum(k); int(q.ahead) < l && !flagged[q.f] {
			flagged[q.f] = true
			add(ruleAhead, "%s 의 %s초에 보낸 요청에 ahead %d 로 답했는데, 그 전에 번호표를 받았고 그 응답 뒤(%s초 이후)에 보낸 조회에서도 WAITING 이었던 사람이 %d명입니다",
				r.name(a.t), check.Secs(q.x), q.ahead, check.Secs(q.x2), l)
		}
	}
}

// fenwick 은 자리마다 0 또는 1 을 두고 앞쪽 합을 구한다.
type fenwick []int

func newFenwick(n int) fenwick { return make(fenwick, n+1) }

func (f fenwick) add(i int) {
	for i++; i < len(f); i += i & -i {
		f[i]++
	}
}

// sum 은 자리 0..n-1 의 합이다.
func (f fenwick) sum(n int) int {
	s := 0
	for i := n; i > 0; i -= i & -i {
		s += f[i]
	}
	return s
}

// dueLeave 는 나가기를 보낼 시각이다.
type dueLeave struct {
	at time.Duration
	t  int32
}

type leaveHeap []dueLeave

func (h leaveHeap) Len() int           { return len(h) }
func (h leaveHeap) Less(i, j int) bool { return h[i].at < h[j].at }
func (h leaveHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *leaveHeap) Push(x any)        { *h = append(*h, x.(dueLeave)) }
func (h *leaveHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}
