// Package jobqueue 는 작업 큐 문제(007-job-queue)의 채점 내용이다.
//
// 한쪽에서는 작업을 넣고, 일꾼 여럿이 작업을 빌려 가서 끝냈다고 알린다. 빌려준 작업은 2초 동안 그 일꾼의 것이고,
// 그 안에 알림이 없으면 다시 나간다. 서버는 두 대이고 요청은 번갈아 들어간다.
//
// 채점기는 응답에 따라 다음 요청을 정한다. 빌려 간 작업마다 앞날(곧 알림, 늦게 알림, 알리지 않음)을 미리 정해 두고,
// 알릴 때가 되면 그 알림을 보낸다. 규칙은 두 가지로 확인한다.
//   - 응답 기록: 넣기, 빌려줌, 알림을 모두 적어 두고 부하가 끝난 뒤 한꺼번에 견준다.
//   - 비우기: 부하가 끝나면 채점기의 일꾼들이 남은 작업을 모두 가져가 끝낸다. 중간에 서버를 한 번 껐다 켠다.
//     다 끝난 뒤에 넣은 작업이 모두 끝났는지 본다.
package jobqueue

import (
	"container/heap"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/url"
	"sort"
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
	ruleFormat = "R1"
	ruleLost   = "R2"
	ruleOnce   = "R3"
	ruleAck    = "R4"
	ruleDone   = "R5"
)

const (
	ttl = 2 * time.Second        // 빌려주는 시간
	tol = 100 * time.Millisecond // 경계의 여유

	leaseMax      = 5  // 가져가기 한 번에 달라는 작업 수
	pairEvery     = 40 // 몇 자리마다 "두 일꾼이 같은 순간에 가져가기" 쌍을 넣는지. 쌍의 뒤쪽 자리다
	putShare      = 0.7
	maxPayloadLen = 200

	warmupPrefix = "warmup:"
)

// 비우기의 수치. 테스트에서 줄일 수 있게 변수로 둔다.
var (
	drainLimit   = 180 * time.Second      // 서버를 껐다 켠 뒤로 이 시간 안에 끝나지 않으면 그만둔다
	drainRecent  = 5 * time.Second        // 그만둘 때 이 시간 안에 작업을 받았다면 아직 나오고 있는 것으로 본다
	drainPause   = 500 * time.Millisecond // 받은 것이 없을 때 쉬는 시간
	drainSettle  = ttl + 500*time.Millisecond
	drainWorkers = 32 // 한 바퀴에 보내는 가져가기 수의 한도
)

type queue struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("007-job-queue/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		if lv.Params["workers"] < 2 {
			panic(fmt.Sprintf("007-job-queue %d단계: workers 는 2 이상이어야 한다", lv.Level))
		}
	}
	problem.Register(&queue{meta: m})
}

func (q *queue) Meta() problem.Meta { return q.meta }

func (q *queue) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	return &run{
		workers: lv.Params["workers"],
		rng:     rand.New(rand.NewPCG(seed, uint64(lv.Level))),
		slots:   make([]slot, lv.Requests()),
		limit:   drainLimit,
	}
}

type op uint8

const (
	opPut op = iota + 1
	opLease
	opAck
)

// state 는 요청 하나가 어떻게 끝났는지다.
type state uint8

const (
	pending    state = iota // 아직 끝나지 않았다
	answered                // 뜻이 있는 답을 받았다
	unanswered              // 보냈지만 답이 없거나, 5xx 였거나, 형식이 틀린 답이었다. 서버가 처리했는지 모른다
	notSent                 // 채점기가 보내지 못했다. 서버는 받은 적이 없다
)

// fate 는 빌려 간 작업 하나의 앞날이다. ack 가 거짓이면 일꾼이 죽어 알리지 않는다.
type fate struct {
	ack   bool
	delay time.Duration
}

// grant 는 가져가기 응답에 든 작업 하나다(빌려줌 한 건).
type grant struct {
	jobID, leaseID, payload string
	worker                  string
	span                    check.Span
}

// slot 은 채점 구간의 요청 하나의 기록이다. Next 가 요청을 정하며 채우고, 응답은 Classify 나 Missed 가 채운다.
type slot struct {
	op      op
	state   state
	span    check.Span
	payload string // 넣기: 보낸 payload
	jobID   string // 넣기: 받은 jobId. 알림: 그 작업
	leaseID string // 알림
	result  string // 알림: DONE 또는 EXPIRED
	worker  string // 가져가기
	max     int    // 가져가기
	fates   []fate // 가져가기: 응답에 든 작업마다의 앞날(차례대로)
	grants  []grant
}

// due 는 보낼 때를 기다리는 알림이다.
type due struct {
	at             time.Duration
	leaseID, jobID string
	seq            int // 같은 시각이면 먼저 들어온 것부터
}

type dueHeap []due

func (h dueHeap) Len() int { return len(h) }
func (h dueHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h dueHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *dueHeap) Push(x any)   { *h = append(*h, x.(due)) }
func (h *dueHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

type run struct {
	workers int
	rng     *rand.Rand
	clock   check.Clock
	slots   []slot        // 요청 순서대로. Classify·Missed 는 자기 자리만 쓴다
	limit   time.Duration // 비우기의 시간 한도

	turn int // 다음 가져가기를 보낼 일꾼. Next 만 쓴다

	mu      sync.Mutex
	dues    dueHeap
	dueSeq  int
	noReply atomic.Int64 // 답을 받지 못한 요청 수(보내지 못한 것은 빼고)

	// 비우기의 기록. Verify 만 쓴다.
	drainGrants []grant
	drainAcks   []slot
}

func (r *run) Started(at time.Time) { r.clock.Start(at) }

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func workerID(n int) string { return fmt.Sprintf("w-%02d", n) }

func putRequest(payload string, data any) problem.Request {
	body, _ := json.Marshal(map[string]string{"payload": payload})
	return problem.Request{Instance: -1, Method: "POST", Path: "/jobs", Body: body, ContentType: "application/json", Data: data}
}

func leaseRequest(instance int, worker string, data any) problem.Request {
	return problem.Request{
		Instance:    instance,
		Method:      "POST",
		Path:        "/leases",
		Body:        []byte(fmt.Sprintf(`{"workerId":%q,"max":%d}`, worker, leaseMax)),
		ContentType: "application/json",
		Data:        data,
	}
}

func ackPath(leaseID string) string { return "/leases/" + url.PathEscape(leaseID) + "/ack" }

// maxIDShown 은 근거 문장에 옮기는 jobId, leaseId 의 길이 한도다. 서버가 정하는 값이라 얼마든지 길 수 있다.
const maxIDShown = 40

// shown 은 근거 문장에 옮길 jobId, leaseId 다. 길면 앞부분만 남긴다.
func shown(id string) string { return check.Clip(id, maxIDShown) }

// ackPathShown 은 근거 문장에 적는 알림 주소다. 보낸 주소와 같되 leaseId 가 길면 앞부분만 남긴다.
func ackPathShown(leaseID string) string { return "/leases/" + shown(url.PathEscape(leaseID)) + "/ack" }

func ackRequest(leaseID string, data any) problem.Request {
	return problem.Request{Instance: -1, Method: "POST", Path: ackPath(leaseID), Data: data}
}

// Warmup 은 준비 구간의 작업을 넣는다. 채점기는 이 작업들의 jobId 를 모르고, 나중에 payload 로 알아본다.
func (r *run) Warmup(i int) problem.Request {
	return putRequest(fmt.Sprintf("%s%d", warmupPrefix, i), nil)
}

// Together 는 쌍의 뒤쪽 자리를 앞 자리와 같은 시각에 보내게 한다. 두 자리 모두 가져가기다.
func (r *run) Together(i int) bool { return i > 0 && i%pairEvery == pairEvery-1 }

func (r *run) Next(i int) problem.Request {
	s := &r.slots[i]
	switch {
	case r.Together(i):
		return r.lease(i, 1)
	case r.Together(i + 1):
		return r.lease(i, 0)
	}
	if d, ok := r.popDue(); ok {
		s.op, s.leaseID, s.jobID = opAck, d.leaseID, d.jobID
		return ackRequest(d.leaseID, i)
	}
	if r.rng.Float64() < putShare {
		s.op = opPut
		s.payload = fmt.Sprintf("job:%d:%08x", i, r.rng.Uint32())
		return putRequest(s.payload, i)
	}
	return r.lease(i, -1)
}

// lease 는 i번째 자리를 가져가기로 정한다. 일꾼은 돌아가며 고르고, 응답에 들 작업마다의 앞날을 미리 뽑아 둔다.
func (r *run) lease(i, instance int) problem.Request {
	s := &r.slots[i]
	s.op, s.max = opLease, leaseMax
	s.worker = workerID(r.turn % r.workers)
	r.turn++
	s.fates = make([]fate, leaseMax)
	for k := range s.fates {
		s.fates[k] = drawFate(r.rng)
	}
	return leaseRequest(instance, s.worker, i)
}

// drawFate 는 빌려 간 작업 하나의 앞날을 정한다. 85% 는 0.05~0.5초 뒤, 10% 는 2.3~2.8초 뒤에 알리고, 5% 는 알리지 않는다.
func drawFate(rng *rand.Rand) fate {
	between := func(lo, hi time.Duration) time.Duration { return lo + time.Duration(rng.Int64N(int64(hi-lo))) }
	switch p := rng.Float64(); {
	case p < 0.85:
		return fate{ack: true, delay: between(50*time.Millisecond, 500*time.Millisecond)}
	case p < 0.95:
		return fate{ack: true, delay: between(2300*time.Millisecond, 2800*time.Millisecond)}
	}
	return fate{}
}

func (r *run) popDue() (due, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.dues) == 0 || r.dues[0].at > r.clock.Now() {
		return due{}, false
	}
	return heap.Pop(&r.dues).(due), true
}

func (r *run) pushDue(at time.Duration, g grant) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dueSeq++
	heap.Push(&r.dues, due{at: at, leaseID: g.leaseID, jobID: g.jobID, seq: r.dueSeq})
}

func (r *run) Missed(req problem.Request, resp problem.Response) {
	i, ok := req.Data.(int)
	if !ok {
		return
	}
	s := &r.slots[i]
	s.span = check.SpanOf(resp)
	if resp.Err == problem.ErrNotSent {
		s.state = notSent
		return
	}
	s.state = unanswered
	r.noReply.Add(1)
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	i := req.Data.(int)
	if resp.Status >= 500 {
		r.Missed(req, resp)
		return problem.Fail()
	}
	s := &r.slots[i]
	span := check.SpanOf(resp)
	// 형식이 틀린 답도 서버가 그 요청을 처리하고 나서 한 것일 수 있다. R1 로 알리되, 기록에는 처리됐는지 모르는 요청으로
	// 남긴다. 그래야 그 작업이 나중에 나오거나 끝나 있어도 다른 규칙을 어긴 것으로 잘못 읽지 않는다.
	garbled := func(evidence string) problem.Verdict {
		s.span, s.state = span, unanswered
		return problem.Break(ruleFormat, evidence)
	}
	switch s.op {
	case opPut:
		jobID, bad := readPut(resp)
		if bad != "" {
			return garbled(fmt.Sprintf("POST /jobs (payload %q) 에 %s", s.payload, bad))
		}
		s.jobID, s.span, s.state = jobID, span, answered
	case opLease:
		jobs, bad := readLease(resp, s.max)
		if bad != "" {
			return garbled(fmt.Sprintf("%s 의 POST /leases (max %d) 에 %s", s.worker, s.max, bad))
		}
		s.grants = make([]grant, len(jobs))
		for k, j := range jobs {
			g := grant{jobID: j.JobID, leaseID: j.LeaseID, payload: j.Payload, worker: s.worker, span: span}
			s.grants[k] = g
			if k < len(s.fates) && s.fates[k].ack {
				r.pushDue(span.Done+s.fates[k].delay, g)
			}
		}
		s.span, s.state = span, answered
	case opAck:
		result, bad := readAck(resp)
		if bad != "" {
			return garbled(fmt.Sprintf("POST %s 에 %s", ackPathShown(s.leaseID), bad))
		}
		s.result, s.span, s.state = result, span, answered
	}
	return problem.Pass()
}

// ── 응답 읽기 ──────────────────────────────────────────────────────
// 읽기 함수들은 형식이 틀리면 무엇이 틀렸는지를 "…로 답했습니다" 꼴의 문장으로 돌려준다.

func badReply(resp problem.Response, want string) string {
	return fmt.Sprintf("상태 %d, 본문 %q 로 답했습니다(%s)", resp.Status, check.Clip(string(resp.Body), 80), want)
}

func readPut(resp problem.Response) (string, string) {
	var body struct {
		JobID *string `json:"jobId"`
	}
	if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.JobID == nil || *body.JobID == "" {
		return "", badReply(resp, "상태 200 과 글자열 jobId 가 있어야 합니다")
	}
	return *body.JobID, ""
}

type leasedJob struct {
	JobID   string `json:"jobId"`
	Payload string `json:"payload"`
	LeaseID string `json:"leaseId"`
}

func readLease(resp problem.Response, max int) ([]leasedJob, string) {
	var body struct {
		Jobs *[]struct {
			JobID   *string `json:"jobId"`
			Payload *string `json:"payload"`
			LeaseID *string `json:"leaseId"`
		} `json:"jobs"`
	}
	const want = "상태 200 과 jobs 목록이 있어야 하고, 작업마다 글자열 jobId, payload, leaseId 가 있어야 합니다"
	if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.Jobs == nil {
		return nil, badReply(resp, want)
	}
	out := make([]leasedJob, 0, len(*body.Jobs))
	seen := map[string]bool{}
	for _, j := range *body.Jobs {
		if j.JobID == nil || j.Payload == nil || j.LeaseID == nil || *j.JobID == "" || *j.LeaseID == "" {
			return nil, badReply(resp, want)
		}
		if seen[*j.JobID] {
			return nil, fmt.Sprintf("한 응답에 jobId %s 인 작업을 두 번 넣어 답했습니다", shown(*j.JobID))
		}
		seen[*j.JobID] = true
		out = append(out, leasedJob{JobID: *j.JobID, Payload: *j.Payload, LeaseID: *j.LeaseID})
	}
	if len(out) > max {
		return nil, fmt.Sprintf("작업 %d개로 답했습니다(max 가 %d 입니다)", len(out), max)
	}
	return out, ""
}

func readAck(resp problem.Response) (string, string) {
	var body struct {
		Result string `json:"result"`
	}
	if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || (body.Result != "DONE" && body.Result != "EXPIRED") {
		return "", badReply(resp, "상태 200 과 result 가 DONE 또는 EXPIRED 여야 합니다")
	}
	return body.Result, ""
}

// ── 부하가 끝난 뒤 ────────────────────────────────────────────────

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	end, seen := r.drain(ctx, env, add)
	if ctx.Err() != nil {
		return vs
	}

	puts, grants, acks := r.collect()
	var drained *emptied // 비우기를 끝까지 해 봤을 때만 채운다
	if end != drainStopped {
		drained = &seen
	}
	vs = append(vs, judgeRecords(puts, grants, acks, drained)...)

	// 답을 받지 못한 요청이 없었다면 서버의 수와 채점기가 본 것이 맞아야 한다.
	if end != drainFinished || r.noReply.Load() > 0 {
		return vs
	}
	st, reply := readStats(ctx, env)
	switch reply {
	case check.NoReply:
		add("", "GET /stats")
	case check.Broken:
		add(ruleFormat, "GET /stats 가 설계서대로 답하지 않았습니다(상태 200 과 정수 waiting, leased, done 이 있어야 합니다)")
	default:
		doneJobs := map[string]bool{}
		leaseJob := map[string]string{}
		for _, g := range grants {
			leaseJob[g.leaseID] = g.jobID
		}
		for _, a := range acks {
			if a.state == answered && a.result == "DONE" {
				doneJobs[leaseJob[a.leaseID]] = true
			}
		}
		if st.done < len(doneJobs) {
			add(ruleFormat, "DONE 으로 답한 작업이 %d개인데 GET /stats 의 done 이 %d 입니다", len(doneJobs), st.done)
		}
		if st.waiting != 0 || st.leased != 0 {
			add(ruleLost, "남은 작업을 모두 끝낸 뒤 GET /stats 가 waiting %d, leased %d 로 답했습니다", st.waiting, st.leased)
		}
	}
	return vs
}

// drainEnd 는 비우기가 어떻게 끝났는지다.
type drainEnd uint8

const (
	drainFinished drainEnd = iota // 남은 작업이 없다
	drainTimedOut                 // 한도 시간 안에 끝나지 않았고, 가져가기에는 계속 빈 목록으로 답했다
	drainStopped                  // 끝까지 비우지 못했다: 형식 위반, 이미 확실한 규칙 위반, 서버가 다시 뜨지 않음, 확인하지 못함, 채점 중단
)

// emptied 는 비우기를 끝까지 해 봤을 때, 그 끝에 채점기가 본 것이다. R2 의 근거 문장에 그대로 옮긴다.
type emptied struct {
	quiet time.Duration // 마지막으로 작업을 받은 뒤로 흐른 시간. 그동안 POST /leases 에 작업이 나오지 않았다
	stats stats         // 그 끝에 읽은 GET /stats
}

// drain 은 남은 작업을 모두 가져가 끝낸다. 첫 바퀴가 끝나면 서버를 한 번 껐다 켠다.
// 끝까지 비우지 못한 이유는 add 로 적는다. 끝까지 해 봤으면(drainFinished, drainTimedOut) 그 끝에 본 것도 돌려준다.
//
// 규칙 번호 없이 적는 글은 "확인하지 못함"이다. 서버가 답하지 않은 요청 때문이면 그 요청을 적는다(GET /stats …).
// 그러면 엔진이 "그 요청에 서버가 답하지 않아 확인하지 못했다"로 알린다. 그 밖의 사정이면 요청으로 시작하지 않는
// 완성된 문장으로 적는다. 엔진은 그 문장을 그대로 붙여 알린다.
func (r *run) drain(ctx context.Context, env problem.Env, add func(rule, format string, args ...any)) (drainEnd, emptied) {
	n := min(r.workers, drainWorkers)
	began := time.Now() // 서버를 껐다 켠 뒤에 다시 잰다. 다시 뜨기를 기다린 시간은 한도에 넣지 않는다
	lastGot := time.Now()
	restarted := false
	turn := 0
	var last stats
	lastReply := check.NoReply
	statsChecked := false
	leaseNoReply := 0 // 서버를 껐다 켠 뒤로 답을 받지 못한 가져가기 수
	// 이 비우기에서 DONE 을 받은 작업과, 그 응답을 받은 시각
	finished := map[string]time.Duration{}
	for ctx.Err() == nil {
		if took := time.Since(began); restarted && took > r.limit {
			quiet := time.Since(lastGot)
			switch {
			case quiet < drainRecent:
				add("", "남은 작업을 %s초 동안 비웠는데 %s초 전까지도 POST /leases 가 작업을 내줘 끝까지 비우지 못했습니다", check.Secs(took), check.Secs(quiet))
			case leaseNoReply > 0:
				add("", "남은 작업을 %s초 동안 비우는 사이 POST /leases %d건에 답이 없어 끝까지 비우지 못했습니다", check.Secs(took), leaseNoReply)
			case !statsChecked:
				add("", "남은 작업을 %s초 동안 비웠는데 남은 작업이 없는지 GET /stats 로 물어보기 전에 시간 한도에 닿았습니다", check.Secs(took))
			case lastReply != check.Read:
				add("", "GET /stats (남은 작업을 비우는 중)")
			default:
				add(ruleLost, "남은 작업을 %s초 동안 비웠습니다. 마지막 %s초 동안 POST /leases 는 모두 빈 목록으로 답했는데, GET /stats 는 waiting %d, leased %d 로 답했습니다",
					check.Secs(took), check.Secs(quiet), last.waiting, last.leased)
				return drainTimedOut, emptied{quiet: quiet, stats: last}
			}
			return drainStopped, emptied{}
		}
		reqs := make([]problem.Request, n)
		for k := range reqs {
			reqs[k] = leaseRequest(-1, workerID(turn%r.workers), nil)
			turn++
		}
		var got []grant
		for k, resp := range env.DoAll(ctx, reqs) {
			if !check.Answered(resp) {
				if ctx.Err() == nil {
					r.noReply.Add(1)
					if restarted {
						leaseNoReply++
					}
				}
				continue
			}
			worker := workerID((turn - n + k) % r.workers)
			jobs, bad := readLease(resp, leaseMax)
			if bad != "" {
				add(ruleFormat, "남은 작업을 비우는 중 %s 의 POST /leases (max %d) 에 %s", worker, leaseMax, bad)
				return drainStopped, emptied{}
			}
			for _, j := range jobs {
				got = append(got, grant{jobID: j.JobID, leaseID: j.LeaseID, payload: j.Payload, worker: worker, span: check.SpanOf(resp)})
			}
		}
		r.drainGrants = append(r.drainGrants, got...)
		// DONE 응답을 받은 작업이 그 뒤에 보낸 가져가기에 다시 나왔다면 R5 위반이 이미 확실하다. 그런 서버는 같은 작업을
		// 끝없이 내줄 수 있으므로 더 비우지 않는다. 위반은 기록을 견줄 때(judgeRecords) 적는다.
		for _, g := range got {
			if t, done := finished[g.jobID]; done && t < g.span.Sent {
				return drainStopped, emptied{}
			}
		}
		if len(got) > 0 {
			acks := make([]problem.Request, len(got))
			for k, g := range got {
				acks[k] = ackRequest(g.leaseID, nil)
			}
			for k, resp := range env.DoAll(ctx, acks) {
				a := slot{op: opAck, leaseID: got[k].leaseID, jobID: got[k].jobID, span: check.SpanOf(resp)}
				switch {
				case !check.Answered(resp):
					a.state = unanswered
					if ctx.Err() == nil {
						r.noReply.Add(1)
					}
				default:
					result, bad := readAck(resp)
					if bad != "" {
						add(ruleFormat, "남은 작업을 비우는 중 POST %s 에 %s", ackPathShown(got[k].leaseID), bad)
						return drainStopped, emptied{}
					}
					a.result, a.state = result, answered
					if t, seen := finished[a.jobID]; result == "DONE" && (!seen || a.span.Done < t) {
						finished[a.jobID] = a.span.Done
					}
				}
				r.drainAcks = append(r.drainAcks, a)
			}
			lastGot = time.Now()
		}
		if ctx.Err() != nil {
			return drainStopped, emptied{}
		}
		if !restarted {
			restarted = true
			if err := env.RestartApp(ctx); err != nil {
				if ctx.Err() == nil {
					add(ruleLost, "남은 작업을 비우는 중 서버를 껐다 켰더니 다시 준비되지 않아 작업이 남아 있는지 확인하지 못했습니다(%v)", err)
				}
				return drainStopped, emptied{}
			}
			began = time.Now()
			continue
		}
		if len(got) > 0 {
			continue
		}
		// 마지막으로 작업을 받은 뒤 한동안 작업이 더 나오지 않았고 서버도 남은 것이 없다고 답하면 다 끝난 것으로 본다.
		if quiet := time.Since(lastGot); quiet >= drainSettle {
			st, reply := readStats(ctx, env)
			statsChecked, lastReply = true, reply
			switch reply {
			case check.Broken:
				add(ruleFormat, "GET /stats 가 설계서대로 답하지 않았습니다(상태 200 과 정수 waiting, leased, done 이 있어야 합니다)")
				return drainStopped, emptied{}
			case check.Read:
				last = st
				if st.waiting == 0 && st.leased == 0 {
					return drainFinished, emptied{quiet: quiet, stats: st}
				}
			}
		}
		if !check.Sleep(ctx, drainPause) {
			return drainStopped, emptied{}
		}
	}
	return drainStopped, emptied{}
}

type stats struct {
	waiting, leased, done int
}

func readStats(ctx context.Context, env problem.Env) (stats, check.Reply) {
	var st stats
	reply := check.Ask(ctx, env, []problem.Request{{Instance: -1, Path: "/stats"}}, func(_ int, resp problem.Response) check.Reply {
		var body struct {
			Waiting *int `json:"waiting"`
			Leased  *int `json:"leased"`
			Done    *int `json:"done"`
		}
		if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.Waiting == nil || body.Leased == nil || body.Done == nil {
			return check.Broken
		}
		st = stats{*body.Waiting, *body.Leased, *body.Done}
		return check.Read
	})[0]
	return st, reply
}

// collect 는 부하 구간과 비우기의 기록을 넣기, 빌려줌, 알림으로 모은다.
func (r *run) collect() (puts []slot, grants []grant, acks []slot) {
	for _, s := range r.slots {
		switch s.op {
		case opPut:
			puts = append(puts, s)
		case opLease:
			grants = append(grants, s.grants...)
		case opAck:
			acks = append(acks, s)
		}
	}
	grants = append(grants, r.drainGrants...)
	acks = append(acks, r.drainAcks...)
	return puts, grants, acks
}

// judgeRecords 는 기록을 견줘 R1~R5 를 본다. 넣은 작업이 모두 끝났는지(R2)는 비우기를 끝까지 해 봤을 때만 본다.
// drained 는 그 끝에 채점기가 본 것이고, 끝까지 해 보지 못했으면 nil 이다.
func judgeRecords(puts []slot, grants []grant, acks []slot, drained *emptied) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// ── R1·R2: 넣은 작업과 내준 작업이 맞는지 ──
	putOf := map[string]int{}         // jobId → 넣기 기록
	maybePayload := map[string]bool{} // 답을 받지 못했거나 형식이 틀린 답을 받은 넣기의 payload. 서버에 들어갔을 수 있다
	for k, p := range puts {
		switch p.state {
		case answered:
			if prev, dup := putOf[p.jobID]; dup {
				add(ruleFormat, "payload %q 와 %q 를 넣은 두 요청에 같은 jobId %s 로 답했습니다", puts[prev].payload, p.payload, shown(p.jobID))
				continue
			}
			putOf[p.jobID] = k
		case unanswered:
			maybePayload[p.payload] = true
		}
	}
	leaseOf := map[string]int{} // leaseId → 빌려줌
	for k, g := range grants {
		if prev, dup := leaseOf[g.leaseID]; dup {
			add(ruleFormat, "leaseId %s 를 두 번 썼습니다(%s초와 %s초에 보낸 POST /leases)", shown(g.leaseID), check.Secs(grants[prev].span.Sent), check.Secs(g.span.Sent))
			continue
		}
		leaseOf[g.leaseID] = k
		if p, known := putOf[g.jobID]; known {
			if puts[p].payload != g.payload {
				add(ruleFormat, "payload %q 로 넣은 작업(jobId %s)을 payload %q 로 내줬습니다", puts[p].payload, shown(g.jobID), check.Clip(g.payload, 60))
			}
			continue
		}
		if !maybePayload[g.payload] && !strings.HasPrefix(g.payload, warmupPrefix) {
			add(ruleLost, "%s초에 보낸 POST /leases 에 넣은 적 없는 작업(jobId %s, payload %q)을 내줬습니다", check.Secs(g.span.Sent), shown(g.jobID), check.Clip(g.payload, 60))
		}
	}

	// ── R3: 같은 작업을 2초 안에 두 번 빌려줬는지 ──
	byJob := map[string][]int{}
	for k, g := range grants {
		byJob[g.jobID] = append(byJob[g.jobID], k)
	}
	jobs := make([]string, 0, len(byJob))
	for j := range byJob {
		jobs = append(jobs, j)
	}
	sort.Strings(jobs)
	for _, j := range jobs {
		idx := byJob[j]
		sort.Slice(idx, func(a, b int) bool { return grants[idx[a]].span.Sent < grants[idx[b]].span.Sent })
		for a := 0; a < len(idx); a++ {
			g1 := grants[idx[a]]
			for b := a + 1; b < len(idx); b++ {
				g2 := grants[idx[b]]
				// 뒤에 보낸 것일수록 더 멀어질 수만 있다. 보낸 시각부터 이미 충분히 떨어졌으면 더 볼 것이 없다.
				if g2.span.Sent-g1.span.Sent >= ttl-tol {
					break
				}
				// 서버가 두 번 빌려준 순간 사이가 가장 멀었을 때도 2초가 안 되면 위반이다.
				if gap := max(g2.span.Done-g1.span.Sent, g1.span.Done-g2.span.Sent); gap < ttl-tol {
					add(ruleOnce, "jobId %s 인 작업을 %s초~%s초의 POST /leases(%s)와 %s초~%s초의 POST /leases(%s)에 모두 내줬습니다(두 번 빌려준 사이는 길어야 %s초)",
						shown(j), check.Secs(g1.span.Sent), check.Secs(g1.span.Done), g1.worker,
						check.Secs(g2.span.Sent), check.Secs(g2.span.Done), g2.worker, check.Secs(gap))
					// 빌려줌 하나에 한 건만 적는다. 같은 작업을 수없이 내준 서버에서도 건수가 빌려줌 수를 넘지 않는다.
					break
				}
			}
		}
	}

	// ── R4: 알림에 맞게 답했는지 ──
	doneAt := map[string]time.Duration{} // 작업마다 DONE 응답을 가장 먼저 받은 시각
	excused := map[string]bool{}         // 답을 받지 못했거나 형식이 틀린 답을 받은 알림이 있는 작업. DONE 이 됐을 수 있다
	for _, a := range acks {
		k, ok := leaseOf[a.leaseID]
		if !ok {
			continue
		}
		g := grants[k]
		switch a.state {
		case unanswered:
			excused[g.jobID] = true
			continue
		case answered:
		default:
			continue
		}
		if a.result == "DONE" {
			if t, seen := doneAt[g.jobID]; !seen || a.span.Done < t {
				doneAt[g.jobID] = a.span.Done
			}
		}
		switch {
		case a.span.Done < g.span.Sent+ttl-tol && a.result != "DONE":
			add(ruleAck, "jobId %s 인 작업을 %s초에 보낸 POST /leases 로 빌려줬는데, %s초에 보내 %s초에 답을 받은 알림에 %s 로 답했습니다(빌려준 지 2초 안이므로 DONE 이어야 합니다)",
				shown(g.jobID), check.Secs(g.span.Sent), check.Secs(a.span.Sent), check.Secs(a.span.Done), a.result)
		case a.span.Sent > g.span.Done+ttl+tol && a.result != "EXPIRED":
			add(ruleAck, "jobId %s 인 작업을 %s초에 응답을 받은 POST /leases 로 빌려줬는데, %s초에 보낸 알림에 %s 로 답했습니다(빌려준 지 2초가 지났으므로 EXPIRED 여야 합니다)",
				shown(g.jobID), check.Secs(g.span.Done), check.Secs(a.span.Sent), a.result)
		}
	}

	// ── R5: 끝난 작업을 다시 내줬는지 ──
	for _, g := range grants {
		if t, ok := doneAt[g.jobID]; ok && t < g.span.Sent {
			add(ruleDone, "jobId %s 인 작업의 알림에 %s초에 DONE 을 받았는데, 그 뒤 %s초에 보낸 POST /leases(%s)에 그 작업을 다시 내줬습니다",
				shown(g.jobID), check.Secs(t), check.Secs(g.span.Sent), g.worker)
		}
	}

	// ── R2: 넣은 작업이 모두 끝났는지 ──
	if drained != nil {
		lost := 0
		var first []string
		for _, p := range puts {
			if p.state != answered || excused[p.jobID] {
				continue
			}
			if _, ok := doneAt[p.jobID]; ok {
				continue
			}
			lost++
			if len(first) < 3 {
				first = append(first, fmt.Sprintf("%s초에 넣은 작업(jobId %s, payload %q, 내준 횟수 %d번)", check.Secs(p.span.Done), shown(p.jobID), p.payload, len(byJob[p.jobID])))
			}
		}
		if lost > 0 {
			// 비우기를 끝냈을 때 채점기가 본 것(작업이 나오지 않은 시간, 그때의 GET /stats)을 함께 적는다.
			add(ruleLost, "POST /leases 에 %s초 동안 작업이 더 나오지 않았고 GET /stats 는 waiting %d, leased %d 로 답했는데, DONE 을 받지 못한 작업이 %d개입니다. 예: %s",
				check.Secs(drained.quiet), drained.stats.waiting, drained.stats.leased, lost, strings.Join(first, ", "))
		}
	}
	return vs
}
