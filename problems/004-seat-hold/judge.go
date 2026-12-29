// Package seathold 는 좌석 선점 문제(004-seat-hold)의 채점 내용이다.
//
// 사람들이 앞쪽 좌석에 몰려 선점을 누르고, 잡은 사람 가운데 일부는 확정을 보낸다. 선점은 2초 동안만 살아 있다.
// 서버는 두 대이고 요청은 번갈아 들어간다.
//
// 이 문제는 서버의 응답에 따라 다음 요청이 달라진다. HELD 를 받은 선점에는 미리 정해 둔 대로 확정을 보내거나 보내지 않고,
// 채점기가 팔렸다고 아는 좌석은 덜 고른다.
//
// 규칙은 두 가지 방법으로 확인한다.
//   - 응답 기록: 선점과 확정마다 보낸 시각, 받은 시각, 결과를 적어 두고, 부하가 끝난 뒤 좌석별로 견줘 본다.
//   - 서버 상태: 남은 좌석을 모두 선점하고 확정해 본 뒤 조회 API 로 물어보고, 서버를 껐다 켠 뒤에 다시 물어본다.
package seathold

import (
	"container/heap"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/url"
	"sort"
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
	ruleDouble  = "R2"
	ruleTTL     = "R3"
	ruleRelease = "R4"
	ruleSold    = "R5"
)

const (
	mainShow    = "main"   // 채점하는 공연
	warmupShow  = "warmup" // 준비 구간에서만 쓰는 공연. 채점하는 공연의 좌석을 건드리지 않는다
	warmupSeats = 50
)

// ttl 은 선점이 살아 있는 시간, tol 은 경계에 더 두는 여유다(설계서의 2초와 0.1초).
const (
	ttl = 2 * time.Second
	tol = 100 * time.Millisecond
)

// 확정을 보내는 때. 선점의 HELD 응답을 받은 시각부터 잰다.
const (
	soonShare     = 0.6 // 곧 확정하는 사람
	lateShare     = 0.2 // 2초가 지난 뒤에 확정하는 사람. 나머지는 확정하지 않는다
	soonMin       = 300 * time.Millisecond
	soonMax       = 1000 * time.Millisecond
	lateMin       = 2400 * time.Millisecond
	lateMax       = 3000 * time.Millisecond
	frontShare    = 0.7 // 채점기가 팔리지 않았다고 아는 좌석 가운데 앞쪽에서 고르는 몫. 나머지는 아무 좌석
	frontSkew     = 3   // 앞쪽에 몰리는 정도. 클수록 앞쪽 좌석에 더 몰린다
	pairEvery     = 10  // 몰리는 구간에서 몇 번째마다 앞 요청과 같은 좌석을 같은 순간에 다른 서버로 보내는지
	verifyWorkers = 16  // 부하가 끝난 뒤 좌석을 나눠 맡아 선점하고 확정하는 작업자 수
	verifyRounds  = 2   // 부하가 끝난 뒤 한 좌석을 선점하고 확정해 보는 횟수의 한도
	maxSeatCheck  = 3000
)

// settleWait 은 부하가 끝난 뒤 남은 선점이 모두 끝나기를 기다리는 시간이다.
const settleWait = ttl + tol + 300*time.Millisecond

type seatHold struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("004-seat-hold/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		if lv.Params["seats"] < 1 {
			panic(fmt.Sprintf("004-seat-hold %d단계: seats 가 1 이상이어야 한다", lv.Level))
		}
	}
	problem.Register(&seatHold{meta: m})
}

func (p *seatHold) Meta() problem.Meta { return p.meta }

func (p *seatHold) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	total := lv.Requests()
	r := &run{
		seats:   lv.Params["seats"],
		burst:   lv.Burst,
		rng:     rng,
		records: make([]record, total),
		plans:   make([]plan, total),
		known:   newFenwick(lv.Params["seats"]),
		sold:    make([]bool, lv.Params["seats"]+1),
	}
	// 선점의 앞날은 요청 차례마다 미리 정해 둔다. Classify 는 여러 고루틴에서 불리므로 난수를 뽑지 않는다.
	for i := range r.plans {
		u, d := rng.Float64(), rng.Float64()
		switch {
		case u < soonShare:
			r.plans[i] = plan{confirm: true, after: soonMin + time.Duration(d*float64(soonMax-soonMin))}
		case u < soonShare+lateShare:
			r.plans[i] = plan{confirm: true, after: lateMin + time.Duration(d*float64(lateMax-lateMin))}
		}
	}
	return r
}

type kind uint8

const (
	holdKind kind = iota + 1
	confirmKind
)

type outcome uint8

const (
	unknown   outcome = iota // 응답을 받지 못했거나 5xx, 또는 형식이 틀렸다. 처리됐는지 알 수 없다
	notSent                  // 채점기가 보내지 못했다. 서버는 받은 적이 없다
	held                     // 선점: HELD
	taken                    // 선점: TAKEN
	confirmed                // 확정: CONFIRMED
	expired                  // 확정: EXPIRED
)

func (o outcome) String() string {
	switch o {
	case held:
		return "HELD"
	case taken:
		return "TAKEN"
	case confirmed:
		return "CONFIRMED"
	case expired:
		return "EXPIRED"
	case notSent:
		return "(보내지 못함)"
	}
	return "(응답 없음)"
}

// record 는 선점이나 확정 요청 하나의 기록이다. 시각은 채점 구간 시작부터 잰 값이다.
type record struct {
	kind   kind
	seat   int32
	hold   int32 // 확정이면 그 선점의 기록 번호
	user   string
	holdID string // 선점이 HELD 를 받았으면 그 holdId
	out    outcome
	span   check.Span
}

// plan 은 선점이 HELD 를 받았을 때 확정을 보낼지, 보낸다면 얼마 뒤에 보낼지다.
type plan struct {
	confirm bool
	after   time.Duration
}

type run struct {
	seats int
	burst int
	rng   *rand.Rand // Next 와 Verify 에서만 쓴다(한 고루틴)
	clock check.Clock

	// records 는 채점 구간의 요청 순서대로다. Next 가 요청의 내용을, Classify·Missed 가 결과를 자기 자리에만 쓴다.
	// Verify 가 부하가 끝난 뒤 보낸 요청의 기록을 뒤에 덧붙인다.
	records []record
	plans   []plan
	users   int // 지금까지 만든 사람 수

	mu      sync.Mutex
	due     dueQueue // 보낼 확정. 보낼 시각순
	newSold []int32  // Classify 가 CONFIRMED 를 받은 좌석. Next 가 꺼내 known 에 반영한다

	known *fenwick // Next 만 쓴다. 채점기가 팔리지 않았다고 아는 좌석
	sold  []bool   // Next 만 쓴다
}

// pending 은 보낼 시각을 정해 둔 확정 하나다.
type pending struct {
	at     time.Duration
	hold   int32
	holdID string
}

type dueQueue []pending

func (q dueQueue) Len() int           { return len(q) }
func (q dueQueue) Less(i, j int) bool { return q[i].at < q[j].at }
func (q dueQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *dueQueue) Push(x any)        { *q = append(*q, x.(pending)) }
func (q *dueQueue) Pop() any {
	old := *q
	x := old[len(old)-1]
	*q = old[:len(old)-1]
	return x
}

func (r *run) Started(at time.Time) { r.clock.Start(at) }

func holdRequest(show, user string, seat int32, instance int, data any) problem.Request {
	return problem.Request{
		Instance:    instance,
		Method:      "POST",
		Path:        "/shows/" + show + "/holds",
		Body:        []byte(fmt.Sprintf(`{"userId":%q,"seat":%d}`, user, seat)),
		ContentType: "application/json",
		Data:        data,
	}
}

func confirmPath(holdID string) string {
	return "/shows/" + mainShow + "/holds/" + url.PathEscape(holdID) + "/confirm"
}

func confirmRequest(holdID string, data any) problem.Request {
	return problem.Request{Instance: -1, Method: "POST", Path: confirmPath(holdID), Data: data}
}

func (r *run) Setup(ctx context.Context, env problem.Env) error {
	for _, sh := range []struct {
		id    string
		seats int
	}{{mainShow, r.seats}, {warmupShow, warmupSeats}} {
		resp := env.Do(ctx, problem.Request{
			Instance:    0,
			Method:      "PUT",
			Path:        "/shows/" + sh.id,
			Body:        []byte(fmt.Sprintf(`{"seats":%d}`, sh.seats)),
			ContentType: "application/json",
		})
		if resp.Err != nil {
			return fmt.Errorf("PUT /shows/%s 에 응답이 없습니다", sh.id)
		}
		if resp.Status/100 != 2 {
			return fmt.Errorf("PUT /shows/%s 에 상태 %d 로 답했습니다(2xx 여야 합니다)", sh.id, resp.Status)
		}
	}
	return nil
}

func (r *run) Warmup(i int) problem.Request {
	return holdRequest(warmupShow, fmt.Sprintf("w-%06d", i), int32(i*37%warmupSeats+1), -1, nil)
}

// isPair 는 i번째 요청이 바로 앞 요청과 같은 좌석을, 같은 순간에, 다른 서버로 보내는 것인지다.
func isPair(i, burst int) bool { return i > 0 && i < burst && i%pairEvery == pairEvery-1 }

// Together 는 같은 좌석을 고른 두 사람의 요청을 같은 시각에 보내게 한다.
func (r *run) Together(i int) bool { return isPair(i, r.burst) }

func (r *run) Next(i int) problem.Request {
	r.mu.Lock()
	for _, s := range r.newSold {
		if !r.sold[s] {
			r.sold[s] = true
			r.known.add(int(s), -1)
		}
	}
	r.newSold = r.newSold[:0]
	var c pending
	sendConfirm := false
	// 같은 순간에 보내는 쌍의 두 요청은 모두 선점이어야 한다.
	if !isPair(i, r.burst) && !isPair(i+1, r.burst) && len(r.due) > 0 && r.due[0].at <= r.clock.Now() {
		c, sendConfirm = heap.Pop(&r.due).(pending), true
	}
	r.mu.Unlock()

	rec := &r.records[i]
	if sendConfirm {
		rec.kind, rec.hold, rec.seat, rec.user = confirmKind, c.hold, r.records[c.hold].seat, r.records[c.hold].user
		return confirmRequest(c.holdID, i)
	}
	rec.kind = holdKind
	r.users++
	rec.user = fmt.Sprintf("u-%06d", r.users)
	instance := -1
	switch {
	case isPair(i, r.burst):
		rec.seat, instance = r.records[i-1].seat, 1
	default:
		rec.seat = r.pickSeat()
		if isPair(i+1, r.burst) {
			instance = 0
		}
	}
	return holdRequest(mainShow, rec.user, rec.seat, instance, i)
}

// pickSeat 은 좌석을 고른다. 대부분은 채점기가 팔리지 않았다고 아는 좌석 가운데 앞쪽에서, 나머지는 아무 좌석이나 고른다.
func (r *run) pickSeat() int32 {
	if left := r.known.total(); left > 0 && r.rng.Float64() < frontShare {
		u := r.rng.Float64()
		k := int(float64(left) * pow(u, frontSkew))
		return int32(r.known.find(min(k, left-1) + 1))
	}
	return int32(r.rng.IntN(r.seats) + 1)
}

func pow(u float64, n int) float64 {
	out := 1.0
	for range n {
		out *= u
	}
	return out
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	i := req.Data.(int)
	rec := &r.records[i]
	rec.span = check.SpanOf(resp)
	if !check.Answered(resp) {
		return problem.Fail()
	}
	out, holdID, bad := readReply(rec.kind, resp)
	if bad != "" {
		return problem.Break(ruleFormat, describe(rec)+" "+bad)
	}
	rec.out, rec.holdID = out, holdID
	switch out {
	case held:
		if pl := r.plans[i]; pl.confirm {
			r.mu.Lock()
			heap.Push(&r.due, pending{at: resp.DoneAt + pl.after, hold: int32(i), holdID: holdID})
			r.mu.Unlock()
		}
	case confirmed:
		r.mu.Lock()
		r.newSold = append(r.newSold, rec.seat)
		r.mu.Unlock()
	}
	return problem.Pass()
}

func (r *run) Missed(req problem.Request, resp problem.Response) {
	rec := &r.records[req.Data.(int)]
	rec.span = check.SpanOf(resp)
	if resp.Err == problem.ErrNotSent {
		rec.out = notSent
	}
}

// readReply 는 선점이나 확정의 응답을 읽는다. 형식이 틀렸으면 bad 에 이유를 적는다.
func readReply(k kind, resp problem.Response) (out outcome, holdID, bad string) {
	var body struct {
		Result string          `json:"result"`
		HoldID json.RawMessage `json:"holdId"`
	}
	_ = json.Unmarshal(resp.Body, &body)
	switch {
	case k == holdKind && body.Result == "HELD":
		// holdId 는 비어 있지 않은 글자열이어야 한다. 무엇이 틀렸는지 나눠서 알린다.
		why := ""
		switch {
		case len(body.HoldID) == 0 || string(body.HoldID) == "null":
			why = "holdId 가 없습니다"
		case json.Unmarshal(body.HoldID, &holdID) != nil:
			why = "holdId 가 글자열이 아닙니다"
		case holdID == "":
			why = "holdId 가 빈 글자열입니다"
		}
		if why != "" {
			return unknown, "", fmt.Sprintf("에 HELD 로 답했는데 %s(본문 %q)", why, check.Clip(string(resp.Body), 80))
		}
		out = held
	case k == holdKind && body.Result == "TAKEN":
		out = taken
	case k == confirmKind && body.Result == "CONFIRMED":
		out = confirmed
	case k == confirmKind && body.Result == "EXPIRED":
		out = expired
	}
	if resp.Status != 200 || out == unknown {
		want := "result 가 HELD 또는 TAKEN 이어야"
		if k == confirmKind {
			want = "result 가 CONFIRMED 또는 EXPIRED 여야"
		}
		return unknown, "", fmt.Sprintf("에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 %s 합니다)",
			resp.Status, check.Clip(string(resp.Body), 80), want)
	}
	return out, holdID, ""
}

// describe 는 근거 문장에 쓸 요청 이름이다.
func describe(rec *record) string {
	if rec.kind == confirmKind {
		return fmt.Sprintf("좌석 %d 에 대한 %s 의 확정 요청(%s초에 보냄)", rec.seat, rec.user, check.Secs(rec.span.Sent))
	}
	return fmt.Sprintf("좌석 %d 에 대한 %s 의 선점 요청(%s초에 보냄)", rec.seat, rec.user, check.Secs(rec.span.Sent))
}

// ── 시간 경계 ─────────────────────────────────────────────────────

// surelyTogether 는 두 선점이 어떻게 따져도 2초 안에 처리됐는지다. 둘 다 HELD 를 받았다면 한쪽이 살아 있을 때 다른 쪽을 내준 것이다.
// 두 선점을 내준 순간 사이는 길어야 max(b.Done-a.Sent, a.Done-b.Sent) 다.
func surelyTogether(a, b check.Span) bool {
	return max(b.Done-a.Sent, a.Done-b.Sent) < ttl-tol
}

// confirmWant 는 선점 h 의 확정 c 에 어떤 답이어야 하는지다. unknown 이면 어느 쪽이든 된다.
func confirmWant(h, c check.Span) outcome {
	switch {
	case c.Done < h.Sent+ttl-tol:
		return confirmed
	case c.Sent > h.Done+ttl+tol:
		return expired
	}
	return unknown
}

// mayBlock 은 HELD 를 받은 선점 a 가, 선점 요청 b 를 처리할 때 아직 살아 있었을 수 있는지다.
func mayBlock(a, b check.Span) bool {
	return a.Sent < b.Done && a.Done+ttl+tol > b.Sent
}

// ── 부하가 끝난 뒤 ────────────────────────────────────────────────

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// 남아 있던 선점이 모두 끝나기를 기다린다.
	if !check.Sleep(ctx, settleWait) {
		return vs
	}

	// ── 남은 좌석을 선점하고 확정한다 ─────────────────────────────
	seats := r.bySeat()
	var maybeSold []int32 // 답을 받지 못한 확정만 걸려 있는 좌석. 먼저 상태를 본다
	var todo []int32
	for s := int32(1); s <= int32(r.seats); s++ {
		switch st := seats[s]; {
		case len(st.confirmed) > 0:
		case st.unknownConfirm:
			maybeSold = append(maybeSold, s)
		default:
			todo = append(todo, s)
		}
	}
	// 답을 받지 못한 확정이 걸린 좌석은 그 확정이 처리돼 이미 팔렸을 수 있다. 선점해 보기 전에 팔렸는지 물어본다.
	preSold := map[int32]bool{} // 그렇게 물어서 SOLD 라는 답을 받은 좌석
	// unsoldOf 는 list 의 좌석이 팔렸는지 물어보고, 팔리지 않았다고 답한 좌석을 돌려준다.
	unsoldOf := func(list []int32) []int32 {
		var rest []int32
		states := r.readSeats(ctx, env, list, func(_ int32, why string) { add(ruleFormat, "%s", why) })
		for k, s := range list {
			switch st := states[k]; {
			case st.state == "":
				add("", "GET /shows/%s/seats/%d", mainShow, s)
			case st.state == brokenState:
			case st.state == "SOLD":
				preSold[s] = true
			default:
				rest = append(rest, s)
			}
		}
		return rest
	}
	if len(maybeSold) > 0 {
		todo = append(todo, unsoldOf(maybeSold)...)
	}
	sort.Slice(todo, func(i, j int) bool { return todo[i] < todo[j] })

	// 남은 좌석을 verifyRounds 번까지 돈다. 처음 돌 때 아래에 든 좌석은 한 번 더 해 본다.
	//   - 확정에 EXPIRED 를 받았는데 선점부터 확정까지가 2초 안이 확실하지 않았던 좌석. 그 EXPIRED 는 정당했을 수 있다.
	//   - 선점이나 확정의 답을 받지 못한 좌석, 서버가 답하지 않는 일이 잦아 보내지 못한 좌석.
	//     서버가 한 번 멈칫한 것만으로 "확인하지 못함"이 되지 않게 한다. 마지막까지 답이 없을 때만 그렇게 알린다.
	// 다시 하기 전에 앞 시도의 선점이 끝나기를 기다린다. 답을 받지 못한 요청은 그 뒤에야 처리될 수도 있지만,
	// 그 때문에 다시 보낸 선점이 TAKEN 을 받아도 위반이 아니다. checkRecords 가 그 좌석에 처리됐는지 모르는 선점이나
	// 팔렸을 수 있는 확정이 있는 것을 보고 넘어간다.
	attempts := map[int32]int{} // 좌석마다 선점을 보내 본 횟수
	for round := 1; len(todo) > 0; round++ {
		tries, skipped, ok := r.holdAndConfirm(ctx, env, todo, round, add)
		if !ok {
			return vs
		}
		last := round == verifyRounds
		var again, lostConfirm []int32
		for k, a := range tries {
			s := todo[k]
			if a.sent {
				attempts[s]++
			}
			// 정당했을 수 있는 EXPIRED. 마지막까지 이렇다면 팔리지 않은 채로 두고, 위반으로 보지 않는다.
			maybeFair := a.hold.out == held && a.confirm.out == expired && confirmWant(a.hold.span, a.confirm.span) != confirmed
			switch {
			case !last && a.confirmLost:
				lostConfirm = append(lostConfirm, s)
			case !last && (!a.sent || a.holdLost || maybeFair):
				again = append(again, s)
			case a.holdLost:
				add("", "POST /shows/%s/holds (좌석 %d%s)", mainShow, s, nthTry(attempts[s]))
			case a.confirmLost:
				add("", "POST %s (좌석 %d%s)", confirmPath(a.hold.holdID), s, nthTry(attempts[s]))
			}
			// 그 밖의 답은 여기서 따지지 않는다. TAKEN 과 EXPIRED 는 checkRecords 가 R4·R3 으로 보고, 틀린 형식은 holdAndConfirm 이 R1 로 알렸다.
		}
		if last && skipped > 0 {
			add("", "POST /shows/%s/holds (서버가 답하지 않는 일이 잦아 남은 %d석은 보내지 않았습니다)", mainShow, skipped)
		}
		if last || len(again)+len(lostConfirm) == 0 {
			break
		}
		if !check.Sleep(ctx, settleWait) {
			return vs
		}
		// 확정의 답을 받지 못한 좌석은 팔리지 않았다고 답한 것만 다시 선점한다. 같은 선점을 두 번 확정하지는 않는다.
		if len(lostConfirm) > 0 {
			again = append(again, unsoldOf(lostConfirm)...)
			sort.Slice(again, func(i, j int) bool { return again[i] < again[j] })
		}
		todo = again
	}

	// ── 응답 기록으로 확인 ──────────────────────────────────────────
	seats = r.bySeat()
	r.checkRecords(seats, add)

	// "남은 좌석을 선점하고 확정해 봤으니 모든 좌석이 팔려 있어야 한다"를 따로 세지는 않는다.
	// 팔리지 않은 채 남는 좌석은 그렇게 된 까닭마다 이미 다른 곳에서 본다.
	//   - 선점에 TAKEN 을 받았다: 막고 있었을 수 있는 선점도 팔렸을 수 있는 확정도 없으면 R4 다(checkRecords).
	//   - 확정에 EXPIRED 를 받았다: 2초 안이 확실하면 R3 이다(checkRecords). 확실하지 않으면 한 번 더 해 봤고, 그래도 같으면 위반이 아니다.
	//   - 답을 받지 못했거나 보내지 못했다: 한 번 더 해 봤고, 그래도 같으면 위에서 "확인하지 못함"으로 알렸다.
	//   - 형식이 틀렸다: R1 로 알렸다.
	// CONFIRMED 를 받은 좌석이 정말 그 사람에게 팔려 있는지는 아래에서 서버에 물어서 본다(R5).

	// ── 서버에 물어서 확인 ──────────────────────────────────────────
	knownSold, anyUnknown := len(preSold), false
	for s := int32(1); s <= int32(r.seats); s++ {
		if len(seats[s].confirmed) > 0 {
			knownSold++
		}
	}
	lostConfirms := 0 // 답을 받지 못한 확정. 서버를 껐다 켠 뒤에야 판매가 드러날 수 있다
	for _, rec := range r.records {
		if rec.kind != 0 && rec.out == unknown {
			anyUnknown = true
			if rec.kind == confirmKind {
				lostConfirms++
			}
		}
	}
	sample := r.pickSeats(seats)
	before := r.checkSeats(ctx, env, seats, sample, nil, "", add)
	sold, ok := r.showSold(ctx, env, "", add)
	if ok {
		switch {
		case !anyUnknown && sold != knownSold:
			add(ruleSold, "CONFIRMED 로 답한 좌석은 %d석인데 GET /shows/%s 의 sold 가 %d 입니다", knownSold, mainShow, sold)
		case anyUnknown && (sold < knownSold || sold > r.seats):
			add(ruleSold, "CONFIRMED 로 답한 좌석은 %d석이고 좌석은 %d석인데 GET /shows/%s 의 sold 가 %d 입니다",
				knownSold, r.seats, mainShow, sold)
		}
	}
	if ctx.Err() != nil {
		return vs
	}

	// ── 서버를 껐다 켠 뒤에 다시 확인 ───────────────────────────────
	if err := env.RestartApp(ctx); err != nil {
		if ctx.Err() == nil {
			add(ruleSold, "서버를 껐다 켰더니 다시 준비되지 않아 팔린 좌석이 남아 있는지 확인하지 못했습니다(%v)", err)
		}
		return vs
	}
	r.checkSeats(ctx, env, seats, sample, before, " (서버를 껐다 켠 뒤)", add)
	if after, ok2 := r.showSold(ctx, env, " (서버를 껐다 켠 뒤)", add); ok && ok2 && (after < sold || after > sold+lostConfirms) {
		add(ruleSold, "서버를 껐다 켜니 GET /shows/%s 의 sold 가 %d 에서 %d 로 바뀌었습니다(답을 받지 못한 확정은 %d건입니다)",
			mainShow, sold, after, lostConfirms)
	}
	return vs
}

// attempt 는 부하가 끝난 뒤 좌석 하나에 보낸 선점과 확정이다.
type attempt struct {
	hold, confirm         record
	sent, confirmSent     bool
	holdBad, confirmBad   string // 형식이 틀렸으면 그 이유
	holdLost, confirmLost bool   // 응답을 받지 못했다
}

// verifyUser 는 부하가 끝난 뒤 좌석을 선점해 볼 때 쓰는 사람이다. 몇 번째 시도인지와 좌석 번호로 만든다(설계서의 v1-000017).
func verifyUser(round int, seat int32) string { return fmt.Sprintf("v%d-%06d", round, seat) }

// nthTry 는 "확인하지 못함"을 알리는 글에 덧붙이는 말이다. n 은 그 좌석에 선점을 보내 본 횟수다.
// 처음 해 본 것이 아니면 몇 번째 시도였는지를 적는다.
func nthTry(n int) string {
	if n < 2 {
		return ""
	}
	return fmt.Sprintf(", %d번째 시도", n)
}

// holdAndConfirm 은 좌석마다 선점을 보내고, HELD 를 받으면 그 holdId 로 곧바로 확정을 보낸다.
// 작업자 여럿이 좌석을 나눠 맡으므로, 한 좌석의 선점과 확정 사이에는 응답 하나를 기다리는 시간만 있다.
// 응답은 기록에 덧붙이고, 좌석마다 이번 시도를 돌려준다. 형식이 틀린 답은 여기서 R1 로 알린다.
// 답을 받지 못한 좌석과 보내지 않은 좌석을 다시 해 볼지, "확인하지 못함"으로 알릴지는 부른 쪽이 정한다.
// skipped 는 서버가 답하지 않는 일이 잦아 보내지 않은 좌석 수다. 채점이 중단되면 ok 가 거짓이다.
func (r *run) holdAndConfirm(ctx context.Context, env problem.Env, todo []int32, round int,
	add func(rule, format string, args ...any)) (tries []attempt, skipped int, ok bool) {
	out := make([]attempt, len(todo))
	var next, done, missed atomic.Int64
	var wg sync.WaitGroup
	for range verifyWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				// 서버가 답하지 않는 일이 잦으면 남은 좌석은 보내지 않는다. 하나씩 시간 초과를 기다리면 확인이 끝없이 길어진다.
				if m := missed.Load(); m >= 20 && m*10 > done.Load() {
					return
				}
				k := int(next.Add(1)) - 1
				if k >= len(todo) {
					return
				}
				a := &out[k]
				a.sent = true
				a.hold = record{kind: holdKind, seat: todo[k], user: verifyUser(round, todo[k])}
				resp := env.Do(ctx, holdRequest(mainShow, a.hold.user, todo[k], -1, nil))
				done.Add(1)
				if a.holdLost, a.holdBad = !fill(&a.hold, resp), badOf(&a.hold, resp); a.holdLost {
					missed.Add(1)
					continue
				}
				if a.hold.out != held {
					continue
				}
				a.confirmSent = true
				a.confirm = record{kind: confirmKind, seat: todo[k], user: a.hold.user}
				resp = env.Do(ctx, confirmRequest(a.hold.holdID, nil))
				a.confirmLost, a.confirmBad = !fill(&a.confirm, resp), badOf(&a.confirm, resp)
			}
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return nil, 0, false
	}
	for k := range out {
		a := &out[k]
		if !a.sent {
			skipped++
			continue
		}
		h := int32(len(r.records))
		r.records = append(r.records, a.hold)
		if a.holdBad != "" {
			add(ruleFormat, "%s %s", describe(&a.hold), a.holdBad)
		}
		if !a.confirmSent {
			continue
		}
		a.confirm.hold = h
		r.records = append(r.records, a.confirm)
		if a.confirmBad != "" {
			add(ruleFormat, "%s %s", describe(&a.confirm), a.confirmBad)
		}
	}
	return out, skipped, true
}

// fill 은 부하가 끝난 뒤 보낸 요청의 응답을 기록에 적는다. 응답이 없었으면 거짓이다.
func fill(rec *record, resp problem.Response) bool {
	rec.span = check.SpanOf(resp)
	if !check.Answered(resp) {
		return false
	}
	if out, holdID, bad := readReply(rec.kind, resp); bad == "" {
		rec.out, rec.holdID = out, holdID
	}
	return true
}

// badOf 는 응답의 형식이 틀렸으면 그 이유를 돌려준다.
func badOf(rec *record, resp problem.Response) string {
	if !check.Answered(resp) {
		return ""
	}
	_, _, bad := readReply(rec.kind, resp)
	return bad
}

// seatLog 는 좌석 하나에 대한 기록을 모은 것이다. 값은 기록 번호다.
type seatLog struct {
	held           []int32 // HELD 를 받은 선점
	taken          []int32 // TAKEN 을 받은 선점
	confirmed      []int32 // CONFIRMED 를 받은 확정
	firstUnknown   time.Duration
	hasUnknownHold bool          // 처리됐는지 모르는 선점이 있다. firstUnknown 이 그 가운데 가장 이른 보낸 시각
	firstMaybeSold time.Duration // 팔렸을 수 있는 확정(CONFIRMED 이거나 답을 받지 못한 것) 가운데 가장 이른 보낸 시각
	hasMaybeSold   bool
	unknownConfirm bool // 답을 받지 못한 확정이 있다
}

func (r *run) bySeat() []seatLog {
	seats := make([]seatLog, r.seats+1)
	for i := range r.records {
		rec := &r.records[i]
		if rec.kind == 0 || rec.seat < 1 || int(rec.seat) > r.seats {
			continue
		}
		st := &seats[rec.seat]
		switch {
		case rec.kind == holdKind && rec.out == held:
			st.held = append(st.held, int32(i))
		case rec.kind == holdKind && rec.out == taken:
			st.taken = append(st.taken, int32(i))
		case rec.kind == holdKind && rec.out == unknown:
			if !st.hasUnknownHold || rec.span.Sent < st.firstUnknown {
				st.firstUnknown, st.hasUnknownHold = rec.span.Sent, true
			}
		case rec.kind == confirmKind && (rec.out == confirmed || rec.out == unknown):
			if rec.out == confirmed {
				st.confirmed = append(st.confirmed, int32(i))
			} else {
				st.unknownConfirm = true
			}
			if !st.hasMaybeSold || rec.span.Sent < st.firstMaybeSold {
				st.firstMaybeSold, st.hasMaybeSold = rec.span.Sent, true
			}
		}
	}
	for s := range seats {
		h := seats[s].held
		sort.Slice(h, func(a, b int) bool { return r.records[h[a]].span.Sent < r.records[h[b]].span.Sent })
	}
	return seats
}

func (r *run) checkRecords(seats []seatLog, add func(rule, format string, args ...any)) {
	// R1: holdId 는 선점마다 달라야 한다.
	owner := map[string]int32{}
	for i := range r.records {
		rec := &r.records[i]
		if rec.kind != holdKind || rec.out != held {
			continue
		}
		if j, dup := owner[rec.holdID]; dup {
			add(ruleFormat, "%s 와 %s 에 같은 holdId %q 로 답했습니다",
				describe(&r.records[j]), describe(rec), check.Clip(rec.holdID, 40))
			continue
		}
		owner[rec.holdID] = int32(i)
	}

	// R3: 확정의 답이 선점의 2초와 맞는지 본다.
	for i := range r.records {
		c := &r.records[i]
		if c.kind != confirmKind || (c.out != confirmed && c.out != expired) {
			continue
		}
		h := &r.records[c.hold]
		switch want := confirmWant(h.span, c.span); {
		case want == confirmed && c.out == expired:
			add(ruleTTL, "좌석 %d 를 %s초~%s초에 %s 에게 HELD 로 내줬는데, %s초~%s초의 확정에 EXPIRED 로 답했습니다",
				c.seat, check.Secs(h.span.Sent), check.Secs(h.span.Done), h.user, check.Secs(c.span.Sent), check.Secs(c.span.Done))
		case want == expired && c.out == confirmed:
			add(ruleTTL, "좌석 %d 를 %s초~%s초에 %s 에게 HELD 로 내줬는데, %s초에 보낸 확정에 CONFIRMED 로 답했습니다",
				c.seat, check.Secs(h.span.Sent), check.Secs(h.span.Done), h.user, check.Secs(c.span.Sent))
		}
	}

	for s := 1; s < len(seats); s++ {
		st := &seats[s]
		// R2: 같은 좌석의 HELD 두 개가 확실히 2초 안에 나갔다. held 는 보낸 시각순이다.
		for b := range st.held {
			B := &r.records[st.held[b]]
			for a := b - 1; a >= 0; a-- {
				A := &r.records[st.held[a]]
				if B.span.Sent-A.span.Sent >= ttl-tol {
					break // B.Done-A.Sent 가 이미 넘는다. 더 앞의 것은 보낸 시각이 더 이르다
				}
				if surelyTogether(A.span, B.span) {
					add(ruleDouble, "좌석 %d 를 %s초~%s초의 %s 와 %s초~%s초의 %s 에게 모두 HELD 로 내줬습니다(두 선점을 내준 순간 사이가 %s초보다 짧습니다)",
						s, check.Secs(A.span.Sent), check.Secs(A.span.Done), A.user,
						check.Secs(B.span.Sent), check.Secs(B.span.Done), B.user, check.Secs(ttl-tol))
				}
			}
		}
		// R2: CONFIRMED 응답이 나간 뒤에 보낸 선점에 HELD 로 답했다.
		if len(st.confirmed) > 0 {
			first := &r.records[st.confirmed[0]]
			for _, c := range st.confirmed[1:] {
				if r.records[c].span.Done < first.span.Done {
					first = &r.records[c]
				}
			}
			for _, h := range st.held {
				B := &r.records[h]
				if first.span.Done < B.span.Sent {
					add(ruleDouble, "좌석 %d 의 확정에 %s초에 CONFIRMED 로 답했는데, 그 뒤 %s초에 보낸 %s 의 선점에 HELD 로 답했습니다",
						s, check.Secs(first.span.Done), check.Secs(B.span.Sent), B.user)
				}
			}
		}
		// R5: 한 좌석에서 서로 다른 선점 둘이 CONFIRMED 를 받았다.
		if len(st.confirmed) > 1 {
			holds := map[int32]bool{}
			for _, c := range st.confirmed {
				holds[r.records[c].hold] = true
			}
			if len(holds) > 1 {
				a, b := &r.records[st.confirmed[0]], &r.records[st.confirmed[len(st.confirmed)-1]]
				add(ruleSold, "좌석 %d 의 확정에 %s 와 %s 둘 다 CONFIRMED 로 답했습니다(%s초, %s초에 보낸 확정)",
					s, a.user, b.user, check.Secs(a.span.Sent), check.Secs(b.span.Sent))
			}
		}
		// R4: TAKEN 으로 답했다면 막고 있었을 수 있는 선점이나 팔렸을 수 있는 확정이 있어야 한다.
		for _, t := range st.taken {
			B := &r.records[t]
			if st.hasUnknownHold && st.firstUnknown < B.span.Done {
				continue
			}
			if st.hasMaybeSold && st.firstMaybeSold < B.span.Done {
				continue
			}
			blocked := false
			last := -1
			for k, h := range st.held {
				A := &r.records[h]
				if A.span.Sent >= B.span.Done {
					break
				}
				last = k
				if mayBlock(A.span, B.span) {
					blocked = true
					break
				}
			}
			if blocked {
				continue
			}
			why := "그 전에 이 좌석을 HELD 로 내준 적이 없습니다"
			if last >= 0 {
				A := &r.records[st.held[last]]
				why = fmt.Sprintf("가장 가까운 HELD 는 %s초에 응답을 받은 %s 의 선점이고, 팔렸을 수 있는 확정은 없었습니다", check.Secs(A.span.Done), A.user)
			}
			add(ruleRelease, "%s 에 %s초에 TAKEN 으로 답했는데, 그때 살아 있었을 수 있는 선점도 팔렸을 수 있는 확정도 없습니다(%s)",
				describe(B), check.Secs(B.span.Done), why)
		}
	}
}

// pickSeats 는 상태를 물어볼 좌석을 고른다. CONFIRMED 를 받은 좌석을 먼저 넣는다. 같은 씨앗이면 같은 좌석을 고른다.
func (r *run) pickSeats(seats []seatLog) []int32 {
	var sold, rest []int32
	for s := int32(1); s <= int32(r.seats); s++ {
		if len(seats[s].confirmed) > 0 {
			sold = append(sold, s)
		} else {
			rest = append(rest, s)
		}
	}
	shuffle := func(list []int32) {
		r.rng.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
	}
	if len(sold) > maxSeatCheck {
		shuffle(sold)
		sold = sold[:maxSeatCheck]
	}
	if room := maxSeatCheck - len(sold); len(rest) > room {
		shuffle(rest)
		rest = rest[:room]
	}
	out := append(sold, rest...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// seatState 는 GET /shows/main/seats/{seat} 의 답이다. state 가 비어 있으면 답을 받지 못했다.
// 형식이 틀린 답이면 brokenState 다.
type seatState struct {
	state string
	user  string
}

// readSeats 는 좌석들의 상태를 물어본다. 형식이 틀린 답은 broken 으로 알린다.
func (r *run) readSeats(ctx context.Context, env problem.Env, list []int32, broken func(s int32, why string)) []seatState {
	out := make([]seatState, len(list))
	reqs := make([]problem.Request, len(list))
	for k, s := range list {
		reqs[k] = problem.Request{Instance: -1, Path: fmt.Sprintf("/shows/%s/seats/%d", mainShow, s)}
	}
	check.Ask(ctx, env, reqs, func(k int, resp problem.Response) check.Reply {
		var body struct {
			State  string  `json:"state"`
			UserID *string `json:"userId"`
		}
		_ = json.Unmarshal(resp.Body, &body)
		ok := resp.Status == 200
		switch body.State {
		case "FREE", "HELD":
		case "SOLD":
			ok = ok && body.UserID != nil && *body.UserID != ""
		default:
			ok = false
		}
		if !ok {
			broken(list[k], fmt.Sprintf("GET /shows/%s/seats/%d 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 state 가 FREE, HELD, SOLD 가운데 하나여야 하고, SOLD 면 userId 가 있어야 합니다)",
				mainShow, list[k], resp.Status, check.Clip(string(resp.Body), 80)))
			out[k].state = brokenState
			return check.Broken
		}
		out[k].state = body.State
		if body.UserID != nil {
			out[k].user = *body.UserID
		}
		return check.Read
	})
	return out
}

// checkSeats 는 고른 좌석의 상태가 응답 기록과 맞는지 본다. before 가 있으면 그때 본 SOLD 가 그대로인지도 본다.
func (r *run) checkSeats(ctx context.Context, env problem.Env, seats []seatLog, list []int32, before []seatState,
	when string, add func(rule, format string, args ...any)) []seatState {
	states := r.readSeats(ctx, env, list, func(_ int32, why string) { add(ruleFormat, "%s%s", why, when) })
	if ctx.Err() != nil {
		return states
	}
	for k, s := range list {
		got := states[k]
		switch got.state {
		case "":
			add("", "GET /shows/%s/seats/%d%s", mainShow, s, when)
			continue
		case brokenState:
			continue
		}
		st := &seats[s]
		buyers := map[string]bool{}
		for _, c := range st.confirmed {
			buyers[r.records[c].user] = true
		}
		switch {
		case len(buyers) == 1:
			var buyer string
			for u := range buyers {
				buyer = u
			}
			if got.state != "SOLD" || got.user != buyer {
				add(ruleSold, "좌석 %d 의 확정에 %s 에게 CONFIRMED 로 답했는데 GET 의 답이 %s 입니다%s", s, buyer, stateText(got), when)
			}
		case len(buyers) == 0 && !st.unknownConfirm && got.state == "SOLD":
			add(ruleSold, "좌석 %d 의 확정에 CONFIRMED 로 답한 적이 없는데 GET 의 답이 %s 입니다%s", s, stateText(got), when)
		}
		if before != nil && before[k].state == "SOLD" && (got.state != "SOLD" || got.user != before[k].user) {
			add(ruleSold, "좌석 %d 가 %s 였는데 %s 입니다%s", s, stateText(before[k]), stateText(got), when)
		}
	}
	return states
}

const brokenState = "?"

func stateText(s seatState) string {
	if s.state == "SOLD" {
		return fmt.Sprintf("SOLD(%s)", s.user)
	}
	return s.state
}

// showSold 는 GET /shows/main 의 sold 를 물어본다. 확인하지 못했으면 거짓이다.
func (r *run) showSold(ctx context.Context, env problem.Env, when string, add func(rule, format string, args ...any)) (int, bool) {
	sold := 0
	reply := check.Ask(ctx, env, []problem.Request{{Instance: -1, Path: "/shows/" + mainShow}}, func(_ int, resp problem.Response) check.Reply {
		var body struct {
			Seats *int `json:"seats"`
			Sold  *int `json:"sold"`
		}
		_ = json.Unmarshal(resp.Body, &body)
		if resp.Status != 200 || body.Seats == nil || body.Sold == nil || *body.Seats != r.seats {
			add(ruleFormat, "GET /shows/%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 seats %d, sold 가 있어야 합니다)%s",
				mainShow, resp.Status, check.Clip(string(resp.Body), 80), r.seats, when)
			return check.Broken
		}
		sold = *body.Sold
		return check.Read
	})[0]
	if reply == check.NoReply && ctx.Err() == nil {
		add("", "GET /shows/%s%s", mainShow, when)
	}
	return sold, reply == check.Read
}

// fenwick 은 좌석마다 0 또는 1 을 두고, 앞에서 k번째로 1 인 좌석을 빨리 찾는다.
type fenwick struct {
	tree []int
	sum  int
}

func newFenwick(n int) *fenwick {
	f := &fenwick{tree: make([]int, n+1)}
	for i := 1; i <= n; i++ {
		f.add(i, 1)
	}
	return f
}

func (f *fenwick) add(i, d int) {
	f.sum += d
	for ; i < len(f.tree); i += i & -i {
		f.tree[i] += d
	}
}

func (f *fenwick) total() int { return f.sum }

// find 는 앞에서 k번째(1부터)로 1 인 좌석 번호를 돌려준다.
func (f *fenwick) find(k int) int {
	pos, step := 0, 1
	for step*2 < len(f.tree) {
		step *= 2
	}
	for ; step > 0; step /= 2 {
		if next := pos + step; next < len(f.tree) && f.tree[next] < k {
			pos = next
			k -= f.tree[next]
		}
	}
	return pos + 1
}
