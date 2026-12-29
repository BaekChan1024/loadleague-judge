// Package relay 는 결제 대행 문제(010-payment-relay)의 채점 내용이다.
//
// 서버는 받은 결제를 결제사 두 곳 가운데 하나에 넘긴다. 결제사는 채점기가 직접 흉내 낸다(Stubs).
// 그래서 어떤 결제가 어느 결제사에서 언제 빠졌는지를 채점기가 그대로 안다. 결제사는 단계마다 정해진
// 시각표대로 응답이 없거나, 느리거나, 죽는다.
//
// 규칙은 세 가지로 확인한다.
//   - 응답 기록: 결제 요청에 ACCEPTED 로 답한 시각과, 부하 중의 조회 응답.
//   - 결제사의 장부: 부하가 끝나고 결제가 모두 처리되기를 기다린 뒤, 언제 어디서 빠졌는지.
//   - 서버 상태: 그 뒤에 조회 API 로 물어본 결제의 상태와 합계.
package relay

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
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
	ruleOnTime = "R2"
	ruleOnce   = "R3"
	ruleTruth  = "R4"
	rulePrefer = "R5"
)

// unit 은 설계서의 1초다. 시각표와 기한은 모두 이것의 배수로 적는다. 테스트에서 줄여 한 단계를 빠르게 돌린다.
var unit = time.Second

func units(n float64) time.Duration { return time.Duration(n * float64(unit)) }

// 결제사의 시각표. 채점 구간 시작부터의 초다. 이어지는 길이는 단계의 params 에 있다(0 이면 그 일은 없다).
//
// 주 결제사의 죽음은 느림이 끝나는 순간에 이어서 시작한다. 죽음은 R2 의 기한보다 길어야 하고(주 결제사가 살아나기만
// 기다려서는 기한을 지킬 수 없다), 살아난 뒤 R5 를 세기 시작하는 때(preferAfter 초와 여유 뒤)가 crash 단계의 마지막
// 느림보다 앞에 와야 한다. 그 둘이 함께 되는 자리가 여기다.
//
// 보조 결제사는 주 결제사와 같은 순간에 죽고 먼저 살아난다. 두 곳이 모두 죽어 있던 동안에 받은 결제의 기한(R2)이,
// 주 결제사가 살아난 뒤 R5 를 세기 시작하는 때보다 먼저 끝나게 하려는 것이다.
const (
	silentFrom     = 2 // 주 결제사 "응답 없음"
	slowFrom       = 5 // 주 결제사 "느림"
	downFrom       = 8 // 주 결제사 "죽음"
	backupDownFrom = 8 // 보조 결제사 "죽음"
	crashSlowSpan  = 2 // crash 단계: 부하가 끝나기 이만큼 전부터 주 결제사가 느리다
)

// 결제사가 답하는 데 걸리는 시간.
const (
	normalDelay = 0.05 // 정상
	slowDelay   = 1.5  // 느림
	silentHold  = 5    // 응답 없음: 이만큼 뒤에 연결을 끊는다
)

// 규칙의 수치.
const (
	chargeWithin  = 5    // R2: 정상인 결제사가 있던 시간으로 이만큼 안에 빠져야 한다
	restartWithin = 10   // R2: 강제 종료 뒤 다시 준비된 때부터
	slack         = 0.2  // R2 의 기한과, R5 를 세기 시작하는 때에 두는 여유
	preferAfter   = 3    // R5: 주 결제사가 이만큼 넘게 정상이면(여유를 더한 뒤부터 센다)
	preferShare   = 0.02 // R5: 보조 결제사의 몫이 이 비율 + 1건을 넘으면 위반
	settleWait    = 10.5 // 부하가 끝난 뒤 결제가 모두 처리되기를 기다리는 한도
	settlePoll    = 0.2
	recordLag     = 2   // R4: 기한이 지나고 이만큼 뒤부터는 빠진 결제를 PAID 로 답해야 한다
	recheckPause  = 0.5 // PENDING 이나 합계가 안 맞으면 이만큼 쉬었다가 다시 묻는다
	recheckFor    = 3   // 다시 묻는 것은 이만큼까지
)

// 상태 확인에서 하나씩 물어보는 결제 수의 한도.
const (
	maxAcceptedChecks = 1000
	maxUnsureChecks   = 3000
)

// lookupEvery 번째마다 결제 대신 조회를 보낸다.
const lookupEvery = 10

const (
	minAmount = 100
	maxAmount = 50_000
)

type relay struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("010-payment-relay/problem.json 을 읽지 못했다: " + err.Error())
	}
	if len(m.Stubs) != 2 || m.Stubs[0].Name != mainName || m.Stubs[1].Name != backupName {
		panic("010-payment-relay: stubs 는 pay-main, pay-backup 이어야 한다")
	}
	for _, lv := range m.Levels {
		if lv.DurationSec <= downFrom+lv.Params["down_sec"] || lv.Rate < lookupEvery {
			panic(fmt.Sprintf("010-payment-relay %d단계: 시각표가 부하 시간 안에 들어가야 하고, rate 는 %d 이상이어야 한다", lv.Level, lookupEvery))
		}
	}
	problem.Register(&relay{meta: m})
}

func (p *relay) Meta() problem.Meta { return p.meta }

// payment 는 채점기가 보내는 결제 하나다.
type payment struct {
	id     string
	amount int
}

// step 은 채점 구간의 요청 하나다. lookup 이면 pay 의 조회, 아니면 pay 의 결제 요청이다.
type step struct {
	lookup bool
	pay    int32
}

type outcome uint8

const (
	notSent  outcome = iota // 서버에 가지 않았다
	unsure                  // 응답을 받지 못했거나 ACCEPTED 가 아니었다. 받았는지 모른다
	accepted                // ACCEPTED 로 답했다
)

type posted struct {
	state outcome
	done  time.Duration // ACCEPTED 응답을 다 받은 시각
}

type lookedUp struct {
	notFound bool
	sent     time.Duration
}

// 요청의 Data 로 실어 보낸다.
type (
	postRef   int32 // r.pays 의 번호
	lookupRef int   // r.steps 의 번호
)

type run struct {
	lv  problem.Level
	rng *rand.Rand

	pays  []payment // 채점 구간의 결제. 보낸 순서
	warm  []payment // 준비 구간의 결제
	steps []step
	owner map[string]int // paymentId → pays 의 번호. 준비 구간의 결제는 -1-번호

	posts []posted   // pays 와 같은 순서. 그 결제 요청의 Classify, Missed 만 쓴다
	looks []lookedUp // steps 와 같은 순서. 그 조회의 Classify 만 쓴다

	clock   check.Clock
	main    *payer
	backup  *payer
	settled atomic.Bool // Verify 가 결제사를 모두 정상으로 돌렸다

	mainBad   []span // 주 결제사가 정상이 아닌 때. 끝이 never 면 settled 까지
	backupBad []span

	counted map[string]bool // 상태 확인에서 PAID 로 답했고 장부와 맞은 결제. 합계에 들어 있어야 한다
}

const never = time.Duration(1<<63 - 1)

type span struct{ from, to time.Duration }

func (s span) has(t time.Duration) bool { return s.from <= t && t < s.to }

func (p *relay) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	r := &run{lv: lv, rng: rng, owner: map[string]int{}}
	newPayment := func() payment {
		for {
			id := uuidFrom(rng)
			if _, dup := r.owner[id]; !dup {
				return payment{id: id, amount: minAmount + rng.IntN(maxAmount-minAmount+1)}
			}
		}
	}
	for i := 0; i < lv.Rate*lv.WarmupSec; i++ {
		pm := newPayment()
		r.owner[pm.id] = -1 - i
		r.warm = append(r.warm, pm)
	}
	total := lv.Requests()
	r.steps = make([]step, total)
	for i := 0; i < total; i++ {
		if rng.IntN(lookupEvery) == 0 {
			if j, ok := r.earlierPayment(i, lv.Rate); ok {
				r.steps[i] = step{lookup: true, pay: j}
				continue
			}
		}
		pm := newPayment()
		r.owner[pm.id] = len(r.pays)
		r.steps[i] = step{pay: int32(len(r.pays))}
		r.pays = append(r.pays, pm)
	}
	r.posts = make([]posted, len(r.pays))
	r.looks = make([]lookedUp, total)

	pr := lv.Params
	add := func(list *[]span, from, length int) {
		if length > 0 {
			*list = append(*list, span{units(float64(from)), units(float64(from + length))})
		}
	}
	add(&r.mainBad, silentFrom, pr["silent_sec"])
	add(&r.mainBad, slowFrom, pr["slow_sec"])
	add(&r.mainBad, downFrom, pr["down_sec"])
	if pr["crash"] == 1 {
		r.mainBad = append(r.mainBad, span{units(float64(lv.DurationSec - crashSlowSpan)), never})
	}
	add(&r.backupBad, backupDownFrom, pr["backup_down_sec"])

	r.main = &payer{name: "main", title: "주 결제사", run: r, ledger: map[string]charge{}}
	r.backup = &payer{name: "backup", title: "보조 결제사", run: r, ledger: map[string]charge{}}
	return r
}

// earlierPayment 는 i번째 자리에서 조회할 결제를 고른다. 1초쯤(rate 자리) 전에 보낸 결제 가운데 하나다.
func (r *run) earlierPayment(i, rate int) (int32, bool) {
	at := min(i-1, i-rate+r.rng.IntN(rate/5+1)-rate/10)
	at = max(at, 0)
	for j := at; j >= 0; j-- {
		if j < i && !r.steps[j].lookup {
			return r.steps[j].pay, true
		}
	}
	for j := at + 1; j < i; j++ {
		if !r.steps[j].lookup {
			return r.steps[j].pay, true
		}
	}
	return 0, false
}

// uuidFrom 은 씨앗에서 UUID 모양의 글자열을 만든다.
func uuidFrom(rng *rand.Rand) string {
	a, b := rng.Uint64(), rng.Uint64()
	return fmt.Sprintf("%08x-%04x-4%03x-%04x-%012x",
		a>>32, (a>>16)&0xffff, a&0xfff, 0x8000|(b>>48)&0x3fff, b&0xffffffffffff)
}

func paymentRequest(pm payment, data any) problem.Request {
	return problem.Request{
		Instance:    -1,
		Method:      "POST",
		Path:        "/payments",
		Body:        []byte(fmt.Sprintf(`{"paymentId":%q,"amount":%d}`, pm.id, pm.amount)),
		ContentType: "application/json",
		Data:        data,
	}
}

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func (r *run) Started(at time.Time) { r.clock.Start(at) }

func (r *run) Stubs() map[string]http.Handler {
	return map[string]http.Handler{mainName: r.main.handler(), backupName: r.backup.handler()}
}

func (r *run) Warmup(i int) problem.Request {
	if i >= len(r.warm) {
		return problem.Request{Instance: -1, Path: "/health"}
	}
	return paymentRequest(r.warm[i], nil)
}

func (r *run) Next(i int) problem.Request {
	st := r.steps[i]
	if st.lookup {
		return problem.Request{Instance: -1, Path: "/payments/" + r.pays[st.pay].id, Data: lookupRef(i)}
	}
	return paymentRequest(r.pays[st.pay], postRef(st.pay))
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	switch ref := req.Data.(type) {
	case postRef:
		rec := &r.posts[ref]
		rec.state = unsure
		if resp.Status >= 500 {
			return problem.Fail()
		}
		var body struct {
			Result string `json:"result"`
		}
		if resp.Status != http.StatusAccepted || json.Unmarshal(resp.Body, &body) != nil || body.Result != "ACCEPTED" {
			return problem.Break(ruleFormat, fmt.Sprintf(
				"%s 의 결제 요청에 상태 %d, 본문 %q 로 답했습니다(상태 202 와 result ACCEPTED 여야 합니다)",
				r.pays[ref].id, resp.Status, check.Clip(string(resp.Body), 60)))
		}
		rec.state, rec.done = accepted, resp.DoneAt
		return problem.Pass()
	case lookupRef:
		pm := r.pays[r.steps[ref].pay]
		if resp.Status >= 500 {
			return problem.Fail()
		}
		if resp.Status == http.StatusNotFound {
			r.looks[ref] = lookedUp{notFound: true, sent: resp.SentAt}
			return problem.Pass()
		}
		st, ok := readStatus(resp)
		if !ok {
			return problem.Break(ruleFormat, fmt.Sprintf(
				"GET /payments/%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 status 가 PENDING 이거나, PAID 와 via 가 main 또는 backup 이어야 합니다)",
				pm.id, resp.Status, check.Clip(string(resp.Body), 60)))
		}
		if st.paid {
			p := r.payerOf(st.via)
			if _, has := p.charged(pm.id); !has {
				return problem.Break(ruleTruth, fmt.Sprintf(
					"%s초에 GET /payments/%s 에 PAID, via %s 로 답했는데 그때 %s의 기록에 이 결제가 없습니다",
					check.Secs(resp.DoneAt), pm.id, st.via, p.title))
			}
		}
		return problem.Pass()
	}
	return problem.Pass()
}

// Missed 는 응답을 받지 못한 결제 요청을 "받았는지 모르는 결제"로 적는다. 보내지 못한 요청은 서버가 받은 적이 없다.
func (r *run) Missed(req problem.Request, resp problem.Response) {
	if ref, ok := req.Data.(postRef); ok && !errors.Is(resp.Err, problem.ErrNotSent) {
		r.posts[ref].state = unsure
	}
}

type status struct {
	paid bool
	via  string
}

// readStatus 는 GET /payments/{id} 의 200 응답을 읽는다.
func readStatus(resp problem.Response) (status, bool) {
	if resp.Status != http.StatusOK {
		return status{}, false
	}
	var body struct {
		Status string `json:"status"`
		Via    string `json:"via"`
	}
	if json.Unmarshal(resp.Body, &body) != nil {
		return status{}, false
	}
	switch {
	case body.Status == "PENDING":
		return status{}, true
	case body.Status == "PAID" && (body.Via == "main" || body.Via == "backup"):
		return status{paid: true, via: body.Via}, true
	}
	return status{}, false
}

func (r *run) payerOf(via string) *payer {
	if via == "main" {
		return r.main
	}
	return r.backup
}

// ── 결제사 ───────────────────────────────────────────────────────

const (
	mainName   = "pay-main"
	backupName = "pay-backup"
)

type mode uint8

const (
	normal mode = iota
	silent
	slow
	down
)

// modeOf 는 t 시각의 결제사 상태다. 준비 구간과 Verify 가 정상으로 돌린 뒤에는 정상이다.
func (r *run) modeOf(p *payer, t time.Duration) mode {
	if r.settled.Load() || t < 0 {
		return normal
	}
	if p == r.backup {
		for _, s := range r.backupBad {
			if s.has(t) {
				return down
			}
		}
		return normal
	}
	pr := r.lv.Params
	switch {
	case pr["down_sec"] > 0 && span{units(downFrom), units(float64(downFrom + pr["down_sec"]))}.has(t):
		return down
	case pr["silent_sec"] > 0 && span{units(silentFrom), units(float64(silentFrom + pr["silent_sec"]))}.has(t):
		return silent
	case pr["slow_sec"] > 0 && span{units(slowFrom), units(float64(slowFrom + pr["slow_sec"]))}.has(t):
		return slow
	case pr["crash"] == 1 && t >= units(float64(r.lv.DurationSec-crashSlowSpan)):
		return slow
	}
	return normal
}

// charge 는 장부의 한 줄이다. at 은 돈이 빠진 시각이다.
type charge struct {
	amount int
	at     time.Duration
}

// hit 은 결제사가 받은 결제 요청 하나다.
type hit struct {
	at     time.Duration
	id     string
	amount int
}

// payer 는 결제사 하나를 흉내 낸다.
type payer struct {
	name  string // 서버가 via 로 쓰는 이름
	title string
	run   *run

	mu     sync.Mutex
	ledger map[string]charge
	hits   []hit
}

func (p *payer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", p.serveCharge)
	mux.HandleFunc("GET /charges/{paymentId}", p.serveLookup)
	return mux
}

func (p *payer) serveCharge(w http.ResponseWriter, req *http.Request) {
	var body struct {
		PaymentID string `json:"paymentId"`
		Amount    *int   `json:"amount"`
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.PaymentID == "" || body.Amount == nil {
		writeJSON(w, http.StatusBadRequest, `{"error":"BAD_REQUEST"}`)
		return
	}
	now := p.run.clock.Now()
	p.mu.Lock()
	p.hits = append(p.hits, hit{at: now, id: body.PaymentID, amount: *body.Amount})
	p.mu.Unlock()

	switch p.run.modeOf(p, now) {
	case down:
		writeJSON(w, http.StatusServiceUnavailable, `{"error":"DOWN"}`)
	case silent:
		p.record(body.PaymentID, *body.Amount)
		hang(w)
	case slow:
		// 클라이언트가 연결을 끊어도 처리한다. 요청의 context 를 보지 않는다.
		time.Sleep(units(slowDelay))
		writeJSON(w, http.StatusOK, p.record(body.PaymentID, *body.Amount))
	default:
		time.Sleep(units(normalDelay))
		writeJSON(w, http.StatusOK, p.record(body.PaymentID, *body.Amount))
	}
}

// hang 은 답을 보내지 않고 있다가 연결을 끊는다.
func hang(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil {
			time.AfterFunc(units(silentHold), func() { _ = conn.Close() })
			return
		}
	}
	time.Sleep(units(silentHold))
	panic(http.ErrAbortHandler)
}

func (p *payer) serveLookup(w http.ResponseWriter, req *http.Request) {
	if p.run.modeOf(p, p.run.clock.Now()) == down {
		writeJSON(w, http.StatusServiceUnavailable, `{"error":"DOWN"}`)
		return
	}
	_, has := p.charged(req.PathValue("paymentId"))
	writeJSON(w, http.StatusOK, fmt.Sprintf(`{"charged":%v}`, has))
}

// record 는 장부에 없으면 넣고, 답할 본문을 돌려준다.
func (p *payer) record(id string, amount int) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, has := p.ledger[id]; has {
		return `{"result":"ALREADY_CHARGED"}`
	}
	p.ledger[id] = charge{amount: amount, at: p.run.clock.Now()}
	return `{"result":"CHARGED"}`
}

func (p *payer) charged(id string) (charge, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, has := p.ledger[id]
	return c, has
}

func (p *payer) copyLedger() map[string]charge {
	p.mu.Lock()
	defer p.mu.Unlock()
	ledger := make(map[string]charge, len(p.ledger))
	for id, c := range p.ledger {
		ledger[id] = c
	}
	return ledger
}

func (p *payer) snapshot() (map[string]charge, []hit) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ledger := make(map[string]charge, len(p.ledger))
	for id, c := range p.ledger {
		ledger[id] = c
	}
	return ledger, append([]hit(nil), p.hits...)
}

func writeJSON(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write([]byte(body))
}

// ── 부하가 끝난 뒤 ───────────────────────────────────────────────

// marks 는 Verify 가 잰 시각들이다. 채점 구간 시작부터 잰 값이다.
type marks struct {
	crash    bool          // 서버를 강제로 껐다 켠 단계다
	tCrash   time.Duration // 서버를 끄기 직전
	tRestart time.Duration // 두 서버가 모두 다시 준비된 때
	tNormal  time.Duration // 결제사를 모두 정상으로 돌린 때
}

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// 1. 4단계부터는 서버를 강제로 껐다 켠다. 주 결제사는 아직 느린 상태다.
	mk := marks{crash: r.lv.Params["crash"] == 1}
	if mk.crash {
		mk.tCrash = r.clock.Now()
		err := env.CrashApp(ctx)
		mk.tRestart = r.clock.Now()
		if ctx.Err() != nil {
			return vs
		}
		if err != nil {
			r.settled.Store(true)
			// 서버가 꺼지기 전에 결제사가 받아 둔 요청은 서버가 없어도 처리된다(느림이면 slowDelay 초 뒤).
			// 그런 결제까지 빠지지 않았다고 세지 않도록, 그것이 장부에 오를 때까지 기다렸다가 센다.
			if wait := mk.tRestart + units(slowDelay+slack) - r.clock.Now(); wait > 0 && !check.Sleep(ctx, wait) {
				return vs
			}
			if n := r.countUncharged(); n > 0 {
				add(ruleOnTime, "서버를 강제로 껐다 켰더니 다시 준비되지 않았고(%v), %s초가 되도록 ACCEPTED 로 답한 결제 %d건이 어느 결제사에서도 빠지지 않았습니다",
					err, check.Secs(r.clock.Now()), n)
			} else {
				add("", "서버를 강제로 껐다 켰더니 다시 준비되지 않았습니다(%v)", err)
			}
			return vs
		}
	}

	// 2. 결제사를 모두 정상으로 돌린다.
	mk.tNormal = r.clock.Now()
	r.settled.Store(true)

	// 3. 결제마다 R2 의 기한을 구한다.
	dues, lastDue := r.dueTimes(mk)

	// 4. ACCEPTED 로 답한 결제가 모두 빠지기를 기다린다. 그다음 서버가 아는 것이 장부를 따라올 때까지 기다린다(askFrom).
	until := max(mk.tRestart, mk.tNormal) + units(settleWait)
	for r.countUncharged() > 0 && r.clock.Now() < until {
		if !check.Sleep(ctx, units(settlePoll)) {
			return vs
		}
	}
	if wait := askFrom(mk, lastDue) - r.clock.Now(); wait > 0 && !check.Sleep(ctx, wait) {
		return vs
	}
	mainLedger, mainHits := r.main.snapshot()
	backupLedger, backupHits := r.backup.snapshot()
	led := books{mainLedger, backupLedger}

	// 5. 결제사의 장부로 확인한다(R1, R2, R3, R5).
	vs = append(vs, r.judgeLedgers(mk, dues, led, mainHits, backupHits)...)
	if ctx.Err() != nil {
		return vs
	}

	// 6. 서버에 물어서 장부와 맞춰 본다(R4).
	vs = append(vs, r.checkLookups(ctx, env, led)...)
	if ctx.Err() != nil {
		return vs
	}
	vs = append(vs, r.checkSummary(ctx, env)...)
	return vs
}

// dueTimes 는 ACCEPTED 로 답한 결제마다 R2 의 기한을 구한다. posts 와 같은 순서이고, 그 밖의 결제는 0 이다.
// 두 번째 값은 가장 늦은 기한이다. 서버를 끄는 순간(tCrash)에 기한이 아직 지나지 않은 결제만,
// 다시 준비된 때(tRestart)부터 restartWithin 초 뒤로 늘린다.
func (r *run) dueTimes(mk marks) ([]time.Duration, time.Duration) {
	gaps := r.blackouts(mk.tNormal)
	dues := make([]time.Duration, len(r.posts))
	lastDue := time.Duration(0)
	for i, rec := range r.posts {
		if rec.state != accepted {
			continue
		}
		// 여유도 정상인 결제사가 있던 시간으로 센다. 기한이 되는 순간에 결제사가 모두 죽으면, 시계로 센 여유는 아무도 쓸 수 없다.
		due := dueBy(rec.done, units(chargeWithin)+units(slack), gaps)
		if mk.crash && due > mk.tCrash {
			due = max(due, mk.tRestart+units(restartWithin+slack))
		}
		dues[i] = due
		lastDue = max(lastDue, due)
	}
	return dues, lastDue
}

// askFrom 은 서버에 조회와 합계를 묻기 시작하는 시각이다. 마지막 기한이 지나고 recordLag 초 뒤다.
// 서버를 강제로 껐다 켠 단계에서는 다시 준비된 뒤의 기한(restartWithin 초와 여유)도 지나야 한다.
// 끝 무렵에 ACCEPTED 로 답한 결제가 없어 늘어난 기한이 하나도 없더라도, 다시 뜬 서버에 그만큼의 시간을 준다.
func askFrom(mk marks, lastDue time.Duration) time.Duration {
	if mk.crash {
		lastDue = max(lastDue, mk.tRestart+units(restartWithin+slack))
	}
	return lastDue + units(recordLag)
}

// judgeLedgers 는 결제사의 장부(led)와 응답 기록만으로 R1·R2·R3·R5 를 본다. 서버에는 묻지 않는다.
// dues 는 dueTimes 가 구한 기한이고, mainHits 와 backupHits 는 두 결제사가 받은 결제 요청이다.
func (r *run) judgeLedgers(mk marks, dues []time.Duration, led books, mainHits, backupHits []hit) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// R1: 보낸 그대로의 paymentId 와 amount 인가.
	wrong := map[string]bool{}
	for _, side := range []struct {
		p    *payer
		hits []hit
	}{{r.main, mainHits}, {r.backup, backupHits}} {
		for _, h := range side.hits {
			key := side.p.name + " " + h.id
			if wrong[key] {
				continue
			}
			pm, sent := r.lookupPayment(h.id)
			switch {
			case !sent:
				wrong[key] = true
				add(ruleFormat, "%s에 채점기가 보낸 적 없는 paymentId %q 로 결제를 보냈습니다", side.p.title, check.Clip(h.id, 60))
			case h.amount != pm.amount:
				wrong[key] = true
				add(ruleFormat, "%s 의 결제를 금액 %d 로 받았는데, %s에 금액 %d 로 보냈습니다", h.id, pm.amount, side.p.title, h.amount)
			}
		}
	}

	// R3: 한 결제는 한 결제사에서만.
	for _, id := range sortedIDs(led.main) {
		if b, has := led.backup[id]; has {
			add(ruleOnce, "%s 의 결제가 주 결제사(%s초)와 보조 결제사(%s초)에서 모두 빠졌습니다",
				id, check.Secs(led.main[id].at), check.Secs(b.at))
		}
	}

	// R2: 받은 결제는 기한 안에 빠졌는가.
	for i, rec := range r.posts {
		if rec.state != accepted {
			continue
		}
		due := dues[i]
		id := r.pays[i].id
		at, where, has := earliest(id, led.main, led.backup)
		switch {
		case !has:
			add(ruleOnTime, "%s 의 결제에 %s초에 ACCEPTED 로 답했는데, 기한 %s초가 지나 %s초가 되도록 어느 결제사에서도 돈이 빠지지 않았습니다",
				id, check.Secs(rec.done), check.Secs(due), check.Secs(r.clock.Now()))
		case at > due:
			add(ruleOnTime, "%s 의 결제에 %s초에 ACCEPTED 로 답했는데, 기한 %s초를 넘겨 %s초에 %s에서 돈이 빠졌습니다",
				id, check.Secs(rec.done), check.Secs(due), check.Secs(at), where)
		}
	}

	// R5: 주 결제사가 한동안 정상이던 때에는 보조 결제사를 쓰지 않는다. 준비 구간의 결제는 세지 않는다.
	windows := r.preferWindows(mk.tNormal)
	total, onBackup := r.preferCount(windows, led)
	if limit := float64(total)*preferShare + 1; float64(onBackup) > limit {
		add(rulePrefer, "주 결제사가 %d초 넘게 계속 정상이던 때(여유 %g초를 두어 %s)에 빠진 결제 %d건 가운데 %d건이 보조 결제사에서 빠졌습니다(%d건 이하여야 합니다. 준비 구간의 결제는 세지 않습니다)",
			preferAfter, slack, spansText(windows), total, onBackup, int(limit))
	}

	// R1: ACCEPTED 응답을 받은 뒤에 보낸 조회에 404 로 답하면 안 된다.
	for i, lk := range r.looks {
		if !lk.notFound {
			continue
		}
		j := r.steps[i].pay
		if rec := r.posts[j]; rec.state == accepted && rec.done < lk.sent {
			add(ruleFormat, "%s 의 결제에 %s초에 ACCEPTED 로 답했는데, %s초에 보낸 GET /payments/%s 에 상태 404 로 답했습니다",
				r.pays[j].id, check.Secs(rec.done), check.Secs(lk.sent), r.pays[j].id)
		}
	}
	return vs
}

// preferCount 는 R5 로 세는 결제 수다. windows(주 결제사가 한동안 정상이던 때) 안에 장부에 오른 결제가 total 이고,
// 그 가운데 보조 결제사에서 빠진 것이 onBackup 이다. 준비 구간의 결제는 어느 쪽에도 넣지 않는다.
func (r *run) preferCount(windows []span, led books) (total, onBackup int) {
	counts := func(id string, c charge) bool {
		if i, ok := r.owner[id]; ok && i < 0 {
			return false
		}
		for _, w := range windows {
			if w.has(c.at) {
				return true
			}
		}
		return false
	}
	for id, c := range led.main {
		if counts(id, c) {
			total++
		}
	}
	for id, c := range led.backup {
		if counts(id, c) {
			total++
			onBackup++
		}
	}
	return total, onBackup
}

// countUncharged 는 ACCEPTED 로 답한 결제 가운데 아직 어느 장부에도 없는 것의 수다.
func (r *run) countUncharged() int {
	n := 0
	for i, rec := range r.posts {
		if rec.state != accepted {
			continue
		}
		id := r.pays[i].id
		if _, a := r.main.charged(id); a {
			continue
		}
		if _, b := r.backup.charged(id); b {
			continue
		}
		n++
	}
	return n
}

func (r *run) lookupPayment(id string) (payment, bool) {
	i, ok := r.owner[id]
	switch {
	case !ok:
		return payment{}, false
	case i < 0:
		return r.warm[-1-i], true
	case r.posts[i].state == notSent:
		return r.pays[i], false
	}
	return r.pays[i], true
}

// earliest 는 두 장부 가운데 먼저 빠진 쪽의 시각과 결제사 이름이다.
func earliest(id string, mainLedger, backupLedger map[string]charge) (time.Duration, string, bool) {
	m, inMain := mainLedger[id]
	b, inBackup := backupLedger[id]
	switch {
	case inMain && (!inBackup || m.at <= b.at):
		return m.at, "주 결제사", true
	case inBackup:
		return b.at, "보조 결제사", true
	}
	return 0, "", false
}

// clip 은 끝이 never 인 구간을 settled 시각에서 끊는다.
func clip(list []span, settledAt time.Duration) []span {
	out := make([]span, 0, len(list))
	for _, s := range list {
		s.to = min(s.to, settledAt)
		if s.from < s.to {
			out = append(out, s)
		}
	}
	return merge(out)
}

// merge 는 구간들을 시각순으로 늘어놓고 겹치거나 맞닿은 것을 합친다.
func merge(list []span) []span {
	sort.Slice(list, func(i, j int) bool { return list[i].from < list[j].from })
	var out []span
	for _, s := range list {
		if n := len(out); n > 0 && s.from <= out[n-1].to {
			out[n-1].to = max(out[n-1].to, s.to)
			continue
		}
		out = append(out, s)
	}
	return out
}

// blackouts 는 정상인 결제사가 한 곳도 없던 때다.
func (r *run) blackouts(settledAt time.Duration) []span {
	var out []span
	for _, m := range clip(r.mainBad, settledAt) {
		for _, b := range clip(r.backupBad, settledAt) {
			if s := (span{max(m.from, b.from), min(m.to, b.to)}); s.from < s.to {
				out = append(out, s)
			}
		}
	}
	return merge(out)
}

// dueBy 는 d 부터 "정상인 결제사가 있던 시간"을 need 만큼 쌓은 시각이다. gaps 는 정상인 결제사가 없던 때다(시각순, 겹치지 않음).
func dueBy(d, need time.Duration, gaps []span) time.Duration {
	t := d
	for _, g := range gaps {
		if g.to <= t {
			continue
		}
		if g.from > t {
			if g.from-t >= need {
				return t + need
			}
			need -= g.from - t
		}
		t = g.to
	}
	return t + need
}

// preferWindows 는 R5 를 세는 때다. 주 결제사가 preferAfter 초 넘게 계속 정상이던 때인데, 정상으로 돌아온 뒤에는
// 여유(slack)를 더 두고 연다. 서버가 정하는 것은 보낸 시각이고 여기서 보는 것은 장부에 오른 시각이라, preferAfter 초를
// 꽉 채워 보조 결제사에 보낸 결제가 조금 늦게 장부에 올라도 세지 않으려는 것이다. 닫히는 때에는 여유가 없다.
// 채점 구간 시작 전부터 정상이었던 것으로 보므로, 처음의 구간은 0초에 열린다.
func (r *run) preferWindows(settledAt time.Duration) []span {
	var out []span
	grace := units(preferAfter + slack)
	prevEnd := -grace
	for _, bad := range clip(r.mainBad, settledAt) {
		if from := prevEnd + grace; from < bad.from {
			out = append(out, span{from, bad.from})
		}
		prevEnd = max(prevEnd, bad.to)
	}
	return append(out, span{prevEnd + grace, never})
}

func spansText(list []span) string {
	parts := make([]string, len(list))
	for i, s := range list {
		if s.to == never {
			parts[i] = check.Secs(s.from) + "초부터"
			continue
		}
		parts[i] = check.Secs(s.from) + "~" + check.Secs(s.to) + "초"
	}
	return strings.Join(parts, ", ")
}

func sortedIDs(m map[string]charge) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// answer 는 상태 확인에서 결제 하나를 물어본 결과다.
type answer struct {
	reply    check.Reply
	notFound bool
	st       status
}

// books 는 두 결제사의 장부를 한 번에 찍은 것이다.
type books struct{ main, backup map[string]charge }

func (r *run) books() books {
	return books{main: r.main.copyLedger(), backup: r.backup.copyLedger()}
}

func (b books) has(id string) (inMain, inBackup bool) {
	_, inMain = b.main[id]
	_, inBackup = b.backup[id]
	return
}

// where 는 그 결제가 빠진 결제사의 이름이다. 없으면 빈 글자열이다.
func (b books) where(id string) string {
	switch inMain, inBackup := b.has(id); {
	case inMain && inBackup:
		return "주 결제사와 보조 결제사"
	case inMain:
		return "주 결제사"
	case inBackup:
		return "보조 결제사"
	}
	return ""
}

func (r *run) askStatus(ctx context.Context, env problem.Env, ids []string) []answer {
	reqs := make([]problem.Request, len(ids))
	for i, id := range ids {
		reqs[i] = problem.Request{Instance: -1, Path: "/payments/" + id}
	}
	out := make([]answer, len(ids))
	for i, rep := range check.Ask(ctx, env, reqs, func(i int, resp problem.Response) check.Reply {
		if resp.Status == http.StatusNotFound {
			out[i].notFound = true
			return check.Read
		}
		st, ok := readStatus(resp)
		if !ok {
			return check.Broken
		}
		out[i].st = st
		return check.Read
	}) {
		out[i].reply = rep
	}
	return out
}

// checkLookups 는 결제를 골라 GET /payments/{id} 로 묻는다. askFrom 이 정한 때가 지난 뒤에 부른다.
//   - PAID 로 답했으면, 응답을 받은 뒤에 찍은 장부에서 via 의 결제사에 그 결제가 있어야 한다.
//   - PAID 가 아니면(PENDING, 404), 묻기 전에 찍은 장부에 그 결제가 없어야 한다. 있으면 잠깐씩 쉬며 다시 묻고,
//     끝까지 PAID 가 아닐 때만 위반이다.
//
// 받았는지 모르는 결제도 장부에 있으면 묻는다. PAID 로 답하면 합계에 들어 있어야 하는 결제로 본다(r.counted).
func (r *run) checkLookups(ctx context.Context, env problem.Env, now books) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}
	var acceptedIDs, unsureIDs []string
	for i, rec := range r.posts {
		id := r.pays[i].id
		inMain, inBackup := now.has(id)
		switch {
		case rec.state == accepted:
			acceptedIDs = append(acceptedIDs, id)
		case rec.state == unsure && (inMain || inBackup):
			unsureIDs = append(unsureIDs, id)
		}
	}
	for _, pm := range r.warm {
		if inMain, inBackup := now.has(pm.id); inMain || inBackup {
			unsureIDs = append(unsureIDs, pm.id)
		}
	}
	acceptedIDs = r.sample(acceptedIDs, maxAcceptedChecks)
	unsureIDs = r.sample(unsureIDs, maxUnsureChecks)
	ids := append(append([]string(nil), acceptedIDs...), unsureIDs...)

	answers := make([]answer, len(ids))
	before := make([]books, len(ids)) // 그 답을 묻기 전에 찍은 장부
	after := make([]books, len(ids))  // 그 답을 받은 뒤에 찍은 장부
	pending := make([]int, len(ids))
	for i := range ids {
		pending[i] = i
	}
	began := r.clock.Now()
	stop := began + units(recheckFor)
	rounds, lastAsk := 0, began // 물은 횟수와, 마지막으로 묻기 시작한 시각. 근거 문장에 쓴다
	for {
		batch := make([]string, len(pending))
		for j, i := range pending {
			batch[j] = ids[i]
		}
		rounds++
		lastAsk = r.clock.Now()
		b := r.books()
		got := r.askStatus(ctx, env, batch)
		a := r.books()
		var again []int
		for j, i := range pending {
			answers[i], before[i], after[i] = got[j], b, a
			if inMain, inBackup := b.has(ids[i]); got[j].reply == check.Read && !got[j].st.paid && (inMain || inBackup) {
				again = append(again, i)
			}
		}
		if len(again) == 0 || r.clock.Now()+units(recheckPause) > stop || !check.Sleep(ctx, units(recheckPause)) {
			break
		}
		pending = again
	}

	r.counted = map[string]bool{}
	for i, a := range answers {
		id := ids[i]
		switch {
		case a.reply == check.NoReply:
			vs = append(vs, problem.Violation{Evidence: "GET /payments/" + id})
		case a.reply == check.Broken:
			add(ruleFormat, "GET /payments/%s 가 설계서대로 답하지 않았습니다(상태 200 과 status 가 있어야 합니다)", id)
		case a.st.paid:
			inMain, inBackup := after[i].has(id)
			if (a.st.via == "main" && inMain) || (a.st.via == "backup" && inBackup) {
				r.counted[id] = true
				continue
			}
			if w := after[i].where(id); w != "" {
				add(ruleTruth, "GET /payments/%s 에 PAID, via %s 로 답했는데, 이 결제는 %s에서 돈이 빠졌습니다", id, a.st.via, w)
			} else {
				add(ruleTruth, "GET /payments/%s 에 PAID, via %s 로 답했는데, 어느 결제사의 기록에도 이 결제가 없습니다", id, a.st.via)
			}
		case before[i].where(id) != "":
			said := "PENDING"
			if a.notFound {
				said = "상태 404"
			}
			// 여기에 오는 결제는 마지막 차례까지 빠짐없이 물은 것이다(PAID 가 아니고 장부에 있으면 다음 차례에 또 묻는다).
			// 첫 차례가 오래 걸려 다시 묻지 못했으면, 다시 물었다는 말을 붙이지 않는다.
			asked := ""
			if rounds > 1 {
				asked = fmt.Sprintf("(%s초에 걸쳐 %d번 물어도 같았습니다)", check.Secs(lastAsk-began), rounds)
			}
			add(ruleTruth, "GET /payments/%s 에 %s 로 답했는데, 이 결제는 묻기 전에 이미 %s에서 돈이 빠졌습니다%s",
				id, said, before[i].where(id), asked)
		case a.notFound && i < len(acceptedIDs):
			add(ruleFormat, "ACCEPTED 로 답한 결제인데 GET /payments/%s 에 상태 404 로 답했습니다", id)
		}
	}
	return vs
}

// sample 은 너무 많으면 limit 개만 고른다. 같은 씨앗이면 같은 것을 고른다.
func (r *run) sample(ids []string, limit int) []string {
	if len(ids) <= limit {
		return ids
	}
	r.rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	return ids[:limit]
}

type sum struct{ count, amount int64 }

// checkSummary 는 GET /summary 를 장부와 맞춰 본다.
//   - 하한: 묻기 전에 찍은 장부에 있는 결제 가운데, ACCEPTED 로 답했거나 조회에 PAID 로 답한 것. 꼭 들어 있어야 한다.
//   - 상한: 응답을 받은 뒤에 찍은 장부에 있는 결제 전부. 서버는 결제사가 답한 뒤에야 셀 수 있고, 결제사는 장부에 적은 뒤에 답한다.
//
// 두 곳에서 빠진 결제(R3)는 어느 쪽에 세었어도 된다. 맞지 않으면 잠깐씩 쉬며 다시 묻는다(장부도 다시 찍는다).
func (r *run) checkSummary(ctx context.Context, env problem.Env) []problem.Violation {
	type side struct {
		key       string
		p         *payer
		sure, may sum
	}
	var vs []problem.Violation
	stop := r.clock.Now() + units(recheckFor)
	for attempt := 0; ; attempt++ {
		if attempt > 0 && (r.clock.Now()+units(recheckPause) > stop || !check.Sleep(ctx, units(recheckPause))) {
			return vs
		}
		before := r.books()
		var got map[string]*sum
		rep := check.Ask(ctx, env, []problem.Request{{Instance: -1, Path: "/summary"}}, func(_ int, resp problem.Response) check.Reply {
			var body map[string]*struct {
				Count  *int64 `json:"count"`
				Amount *int64 `json:"amount"`
			}
			if resp.Status != http.StatusOK || json.Unmarshal(resp.Body, &body) != nil {
				return check.Broken
			}
			got = map[string]*sum{}
			for _, key := range []string{"main", "backup"} {
				v := body[key]
				if v == nil || v.Count == nil || v.Amount == nil {
					return check.Broken
				}
				got[key] = &sum{*v.Count, *v.Amount}
			}
			return check.Read
		})[0]
		after := r.books()
		switch rep {
		case check.NoReply:
			return []problem.Violation{{Evidence: "GET /summary"}}
		case check.Broken:
			return []problem.Violation{{Rule: ruleFormat, Evidence: "GET /summary 가 설계서대로 답하지 않았습니다(상태 200 과 main, backup 의 count, amount 가 있어야 합니다)"}}
		}
		sides := []*side{{key: "main", p: r.main}, {key: "backup", p: r.backup}}
		for i, ledger := range []map[string]charge{after.main, after.backup} {
			for _, c := range ledger {
				sides[i].may.count++
				sides[i].may.amount += int64(c.amount)
			}
		}
		for i, ledger := range []map[string]charge{before.main, before.backup} {
			for id, c := range ledger {
				if inMain, inBackup := after.has(id); inMain && inBackup {
					continue
				}
				if j, ok := r.owner[id]; r.counted[id] || (ok && j >= 0 && r.posts[j].state == accepted) {
					sides[i].sure.count++
					sides[i].sure.amount += int64(c.amount)
				}
			}
		}
		vs = nil
		for _, s := range sides {
			g := got[s.key]
			if g.count >= s.sure.count && g.count <= s.may.count && g.amount >= s.sure.amount && g.amount <= s.may.amount {
				continue
			}
			want := fmt.Sprintf("건수 %d, 금액 %d", s.may.count, s.may.amount)
			if s.sure != s.may {
				want = fmt.Sprintf("건수 %d~%d, 금액 %d~%d", s.sure.count, s.may.count, s.sure.amount, s.may.amount)
			}
			vs = append(vs, problem.Violation{Rule: ruleTruth, Evidence: fmt.Sprintf(
				"GET /summary 의 %s 가 건수 %d, 금액 %d 인데, %s의 기록으로는 %s 이어야 합니다",
				s.key, g.count, g.amount, s.p.title, want)})
		}
		if len(vs) == 0 {
			return nil
		}
	}
}
