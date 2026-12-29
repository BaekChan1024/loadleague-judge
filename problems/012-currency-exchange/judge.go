// Package exchange 는 환전 문제(012-currency-exchange)의 채점 내용이다.
//
// 서버는 받은 환전마다 원화 계좌에서 돈을 빼고 외화 계좌에 달러를 넣는다. 두 계좌 서비스는 채점기가 직접 흉내 낸다(Stubs).
// 그래서 어떤 환전의 돈이 언제 움직였는지를 채점기가 그대로 안다. 두 서비스는 단계마다 정해진 시각표대로 답이 없거나,
// 느리거나, 죽는다.
//
// 규칙은 세 가지로 확인한다.
//   - 응답 기록: 환전 요청에 ACCEPTED 로 답한 시각과, 부하 중의 조회 응답.
//   - 두 서비스의 장부: 모든 환전의 기한이 지난 뒤, 어느 돈이 언제 움직였는지.
//   - 서버 상태: 그 뒤에 조회 API 로 물어본 환전의 상태.
package exchange

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
	ruleWhole  = "R3"
	ruleReturn = "R4"
	ruleTruth  = "R5"
)

// unit 은 설계서의 1초다. 시각표와 기한은 모두 이것의 배수로 적는다. 테스트에서 줄여 한 단계를 빠르게 돌린다.
var unit = time.Second

// units 는 n 초다. 소수를 곱한 자투리에 1ns 가 잘려 나가지 않게 반올림한다.
func units(n float64) time.Duration { return time.Duration(math.Round(n * float64(unit))) }

// 두 서비스의 시각표. 채점 구간 시작부터의 초다. 이어지는 길이는 단계의 params 에 있다(0 이면 그 일은 없다).
//
// 기한(R2)은 두 서비스가 모두 정상이던 시간으로 센다. 두 시각표를 겹쳐 놓으면 모두 정상인 때는 0~2, 5~11초와 16초부터다
// (서버를 끄는 단계에서는 18초까지). 5~11초의 6초가 기한의 5초와 여유보다 길어서, 앞의 장애에 걸린 환전의 기한이 뒤의 장애가
// 시작하기 전에 끝난다. 또 7.8초까지 받은 환전은 서버를 끄기 전에 기한이 지나, 늘어나지 않은 기한으로 볼 수 있다.
//
// 외화 계좌 서비스의 죽음은 원화 계좌 서비스의 죽음보다 1초 먼저 끝난다. 외화 쪽이 돌아온 뒤에 원화를 돌려주는 일도 장애를 겪는다.
const (
	krwSilentFrom = 3  // 원화 계좌 서비스 "응답 없음"
	krwSlowFrom   = 11 // 원화 계좌 서비스 "느림"
	krwDownFrom   = 14 // 원화 계좌 서비스 "죽음"
	usdSilentFrom = 2  // 외화 계좌 서비스 "응답 없음"
	usdDownFrom   = 11 // 외화 계좌 서비스 "죽음"
	crashSlowSpan = 2  // crash 단계: 부하가 끝나기 이만큼 전부터 외화 계좌 서비스가 느리다
)

// 두 서비스가 답하는 데 걸리는 시간.
const (
	normalDelay = 0.05 // 정상
	slowDelay   = 1.5  // 느림
	silentHold  = 5    // 응답 없음: 이만큼 뒤에 연결을 끊는다
)

// 규칙의 수치.
const (
	finishWithin  = 5   // R2: 두 서비스가 모두 정상이던 시간으로 이만큼 안에 끝나야 한다
	restartWithin = 10  // R2: 강제 종료 뒤 다시 준비된 때부터
	slack         = 0.2 // 기한에 두는 여유. 기한과 같은 방법으로 센다
	recordLag     = 2   // R5: 기한이 지나고 이만큼 뒤부터는 끝난 환전을 DONE 이나 FAILED 로 답해야 한다
	recheckPause  = 0.5 // 답이 장부와 다르면 이만큼 쉬었다가 다시 묻는다
	recheckFor    = 3   // 다시 묻는 것은 이만큼까지
)

// 부하가 끝난 뒤 하나씩 물어보는 환전 수의 한도.
const (
	maxAcceptedChecks = 1000
	maxUnsureChecks   = 500
)

// lookupEvery 번째마다 환전 대신 조회를 보낸다.
const lookupEvery = 10

// 부하 중에 조회하는 환전은 보낸 지 이만큼(초) 된 것 가운데 고른다. 절반은 lookupRecent 초 안쪽에서 고른다.
const (
	lookupNear   = 0.1
	lookupRecent = 1.0
	lookupFar    = 4.0
)

// 서비스가 거절하기로 정한 환전의 비율. 백분율이고 서로 겹치지 않는다.
const (
	krwRefusePct = 8
	usdRefusePct = 8
)

// 환전의 값. 원화는 1센트에 13.9~14원으로 정한다.
const (
	maxUsers    = 2000
	minUsdCents = 100
	maxUsdCents = 500_000
	minWonRate  = 139_000 // 1만 센트에 몇 원인가
	maxWonRate  = 140_000
	wonRateBase = 10_000
)

type exchange struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("012-currency-exchange/problem.json 을 읽지 못했다: " + err.Error())
	}
	if len(m.Stubs) != 2 || m.Stubs[0].Name != krwName || m.Stubs[1].Name != usdName {
		panic("012-currency-exchange: stubs 는 krw-bank, usd-bank 여야 한다")
	}
	for _, lv := range m.Levels {
		if err := checkLevel(lv); err != nil {
			panic(fmt.Sprintf("012-currency-exchange %d단계: %v", lv.Level, err))
		}
	}
	problem.Register(&exchange{meta: m})
}

// checkLevel 은 단계의 값으로 시각표가 서는지 본다.
func checkLevel(lv problem.Level) error {
	if lv.Burst != 0 || lv.Rate < lookupEvery {
		return fmt.Errorf("burst 는 없어야 하고 rate 는 %d 이상이어야 한다", lookupEvery)
	}
	krw, usd := timetable(lv)
	end := units(float64(lv.DurationSec))
	for _, side := range []struct {
		name string
		list []outage
	}{{krwName, krw}, {usdName, usd}} {
		free := time.Duration(0) // 앞의 일이 끝난 때
		for _, o := range side.list {
			switch {
			case o.from < free:
				return fmt.Errorf("%s 의 시각표가 겹친다(%s초에 시작하는 일)", side.name, check.Secs(o.from))
			case o.from >= end || (o.to != never && o.to > end):
				return fmt.Errorf("%s 의 시각표가 부하 시간(%d초)을 넘는다", side.name, lv.DurationSec)
			}
			free = o.to
		}
	}
	return nil
}

func (p *exchange) Meta() problem.Meta { return p.meta }

// refusal 은 어느 서비스가 거절하기로 정한 환전인지다.
type refusal uint8

const (
	refusedByNone refusal = iota
	refusedByKRW          // 잔액이 모자라 원화를 빼지 않는다
	refusedByUSD          // 달러를 넣을 수 없는 환전이라 넣지 않는다
)

// trade 는 채점기가 보내는 환전 하나다.
type trade struct {
	id       string
	user     string
	krw      int
	usdCents int
	refused  refusal
}

// step 은 채점 구간의 요청 하나다. lookup 이면 trade 의 조회, 아니면 trade 의 환전 요청이다.
type step struct {
	lookup bool
	trade  int32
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

// said 는 조회에 서버가 한 답이다.
type said uint8

const (
	saidNothing    said = iota // 답이 없었거나 형식이 틀렸다
	saidMissing                // 상태 404
	saidProcessing             // PROCESSING
	saidDone                   // DONE
	saidFailed                 // FAILED
)

// ended 는 더 바뀌지 않아야 하는 답인지다.
func (s said) ended() bool { return s == saidDone || s == saidFailed }

// text 는 근거 문장에 옮길 말이다. 뒤에 "답했"이 이어진다.
func (s said) text() string {
	switch s {
	case saidMissing:
		return "상태 404 로"
	case saidProcessing:
		return "PROCESSING 으로"
	case saidDone:
		return "DONE 으로"
	case saidFailed:
		return "FAILED 로"
	}
	return "알 수 없는 말로"
}

// lookedUp 은 부하 중에 보낸 조회 하나의 답이다.
type lookedUp struct {
	said    said
	span    check.Span
	counted bool // 이 답 하나로 이미 R5 위반을 셌다
}

// 요청의 Data 로 실어 보낸다.
type (
	postRef   int32 // r.trades 의 번호
	lookupRef int   // r.steps 의 번호
)

type run struct {
	lv  problem.Level
	rng *rand.Rand

	trades []trade // 채점 구간의 환전. 보낸 순서
	warm   []trade // 준비 구간의 환전
	steps  []step
	place  []int32        // trades 와 같은 순서. 그 환전을 보내는 자리(steps 의 번호)
	owner  map[string]int // exchangeId → trades 의 번호. 준비 구간의 환전은 -1-번호

	posts []posted   // trades 와 같은 순서. 그 환전 요청의 Classify, Missed 만 쓴다
	looks []lookedUp // steps 와 같은 순서. 그 조회의 Classify 만 쓴다

	clock check.Clock
	now   func() time.Duration                            // 채점 구간 시작부터의 시각. 테스트에서 바꾼다
	pause func(ctx context.Context, d time.Duration) bool // 기다린다. 채점이 중단되면 거짓이다. 테스트에서 바꾼다

	krw     *bank
	usd     *bank
	settled atomic.Bool // Verify 가 두 서비스를 모두 정상으로 돌렸다

	mu     sync.Mutex
	ledger map[string]entry // 두 서비스의 장부. 두 bank 의 hits 도 mu 로 지킨다
}

func (p *exchange) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	r := &run{lv: lv, rng: rng, owner: map[string]int{}, ledger: map[string]entry{}}
	r.now, r.pause = r.clock.Now, check.Sleep
	for i := 0; i < lv.Rate*lv.WarmupSec; i++ {
		t := newTrade(rng, fmt.Sprintf("w-%06d", i+1))
		r.owner[t.id] = -1 - i
		r.warm = append(r.warm, t)
	}
	r.steps = make([]step, lv.Requests())
	for i := range r.steps {
		if rng.IntN(lookupEvery) == 0 {
			if t, ok := r.pickLookup(i); ok {
				r.steps[i] = step{lookup: true, trade: t}
				continue
			}
		}
		n := len(r.trades)
		t := newTrade(rng, fmt.Sprintf("x-%06d", n+1))
		r.owner[t.id] = n
		r.trades = append(r.trades, t)
		r.place = append(r.place, int32(i))
		r.steps[i] = step{trade: int32(n)}
	}
	r.posts = make([]posted, len(r.trades))
	r.looks = make([]lookedUp, len(r.steps))

	krw, usd := timetable(lv)
	r.krw = &bank{title: "원화 계좌 서비스", field: "krw", run: r, outages: krw, hits: map[string]hit{},
		amount: func(t trade) int { return t.krw }}
	r.usd = &bank{title: "외화 계좌 서비스", field: "usdCents", run: r, outages: usd, hits: map[string]hit{},
		amount: func(t trade) int { return t.usdCents }}
	return r
}

func newTrade(rng *rand.Rand, id string) trade {
	t := trade{
		id:       id,
		user:     fmt.Sprintf("u-%06d", 1+rng.IntN(maxUsers)),
		usdCents: minUsdCents + rng.IntN(maxUsdCents-minUsdCents+1),
	}
	t.krw = t.usdCents * (minWonRate + rng.IntN(maxWonRate-minWonRate+1)) / wonRateBase
	switch n := rng.IntN(100); {
	case n < krwRefusePct:
		t.refused = refusedByKRW
	case n < krwRefusePct+usdRefusePct:
		t.refused = refusedByUSD
	}
	return t
}

// pickLookup 은 i번째 자리에서 조회할 환전을 고른다. 보낸 지 lookupNear ~ lookupFar 초 된 것 가운데 하나이고, 절반은
// lookupRecent 초 안쪽에서 고른다. 그런 환전이 없으면 거짓을 돌려준다.
//
// 아무것이나 고르면 드물게 묻게 되는 것이 둘 있어서, 넷 가운데 한 번씩은 그것을 찾아서 묻는다.
//   - 앞의 조회가 물었던 환전. 두 번 물어야 답이 바뀌는지 볼 수 있다.
//   - 외화 계좌 서비스가 거절할 환전. 원화를 돌려주기 전에 FAILED 라고 답하는지 볼 수 있다.
func (r *run) pickLookup(i int) (int32, bool) {
	back := func(sec float64) int { return i - int(math.Ceil(sec*float64(r.lv.Rate))) } // sec 초 전에 보낸 자리
	from, to := back(lookupRecent), back(lookupNear)
	if r.rng.IntN(2) == 0 && from > 0 {
		from, to = back(lookupFar), from
	}
	from = max(from, 0)
	if to < 0 {
		return 0, false
	}
	at := from + r.rng.IntN(to-from+1)
	// nearest 는 from ~ to 에서 at 에 가까운, want 가 참인 자리의 환전이다.
	nearest := func(want func(st step) bool) (int32, bool) {
		for d := 0; at-d >= from || at+d <= to; d++ {
			for _, j := range []int{at - d, at + d} {
				if j >= from && j <= to && want(r.steps[j]) {
					return r.steps[j].trade, true
				}
			}
		}
		return 0, false
	}
	switch r.rng.IntN(4) {
	case 0:
		oldest := back(lookupFar)
		if t, ok := nearest(func(st step) bool { return st.lookup && int(r.place[st.trade]) >= oldest }); ok {
			return t, true
		}
	case 1:
		if t, ok := nearest(func(st step) bool { return !st.lookup && r.trades[st.trade].refused == refusedByUSD }); ok {
			return t, true
		}
	}
	return nearest(func(st step) bool { return !st.lookup })
}

func tradeRequest(t trade, data any) problem.Request {
	return problem.Request{
		Instance:    -1,
		Method:      "POST",
		Path:        "/exchanges",
		Body:        []byte(fmt.Sprintf(`{"exchangeId":%q,"userId":%q,"krw":%d,"usdCents":%d}`, t.id, t.user, t.krw, t.usdCents)),
		ContentType: "application/json",
		Data:        data,
	}
}

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func (r *run) Started(at time.Time) { r.clock.Start(at) }

func (r *run) Stubs() map[string]http.Handler {
	return map[string]http.Handler{krwName: r.krwHandler(), usdName: r.usdHandler()}
}

func (r *run) Warmup(i int) problem.Request {
	if i >= len(r.warm) {
		return problem.Request{Instance: -1, Path: "/health"}
	}
	return tradeRequest(r.warm[i], nil)
}

func (r *run) Next(i int) problem.Request {
	st := r.steps[i]
	if st.lookup {
		return problem.Request{Instance: -1, Path: "/exchanges/" + r.trades[st.trade].id, Data: lookupRef(i)}
	}
	return tradeRequest(r.trades[st.trade], postRef(st.trade))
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
				"%s 의 환전 요청에 상태 %d, 본문 %q 로 답했습니다(상태 202 와 result ACCEPTED 여야 합니다)",
				r.trades[ref].id, resp.Status, check.Clip(string(resp.Body), 60)))
		}
		rec.state, rec.done = accepted, resp.DoneAt
		return problem.Pass()
	case lookupRef:
		return r.classifyLookup(int(ref), resp)
	}
	return problem.Pass()
}

// classifyLookup 은 부하 중의 조회 하나를 본다. 답을 적어 두고, 이 답과 지금의 장부만으로 틀린 것을 알 수 있으면 바로 알린다.
func (r *run) classifyLookup(i int, resp problem.Response) problem.Verdict {
	id := r.trades[r.steps[i].trade].id
	if resp.Status >= 500 {
		return problem.Fail()
	}
	answer, ok := readSaid(resp)
	if !ok {
		return problem.Break(ruleFormat, fmt.Sprintf(
			"GET /exchanges/%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 status 가 PROCESSING, DONE, FAILED 가운데 하나여야 합니다)",
			id, resp.Status, check.Clip(string(resp.Body), 60)))
	}
	lk := lookedUp{said: answer, span: check.SpanOf(resp)}
	e := r.entryOf(id)
	switch answer {
	case saidDone:
		// 두 서비스는 장부에 적은 뒤에 답한다. 답을 다 받은 때까지 장부에 없던 일은 서버도 알 수 없었다.
		lk.counted = !e.withdrawn.by(lk.span.Done) || !e.deposited.by(lk.span.Done)
	case saidFailed:
		// 조회를 보내기 전부터 답을 받을 때까지 원화가 내내 빠져 있었을 때만 틀린 답이다.
		lk.counted = e.withdrawn.ok && e.withdrawn.at < lk.span.Sent && !e.cancelled.by(lk.span.Done)
	}
	r.looks[i] = lk
	if lk.counted {
		return problem.Break(ruleTruth, fmt.Sprintf("%s초에 GET /exchanges/%s 에 %s 답했는데, 그때까지의 기록으로는 %s",
			check.Secs(lk.span.Done), id, answer.text(), e.story()))
	}
	return problem.Pass()
}

// Missed 는 응답을 받지 못한 환전 요청을 "받았는지 모르는 환전"으로 적는다. 보내지 못한 요청은 서버가 받은 적이 없다.
func (r *run) Missed(req problem.Request, resp problem.Response) {
	if ref, ok := req.Data.(postRef); ok && !errors.Is(resp.Err, problem.ErrNotSent) {
		r.posts[ref].state = unsure
	}
}

// readSaid 는 GET /exchanges/{exchangeId} 의 답을 읽는다. 설계서의 형식이 아니면 거짓을 돌려준다.
func readSaid(resp problem.Response) (said, bool) {
	if resp.Status == http.StatusNotFound {
		return saidMissing, true
	}
	var body struct {
		Status string `json:"status"`
	}
	if resp.Status != http.StatusOK || json.Unmarshal(resp.Body, &body) != nil {
		return saidNothing, false
	}
	switch body.Status {
	case "PROCESSING":
		return saidProcessing, true
	case "DONE":
		return saidDone, true
	case "FAILED":
		return saidFailed, true
	}
	return saidNothing, false
}

// ── 두 계좌 서비스 ───────────────────────────────────────────────

const (
	krwName = "krw-bank"
	usdName = "usd-bank"
)

type mode uint8

const (
	normal mode = iota
	silent
	slow
	down
)

const never = time.Duration(1<<63 - 1)

type span struct{ from, to time.Duration }

func (s span) has(t time.Duration) bool { return s.from <= t && t < s.to }

// outage 는 서비스가 정상이 아닌 한 구간이다. 끝이 never 면 Verify 가 정상으로 돌릴 때까지다.
type outage struct {
	span
	mode mode
}

// timetable 은 단계의 params 로 두 서비스의 시각표를 만든다. 시각순이다.
func timetable(lv problem.Level) (krw, usd []outage) {
	pr := lv.Params
	add := func(list *[]outage, m mode, from, length int) {
		if length > 0 {
			*list = append(*list, outage{span{units(float64(from)), units(float64(from + length))}, m})
		}
	}
	add(&krw, silent, krwSilentFrom, pr["krw_silent_sec"])
	add(&krw, slow, krwSlowFrom, pr["krw_slow_sec"])
	add(&krw, down, krwDownFrom, pr["krw_down_sec"])
	add(&usd, silent, usdSilentFrom, pr["usd_silent_sec"])
	add(&usd, down, usdDownFrom, pr["usd_down_sec"])
	if pr["crash"] == 1 {
		usd = append(usd, outage{span{units(float64(lv.DurationSec - crashSlowSpan)), never}, slow})
	}
	return krw, usd
}

// bank 는 계좌 서비스 하나를 흉내 낸다.
type bank struct {
	title   string
	field   string          // 이 서비스에 보낼 값이 환전 요청에 실려 있던 이름
	amount  func(trade) int // 이 서비스에 보낼 값
	run     *run
	outages []outage
	hits    map[string]hit // exchangeId → 받은 요청에 실려 온 값. run.mu 로 지킨다
}

// hit 은 서비스가 받은 POST 요청에 실려 온 값이다.
type hit struct {
	user   string
	amount int
	bare   bool // 원화를 돌려 달라는 요청이라 userId 와 amount 가 없다
}

// modeAt 은 t 시각의 상태다. 준비 구간과, Verify 가 정상으로 돌린 뒤에는 정상이다.
func (b *bank) modeAt(t time.Duration) mode {
	if b.run.settled.Load() || t < 0 {
		return normal
	}
	for _, o := range b.outages {
		if o.has(t) {
			return o.mode
		}
	}
	return normal
}

// right 는 받은 요청의 값이 그 환전의 값 그대로인지다.
func (b *bank) right(id string, h hit) bool {
	t, ok := b.run.tradeOf(id)
	return ok && (h.bare || (h.user == t.user && h.amount == b.amount(t)))
}

// note 는 받은 요청의 값을 적어 둔다. 환전마다 하나만 남긴다. 틀린 값이 있으면 처음 틀린 것이고, 없으면 처음 것이다.
// 서버가 같은 요청을 몇 번 되풀이하든 기록이 늘지 않는다.
func (b *bank) note(id string, h hit) {
	b.run.mu.Lock()
	defer b.run.mu.Unlock()
	if old, seen := b.hits[id]; !seen || (b.right(id, old) && !b.right(id, h)) {
		b.hits[id] = h
	}
}

// receive 는 POST 요청 하나를 받아 처리하고 답한다. 상태는 요청이 도착한 순간의 것이고, 처리하는 동안 상태가 바뀌어도
// 그 요청은 끝까지 도착한 때의 상태로 다룬다. process 는 장부에 적고 답할 것을 돌려준다.
func (b *bank) receive(w http.ResponseWriter, id string, h hit, process func(id string) (int, string)) {
	b.note(id, h)
	delay := normalDelay
	switch b.modeAt(b.run.now()) {
	case down:
		writeJSON(w, http.StatusServiceUnavailable, `{"error":"DOWN"}`)
		return
	case silent:
		process(id)
		b.run.hang(w)
		return
	case slow:
		delay = slowDelay
	}
	// 보낸 쪽이 기다리지 않고 연결을 끊어도 처리한다. 요청의 context 를 보지 않는다.
	b.run.pause(context.Background(), units(delay))
	code, body := process(id)
	writeJSON(w, code, body)
}

// hang 은 답을 보내지 않고 있다가 연결을 끊는다.
func (r *run) hang(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil {
			time.AfterFunc(units(silentHold), func() { _ = conn.Close() })
			return
		}
	}
	r.pause(context.Background(), units(silentHold))
	panic(http.ErrAbortHandler)
}

// tell 은 조회에 답한다. 죽음이 아니면 어떤 상태든 바로 답한다.
func (b *bank) tell(w http.ResponseWriter, status func() string) {
	if b.modeAt(b.run.now()) == down {
		writeJSON(w, http.StatusServiceUnavailable, `{"error":"DOWN"}`)
		return
	}
	writeJSON(w, http.StatusOK, statusBody(status()))
}

func (r *run) krwHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /withdrawals", func(w http.ResponseWriter, req *http.Request) {
		if id, h, ok := readTransfer(w, req); ok {
			r.krw.receive(w, id, h, r.withdraw)
		}
	})
	mux.HandleFunc("POST /withdrawals/{exchangeId}/cancel", func(w http.ResponseWriter, req *http.Request) {
		r.krw.receive(w, req.PathValue("exchangeId"), hit{bare: true}, r.cancel)
	})
	mux.HandleFunc("GET /withdrawals/{exchangeId}", func(w http.ResponseWriter, req *http.Request) {
		r.krw.tell(w, func() string {
			switch e := r.entryOf(req.PathValue("exchangeId")); {
			case e.cancelled.ok:
				return "CANCELLED"
			case e.withdrawn.ok:
				return "WITHDRAWN"
			case e.krwRejected.ok:
				return "REJECTED"
			}
			return "NONE"
		})
	})
	return mux
}

func (r *run) usdHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /deposits", func(w http.ResponseWriter, req *http.Request) {
		if id, h, ok := readTransfer(w, req); ok {
			r.usd.receive(w, id, h, r.deposit)
		}
	})
	mux.HandleFunc("GET /deposits/{exchangeId}", func(w http.ResponseWriter, req *http.Request) {
		r.usd.tell(w, func() string {
			switch e := r.entryOf(req.PathValue("exchangeId")); {
			case e.deposited.ok:
				return "DEPOSITED"
			case e.usdRejected.ok:
				return "REJECTED"
			}
			return "NONE"
		})
	})
	return mux
}

// readTransfer 는 POST /withdrawals 와 POST /deposits 의 본문을 읽는다. 형식이 틀리면 400 으로 답하고 거짓을 돌려준다.
func readTransfer(w http.ResponseWriter, req *http.Request) (string, hit, bool) {
	var body struct {
		ExchangeID string `json:"exchangeId"`
		UserID     string `json:"userId"`
		Amount     *int   `json:"amount"`
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.ExchangeID == "" || body.UserID == "" || body.Amount == nil {
		writeJSON(w, http.StatusBadRequest, `{"error":"BAD_REQUEST"}`)
		return "", hit{}, false
	}
	return body.ExchangeID, hit{user: body.UserID, amount: *body.Amount}, true
}

func writeJSON(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write([]byte(body))
}

func statusBody(status string) string { return `{"status":"` + status + `"}` }

// ── 장부 ─────────────────────────────────────────────────────────

// stamp 는 어떤 일이 일어난 시각이다. ok 가 거짓이면 아직 일어나지 않았다.
type stamp struct {
	at time.Duration
	ok bool
}

// by 는 t 까지 일어났는지다.
func (s stamp) by(t time.Duration) bool { return s.ok && s.at <= t }

// entry 는 환전 하나에 대해 두 서비스가 적은 것이다.
type entry struct {
	withdrawn   stamp // 원화가 빠졌다
	krwRejected stamp // 원화 계좌 서비스가 처음 거절했다
	cancelled   stamp // 빠졌던 원화를 돌려줬다
	deposited   stamp // 달러가 들어갔다
	usdRejected stamp // 외화 계좌 서비스가 처음 거절했다
}

type result uint8

const (
	untouched result = iota // 아무 기록도 없다. 시작도 하지 않았다
	oneSided                // 한쪽만 됐다
	bothDone                // 둘 다 됐다
	neither                 // 둘 다 안 된 채로 끝났다
)

// result 는 환전이 어떻게 됐는지와, 끝났다면 끝난 시각이다.
func (e entry) result() (result, time.Duration) {
	gone := e.withdrawn.ok && !e.cancelled.ok // 원화가 빠져 있다
	switch {
	case gone && e.deposited.ok:
		return bothDone, max(e.withdrawn.at, e.deposited.at)
	case gone || e.deposited.ok:
		return oneSided, 0
	case e.cancelled.ok:
		return neither, e.cancelled.at
	case e.krwRejected.ok:
		return neither, e.krwRejected.at
	case e.usdRejected.ok:
		// 원화는 건드리지 않았는데 외화 계좌 서비스가 거절했다. 움직인 돈이 없고 앞으로도 될 수 없는 환전이라 끝난 것으로 본다.
		return neither, e.usdRejected.at
	}
	return untouched, 0
}

// halfway 는 한쪽만 된 채인지다.
func (e entry) halfway() bool {
	res, _ := e.result()
	return res == oneSided
}

// answer 는 끝난 환전을 물었을 때 서버가 해야 하는 답이다. 끝나지 않았으면 saidNothing 이다.
func (e entry) answer() said {
	switch res, _ := e.result(); res {
	case bothDone:
		return saidDone
	case neither:
		return saidFailed
	}
	return saidNothing
}

// earliest 는 일어난 일 가운데 가장 이른 시각이다. 준비 구간에 일어났으면 채점 구간이 시작한 때(0)로 본다.
func earliest(list ...stamp) time.Duration {
	first := never
	for _, s := range list {
		if s.ok {
			first = min(first, max(s.at, 0))
		}
	}
	return first
}

// firstMove 는 돈이 처음 움직인 때이고, firstMark 는 어느 서비스든 처음 적은 때다. 그런 일이 없으면 never 다.
func (e entry) firstMove() time.Duration { return earliest(e.withdrawn, e.deposited) }

func (e entry) firstMark() time.Duration {
	return earliest(e.withdrawn, e.deposited, e.krwRejected, e.usdRejected)
}

// story 는 두 서비스에 적힌 것을 문장으로 옮긴다. 예: 원화는 2.345초에 빠졌고, 달러는 2.401초에 들어갔습니다
func (e entry) story() string {
	krw := "원화는 빠진 기록이 없고"
	switch {
	case e.cancelled.ok:
		krw = "원화는 " + when(e.withdrawn.at) + " 빠졌고 " + when(e.cancelled.at) + " 돌려줬으며"
	case e.withdrawn.ok:
		krw = "원화는 " + when(e.withdrawn.at) + " 빠졌고"
	case e.krwRejected.ok:
		krw = "원화는 " + when(e.krwRejected.at) + " 거절됐고"
	}
	usd := "달러는 들어간 기록이 없습니다"
	switch {
	case e.deposited.ok:
		usd = "달러는 " + when(e.deposited.at) + " 들어갔습니다"
	case e.usdRejected.ok:
		usd = "달러는 " + when(e.usdRejected.at) + " 거절됐습니다"
	}
	return krw + ", " + usd
}

// when 은 장부의 시각을 근거 문장에 적는다. 채점 구간 전에는 시각을 재지 않으므로 "준비 구간에"라고 적는다.
func when(t time.Duration) string {
	if t < 0 {
		return "준비 구간에"
	}
	return check.Secs(t) + "초에"
}

// change 는 그 환전의 장부를 고친다. 시각은 장부를 잡은 채로 찍는다. 그래야 적힌 시각의 순서가 처리한 순서와 같다.
func (r *run) change(id string, do func(e *entry, now stamp) (int, string)) (int, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.ledger[id]
	code, body := do(&e, stamp{at: r.now(), ok: true})
	if e != (entry{}) {
		r.ledger[id] = e
	}
	return code, body
}

func (r *run) withdraw(id string) (int, string) {
	return r.change(id, func(e *entry, now stamp) (int, string) {
		switch {
		case e.cancelled.ok:
			return http.StatusOK, statusBody("CANCELLED")
		case e.withdrawn.ok:
			return http.StatusOK, statusBody("WITHDRAWN")
		case r.refusedBy(id, refusedByKRW):
			if !e.krwRejected.ok {
				e.krwRejected = now
			}
			return http.StatusOK, statusBody("REJECTED")
		}
		e.withdrawn = now
		return http.StatusOK, statusBody("WITHDRAWN")
	})
}

func (r *run) cancel(id string) (int, string) {
	return r.change(id, func(e *entry, now stamp) (int, string) {
		if !e.withdrawn.ok {
			return http.StatusConflict, `{"error":"NOT_WITHDRAWN"}`
		}
		if !e.cancelled.ok {
			e.cancelled = now
		}
		return http.StatusOK, statusBody("CANCELLED")
	})
}

func (r *run) deposit(id string) (int, string) {
	return r.change(id, func(e *entry, now stamp) (int, string) {
		switch {
		case e.deposited.ok:
			return http.StatusOK, statusBody("DEPOSITED")
		case r.refusedBy(id, refusedByUSD):
			if !e.usdRejected.ok {
				e.usdRejected = now
			}
			return http.StatusOK, statusBody("REJECTED")
		}
		e.deposited = now
		return http.StatusOK, statusBody("DEPOSITED")
	})
}

// tradeOf 는 계획에 있는 환전을 찾는다. 채점기가 만든 적이 없는 exchangeId 면 거짓을 돌려준다.
func (r *run) tradeOf(id string) (trade, bool) {
	switch i, ok := r.owner[id]; {
	case !ok:
		return trade{}, false
	case i < 0:
		return r.warm[-1-i], true
	default:
		return r.trades[i], true
	}
}

func (r *run) refusedBy(id string, by refusal) bool {
	t, ok := r.tradeOf(id)
	return ok && t.refused == by
}

// sent 는 채점기가 서버에 보낸 환전인지다. 계획에는 있어도 보내지 못한 환전의 exchangeId 는 서버가 알 수 없다.
func (r *run) sent(id string) bool {
	i, ok := r.owner[id]
	return ok && (i < 0 || r.posts[i].state != notSent)
}

func (r *run) entryOf(id string) entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ledger[id]
}

// books 는 두 서비스의 기록을 한 번에 찍은 것이다.
type books struct {
	at      time.Duration // 찍은 시각
	entries map[string]entry
	krwHits map[string]hit
	usdHits map[string]hit
}

func (r *run) books() books {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := books{
		at:      r.now(),
		entries: make(map[string]entry, len(r.ledger)),
		krwHits: make(map[string]hit, len(r.krw.hits)),
		usdHits: make(map[string]hit, len(r.usd.hits)),
	}
	for id, e := range r.ledger {
		b.entries[id] = e
	}
	for id, h := range r.krw.hits {
		b.krwHits[id] = h
	}
	for id, h := range r.usd.hits {
		b.usdHits[id] = h
	}
	return b
}

// ── 기한 ─────────────────────────────────────────────────────────

// marks 는 Verify 가 잰 시각들이다. 채점 구간 시작부터 잰 값이다.
type marks struct {
	crash    bool          // 서버를 강제로 껐다 켠 단계다
	tCrash   time.Duration // 서버를 끄기 직전
	tRestart time.Duration // 두 서버가 모두 다시 준비된 때
	tNormal  time.Duration // 두 서비스를 모두 정상으로 돌린 때
	gaps     []span        // 두 서비스 가운데 하나라도 정상이 아니던 때. 시각순이고 겹치지 않는다
}

// due 는 t 부터 두 서비스가 모두 정상이던 시간을 finishWithin 초와 여유(slack)만큼 쌓은 시각이다.
// 서버를 끄는 순간(tCrash)에 이 기한이 아직 지나지 않았으면, 다시 준비된 때(tRestart)부터 restartWithin 초 뒤로 늘린다.
func (mk marks) due(t time.Duration) time.Duration {
	due := dueBy(t, units(finishWithin)+units(slack), mk.gaps)
	if mk.crash && due > mk.tCrash {
		due = max(due, mk.restartDue())
	}
	return due
}

// restartDue 는 서버를 강제로 껐다 켰을 때 늘어난 기한이다.
func (mk marks) restartDue() time.Duration { return mk.tRestart + units(restartWithin+slack) }

// dueText 는 t 부터 센 기한을 근거 문장에 옮긴다. 어떻게 센 것인지도 덧붙인다.
// 예: 10.200초(정상이 아니던 2.000~5.000초를 빼고 셈), 47.592초(다시 준비된 37.392초부터 셈)
func (mk marks) dueText(t time.Duration) string {
	due := mk.due(t)
	text := check.Secs(due) + "초"
	if mk.crash && due == mk.restartDue() {
		return text + "(다시 준비된 " + check.Secs(mk.tRestart) + "초부터 셈)"
	}
	var skipped []string
	for _, g := range mk.gaps {
		if g.to > t && g.from < due {
			skipped = append(skipped, check.Secs(g.from)+"~"+check.Secs(g.to)+"초")
		}
	}
	if len(skipped) == 0 {
		return text
	}
	return text + "(정상이 아니던 " + strings.Join(skipped, ", ") + "를 빼고 셈)"
}

// dueBy 는 t 부터 "두 서비스가 모두 정상이던 시간"을 need 만큼 쌓은 시각이다.
func dueBy(t, need time.Duration, gaps []span) time.Duration {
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

// troubled 는 두 서비스 가운데 하나라도 정상이 아니던 때다. 끝이 정해지지 않은 것은 정상으로 돌린 때(settledAt)에 끊는다.
func (r *run) troubled(settledAt time.Duration) []span {
	var list []span
	for _, o := range append(append([]outage(nil), r.krw.outages...), r.usd.outages...) {
		if s := (span{o.from, min(o.to, settledAt)}); s.from < s.to {
			list = append(list, s)
		}
	}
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

// dueTimes 는 ACCEPTED 로 답한 환전마다 R2 의 기한을 구한다. posts 와 같은 순서이고, 그 밖의 환전은 0 이다.
// 두 번째 값은 가장 늦은 기한이다.
func (r *run) dueTimes(mk marks) ([]time.Duration, time.Duration) {
	dues := make([]time.Duration, len(r.posts))
	last := time.Duration(0)
	for i, rec := range r.posts {
		if rec.state == accepted {
			dues[i] = mk.due(rec.done)
			last = max(last, dues[i])
		}
	}
	return dues, last
}

// askFrom 은 장부를 찍고 조회를 시작하는 때다. 마지막 기한이 지나고 recordLag 초 뒤다.
// 서버를 강제로 껐다 켠 단계에서는 다시 준비된 뒤의 기한(restartWithin 초와 여유)도 지나야 한다.
// 끝 무렵에 ACCEPTED 로 답한 환전이 없어 늘어난 기한이 하나도 없더라도, 다시 뜬 서버에 그만큼의 시간을 준다.
func askFrom(mk marks, lastDue time.Duration) time.Duration {
	if mk.crash {
		lastDue = max(lastDue, mk.restartDue())
	}
	return lastDue + units(recordLag)
}

// ── 부하가 끝난 뒤 ───────────────────────────────────────────────

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// 1. 4단계부터는 서버를 강제로 껐다 켠다. 외화 계좌 서비스는 아직 느린 상태다.
	mk := marks{crash: r.lv.Params["crash"] == 1}
	if mk.crash {
		mk.tCrash = r.now()
		err := env.CrashApp(ctx)
		mk.tRestart = r.now()
		if ctx.Err() != nil {
			return vs
		}
		if err != nil {
			r.settled.Store(true)
			// 서버가 꺼지기 전에 두 서비스가 받아 둔 요청은 서버가 없어도 처리된다(느림이면 slowDelay 초 뒤).
			// 그것이 장부에 오를 때까지 기다렸다가 센다.
			if wait := mk.tRestart + units(slowDelay+slack) - r.now(); wait > 0 && !r.pause(ctx, wait) {
				return vs
			}
			if n, half := r.unfinished(); n > 0 {
				add(ruleOnTime, "서버를 강제로 껐다 켰더니 다시 준비되지 않았고(%v), %s초가 되도록 ACCEPTED 로 답한 환전 %d건이 끝나지 않았습니다(그 가운데 %d건은 한쪽만 된 채입니다)",
					err, check.Secs(r.now()), n, half)
			} else {
				add("", "서버를 강제로 껐다 켰더니 다시 준비되지 않았습니다(%v)", err)
			}
			return vs
		}
	}

	// 2. 두 서비스를 모두 정상으로 돌린다.
	mk.tNormal = r.now()
	r.settled.Store(true)
	mk.gaps = r.troubled(mk.tNormal)

	// 3. ACCEPTED 로 답한 환전의 기한이 모두 지나고 서버가 기록할 시간도 지난 뒤에 장부를 찍는다.
	dues, lastDue := r.dueTimes(mk)
	if wait := askFrom(mk, lastDue) - r.now(); wait > 0 && !r.pause(ctx, wait) {
		return vs
	}
	led := r.books()
	// 응답을 받지 못한 환전은 언제 시작했을지 모른다. 지금 한쪽만 된 채로 기한이 남은 것이 있으면, 그것도 기한이 지나고
	// 같은 시간이 더 지난 뒤에 보도록 기다렸다가 다시 찍는다.
	if last := r.lastUnsureDue(mk, led); last >= led.at {
		if !r.pause(ctx, last+units(recordLag)-r.now()) {
			return vs
		}
		led = r.books()
	}

	// 4. 장부와 응답 기록으로 확인한다.
	counted := map[string]bool{} // 시작도 하지 않았거나(R2) 한쪽만 됐거나(R3) 조회가 틀려서(R5) 이미 센 환전. 5에서 다시 묻지 않는다
	vs = append(vs, r.judgeHits(led)...)
	vs = append(vs, r.judgeLedger(mk, dues, led, counted)...)
	vs = append(vs, r.judgeAnswers(led, counted)...)

	// 5. 서버에 물어서 장부와 맞춰 본다(R5).
	return append(vs, r.checkLookups(ctx, env, r.pickQuestions(mk, led, counted))...)
}

// unfinished 는 ACCEPTED 로 답한 환전 가운데 끝나지 않은 것의 수와, 그 가운데 한쪽만 된 것의 수다.
func (r *run) unfinished() (n, half int) {
	led := r.books()
	for i, rec := range r.posts {
		if rec.state != accepted {
			continue
		}
		switch res, _ := led.entries[r.trades[i].id].result(); res {
		case untouched:
			n++
		case oneSided:
			n++
			half++
		}
	}
	return n, half
}

// unsureTrades 는 기한(R2)과 R4 를 보지 않는 환전이다. 응답을 받지 못한 것과 준비 구간의 것이다.
func (r *run) unsureTrades() []trade {
	var list []trade
	for i, rec := range r.posts {
		if rec.state == unsure {
			list = append(list, r.trades[i])
		}
	}
	return append(list, r.warm...)
}

// lastUnsureDue 는 언제 시작했는지 모르는 환전 가운데 한쪽만 된 것들의 기한 중 가장 늦은 것이다. 없으면 0 이다.
func (r *run) lastUnsureDue(mk marks, led books) time.Duration {
	last := time.Duration(0)
	for _, t := range r.unsureTrades() {
		if e := led.entries[t.id]; e.halfway() {
			last = max(last, mk.due(e.firstMove()))
		}
	}
	return last
}

// judgeHits 는 두 서비스가 받은 값이 채점기가 보낸 그대로인지 본다(R1).
func (r *run) judgeHits(led books) []problem.Violation {
	var vs []problem.Violation
	for _, side := range []struct {
		b    *bank
		hits map[string]hit
	}{{r.krw, led.krwHits}, {r.usd, led.usdHits}} {
		ids := make([]string, 0, len(side.hits))
		for id, h := range side.hits {
			if !r.sent(id) || !side.b.right(id, h) {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			h := side.hits[id]
			evidence := fmt.Sprintf("%s에 채점기가 보낸 적 없는 exchangeId %q 로 요청을 보냈습니다", side.b.title, check.Clip(id, 60))
			if t, ok := r.tradeOf(id); ok && r.sent(id) {
				evidence = fmt.Sprintf("%s 의 환전을 userId %s, %s %d 로 받았는데, %s에 userId %q, amount %d 로 보냈습니다",
					id, t.user, side.b.field, side.b.amount(t), side.b.title, check.Clip(h.user, 40), h.amount)
			}
			vs = append(vs, problem.Violation{Rule: ruleFormat, Evidence: evidence})
		}
	}
	return vs
}

// judgeLedger 는 환전마다 장부에 적힌 끝을 본다(R2, R3, R4). led 는 dues 의 기한이 모두 지난 뒤에 찍은 것이다.
// 끝나지 않은 환전(시작도 하지 않았거나 한쪽만 된 것)은 counted 에 적는다.
func (r *run) judgeLedger(mk marks, dues []time.Duration, led books, counted map[string]bool) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}
	for i, rec := range r.posts {
		if rec.state != accepted {
			continue
		}
		id := r.trades[i].id
		e := led.entries[id]
		res, ended := e.result()
		switch {
		case res == untouched:
			counted[id] = true
			add(ruleOnTime, "%s 의 환전에 %s초에 ACCEPTED 로 답했는데, 기한 %s가 지나 %s초가 되도록 두 계좌 서비스에 아무 기록이 없습니다",
				id, check.Secs(rec.done), mk.dueText(rec.done), check.Secs(led.at))
		case res == oneSided:
			counted[id] = true
			add(ruleWhole, "%s 의 환전에 %s초에 ACCEPTED 로 답했는데, 기한 %s가 지나 %s초가 되도록 한쪽만 된 채입니다(%s)",
				id, check.Secs(rec.done), mk.dueText(rec.done), check.Secs(led.at), e.story())
		case ended > dues[i]:
			add(ruleOnTime, "%s 의 환전에 %s초에 ACCEPTED 로 답했는데, 기한 %s를 넘겨 %s초에 끝났습니다(%s)",
				id, check.Secs(rec.done), mk.dueText(rec.done), check.Secs(ended), e.story())
		}
		if res == neither && e.cancelled.ok && !e.usdRejected.ok {
			add(ruleReturn, "%s 의 원화를 %s초에 돌려줬는데, 외화 계좌 서비스는 이 환전을 거절한 적이 없습니다",
				id, check.Secs(e.cancelled.at))
		}
	}
	for _, t := range r.unsureTrades() {
		e := led.entries[t.id]
		if !e.halfway() {
			continue
		}
		if led.at <= mk.due(e.firstMove()) {
			continue // 장부를 찍기 얼마 전에야 시작했다. 아직 틀렸다고 할 수 없다
		}
		counted[t.id] = true
		began := e.withdrawn
		if !began.ok || (e.deposited.ok && e.deposited.at < began.at) {
			began = e.deposited
		}
		add(ruleWhole, "%s 의 환전은 %s 돈이 처음 움직였는데, 기한 %s가 지나 %s초가 되도록 한쪽만 된 채입니다(%s)",
			t.id, when(began.at), mk.dueText(e.firstMove()), check.Secs(led.at), e.story())
	}
	return vs
}

// judgeAnswers 는 부하 중의 조회에 한 답들을 서로, 그리고 마지막 장부와 견준다(R1, R5).
// 환전 하나는 R5 로 한 번만 센다. R5 로 센 환전은 counted 에 적는다.
func (r *run) judgeAnswers(led books, counted map[string]bool) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}
	told := map[int32]bool{} // R5 로 센 환전
	for i, lk := range r.looks {
		if lk.counted {
			told[r.steps[i].trade] = true
		}
	}

	ended := map[int32][]lookedUp{} // DONE 이나 FAILED 로 답한 조회들
	for i, lk := range r.looks {
		if lk.said == saidNothing || lk.counted {
			continue
		}
		j := r.steps[i].trade
		id, rec := r.trades[j].id, r.posts[j]
		if lk.said == saidMissing && rec.state == accepted && rec.done < lk.span.Sent {
			add(ruleFormat, "%s 의 환전에 %s초에 ACCEPTED 로 답했는데, %s초에 보낸 GET /exchanges/%s 에 상태 404 로 답했습니다",
				id, check.Secs(rec.done), check.Secs(lk.span.Sent), id)
			continue
		}
		for _, before := range ended[j] {
			if !told[j] && before.said != lk.said && before.span.Before(lk.span) {
				told[j] = true
				add(ruleTruth, "GET /exchanges/%s 에 %s초에 %s 답했는데, %s초에 보낸 조회에는 %s 답했습니다",
					id, check.Secs(before.span.Done), before.said.text(), check.Secs(lk.span.Sent), lk.said.text())
			}
		}
		if lk.said.ended() {
			ended[j] = append(ended[j], lk)
		}
	}

	for i, lk := range r.looks {
		j := r.steps[i].trade
		if lk.said != saidFailed || told[j] {
			continue
		}
		id := r.trades[j].id
		if e := led.entries[id]; e.answer() == saidDone {
			told[j] = true
			add(ruleTruth, "GET /exchanges/%s 에 %s초에 FAILED 로 답했는데, %s", id, check.Secs(lk.span.Done), e.story())
		}
	}
	for j := range told {
		counted[r.trades[j].id] = true
	}
	return vs
}

// question 은 부하가 끝난 뒤 물어볼 환전 하나다. 장부에서 끝난 것이라 서버가 해야 하는 답(entry.answer)이 정해져 있다.
type question struct {
	id       string
	entry    entry
	accepted bool // ACCEPTED 로 답한 환전이다
}

// pickQuestions 는 조회할 환전을 고른다. 장부에서 끝난 것 가운데, 기한이 지나고 recordLag 초도 지난 것만 묻는다.
// ACCEPTED 로 답한 환전은 묻기 시작하는 때(askFrom)에 이미 모두 그렇다. 언제 시작했는지 모르는 환전은 어느 서비스에든
// 처음 적힌 때부터 센다.
func (r *run) pickQuestions(mk marks, led books, counted map[string]bool) []question {
	var sure, maybe []question
	for i, rec := range r.posts {
		id := r.trades[i].id
		if e := led.entries[id]; rec.state == accepted && e.answer() != saidNothing && !counted[id] {
			sure = append(sure, question{id: id, entry: e, accepted: true})
		}
	}
	for _, t := range r.unsureTrades() {
		e := led.entries[t.id]
		if e.answer() != saidNothing && !counted[t.id] && mk.due(e.firstMark())+units(recordLag) <= led.at {
			maybe = append(maybe, question{id: t.id, entry: e})
		}
	}
	return append(r.sample(sure, maxAcceptedChecks), r.sample(maybe, maxUnsureChecks)...)
}

// sample 은 너무 많으면 limit 개만 고른다. 같은 씨앗이면 같은 것을 고른다.
func (r *run) sample(list []question, limit int) []question {
	if len(list) <= limit {
		return list
	}
	r.rng.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
	return list[:limit]
}

// checkLookups 는 끝난 환전들을 GET /exchanges/{exchangeId} 로 물어 장부와 맞춰 본다.
// 답이 다르면 잠깐씩 쉬며 다시 묻고, 끝까지 다를 때만 위반이다.
func (r *run) checkLookups(ctx context.Context, env problem.Env, qs []question) []problem.Violation {
	type got struct {
		reply check.Reply
		said  said
	}
	answers := make([]got, len(qs))
	pending := make([]int, len(qs))
	for i := range qs {
		pending[i] = i
	}
	began := r.now()
	rounds, lastAsk := 0, began // 물은 횟수와, 마지막으로 묻기 시작한 시각. 근거 문장에 쓴다
	stop := time.Duration(0)
	for len(pending) > 0 && ctx.Err() == nil {
		reqs := make([]problem.Request, len(pending))
		for k, i := range pending {
			reqs[k] = problem.Request{Instance: -1, Path: "/exchanges/" + qs[i].id}
		}
		rounds++
		lastAsk = r.now()
		for k, rep := range check.Ask(ctx, env, reqs, func(k int, resp problem.Response) check.Reply {
			s, ok := readSaid(resp)
			answers[pending[k]].said = s
			if !ok {
				return check.Broken
			}
			return check.Read
		}) {
			answers[pending[k]].reply = rep
		}
		var again []int
		for _, i := range pending {
			if answers[i].reply == check.Read && answers[i].said != qs[i].entry.answer() {
				again = append(again, i)
			}
		}
		pending = again
		if rounds == 1 {
			stop = r.now() + units(recheckFor)
		}
		if len(pending) == 0 || r.now()+units(recheckPause) > stop || !r.pause(ctx, units(recheckPause)) {
			break
		}
	}
	if ctx.Err() != nil {
		return nil
	}

	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}
	asked := ""
	if rounds > 1 {
		asked = fmt.Sprintf("(%s초에 걸쳐 %d번 물은 마지막 답입니다)", check.Secs(lastAsk-began), rounds)
	}
	for i, a := range answers {
		q := qs[i]
		switch {
		case a.reply == check.NoReply:
			add("", "GET /exchanges/%s", q.id)
		case a.reply == check.Broken:
			add(ruleFormat, "GET /exchanges/%s 가 설계서대로 답하지 않았습니다(상태 200 과 status 가 있어야 합니다)", q.id)
		case a.said == q.entry.answer():
		case a.said == saidMissing && q.accepted:
			add(ruleFormat, "ACCEPTED 로 답한 환전인데 GET /exchanges/%s 에 상태 404 로 답했습니다%s", q.id, asked)
		default:
			add(ruleTruth, "GET /exchanges/%s 에 %s 답했는데, %s%s", q.id, a.said.text(), q.entry.story(), asked)
		}
	}
	return vs
}
