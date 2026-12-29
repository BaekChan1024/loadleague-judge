// Package coupon 은 선착순 쿠폰 문제(001-coupon)의 채점 내용이다.
//
// 사람들이 한꺼번에 발급 버튼을 누른다. 누르는 사람은 수량보다 많고, 열에 하나쯤은 한 번 더 누른다.
// 서버는 두 대이고 요청은 번갈아 들어간다. 그래서 서버 한 대의 메모리만 보고 판단하면 규칙이 깨진다.
//
// 규칙은 두 가지 방법으로 확인한다.
//   - 응답 기록: 누구에게 언제 무엇이라고 답했는지를 요청마다 적어 두고, 부하가 끝난 뒤 한꺼번에 본다.
//   - 서버 상태: 부하가 끝난 뒤, 그리고 서버를 껐다 켠 뒤에 조회 API 로 물어본다.
package coupon

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sort"
	"time"

	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat   = "R1"
	ruleQuantity = "R2"
	ruleOnce     = "R3"
	ruleTruth    = "R4"
	ruleSoldOut  = "R5"
)

const (
	saleEvent   = "sale"   // 채점하는 이벤트
	warmupEvent = "warmup" // 준비 구간에서만 쓰는 이벤트. 채점하는 이벤트의 수량을 건드리지 않는다
)

// 상태 확인에서 한 사람씩 물어보는 수의 한도. 넘으면 그만큼만 골라서 본다.
const (
	maxHolderChecks  = 3000
	maxSoldOutChecks = 500
)

type coupon struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("001-coupon/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		users, quantity := lv.Params["users"], lv.Params["quantity"]
		if quantity < 1 || quantity >= users || users > lv.Requests()-lv.Burst/doubleTapEvery {
			panic(fmt.Sprintf("001-coupon %d단계: 0 < quantity < users <= 요청 수 - 연달아 누르는 수 이어야 한다", lv.Level))
		}
	}
	problem.Register(&coupon{meta: m})
}

func (c *coupon) Meta() problem.Meta { return c.meta }

func (c *coupon) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	presses := planPresses(lv.Requests(), lv.Params["users"], lv.Burst, lv.Rate, rng)
	r := &run{
		quantity:       lv.Params["quantity"],
		warmupQuantity: max(1, lv.Rate*lv.WarmupSec/3),
		burst:          lv.Burst,
		rng:            rng,
		records:        make([]record, len(presses)),
	}
	for i, u := range presses {
		r.records[i].user = u
	}
	return r
}

// doubleTapEvery 는 몰리는 구간에서 몇 번째마다 "연달아 두 번 누르기"를 넣는지다.
// 그 자리의 요청은 바로 앞 사람이 한 번 더 누른 것이고, 앞 요청과 같은 시각에 다른 서버로 나간다.
const doubleTapEvery = 10

func isDoubleTap(i, burst int) bool { return i < burst && i%doubleTapEvery == doubleTapEvery-1 }

// planPresses 는 누가 어떤 순서로 누르는지를 정한다. 값은 사람 번호다.
// 모든 사람이 한 번씩 누르고, 남는 자리는 이미 누른 사람이 다시 누르는 것으로 채운다.
//
// 앞의 burst 자리는 몰리는 구간이다. 이 안에서는 열 번에 한 번, 바로 앞 사람이 연달아 한 번 더 누른다.
// 그 뒤에 다시 누르는 사람은 적어도 gap 자리(= 1초) 전에 누른 사람 가운데서 고른다.
func planPresses(total, users, burst, gap int, rng *rand.Rand) []int32 {
	order := rng.Perm(users)
	seq := make([]int32, 0, total)
	nextNew := 0
	for i := 0; i < total; i++ {
		newLeft := users - nextNew
		slotsLeft := total - i
		repeatOf := -1 // 다시 누르는 것이라면, 앞의 몇 번째 자리까지에서 고를지
		switch {
		case isDoubleTap(i, burst):
			seq = append(seq, seq[i-1])
			continue
		case newLeft == slotsLeft: // 남은 자리를 모두 새 사람으로 채워야 한다
		case newLeft == 0:
			repeatOf = max(i-gap, 0)
		case i < burst:
		case i-gap >= 0 && rng.IntN(slotsLeft) < slotsLeft-newLeft:
			repeatOf = i - gap
		}
		if repeatOf < 0 {
			seq = append(seq, int32(order[nextNew]))
			nextNew++
			continue
		}
		seq = append(seq, seq[rng.IntN(repeatOf+1)])
	}
	return seq
}

type result uint8

const (
	noAnswer result = iota // 응답을 받지 못했거나 형식이 틀렸다
	issued
	alreadyIssued
	soldOut
)

func (r result) String() string {
	switch r {
	case issued:
		return "ISSUED"
	case alreadyIssued:
		return "ALREADY_ISSUED"
	case soldOut:
		return "SOLD_OUT"
	}
	return "(응답 없음)"
}

// record 는 발급 요청 하나의 기록이다. 시각은 채점 구간 시작부터 잰 값이다.
type record struct {
	user   int32
	result result
	sentAt time.Duration
	doneAt time.Duration
}

type run struct {
	quantity       int
	warmupQuantity int
	burst          int
	rng            *rand.Rand
	records        []record // 요청 순서대로. Classify 가 자기 자리만 쓰므로 잠그지 않는다
}

func userID(n int32) string { return fmt.Sprintf("u-%06d", n) }

func issueRequest(event, user string, seq int) problem.Request {
	return problem.Request{
		Instance:    -1,
		Method:      "POST",
		Path:        "/events/" + event + "/coupons",
		Body:        []byte(`{"userId":"` + user + `"}`),
		ContentType: "application/json",
		Data:        seq,
	}
}

func (r *run) Setup(ctx context.Context, env problem.Env) error {
	for _, ev := range []struct {
		id       string
		quantity int
	}{{saleEvent, r.quantity}, {warmupEvent, r.warmupQuantity}} {
		resp := env.Do(ctx, problem.Request{
			Instance:    0,
			Method:      "PUT",
			Path:        "/events/" + ev.id,
			Body:        []byte(fmt.Sprintf(`{"quantity":%d}`, ev.quantity)),
			ContentType: "application/json",
		})
		if resp.Err != nil {
			return fmt.Errorf("PUT /events/%s 에 응답이 없습니다", ev.id)
		}
		if resp.Status/100 != 2 {
			return fmt.Errorf("PUT /events/%s 에 상태 %d 로 답했습니다(2xx 여야 합니다)", ev.id, resp.Status)
		}
	}
	return nil
}

func (r *run) Warmup(i int) problem.Request {
	return issueRequest(warmupEvent, fmt.Sprintf("w-%06d", i), -1)
}

func (r *run) Next(i int) problem.Request {
	return issueRequest(saleEvent, userID(r.records[i].user), i)
}

// Together 는 연달아 두 번 누른 요청을 앞 요청과 같은 시각에 보내게 한다.
func (r *run) Together(i int) bool { return isDoubleTap(i, r.burst) }

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	if resp.Status >= 500 {
		return problem.Fail()
	}
	rec := &r.records[req.Data.(int)]
	var body struct {
		Result string `json:"result"`
	}
	_ = json.Unmarshal(resp.Body, &body)
	var res result
	switch body.Result {
	case "ISSUED":
		res = issued
	case "ALREADY_ISSUED":
		res = alreadyIssued
	case "SOLD_OUT":
		res = soldOut
	}
	if resp.Status != 200 || res == noAnswer {
		return problem.Break(ruleFormat, fmt.Sprintf(
			"%s 의 발급 요청에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 result 가 있어야 합니다)",
			userID(rec.user), resp.Status, clip(string(resp.Body), 60)))
	}
	rec.result, rec.sentAt, rec.doneAt = res, resp.SentAt, resp.DoneAt
	return problem.Pass()
}

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// ── 응답 기록으로 확인 ──────────────────────────────────────────
	byUser := map[int32][]int{}
	soldOutAnswers := 0
	firstSoldOut := -1 // 가장 먼저 끝난 SOLD_OUT 응답
	for i, rec := range r.records {
		byUser[rec.user] = append(byUser[rec.user], i)
		if rec.result == soldOut {
			soldOutAnswers++
			if firstSoldOut < 0 || rec.doneAt < r.records[firstSoldOut].doneAt {
				firstSoldOut = i
			}
		}
	}

	var holders []int32     // ISSUED 로 답한 사람
	var soldOutOnly []int32 // 모든 요청에 SOLD_OUT 으로만 답한 사람
	users := make([]int32, 0, len(byUser))
	for u := range byUser {
		users = append(users, u)
	}
	sort.Slice(users, func(i, j int) bool { return users[i] < users[j] })
	for _, u := range users {
		idx := byUser[u]
		issuedAt, counts := -1, map[result]int{}
		for _, i := range idx {
			rec := r.records[i]
			counts[rec.result]++
			if rec.result != issued {
				continue
			}
			if issuedAt >= 0 {
				add(ruleOnce, "%s 에게 ISSUED 로 두 번 답했습니다(%s초와 %s초에 보낸 요청)",
					userID(u), secs(r.records[issuedAt].sentAt), secs(rec.sentAt))
				continue
			}
			issuedAt = i
		}
		switch {
		case issuedAt >= 0:
			holders = append(holders, u)
			// ISSUED 응답을 받은 뒤에 다시 보낸 요청에는 ALREADY_ISSUED 로 답해야 한다.
			first := r.records[issuedAt]
			for _, i := range idx {
				rec := r.records[i]
				if rec.sentAt > first.doneAt && rec.result == soldOut {
					add(ruleOnce, "%s 는 %s초에 ISSUED 를 받았는데, %s초에 다시 요청하니 SOLD_OUT 으로 답했습니다",
						userID(u), secs(first.doneAt), secs(rec.sentAt))
				}
				// 발급 요청을 보내기도 전에 "이미 받았다"는 답이 나갔다면 그 답은 사실이 아니었다.
				if rec.result == alreadyIssued && rec.doneAt < first.sentAt {
					add(ruleTruth, "%s 에게 %s초에 ALREADY_ISSUED 로 답했는데, 발급은 그 뒤 %s초에 보낸 요청에서 됐습니다",
						userID(u), secs(rec.doneAt), secs(first.sentAt))
				}
			}
		case counts[alreadyIssued] > 0 && counts[noAnswer] == 0:
			add(ruleTruth, "%s 에게 ISSUED 로 답한 적이 없는데 ALREADY_ISSUED 로 답했습니다", userID(u))
		case counts[soldOut] == len(idx):
			soldOutOnly = append(soldOutOnly, u)
		}
	}
	if len(holders) > r.quantity {
		add(ruleQuantity, "수량은 %d장인데 ISSUED 로 답한 사람이 %d명입니다", r.quantity, len(holders))
	}
	// SOLD_OUT 으로 답한 뒤에 받은 요청을 발급했다면, SOLD_OUT 으로 답할 때 수량이 남아 있었던 것이다.
	if firstSoldOut >= 0 {
		so := r.records[firstSoldOut]
		for _, rec := range r.records {
			if rec.result == issued && rec.sentAt > so.doneAt {
				add(ruleSoldOut, "%s초에 %s 에게 SOLD_OUT 으로 답했는데, 그 뒤 %s초에 요청한 %s 에게 ISSUED 로 답했습니다",
					secs(so.doneAt), userID(so.user), secs(rec.sentAt), userID(rec.user))
			}
		}
	}

	// ── 서버에 물어서 확인 ──────────────────────────────────────────
	holders = r.sample(holders, maxHolderChecks)
	soldOutOnly = r.sample(soldOutOnly, maxSoldOutChecks)

	before, state := eventIssued(ctx, env)
	if ctx.Err() != nil {
		return vs
	}
	ok := state == answerYes
	switch state {
	case answerNone:
		add("", "GET /events/%s", saleEvent)
	case answerBroken:
		add(ruleFormat, "GET /events/%s 가 설계서대로 답하지 않았습니다(상태 200 과 issued 가 있어야 합니다)", saleEvent)
	default:
		if before > r.quantity {
			add(ruleQuantity, "수량은 %d장인데 GET /events/%s 의 issued 가 %d 입니다", r.quantity, saleEvent, before)
		}
		if soldOutAnswers > 0 && before < r.quantity {
			add(ruleSoldOut, "수량 %d장 가운데 %d장만 발급됐는데 SOLD_OUT 으로 %d번 답했습니다", r.quantity, before, soldOutAnswers)
		}
	}
	for i, has := range holding(ctx, env, holders) {
		switch has {
		case answerNo:
			add(ruleTruth, "%s 에게 ISSUED 로 답했는데 쿠폰이 없습니다", userID(holders[i]))
		case answerBroken:
			add(ruleFormat, "GET /events/%s/coupons/%s 가 설계서대로 답하지 않았습니다", saleEvent, userID(holders[i]))
		case answerNone:
			add("", "GET /events/%s/coupons/%s", saleEvent, userID(holders[i]))
		}
	}
	for i, has := range holding(ctx, env, soldOutOnly) {
		switch has {
		case answerYes:
			add(ruleTruth, "%s 에게 SOLD_OUT 으로만 답했는데 쿠폰이 있습니다", userID(soldOutOnly[i]))
		case answerNone:
			add("", "GET /events/%s/coupons/%s", saleEvent, userID(soldOutOnly[i]))
		}
	}
	if ctx.Err() != nil {
		return vs
	}

	// ── 서버를 껐다 켠 뒤에 다시 확인 ───────────────────────────────
	if err := env.RestartApp(ctx); err != nil {
		if ctx.Err() == nil {
			add(ruleTruth, "서버를 껐다 켰더니 다시 준비되지 않아 쿠폰이 남아 있는지 확인하지 못했습니다(%v)", err)
		}
		return vs
	}
	if after, state := eventIssued(ctx, env); ok && state == answerYes && after != before {
		add(ruleTruth, "서버를 껐다 켜니 GET /events/%s 의 issued 가 %d 에서 %d 로 바뀌었습니다", saleEvent, before, after)
	}
	for i, has := range holding(ctx, env, holders) {
		switch has {
		case answerNo:
			add(ruleTruth, "%s 에게 ISSUED 로 답했는데, 서버를 껐다 켠 뒤에는 쿠폰이 없습니다", userID(holders[i]))
		case answerNone:
			add("", "GET /events/%s/coupons/%s (서버를 껐다 켠 뒤)", saleEvent, userID(holders[i]))
		}
	}
	return vs
}

// sample 은 사람이 너무 많으면 limit 명만 고른다. 같은 씨앗이면 같은 사람을 고른다.
func (r *run) sample(users []int32, limit int) []int32 {
	if len(users) <= limit {
		return users
	}
	r.rng.Shuffle(len(users), func(i, j int) { users[i], users[j] = users[j], users[i] })
	return users[:limit]
}

type answer uint8

const (
	answerNone   answer = iota // 응답이 없거나 5xx 였다. 규칙 위반이 아니라 확인하지 못한 것이다
	answerBroken               // 답은 했지만 형식이 틀렸다
	answerYes
	answerNo
)

// 부하가 막 끝났을 때는 서버가 밀린 요청을 아직 처리하고 있을 수 있다. 확인 요청에 답이 없으면
// 잠깐 기다렸다가 답이 없던 것만 다시 묻는다.
const verifyRounds = 3

var verifyPause = 2 * time.Second

// ask 는 조회 요청들을 보내고, 응답마다 read 로 뜻을 읽는다. 답이 없던 요청은 몇 번 더 묻는다.
func ask(ctx context.Context, env problem.Env, reqs []problem.Request, read func(i int, body []byte) answer) []answer {
	out := make([]answer, len(reqs))
	pending := make([]int, len(reqs))
	for i := range reqs {
		pending[i] = i
	}
	for round := 0; round < verifyRounds && len(pending) > 0 && ctx.Err() == nil; round++ {
		if round > 0 {
			select {
			case <-time.After(verifyPause):
			case <-ctx.Done():
				return out
			}
		}
		batch := make([]problem.Request, len(pending))
		for j, i := range pending {
			batch[j] = reqs[i]
		}
		var again []int
		for j, resp := range env.DoAll(ctx, batch) {
			i := pending[j]
			switch {
			case resp.Err != nil || resp.Status >= 500:
				again = append(again, i)
			case resp.Status != 200:
				out[i] = answerBroken
			default:
				out[i] = read(i, resp.Body)
			}
		}
		pending = again
	}
	return out
}

// eventIssued 는 이벤트의 발급 수를 서버에 물어본다.
func eventIssued(ctx context.Context, env problem.Env) (int, answer) {
	n := 0
	state := ask(ctx, env, []problem.Request{{Instance: -1, Path: "/events/" + saleEvent}}, func(_ int, raw []byte) answer {
		var body struct {
			Issued *int `json:"issued"`
		}
		if json.Unmarshal(raw, &body) != nil || body.Issued == nil {
			return answerBroken
		}
		n = *body.Issued
		return answerYes
	})[0]
	return n, state
}

// holding 은 사람마다 쿠폰을 갖고 있는지 서버에 물어본다.
func holding(ctx context.Context, env problem.Env, users []int32) []answer {
	reqs := make([]problem.Request, len(users))
	for i, u := range users {
		reqs[i] = problem.Request{Instance: -1, Path: "/events/" + saleEvent + "/coupons/" + userID(u)}
	}
	return ask(ctx, env, reqs, func(_ int, raw []byte) answer {
		var body struct {
			Issued *bool `json:"issued"`
		}
		switch {
		case json.Unmarshal(raw, &body) != nil || body.Issued == nil:
			return answerBroken
		case *body.Issued:
			return answerYes
		}
		return answerNo
	})
}

func secs(d time.Duration) string { return fmt.Sprintf("%.3f", d.Seconds()) }

func clip(s string, n int) string {
	rs := []rune(s)
	if len(rs) <= n {
		return s
	}
	return string(rs[:n]) + "…"
}
