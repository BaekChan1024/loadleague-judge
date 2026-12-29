// Package payment 은 다시 보낸 결제 문제(002-payment-retry)의 채점 내용이다.
//
// 결제 요청에는 Idempotency-Key 가 붙는다. 결제 열 건 가운데 두 건쯤은 같은 키로 한 번 더 보낸다.
// 같은 순간에 두 서버로 하나씩 보내기도 하고, 1초쯤 뒤에 같은 내용으로, 또는 금액만 바꿔서 보내기도 한다.
// 계좌 대부분은 잔액이 넉넉하고, 일부는 결제 몇 건만 감당할 잔액만 있다.
//
// 규칙은 두 가지 방법으로 확인한다.
//   - 응답 기록: 키마다 어떤 요청에 언제 무엇이라고 답했는지를 적어 두고, 부하가 끝난 뒤 한꺼번에 본다.
//   - 서버 상태: 부하가 끝난 뒤 계좌의 잔액과 결제 수를 물어보고, 서버를 껐다 켠 뒤에 몇몇 키를 다시 보낸다.
package payment

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"

	"loadleague/internal/check"
	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat = "R1"
	ruleOnce   = "R2"
	ruleBusy   = "R3"
	ruleReuse  = "R4"
	ruleMoney  = "R5"
)

const (
	richBalance    = 10_000_000 // 넉넉한 계좌의 처음 잔액
	tightAmount    = 1000       // 빠듯한 계좌로 보내는 결제의 금액
	minAmount      = 100        // 넉넉한 계좌로 보내는 결제의 금액 범위
	maxAmount      = 5000
	warmupAccounts = 20 // 준비 구간에서만 쓰는 계좌 수
	warmupAmount   = 100
)

// 상태 확인에서 묻는 수의 한도. 넘으면 그만큼만 골라서 본다.
const (
	maxAccountChecks = 3000 // 부하가 끝난 뒤 조회하는 계좌(빠듯한 계좌는 모두 본다)
	maxReplays       = 200  // 서버를 껐다 켠 뒤 다시 보내는 키
	maxDeclineReplay = 50   // 그 가운데 DECLINED 를 받은 키를 먼저 넣는 수
	maxRechecks      = 300  // 서버를 껐다 켠 뒤 다시 조회하는 계좌
)

type payment struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("002-payment-retry/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		n := lv.Params["accounts"]
		if n < minTight*2 || lv.Burst != 0 || tightIntents(n)*3 > lv.Requests() {
			panic(fmt.Sprintf("002-payment-retry %d단계: accounts 가 너무 적거나 요청 수에 비해 너무 많다(burst 는 쓰지 않는다)", lv.Level))
		}
	}
	problem.Register(&payment{meta: m})
}

func (p *payment) Meta() problem.Meta { return p.meta }

func (p *payment) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	r := &run{rng: rng}
	r.accounts, r.intents, r.slots = planRun(lv.Requests(), lv.Params["accounts"], lv.Rate, rng)
	r.attempts = make([]attempt, len(r.slots))
	return r
}

// kind 는 결제 하나를 어떻게 보내는지다.
type kind uint8

const (
	once    kind = iota // 한 번만 보낸다
	twin                // 바로 다음 차례에 같은 순간으로, 다른 서버로 한 번 더 보낸다
	again               // 1초쯤 뒤에 같은 내용으로 한 번 더 보낸다
	changed             // 1초쯤 뒤에 금액만 바꿔서 한 번 더 보낸다
)

type account struct {
	balance int64 // 처음 잔액
	k       int   // 빠듯한 계좌면 잔액으로 감당할 수 있는 결제 수. 넉넉한 계좌는 0
}

func (a account) tight() bool { return a.k > 0 }

// intent 는 결제 하나다. 키 하나에 요청이 한두 번 나간다.
type intent struct {
	key     string
	account int32
	amount  int64
	other   int64 // changed 일 때 두 번째 요청의 금액
	kind    kind
	slots   [2]int32 // 요청이 나가는 차례. 두 번째가 없으면 -1
}

// amountOf 는 j번째(0 또는 1) 요청의 금액이다.
func (it *intent) amountOf(j int) int64 {
	if j == 1 && it.kind == changed {
		return it.other
	}
	return it.amount
}

// sameContent 는 두 요청의 내용이 같은지다. 금액을 바꿔서 보낸 것만 다르다.
func (it *intent) sameContent() bool { return it.kind != changed }

// 빠듯한 계좌의 수는 계좌의 5%, 적어도 minTight 개다. 계좌마다 감당할 수 있는 결제보다 extraTight 건 더 보낸다.
const (
	minTight   = 3
	extraTight = 3
	maxTightK  = 4
)

func tightCount(accounts int) int { return max(minTight, accounts*5/100) }

// tightIntents 는 빠듯한 계좌로 보내는 결제 수의 최댓값이다.
func tightIntents(accounts int) int { return tightCount(accounts) * (maxTightK + extraTight) }

// planRun 은 계좌와 결제, 그리고 차례마다 어떤 결제의 요청이 나가는지를 정한다. slots[i] 는 결제 번호다.
//
// 빈 차례마다 새 결제를 하나 놓는다. 열에 둘은 다시 보내는 결제이고, 다시 보내는 요청은
// 바로 다음 차례(twin)나 rate 차례 뒤(약 1초 뒤)에 놓는다. 그 차례가 차 있으면 가까운 빈 차례로 민다.
func planRun(total, nAccounts, rate int, rng *rand.Rand) ([]account, []intent, []int32) {
	accounts := make([]account, nAccounts)
	for i := range accounts {
		accounts[i].balance = richBalance
	}
	order := rng.Perm(nAccounts)
	nTight := tightCount(nAccounts)
	var tightPool []int32 // 빠듯한 계좌로 보낼 결제들의 계좌 번호
	for _, a := range order[:nTight] {
		k := 2 + rng.IntN(maxTightK-1)
		accounts[a] = account{balance: int64(k * tightAmount), k: k}
		for range k + extraTight {
			tightPool = append(tightPool, int32(a))
		}
	}
	rng.Shuffle(len(tightPool), func(i, j int) { tightPool[i], tightPool[j] = tightPool[j], tightPool[i] })
	rich := order[nTight:]

	slots := make([]int32, total)
	for i := range slots {
		slots[i] = -1
	}
	var intents []intent
	ahead := 0           // 지금 차례 뒤에 이미 채워 둔 차례 수
	margin := total / 10 // 빠듯한 계좌의 결제는 끝나기 조금 전까지 모두 놓는다
	for i := 0; i < total; i++ {
		if slots[i] >= 0 {
			ahead--
			continue
		}
		it := intent{key: newKey(rng), slots: [2]int32{int32(i), -1}}
		tight := false
		if n := len(tightPool); n > 0 {
			room := max(total-i-ahead-margin, 1) // 남은 빈 차례
			// 빈 차례 여섯에 결제가 다섯쯤 놓인다.
			tight = n*6 >= room*5 || rng.IntN(room*5) < n*6
		}
		if tight {
			it.account, tightPool = tightPool[len(tightPool)-1], tightPool[:len(tightPool)-1]
			it.amount = tightAmount
		} else {
			it.account = int32(rich[rng.IntN(len(rich))])
			it.amount = int64(minAmount + rng.IntN(maxAmount-minAmount+1))
		}
		if rng.IntN(10) < 2 {
			if tight {
				it.kind = kind(1 + rng.IntN(2)) // 빠듯한 계좌로는 금액을 바꿔 보내지 않는다
			} else {
				it.kind = kind(1 + rng.IntN(3))
			}
		}
		x := int32(len(intents))
		slots[i] = x
		switch it.kind {
		case twin:
			if i+1 < total && slots[i+1] < 0 {
				it.slots[1] = int32(i + 1)
			}
		case again, changed:
			j := i + rate
			for j < total && slots[j] >= 0 {
				j++
			}
			if j < total {
				it.slots[1] = int32(j)
			}
			if it.kind == changed {
				it.other = it.amount + int64(1+rng.IntN(500))
			}
		}
		if it.slots[1] < 0 {
			it.kind, it.other = once, 0
		} else {
			slots[it.slots[1]] = x
			ahead++
		}
		intents = append(intents, it)
	}
	return accounts, intents, slots
}

// newKey 는 UUID 모양의 키를 만든다.
func newKey(rng *rand.Rand) string {
	a, b := rng.Uint64(), rng.Uint64()
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		a>>32, (a>>16)&0xffff, a&0x0fff|0x4000, (b>>48)&0x3fff|0x8000, b&0xffffffffffff)
}

func warmupKey(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012x", i) }

func accountID(n int32) string { return fmt.Sprintf("a-%06d", n) }

func warmupAccountID(n int) string { return fmt.Sprintf("w-%04d", n) }

// outcome 은 결제 요청 하나에 받은 답이다.
type outcome uint8

const (
	notSent    outcome = iota // 채점기가 보내지 못했다. 서버는 받은 적이 없다
	unknown                   // 답을 받지 못했다(시간 초과, 연결 끊김, 5xx, 형식이 틀린 답). 처리됐는지 알 수 없다
	approved                  // 200 APPROVED
	declined                  // 200 DECLINED
	inProgress                // 409 IN_PROGRESS
	keyReused                 // 422 KEY_REUSED
)

func (o outcome) final() bool { return o == approved || o == declined }

// attempt 는 결제 요청 하나의 기록이다. 차례마다 하나씩, Classify 와 Missed 가 자기 자리만 쓴다.
type attempt struct {
	outcome   outcome
	paymentID string
	span      check.Span
}

func (a *attempt) describe() string {
	switch a.outcome {
	case approved:
		return fmt.Sprintf("APPROVED(paymentId %q)", check.Clip(a.paymentID, 40))
	case declined:
		return "DECLINED"
	case inProgress:
		return "409 IN_PROGRESS"
	case keyReused:
		return "422 KEY_REUSED"
	case notSent:
		return "(보내지 못함)"
	}
	return "(응답 없음)"
}

type run struct {
	rng      *rand.Rand
	accounts []account
	intents  []intent
	slots    []int32
	attempts []attempt // 차례 순서대로

	noKeyStatus int    // Setup 에서 키 없이 보낸 결제의 응답 상태
	noKeyBody   string // 그 응답 본문
}

func payRequest(key, accountID string, amount int64, instance int, data any) problem.Request {
	req := problem.Request{
		Instance:    instance,
		Method:      "POST",
		Path:        "/payments",
		Body:        []byte(fmt.Sprintf(`{"accountId":%q,"amount":%d}`, accountID, amount)),
		ContentType: "application/json",
		Data:        data,
	}
	if key != "" {
		req.Header = map[string]string{"Idempotency-Key": key}
	}
	return req
}

func (r *run) Setup(ctx context.Context, env problem.Env) error {
	var reqs []problem.Request
	var names []string
	put := func(id string, balance int64) {
		names = append(names, id)
		reqs = append(reqs, problem.Request{
			Instance:    -1,
			Method:      "PUT",
			Path:        "/accounts/" + id,
			Body:        []byte(fmt.Sprintf(`{"balance":%d}`, balance)),
			ContentType: "application/json",
		})
	}
	for i, a := range r.accounts {
		put(accountID(int32(i)), a.balance)
	}
	for i := range warmupAccounts {
		put(warmupAccountID(i), richBalance)
	}
	for i, resp := range env.DoAll(ctx, reqs) {
		if resp.Err != nil {
			return fmt.Errorf("PUT /accounts/%s 에 응답이 없습니다", names[i])
		}
		if resp.Status/100 != 2 {
			return fmt.Errorf("PUT /accounts/%s 에 상태 %d 로 답했습니다(2xx 여야 합니다)", names[i], resp.Status)
		}
	}
	// 키 없이 보낸 결제에는 400 으로 답해야 한다. 채점하지 않는 계좌로 보낸다.
	resp := env.Do(ctx, payRequest("", warmupAccountID(0), warmupAmount, 0, nil))
	if resp.Err != nil {
		return fmt.Errorf("Idempotency-Key 없이 보낸 POST /payments 에 응답이 없습니다")
	}
	r.noKeyStatus, r.noKeyBody = resp.Status, string(resp.Body)
	return nil
}

func (r *run) Warmup(i int) problem.Request {
	return payRequest(warmupKey(i), warmupAccountID(i%warmupAccounts), warmupAmount, -1, nil)
}

// request 는 차례 i 의 요청을 만든다.
func (r *run) request(i int) problem.Request {
	it := &r.intents[r.slots[i]]
	j := 0
	if int(it.slots[1]) == i {
		j = 1
	}
	instance := -1
	switch {
	case it.kind == twin:
		instance = j // 같은 순간에 서로 다른 서버로
	case j == 1:
		instance = (int(it.slots[0]) + 1) % 2 // 처음 요청이 간 서버가 아닌 쪽으로
	}
	return payRequest(it.key, accountID(it.account), it.amountOf(j), instance, i)
}

func (r *run) Next(i int) problem.Request { return r.request(i) }

// Together 는 같은 순간에 두 서버로 보내는 결제의 두 번째 요청을 앞 요청과 같은 시각에 보내게 한다.
func (r *run) Together(i int) bool {
	it := &r.intents[r.slots[i]]
	return it.kind == twin && int(it.slots[1]) == i
}

func (r *run) Missed(req problem.Request, resp problem.Response) {
	i, ok := req.Data.(int)
	if !ok {
		return
	}
	a := &r.attempts[i]
	a.span = check.SpanOf(resp)
	a.outcome = unknown
	if resp.Err == problem.ErrNotSent {
		a.outcome = notSent
	}
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	i, ok := req.Data.(int)
	if !ok {
		return problem.Pass()
	}
	a := &r.attempts[i]
	a.span = check.SpanOf(resp)
	readPayment(resp, a)
	if resp.Status >= 500 {
		return problem.Fail()
	}
	if a.outcome != unknown {
		return problem.Pass()
	}
	it := &r.intents[r.slots[i]]
	return problem.Break(ruleFormat, fmt.Sprintf(
		"키 %s 로 보낸 결제에 상태 %d, 본문 %q 로 답했습니다(설계서의 네 가지 응답 가운데 하나여야 합니다)",
		it.key, resp.Status, check.Clip(string(resp.Body), 80)))
}

// keyState 는 응답 기록으로 본 결제 하나의 처리 결과다.
type keyState struct {
	approved  bool  // APPROVED 를 받은 요청이 있다
	answered  bool  // 200 을 받은 요청이 있다
	unknown   bool  // 200 을 받은 요청이 없고, 답을 받지 못한 요청이 있다. 결제됐을 수도 있다
	amount    int64 // approved 면 결제된 금액, unknown 이면 결제됐을 수 있는 가장 큰 금액
	final     int   // 200 을 받은 요청(0 또는 1). 없으면 -1
	noAnswers int
}

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}
	at := check.Secs

	if r.noKeyStatus != 400 {
		add(ruleFormat, "Idempotency-Key 없이 보낸 POST /payments 에 상태 %d, 본문 %q 로 답했습니다(상태 400 이어야 합니다)",
			r.noKeyStatus, check.Clip(r.noKeyBody, 60))
	}

	// ── 응답 기록으로 확인 ──────────────────────────────────────────
	states := make([]keyState, len(r.intents))
	paidBy := map[string]int{} // paymentId → 결제 번호
	for x := range r.intents {
		it := &r.intents[x]
		tries := []*attempt{&r.attempts[it.slots[0]]}
		if it.slots[1] >= 0 {
			tries = append(tries, &r.attempts[it.slots[1]])
		}
		st := &states[x]
		st.final = -1
		same := func(j, l int) bool { return it.sameContent() || j == l }
		// 내용이 같은 요청들이 받은 200 은 서로 같아야 한다. 내용이 다른 요청이 둘 다 200 을 받으면 안 된다.
		for j, a := range tries {
			if a.outcome == unknown {
				st.noAnswers++
			}
			if !a.outcome.final() {
				continue
			}
			if st.final < 0 {
				st.final = j
				continue
			}
			b := tries[st.final]
			switch {
			case same(st.final, j) && (a.outcome != b.outcome || a.paymentID != b.paymentID):
				add(ruleOnce, "키 %s 로 같은 내용을 두 번 보냈는데, %s초에 보낸 요청에는 %s, %s초에 보낸 요청에는 %s 로 답했습니다",
					it.key, at(b.span.Sent), b.describe(), at(a.span.Sent), a.describe())
			case !same(st.final, j) && b.span.Before(a.span):
				add(ruleReuse, "키 %s 로 보낸 금액 %d 결제가 %s초에 %s 를 받은 뒤, %s초에 같은 키로 금액 %d 를 보냈는데 %s 로 답했습니다(422 여야 합니다)",
					it.key, it.amountOf(st.final), at(b.span.Done), b.describe(), at(a.span.Sent), it.amountOf(j), a.describe())
			case !same(st.final, j):
				add(ruleReuse, "키 %s 로 금액 %d 와 %d 인 결제를 보냈는데 둘 다 상태 200 으로 답했습니다(%s, %s)",
					it.key, it.amountOf(st.final), it.amountOf(j), b.describe(), a.describe())
			}
		}
		for j, a := range tries {
			switch a.outcome {
			case approved:
				if !st.approved {
					st.approved, st.amount = true, it.amountOf(j)
				}
				if y, dup := paidBy[a.paymentID]; dup && y != x {
					add(ruleOnce, "키 %s 와 키 %s 의 결제에 같은 paymentId %q 로 답했습니다",
						r.intents[y].key, it.key, check.Clip(a.paymentID, 40))
				} else {
					paidBy[a.paymentID] = x
				}
			case inProgress:
				// 409 는 같은 키의 다른 요청을 처리하는 동안에만 줄 수 있다. 처리된 요청은 200 을 받았거나 답을 받지 못한 것이다.
				if busyWith(tries, j, func(int) bool { return true }) {
					continue
				}
				add(ruleBusy, "키 %s 로 %s초에 보낸 요청에 %s초에 409 로 답했는데, %s",
					it.key, at(a.span.Sent), at(a.span.Done), r.others(tries, j))
			case keyReused:
				// 422 는 내용이 다른 요청을 먼저 처리했을 때만 줄 수 있다.
				if busyWith(tries, j, func(l int) bool { return !same(j, l) }) {
					continue
				}
				add(ruleReuse, "키 %s 로 %s초에 보낸 금액 %d 결제에 422 로 답했는데, %s",
					it.key, at(a.span.Sent), it.amountOf(j), r.others(tries, j))
			}
		}
		if st.final >= 0 {
			st.answered = true
		} else if st.noAnswers > 0 {
			st.unknown = true
			for j, a := range tries {
				if a.outcome == unknown {
					st.amount = max(st.amount, it.amountOf(j))
				}
			}
		}
		if acc := r.accounts[it.account]; !acc.tight() {
			for _, a := range tries {
				if a.outcome == declined {
					add(ruleMoney, "처음 잔액 %s 인 계좌 %s 로 %s초에 보낸 금액 %d 결제에 DECLINED 로 답했습니다",
						commas(acc.balance), accountID(it.account), at(a.span.Sent), it.amount)
				}
			}
		}
	}

	// 계좌마다 결제됐다고 답한 것과 결제됐을 수 있는 것을 모은다.
	type sum struct {
		ok, unk        int64 // 금액의 합
		okN, unkN, nos int   // 결제 수. nos 는 DECLINED 를 받은 결제 수
	}
	sums := make([]sum, len(r.accounts))
	for x := range r.intents {
		st, s := &states[x], &sums[r.intents[x].account]
		switch {
		case st.approved:
			s.ok += st.amount
			s.okN++
		case st.unknown:
			s.unk += st.amount
			s.unkN++
		case st.answered:
			s.nos++
		}
	}
	// 빠듯한 계좌는 잔액으로 감당할 수 있는 수만큼만 승인한다. 거절했다면 그때 이미 그만큼 승인한 것이다.
	for n, acc := range r.accounts {
		s := sums[n]
		if acc.tight() && (s.okN > acc.k || (s.nos > 0 && s.okN+s.unkN < acc.k)) {
			add(ruleMoney, "계좌 %s 는 잔액 %s 로 만들었는데, 금액 %s 결제에 APPROVED 로 %d건, DECLINED 로 %d건 답했습니다(답을 받지 못한 결제 %d건)",
				accountID(int32(n)), commas(acc.balance), commas(tightAmount), s.okN, s.nos, s.unkN)
		}
	}

	// ── 서버에 물어서 확인 ──────────────────────────────────────────
	var checked []int32
	var rich []int32
	for n, acc := range r.accounts {
		if acc.tight() {
			checked = append(checked, int32(n))
		} else {
			rich = append(rich, int32(n))
		}
	}
	if room := maxAccountChecks - len(checked); len(rich) > room {
		r.rng.Shuffle(len(rich), func(i, j int) { rich[i], rich[j] = rich[j], rich[i] })
		rich = rich[:max(room, 0)]
	}
	checked = append(checked, rich...)
	sort.Slice(checked, func(i, j int) bool { return checked[i] < checked[j] })

	balances, replies := r.readAccounts(ctx, env, checked)
	if ctx.Err() != nil {
		return vs
	}
	var stable []int // 다시 조회해 볼 계좌(checked 의 자리). 답을 받지 못한 결제가 없는 계좌만
	for i, n := range checked {
		id, acc, s, got := accountID(n), r.accounts[n], sums[n], balances[i]
		switch replies[i] {
		case check.NoReply:
			add("", "GET /accounts/%s", id)
			continue
		case check.Broken:
			add(ruleFormat, "GET /accounts/%s 가 설계서대로 답하지 않았습니다(상태 200 과 balance, payments 가 있어야 합니다)", id)
			continue
		}
		hi, lo := acc.balance-s.ok, acc.balance-s.ok-s.unk
		switch {
		case got.balance < 0:
			add(ruleMoney, "계좌 %s 의 balance 가 %s 입니다", id, commas(got.balance))
		case (got.balance < lo || got.balance > hi) && s.unkN == 0:
			add(ruleMoney, "계좌 %s 의 balance 가 %s 입니다. 처음 잔액 %s 에서 APPROVED 로 답한 결제 %d건(합 %s)을 빼면 %s 입니다",
				id, commas(got.balance), commas(acc.balance), s.okN, commas(s.ok), commas(hi))
		case got.balance < lo || got.balance > hi:
			add(ruleMoney, "계좌 %s 의 balance 가 %s 입니다. 처음 잔액 %s 에서 APPROVED 로 답한 결제 %d건(합 %s)을 빼면 %s, 답을 받지 못한 결제 %d건까지 모두 빼면 %s 입니다",
				id, commas(got.balance), commas(acc.balance), s.okN, commas(s.ok), commas(hi), s.unkN, commas(lo))
		}
		if got.payments < int64(s.okN) || got.payments > int64(s.okN+s.unkN) {
			add(ruleOnce, "계좌 %s 의 payments 가 %d 입니다. APPROVED 로 답한 결제는 %d건, 답을 받지 못한 결제는 %d건입니다",
				id, got.payments, s.okN, s.unkN)
		}
		if s.unkN == 0 {
			stable = append(stable, i)
		}
	}
	if ctx.Err() != nil {
		return vs
	}

	// ── 서버를 껐다 켠 뒤에 다시 확인 ───────────────────────────────
	replay := r.pickReplays(states)
	if err := env.RestartApp(ctx); err != nil {
		if ctx.Err() == nil {
			add(ruleOnce, "서버를 껐다 켰더니 다시 준비되지 않아 같은 키로 다시 보낸 결제를 확인하지 못했습니다(%v)", err)
		}
		return vs
	}
	reqs := make([]problem.Request, len(replay))
	for i, x := range replay {
		it := &r.intents[x]
		reqs[i] = payRequest(it.key, accountID(it.account), it.amountOf(states[x].final), -1, nil)
	}
	for i, reply := range check.Ask(ctx, env, reqs, func(i int, resp problem.Response) check.Reply {
		x := replay[i]
		it := &r.intents[x]
		first := &r.attempts[it.slots[states[x].final]]
		var a attempt
		readPayment(resp, &a)
		if a.outcome != first.outcome || a.paymentID != first.paymentID {
			add(ruleOnce, "서버를 껐다 켠 뒤 키 %s 로 같은 내용(금액 %d)을 다시 보내니 상태 %d, 본문 %q 로 답했습니다. 처음에는 %s 였습니다",
				it.key, it.amountOf(states[x].final), resp.Status, check.Clip(string(resp.Body), 60), first.describe())
		}
		return check.Read
	}) {
		if reply == check.NoReply {
			add("", "POST /payments (키 %s, 서버를 껐다 켠 뒤)", r.intents[replay[i]].key)
		}
	}
	if ctx.Err() != nil {
		return vs
	}

	// 다시 보낸 결제로 잔액이 또 줄면 안 된다. 서버를 껐다 켜도 잔액은 그대로다.
	if len(stable) > maxRechecks {
		r.rng.Shuffle(len(stable), func(i, j int) { stable[i], stable[j] = stable[j], stable[i] })
		stable = stable[:maxRechecks]
	}
	again := make([]int32, len(stable))
	for i, c := range stable {
		again[i] = checked[c]
	}
	after, replies := r.readAccounts(ctx, env, again)
	for i, n := range again {
		before := balances[stable[i]]
		switch replies[i] {
		case check.NoReply:
			add("", "GET /accounts/%s (서버를 껐다 켠 뒤)", accountID(n))
		case check.Broken:
			add(ruleFormat, "서버를 껐다 켠 뒤 GET /accounts/%s 가 설계서대로 답하지 않았습니다", accountID(n))
		default:
			if after[i] != before {
				add(ruleOnce, "서버를 껐다 켜고 몇몇 키를 다시 보낸 뒤 계좌 %s 가 balance %s, payments %d 에서 balance %s, payments %d 로 바뀌었습니다",
					accountID(n), commas(before.balance), before.payments, commas(after[i].balance), after[i].payments)
			}
		}
	}
	return vs
}

// busyWith 는 tries[j] 의 응답이 나가기 전에, 조건 ok 를 만족하는 같은 키의 다른 요청이 처리되고 있었거나 이미 처리됐을 수 있는지다.
// 처리된 요청은 200 을 받았거나 답을 받지 못한 것이다. 409 나 422 를 받은 요청은 처리되지 않았다.
// 409 는 그 요청이 아직 처리되는 중이어야 하고, 422 는 그 요청이 먼저 처리됐기만 하면 된다.
func busyWith(tries []*attempt, j int, ok func(l int) bool) bool {
	b := tries[j]
	for l, x := range tries {
		if l == j || !ok(l) || x.outcome == notSent || b.span.Before(x.span) {
			continue // 이 요청의 답이 나간 뒤에 보낸 요청은 상관이 없다
		}
		switch {
		case x.outcome == unknown:
			return true // 답을 받지 못한 요청은 언제까지 처리되고 있었는지 알 수 없다
		case x.outcome.final() && b.outcome == keyReused:
			return true
		case x.outcome.final() && !x.span.Before(b.span):
			return true
		}
	}
	return false
}

// others 는 근거 문장에 붙일, 같은 키의 다른 요청들의 기록이다.
func (r *run) others(tries []*attempt, j int) string {
	var parts []string
	for l, x := range tries {
		if l == j {
			continue
		}
		if x.outcome == notSent {
			parts = append(parts, "같은 키의 다른 요청은 보내지 못했습니다")
			continue
		}
		parts = append(parts, fmt.Sprintf("같은 키의 다른 요청은 %s초에 보내 %s초에 %s 를 받았습니다",
			check.Secs(x.span.Sent), check.Secs(x.span.Done), x.describe()))
	}
	if len(parts) == 0 {
		return "같은 키로 보낸 다른 요청이 없습니다"
	}
	return strings.Join(parts, ", ")
}

// pickReplays 는 서버를 껐다 켠 뒤 다시 보낼 결제를 고른다. 200 을 받은 결제 가운데, DECLINED 를 받은 것을 먼저 조금 넣는다.
func (r *run) pickReplays(states []keyState) []int {
	var decl, rest []int
	for x, st := range states {
		if !st.answered {
			continue
		}
		if r.attempts[r.intents[x].slots[st.final]].outcome == declined {
			decl = append(decl, x)
		} else {
			rest = append(rest, x)
		}
	}
	shuffle := func(s []int) { r.rng.Shuffle(len(s), func(i, j int) { s[i], s[j] = s[j], s[i] }) }
	shuffle(decl)
	shuffle(rest)
	out := decl[:min(len(decl), maxDeclineReplay)]
	return append(out, rest[:min(len(rest), maxReplays-len(out))]...)
}

// readPayment 는 결제 응답 하나를 읽어 a 에 적는다. 형식이 틀리면 unknown 으로 남는다.
func readPayment(resp problem.Response, a *attempt) {
	a.outcome = unknown
	var body struct {
		Result    *string `json:"result"`
		PaymentID *string `json:"paymentId"`
		Error     *string `json:"error"`
	}
	if json.Unmarshal(resp.Body, &body) != nil {
		return
	}
	is := func(p *string, want string) bool { return p != nil && *p == want }
	switch {
	case resp.Status == 200 && is(body.Result, "APPROVED") && body.PaymentID != nil && *body.PaymentID != "":
		a.outcome, a.paymentID = approved, *body.PaymentID
	case resp.Status == 200 && is(body.Result, "DECLINED"):
		a.outcome = declined
	case resp.Status == 409 && is(body.Error, "IN_PROGRESS"):
		a.outcome = inProgress
	case resp.Status == 422 && is(body.Error, "KEY_REUSED"):
		a.outcome = keyReused
	}
}

type balance struct {
	balance  int64
	payments int64
}

// readAccounts 는 계좌마다 잔액과 결제 수를 서버에 물어본다.
func (r *run) readAccounts(ctx context.Context, env problem.Env, ids []int32) ([]balance, []check.Reply) {
	out := make([]balance, len(ids))
	reqs := make([]problem.Request, len(ids))
	for i, n := range ids {
		reqs[i] = problem.Request{Instance: -1, Path: "/accounts/" + accountID(n)}
	}
	replies := check.Ask(ctx, env, reqs, func(i int, resp problem.Response) check.Reply {
		var body struct {
			Balance  *int64 `json:"balance"`
			Payments *int64 `json:"payments"`
		}
		if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.Balance == nil || body.Payments == nil {
			return check.Broken
		}
		out[i] = balance{*body.Balance, *body.Payments}
		return check.Read
	})
	return out, replies
}

// commas 는 수를 세 자리마다 쉼표를 넣어 적는다.
func commas(n int64) string {
	s := fmt.Sprint(n)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	if neg {
		return "-" + s
	}
	return s
}
