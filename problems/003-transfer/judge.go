// Package transfer 는 계좌 이체 문제(003-transfer)의 채점 내용이다.
//
// 계좌 사이로 돈을 옮기는 요청이 서버 두 대에 번갈아 들어간다. 가맹점 계좌 하나에 입금이 몰리고,
// 두 계좌가 서로에게 보내는 이체 두 건이 같은 순간에 서로 다른 서버로 들어가기도 한다.
// 잔액이 이체 몇 건만큼만 있는 계좌에서는 그보다 많은 이체를 보낸다.
//
// 규칙은 세 가지 방법으로 확인한다.
//   - 응답 하나: 형식(R1), 음수 잔액(R2), 그리고 GET /accounts 한 번의 잔액 합(R3)은 응답 하나만 보고 판정한다.
//   - 응답 기록: 이체마다 언제 무엇이라고 답했는지 적어 두고, 조회한 잔액이 그 기록으로 설명되는지(R4),
//     INSUFFICIENT 로 답한 때에 잔액이 정말 모자랄 수 있었는지(R5) 부하가 끝난 뒤 한꺼번에 본다.
//   - 서버 상태: 부하가 끝난 뒤, 그리고 서버를 껐다 켠 뒤에 모든 계좌를 조회해 기록과 맞춰 본다.
package transfer

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"

	"loadleague/internal/check"
	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat   = "R1"
	ruleNegative = "R2"
	ruleConserve = "R3"
	ruleTruth    = "R4"
	ruleRefuse   = "R5"
)

const (
	merchantBalance = 1_000_000 // 가맹점 계좌 a-0001
	plentyBalance   = 1_000_000 // 넉넉한 계좌
	tightUnit       = 1_000     // 빠듯한 계좌에서 나가는 이체 한 건의 금액. 잔액은 이것의 2~4배다
	tightExtra      = 3         // 빠듯한 계좌에서 잔액보다 더 보내는 이체 수
	warmupAccounts  = 10        // 준비 구간에서만 쓰는 계좌 w-01 ~ w-10
	warmupBalance   = 1_000_000
	minAmount       = 100
	maxAmount       = 5_000
)

// 요청 계획의 비율.
const (
	listShare     = 0.05  // GET /accounts
	getShare      = 0.05  // GET /accounts/{id}
	merchantShare = 0.20  // 이체 가운데 가맹점으로 들어가는 것
	hotShare      = 0.40  // 이체 가운데 몇 안 되는 계좌로 몰려 들어가는 것
	pairStart     = 0.026 // 이체 자리에서 마주 보내기 한 쌍을 시작하는 확률. 쌍 하나가 이체 두 건이라 이체의 5% 쯤이 된다
	tightShare    = 0.05  // 계좌 가운데 빠듯한 계좌
	minTight      = 3
)

type transfer struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("003-transfer/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		n := lv.Params["accounts"]
		// 빠듯한 계좌의 이체를 다 넣고도 보통 이체 자리가 넉넉히 남아야 한다.
		if n < 20 || tightCount(n)*(4+tightExtra)*4 > lv.Requests() {
			panic(fmt.Sprintf("003-transfer %d단계: accounts 는 20 이상이고 요청 수가 빠듯한 계좌의 이체보다 충분히 많아야 한다", lv.Level))
		}
	}
	problem.Register(&transfer{meta: m})
}

func (t *transfer) Meta() problem.Meta { return t.meta }

func tightCount(n int) int { return max(minTight, n*5/100) }

// account 는 채점하는 계좌 하나다. 번호(0부터)는 이름 a-%04d 의 숫자보다 하나 작다.
type account struct {
	initial int64
	tight   int // 빠듯한 계좌면 잔액이 tight × 1,000 원이다. 아니면 0
}

func accountID(a int) string { return fmt.Sprintf("a-%04d", a+1) }
func warmupID(w int) string  { return fmt.Sprintf("w-%02d", w+1) }

type kind uint8

const (
	kindTransfer kind = iota
	kindList          // GET /accounts
	kindGet           // GET /accounts/{id}
)

type state uint8

const (
	notSent      state = iota // 서버가 받지 않았다
	unknown                   // 답을 받지 못했다(시간 초과, 연결 끊김, 5xx, 형식이 틀린 답). 처리됐는지 모른다
	approved                  // OK
	insufficient              // INSUFFICIENT
)

// step 은 채점 구간의 요청 하나다. 계획은 NewLevelRun 에서 정하고, 결과는 Classify 와 Missed 가 자기 자리에만 쓴다.
type step struct {
	kind     kind
	from, to int // 이체의 두 계좌. GET /accounts/{id} 는 from 이 그 계좌다
	amount   int64
	instance int
	together bool // 바로 앞 요청과 같은 순간에 보낸다

	state state
	span  check.Span
	read  bool    // 조회에 답을 받아 값을 적었다
	value int64   // GET /accounts/{id} 의 잔액
	snap  []int64 // GET /accounts 의 a- 계좌 잔액(번호순)
}

type run struct {
	accounts []account
	steps    []step
	index    map[string]int // 계좌 이름 → 번호. w- 계좌는 a- 계좌 뒤에 붙는다
	total    int64          // 처음에 넣은 돈의 합(w- 계좌 포함)
}

func (t *transfer) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	return newRun(lv.Params["accounts"], lv.Requests(), rng)
}

func newRun(n, total int, rng *rand.Rand) *run {
	r := &run{accounts: make([]account, n), steps: make([]step, total), index: map[string]int{}}

	// 계좌. 0번이 가맹점이고, 나머지 가운데 일부가 빠듯한 계좌다.
	r.accounts[0].initial = merchantBalance
	others := rng.Perm(n - 1)
	tc := tightCount(n)
	var tight, plenty []int
	for j, o := range others {
		a := o + 1
		if j < tc {
			k := 2 + rng.IntN(3)
			r.accounts[a] = account{initial: int64(k * tightUnit), tight: k}
			tight = append(tight, a)
			continue
		}
		r.accounts[a].initial = plentyBalance
		plenty = append(plenty, a)
	}
	hot := plenty[:max(2, len(plenty)/10)]
	for a, ac := range r.accounts {
		r.index[accountID(a)] = a
		r.total += ac.initial
	}
	for w := 0; w < warmupAccounts; w++ {
		r.index[warmupID(w)] = n + w
		r.total += warmupBalance
	}

	// 받는 계좌는 가맹점과 몇 안 되는 계좌에 몰린다. 빠듯한 계좌로는 보내지 않는다.
	receiver := func(from int) int {
		for {
			var to int
			switch u := rng.Float64(); {
			case u < merchantShare:
				to = 0
			case u < merchantShare+hotShare:
				to = hot[rng.IntN(len(hot))]
			default:
				to = plenty[rng.IntN(len(plenty))]
			}
			if to != from {
				return to
			}
		}
	}
	amount := func() int64 { return int64(minAmount + rng.IntN(maxAmount-minAmount+1)) }

	// 자리마다 종류를 정한다. 마주 보내기는 이어진 두 자리를 쓴다.
	var singles []int // 한 건짜리 이체 자리
	for i := 0; i < total; i++ {
		s := &r.steps[i]
		s.instance = -1
		switch u := rng.Float64(); {
		case u < listShare:
			s.kind = kindList
		case u < listShare+getShare:
			s.kind = kindGet
			switch v := rng.Float64(); {
			case v < 0.25:
				s.from = 0
			case v < 0.5:
				s.from = tight[rng.IntN(len(tight))]
			default:
				s.from = rng.IntN(n)
			}
		case i+1 < total && rng.Float64() < pairStart:
			a := plenty[rng.IntN(len(plenty))]
			b := receiver(a)
			*s = step{kind: kindTransfer, from: a, to: b, amount: amount(), instance: 0}
			i++
			r.steps[i] = step{kind: kindTransfer, from: b, to: a, amount: amount(), instance: 1, together: true}
		default:
			singles = append(singles, i)
		}
	}

	// 빠듯한 계좌의 이체는 계좌마다 이어진 한 건짜리 이체 자리에 몰아 넣는다.
	used := make([]bool, len(singles))
	for _, a := range tight {
		need := r.accounts[a].tight + tightExtra
		for j := rng.IntN(len(singles)); need > 0; j = (j + 1) % len(singles) {
			if used[j] {
				continue
			}
			used[j] = true
			need--
			r.steps[singles[j]] = step{kind: kindTransfer, from: a, to: plenty[rng.IntN(len(plenty))], amount: tightUnit, instance: -1}
		}
	}
	for j, i := range singles {
		if used[j] {
			continue
		}
		from := plenty[rng.IntN(len(plenty))]
		r.steps[i] = step{kind: kindTransfer, from: from, to: receiver(from), amount: amount(), instance: -1}
	}
	return r
}

func transferRequest(from, to string, amount int64, instance int, data any) problem.Request {
	return problem.Request{
		Instance:    instance,
		Method:      "POST",
		Path:        "/transfers",
		Body:        []byte(fmt.Sprintf(`{"from":%q,"to":%q,"amount":%d}`, from, to, amount)),
		ContentType: "application/json",
		Data:        data,
	}
}

func (r *run) Setup(ctx context.Context, env problem.Env) error {
	type acct struct {
		id      string
		balance int64
	}
	var all []acct
	for a, ac := range r.accounts {
		all = append(all, acct{accountID(a), ac.initial})
	}
	for w := 0; w < warmupAccounts; w++ {
		all = append(all, acct{warmupID(w), warmupBalance})
	}
	reqs := make([]problem.Request, len(all))
	for i, ac := range all {
		reqs[i] = problem.Request{
			Instance:    -1,
			Method:      "PUT",
			Path:        "/accounts/" + ac.id,
			Body:        []byte(fmt.Sprintf(`{"balance":%d}`, ac.balance)),
			ContentType: "application/json",
		}
	}
	for i, resp := range env.DoAll(ctx, reqs) {
		if resp.Err != nil {
			return fmt.Errorf("PUT /accounts/%s 에 응답이 없습니다", all[i].id)
		}
		if resp.Status/100 != 2 {
			return fmt.Errorf("PUT /accounts/%s 에 상태 %d 로 답했습니다(2xx 여야 합니다)", all[i].id, resp.Status)
		}
	}
	return nil
}

// Warmup 은 w- 계좌끼리만 이체한다. 열 건에 한 건은 GET /accounts 다(읽기만 하므로 채점하는 계좌를 바꾸지 않는다).
// 채점 구간의 계획을 흔들지 않도록 난수 대신 순번으로 정한다.
func (r *run) Warmup(i int) problem.Request {
	if i%10 == 9 {
		return problem.Request{Instance: -1, Path: "/accounts"}
	}
	from := i % warmupAccounts
	to := (from + 1 + (i/warmupAccounts)%(warmupAccounts-1)) % warmupAccounts
	return transferRequest(warmupID(from), warmupID(to), int64(minAmount+(i*37)%900), -1, nil)
}

func (r *run) Next(i int) problem.Request {
	s := &r.steps[i]
	switch s.kind {
	case kindList:
		return problem.Request{Instance: s.instance, Path: "/accounts", Data: i}
	case kindGet:
		return problem.Request{Instance: s.instance, Path: "/accounts/" + accountID(s.from), Data: i}
	}
	return transferRequest(accountID(s.from), accountID(s.to), s.amount, s.instance, i)
}

// Together 는 마주 보내는 이체의 두 번째 건을 첫 번째 건과 같은 순간에 보내게 한다.
func (r *run) Together(i int) bool { return r.steps[i].together }

func (s *step) describe() string {
	return fmt.Sprintf("%s → %s %s원 이체", accountID(s.from), accountID(s.to), won(s.amount))
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	s := &r.steps[req.Data.(int)]
	span := check.SpanOf(resp)
	switch s.kind {
	case kindTransfer:
		s.span = span
		if resp.Status >= 500 {
			s.state = unknown
			return problem.Fail()
		}
		var body struct {
			Result string `json:"result"`
		}
		_ = json.Unmarshal(resp.Body, &body)
		switch {
		case resp.Status == 200 && body.Result == "OK":
			s.state = approved
		case resp.Status == 200 && body.Result == "INSUFFICIENT":
			s.state = insufficient
		default:
			s.state = unknown // 뜻을 알 수 없는 답이라 처리됐을 수도 있다고 본다
			return problem.Break(ruleFormat, fmt.Sprintf(
				"%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 result 가 OK 또는 INSUFFICIENT 여야 합니다)",
				s.describe(), resp.Status, check.Clip(string(resp.Body), 60)))
		}
		return problem.Pass()

	case kindGet:
		if resp.Status >= 500 {
			return problem.Fail()
		}
		path := "GET /accounts/" + accountID(s.from)
		var body struct {
			Balance *int64 `json:"balance"`
		}
		if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.Balance == nil {
			return problem.Break(ruleFormat, fmt.Sprintf("%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 정수 balance 가 있어야 합니다)",
				path, resp.Status, check.Clip(string(resp.Body), 60)))
		}
		if *body.Balance < 0 {
			return problem.Break(ruleNegative, fmt.Sprintf("%s초에 보낸 %s 에 잔액 %s원으로 답했습니다", check.Secs(span.Sent), path, won(*body.Balance)))
		}
		s.value, s.span, s.read = *body.Balance, span, true
		return problem.Pass()
	}

	if resp.Status >= 500 {
		return problem.Fail()
	}
	bal, bad, _ := r.parseList(resp)
	if bad != "" {
		return problem.Break(ruleFormat, bad)
	}
	if id, b, found := r.negative(bal); found {
		return problem.Break(ruleNegative, fmt.Sprintf("%s초에 보낸 GET /accounts 에서 %s 의 잔액이 %s원입니다", check.Secs(span.Sent), id, won(b)))
	}
	if sum := sumOf(bal); sum != r.total {
		return problem.Break(ruleConserve, fmt.Sprintf("%s초에 보낸 GET /accounts 의 잔액을 모두 더하면 %s원입니다. 처음에 넣은 돈의 합은 %s원입니다",
			check.Secs(span.Sent), won(sum), won(r.total)))
	}
	s.snap, s.span, s.read = bal[:len(r.accounts)], span, true
	return problem.Pass()
}

// Missed 는 답을 받지 못한 이체를 "처리됐는지 모르는 것"으로 적는다. 보내지 못한 이체는 서버가 받지 않았으므로 그대로 둔다.
func (r *run) Missed(req problem.Request, resp problem.Response) {
	s := &r.steps[req.Data.(int)]
	if s.kind != kindTransfer || errors.Is(resp.Err, problem.ErrNotSent) {
		return
	}
	s.state, s.span = unknown, check.SpanOf(resp)
}

// parseList 는 GET /accounts 의 응답에서 계좌마다 잔액을 꺼낸다(번호순, w- 계좌는 뒤에).
// 설계서와 다르면 근거 문장(bad)을 돌려준다. 응답에 계좌가 없어서 그런 것이면 그 계좌들의 이름(missing)도 돌려준다.
// 다른 것은 다 맞는데 계좌가 빠졌거나, 배열 자리에 null 을 줘서 계좌가 하나도 없는 경우다.
func (r *run) parseList(resp problem.Response) (bal []int64, bad string, missing []string) {
	// 응답의 항목은 하나씩 풀어 읽는다. 한꺼번에 풀면 항목 하나의 형이 틀렸을 때 어느 항목의 무엇이 틀렸는지 알 수 없다.
	var body struct {
		Accounts json.RawMessage `json:"accounts"`
	}
	var items []json.RawMessage
	parsed := resp.Status == 200 && json.Unmarshal(resp.Body, &body) == nil
	if !parsed || json.Unmarshal(body.Accounts, &items) != nil || items == nil {
		if parsed && string(body.Accounts) == "null" {
			for id := range r.index {
				missing = append(missing, id)
			}
		}
		return nil, fmt.Sprintf("GET /accounts 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 accounts 배열이 있어야 합니다)",
			resp.Status, check.Clip(string(resp.Body), 60)), missing
	}
	bal = make([]int64, len(r.index))
	seen := make([]bool, len(r.index))
	for _, raw := range items {
		id, balance, lacks := entryOf(raw)
		if lacks != "" {
			return nil, fmt.Sprintf("GET /accounts 의 accounts 에 %s 항목이 있습니다: %q", lacks, check.Clip(string(raw), 60)), nil
		}
		a, ok := r.index[id]
		switch {
		case !ok:
			return nil, fmt.Sprintf("GET /accounts 의 응답에 만든 적이 없는 계좌 %q 가 있습니다", check.Clip(id, 30)), nil
		case seen[a]:
			return nil, fmt.Sprintf("GET /accounts 의 응답에 %s 가 두 번 있습니다", id), nil
		}
		seen[a], bal[a] = true, balance
	}
	for id, a := range r.index {
		if !seen[a] {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Sprintf("GET /accounts 의 응답에 계좌 %d개가 없습니다(예: %s)", len(missing), minString(missing)), missing
	}
	return bal, "", nil
}

// entryOf 는 accounts 의 항목 하나에서 계좌 이름과 잔액을 꺼낸다. 설계서와 다르면 무엇이 없는 항목인지를 돌려준다.
func entryOf(raw json.RawMessage) (id string, balance int64, lacks string) {
	// 설계서대로인 항목은 여기서 한 번에 읽힌다.
	var it struct {
		ID      *string `json:"id"`
		Balance *int64  `json:"balance"`
	}
	if json.Unmarshal(raw, &it) == nil && it.ID != nil && it.Balance != nil {
		return *it.ID, *it.Balance, ""
	}
	// 아니면 무엇이 없는지 가려낸다.
	var parts struct {
		ID      json.RawMessage `json:"id"`
		Balance json.RawMessage `json:"balance"`
	}
	if json.Unmarshal(raw, &parts) != nil || strings.TrimSpace(string(raw)) == "null" {
		return "", 0, "객체가 아닌"
	}
	var name *string
	if len(parts.ID) == 0 || json.Unmarshal(parts.ID, &name) != nil || name == nil {
		return "", 0, "글자열 id 가 없는"
	}
	var amount *int64
	if len(parts.Balance) == 0 || json.Unmarshal(parts.Balance, &amount) != nil || amount == nil {
		return "", 0, "정수 balance 가 없는"
	}
	return *name, *amount, ""
}

func (r *run) nameOf(a int) string {
	if a < len(r.accounts) {
		return accountID(a)
	}
	return warmupID(a - len(r.accounts))
}

func (r *run) negative(bal []int64) (string, int64, bool) {
	for a, b := range bal {
		if b < 0 {
			return r.nameOf(a), b, true
		}
	}
	return "", 0, false
}

func sumOf(bal []int64) int64 {
	var sum int64
	for _, b := range bal {
		sum += b
	}
	return sum
}

// ledger 는 응답 기록을 계좌마다 모은 것이다.
type ledger struct {
	in, out []check.Tally // 들어온 돈, 나간 돈. OK 와 답을 받지 못한 이체만 넣는다

	okIn, okOut           []int64 // OK 로 답한 이체의 합
	unknownIn, unknownOut []int64 // 답을 받지 못한 이체의 합
	okOutCount            []int   // OK 로 답한 나가는 이체 수
	unknownOutCount       []int   // 답을 받지 못한 나가는 이체 수
	refusedCount          []int   // INSUFFICIENT 로 답한 나가는 이체 수
}

func (r *run) ledger() *ledger {
	n := len(r.accounts)
	l := &ledger{
		in: make([]check.Tally, n), out: make([]check.Tally, n),
		okIn: make([]int64, n), okOut: make([]int64, n), unknownIn: make([]int64, n), unknownOut: make([]int64, n),
		okOutCount: make([]int, n), unknownOutCount: make([]int, n), refusedCount: make([]int, n),
	}
	for i := range r.steps {
		s := &r.steps[i]
		if s.kind != kindTransfer {
			continue
		}
		switch s.state {
		case approved:
			l.in[s.to].Add(s.span, s.amount, true)
			l.out[s.from].Add(s.span, s.amount, true)
			l.okIn[s.to] += s.amount
			l.okOut[s.from] += s.amount
			l.okOutCount[s.from]++
		case unknown:
			l.in[s.to].Add(s.span, s.amount, false)
			l.out[s.from].Add(s.span, s.amount, false)
			l.unknownIn[s.to] += s.amount
			l.unknownOut[s.from] += s.amount
			l.unknownOutCount[s.from]++
		case insufficient:
			l.refusedCount[s.from]++
		}
	}
	return l
}

// bounds 는 구간 sp 동안 읽은 계좌 a 의 잔액이 있을 수 있는 범위다.
// 아래쪽: 읽기를 보내기 전에 OK 응답까지 받은 입금은 모두 들어왔고, 읽기의 응답을 받기 전에 보낸 출금은 모두 나갔다.
// 위쪽: 그 반대. 경계가 같은 시각인 요청은 먼저였을 수도 있다고 본다.
func (l *ledger) bounds(r *run, a int, sp check.Span) (lo, hi int64) {
	init := r.accounts[a].initial
	lo = init + l.in[a].Sure(sp.Sent) - l.out[a].Maybe(sp.Done+1)
	hi = init + l.in[a].Maybe(sp.Done+1) - l.out[a].Sure(sp.Sent)
	return lo, hi
}

// finalBounds 는 부하가 끝난 뒤 계좌 a 의 잔액이 있을 수 있는 범위다. 답을 받지 못한 이체가 없으면 한 점이다.
func (l *ledger) finalBounds(r *run, a int) (exact, lo, hi int64) {
	exact = r.accounts[a].initial + l.okIn[a] - l.okOut[a]
	return exact, exact - l.unknownOut[a], exact + l.unknownIn[a]
}

type adder func(rule, format string, args ...any)

// checkHistory 는 부하 중에 받은 응답들을 서로 맞춰 본다(R2, R4, R5).
func (r *run) checkHistory(l *ledger, add adder) {
	// R4: 부하 중에 조회한 잔액이 이체 기록으로 설명되는지.
	for i := range r.steps {
		s := &r.steps[i]
		if !s.read {
			continue
		}
		switch s.kind {
		case kindGet:
			if lo, hi := l.bounds(r, s.from, s.span); s.value < lo || s.value > hi {
				add(ruleTruth, "%s초에 보내 %s초에 답을 받은 GET /accounts/%s 에 잔액 %s원으로 답했습니다. "+
					"이 조회를 보내기 전에 OK 로 답한 이체와 응답을 받기 전에 보낸 이체로 보면 %s",
					check.Secs(s.span.Sent), check.Secs(s.span.Done), accountID(s.from), won(s.value), rangeText(lo, hi))
			}
		case kindList:
			bad, first := 0, -1
			var flo, fhi int64
			for a, b := range s.snap {
				if lo, hi := l.bounds(r, a, s.span); b < lo || b > hi {
					if bad++; first < 0 {
						first, flo, fhi = a, lo, hi
					}
				}
			}
			if bad > 0 {
				more := ""
				if bad > 1 {
					more = fmt.Sprintf("(이 응답에서 범위를 벗어난 계좌 %d개)", bad)
				}
				add(ruleTruth, "%s초에 보내 %s초에 답을 받은 GET /accounts 에서 %s 의 잔액이 %s원입니다. "+
					"이 조회를 보내기 전에 OK 로 답한 이체와 응답을 받기 전에 보낸 이체로 보면 %s%s",
					check.Secs(s.span.Sent), check.Secs(s.span.Done), accountID(first), won(s.snap[first]), rangeText(flo, fhi), more)
			}
		}
	}

	// R5: INSUFFICIENT 로 답한 때에, 그때까지 나갔을 수 있는 돈을 다 빼도 잔액이 충분했는지.
	for i := range r.steps {
		s := &r.steps[i]
		if s.kind != kindTransfer || s.state != insufficient {
			continue
		}
		a := s.from
		init, got, gone := r.accounts[a].initial, l.in[a].Sure(s.span.Sent), l.out[a].Maybe(s.span.Done+1)
		if least := init + got - gone; least >= s.amount {
			add(ruleRefuse, "%s초에 보낸 %s 에 INSUFFICIENT 로 답했습니다. 그때 %s 의 잔액은 적어도 %s원이었습니다"+
				"(처음 %s원, 그 전에 OK 로 받은 돈 %s원, 그때까지 나갔을 수 있는 돈 %s원)",
				check.Secs(s.span.Sent), s.describe(), accountID(a), won(least), won(init), won(got), won(gone))
		}
	}

	// 빠듯한 계좌: 잔액이 이체 k 건만큼이고 들어오는 이체가 없다.
	//   - OK 는 "잔액이 그만큼 줄었다"는 답이다. OK 가 k 건을 넘으면, 답한 대로일 때 잔액이 0 아래다(R2).
	//   - 거절했다면 k 건이 다 나간 뒤여야 한다. 나갔을 수 있는 이체가 k 건이 안 되는데 거절했다면 잔액이 충분했다(R5).
	for a, ac := range r.accounts {
		if ac.tight == 0 {
			continue
		}
		ok, u := l.okOutCount[a], l.unknownOutCount[a]
		switch {
		case ok > ac.tight:
			add(ruleNegative, "%s 의 처음 잔액은 %s원이고 이 계좌로 들어오는 이체는 없는데, %s원짜리 이체 %d건에 OK 로 답했습니다. 답한 대로 옮겼다면 잔액은 %s원입니다",
				accountID(a), won(ac.initial), won(tightUnit), ok, won(ac.initial-int64(ok)*tightUnit))
		case l.refusedCount[a] > 0 && ok+u < ac.tight:
			add(ruleRefuse, "%s 의 잔액은 %s원인데 %s원짜리 이체에 OK 로 %d건만 답하고 INSUFFICIENT 로 %d건 답했습니다(답을 받지 못한 이체 %d건)",
				accountID(a), won(ac.initial), won(tightUnit), ok, l.refusedCount[a], u)
		}
	}
}

// checkState 는 부하가 끝난 뒤 조회한 모든 계좌의 잔액을 기록과 맞춰 본다(R2, R3, R4).
func (r *run) checkState(l *ledger, bal []int64, when string, add adder) {
	if sum := sumOf(bal); sum != r.total {
		add(ruleConserve, "%sGET /accounts 의 잔액을 모두 더하면 %s원입니다. 처음에 넣은 돈의 합은 %s원입니다", when, won(sum), won(r.total))
	}
	for a, b := range bal {
		if b < 0 {
			add(ruleNegative, "%sGET /accounts 에서 %s 의 잔액이 %s원입니다", when, r.nameOf(a), won(b))
		}
	}
	for a := range r.accounts {
		b := bal[a]
		exact, lo, hi := l.finalBounds(r, a)
		switch {
		case lo == hi && b != exact:
			add(ruleTruth, "%sGET /accounts 에서 %s 의 잔액이 %s원입니다. OK 로 답한 이체로 보면 %s원이어야 합니다(처음 %s원, 들어온 돈 %s원, 나간 돈 %s원)",
				when, accountID(a), won(b), won(exact), won(r.accounts[a].initial), won(l.okIn[a]), won(l.okOut[a]))
		case b < lo || b > hi:
			add(ruleTruth, "%sGET /accounts 에서 %s 의 잔액이 %s원입니다. OK 로 답한 이체로 보면 %s원이고, 답을 받지 못한 이체를 넣고 빼면 %s",
				when, accountID(a), won(b), won(exact), rangeText(lo, hi))
		}
	}
}

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// ── 응답 기록으로 확인 ──────────────────────────────────────────
	l := r.ledger()
	r.checkHistory(l, add)

	// ── 서버에 물어서 확인 ──────────────────────────────────────────
	// 조회가 설계서대로였다면 모든 계좌가 응답에 있었다는 뜻이기도 하다(hadAll).
	before, hadAll := r.readAll(ctx, env, "", false, add)
	if ctx.Err() != nil {
		return vs
	}
	if hadAll {
		r.checkState(l, before, "부하가 끝난 뒤 ", add)
	}

	// ── 서버를 껐다 켠 뒤에 다시 확인 ───────────────────────────────
	if err := env.RestartApp(ctx); err != nil {
		if ctx.Err() == nil {
			add(ruleTruth, "서버를 껐다 켰더니 다시 준비되지 않아 잔액이 남아 있는지 확인하지 못했습니다(%v)", err)
		}
		return vs
	}
	// w- 계좌의 잔액이 얼마인지는 맞춰 보지 않는다. 준비 구간의 이체가 늦게 처리될 수 있기 때문이다.
	// 응답에 있는지, 0 아래가 아닌지(R2), 합이 맞는지(R3)만 본다.
	if after, ok := r.readAll(ctx, env, " (서버를 껐다 켠 뒤)", hadAll, add); ok {
		r.checkState(l, after, "서버를 껐다 켠 뒤 ", add)
	}
	return vs
}

// readAll 은 GET /accounts 를 부른다. 답이 없거나 설계서와 다르면 그렇다고 적고 거짓을 돌려준다.
//
// hadAll 은 서버를 껐다 켠 뒤의 조회에만 준다. 껐다 켜기 전의 조회에 모든 계좌가 있었다는 뜻이다.
// 그랬는데 지금 응답에 계좌가 없으면(parseList 의 missing) 응답의 형식(R1)이 아니라, 껐다 켜면서 계좌가 사라진 것(R4)으로 적는다.
func (r *run) readAll(ctx context.Context, env problem.Env, note string, hadAll bool, add adder) ([]int64, bool) {
	var (
		bal     []int64
		bad     string
		missing []string
	)
	reply := check.Ask(ctx, env, []problem.Request{{Instance: -1, Path: "/accounts"}}, func(_ int, resp problem.Response) check.Reply {
		if bal, bad, missing = r.parseList(resp); bad != "" {
			return check.Broken
		}
		return check.Read
	})[0]
	switch {
	case ctx.Err() != nil:
		return nil, false
	case reply == check.NoReply:
		add("", "GET /accounts%s", note)
		return nil, false
	case reply == check.Broken && hadAll && len(missing) > 0:
		add(ruleTruth, "서버를 껐다 켜기 전의 GET /accounts 에는 모든 계좌가 있었는데, 껐다 켠 뒤에는 계좌 %d개가 없습니다(예: %s)",
			len(missing), minString(missing))
		return nil, false
	case reply == check.Broken:
		add(ruleFormat, "%s%s", bad, note)
		return nil, false
	}
	return bal, true
}

func rangeText(lo, hi int64) string {
	if lo == hi {
		return won(lo) + "원이어야 합니다"
	}
	return fmt.Sprintf("%s원 이상 %s원 이하여야 합니다", won(lo), won(hi))
}

// won 은 금액을 "1,234,000" 처럼 적는다.
func won(n int64) string {
	sign := ""
	if n < 0 {
		sign, n = "-", -n
	}
	s := fmt.Sprint(n)
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	return sign + b.String()
}

func minString(ss []string) string {
	m := ss[0]
	for _, s := range ss[1:] {
		if s < m {
			m = s
		}
	}
	return m
}
