// Package leaderboard 는 실시간 랭킹 문제(008-leaderboard)의 채점 내용이다.
//
// 점수 더하기, 맨 위 열 명 조회, 한 사람의 순위 조회가 섞여 들어온다. 점수 더하기의 응답은 정확해야 하고,
// 랭킹 조회는 1초의 여유가 있다. 그래서 채점기는 요청마다 보낸 시각과 응답을 받은 시각을 적어 두고,
// 조회 하나마다 사람마다 "그 조회에 보일 수 있는 점수의 범위"를 계산한다.
//
//   - 가장 작은 값: 처음 점수 + 조회를 보내기 1초 전까지 응답을 받은 점수 더하기의 합
//   - 가장 큰 값: 처음 점수 + 조회의 응답을 받기 전에 보낸 점수 더하기의 합(응답을 받지 못한 것도 넣는다)
//
// 보인 점수, 맨 위 열 명에 빠진 사람, 순위를 이 범위로 확인한다. 부하가 끝나고 1초 넘게 지나면 범위의 폭이 없어지므로
// (응답을 받지 못한 점수 더하기가 없다면) 그때와 서버를 껐다 켠 뒤에는 정확한 값과 맞춰 본다.
package leaderboard

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"

	"loadleague/internal/check"
	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat = "R1"
	ruleLost   = "R2"
	ruleFresh  = "R3"
	ruleTop    = "R4"
	ruleRank   = "R5"
)

const (
	slack   = time.Second                  // 랭킹 조회의 여유(설계서의 1초)
	settle  = slack + 500*time.Millisecond // 부하가 끝난 뒤 정확한 값을 보기 전에 기다리는 시간
	topSize = 10

	bulkSize   = 1000 // POST /scores/bulk 한 번에 담는 사람 수
	maxInitial = 1000 // 처음 점수는 1 ~ maxInitial
	tiedAtTop  = 20   // 처음 점수가 가장 높은 이만큼은 같은 점수로 맞춘다. 동점의 순서가 맨 위 열 명에 드러난다

	boosted    = 30 // 큰 점수를 받는 위쪽 사람 수. 맨 위 열 명이 채점 구간 동안 여러 번 바뀐다
	boostEvery = 20 // 점수 더하기 몇 번에 한 번이 위쪽 사람의 큰 점수인지
	pairEvery  = 20 // 점수 더하기 몇 번에 한 번이 바로 앞 요청과 같은 사람·같은 순간·다른 서버인지
	hotPercent = 20 // 점수를 자주 얻는 사람의 비율(%). 점수 더하기의 80% 가 이 사람들에게 간다

	maxTopChecks  = 300 // 빠진 사람을 찾아볼 맨 위 열 명 응답 수
	maxRankChecks = 300 // 순위를 맞춰 볼 한 사람 조회 응답 수
	finalUsers    = 200 // 부하가 끝난 뒤 순위를 물어볼 사람 수
	finalPaired   = 120 // 그 가운데 같은 순간에 두 번 점수를 얻은 사람을 먼저 고르는 수
	finalMoved    = 170 // 여기까지는 점수를 얻은 적 있는 사람으로 채운다
)

type leaderboard struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("008-leaderboard/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		users := lv.Params["users"]
		if users <= topSize+tiedAtTop || users < boosted || users > 999999 || lv.Requests() < 1 {
			panic(fmt.Sprintf("008-leaderboard %d단계: users 는 %d 보다 크고 999999 이하여야 한다", lv.Level, topSize+tiedAtTop))
		}
	}
	problem.Register(&leaderboard{meta: m})
}

func (l *leaderboard) Meta() problem.Meta { return l.meta }

type kind uint8

const (
	kindScore kind = iota // POST /scores
	kindTop               // GET /ranking/top
	kindUser              // GET /ranking/users/{userId}
)

type state uint8

const (
	notSent    state = iota // 보내지 않았다(채점기가 보내지 못했거나 채점이 중간에 멈췄다)
	unanswered              // 응답이 없거나 5xx 였다. 서버가 처리했는지 모른다
	broken                  // 답은 했지만 형식이 틀렸다(Classify 가 이미 위반으로 셌다)
	answered                // 형식대로 답했다
)

type entry struct {
	user  int32
	score int64
}

// record 는 채점 구간의 요청 하나다. 앞부분은 NewLevelRun 이 정하고, 뒷부분은 Classify 와 Missed 가 자기 자리에만 쓴다.
type record struct {
	kind     kind
	together bool // 바로 앞 요청과 같은 순간에 보낸다
	boost    bool
	instance int
	user     int32
	points   int64

	state   state
	span    check.Span
	score   int64   // 점수 더하기의 score, 한 사람 조회의 score
	rank    int64   // 한 사람 조회의 rank
	entries []entry // 맨 위 열 명
}

type run struct {
	users   int
	initial []int64 // 사람마다 처음 점수
	hot     []int32
	recs    []record
	rng     *rand.Rand
	timeout time.Duration // 요청 하나의 제한 시간
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func (l *leaderboard) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	r := &run{users: lv.Params["users"], rng: rng, timeout: time.Duration(l.meta.RequestTimeoutMs) * time.Millisecond}
	r.plan(lv.Requests(), lv.Rate)
	return r
}

// plan 은 처음 점수와 채점 구간의 요청을 모두 정한다. gap 은 1초 동안 보내는 요청 수다.
func (r *run) plan(total, gap int) {
	rng := r.rng
	r.initial = make([]int64, r.users)
	for u := range r.initial {
		r.initial[u] = 1 + rng.Int64N(maxInitial)
	}
	order := make([]int32, r.users)
	for u := range order {
		order[u] = int32(u)
	}
	sort.Slice(order, func(i, j int) bool {
		a, b := order[i], order[j]
		return above(r.initial[a], a, r.initial[b], b)
	})
	for _, u := range order[:tiedAtTop] {
		r.initial[u] = maxInitial
	}
	top := order[:boosted]

	perm := rng.Perm(r.users)
	nHot := max(1, r.users*hotPercent/100)
	r.hot = make([]int32, nHot)
	for k := range r.hot {
		r.hot[k] = int32(perm[k])
	}
	cold := perm[nHot:]

	r.recs = make([]record, total)
	scores, pairWanted := 0, false
	for i := range r.recs {
		rec := &r.recs[i]
		rec.instance = -1
		switch n := rng.IntN(10); {
		case n < 4:
			rec.kind = kindScore
		case n < 7:
			rec.kind = kindTop
			continue
		default:
			rec.kind = kindUser
			if rng.IntN(2) == 0 {
				rec.user = r.hot[rng.IntN(len(r.hot))]
			} else {
				rec.user = int32(rng.IntN(r.users))
			}
			continue
		}
		scores++
		if scores%pairEvery == 0 {
			pairWanted = true
		}
		if prev := &r.recs[max(i-1, 0)]; pairWanted && i > 0 && prev.kind == kindScore && !prev.together && !prev.boost {
			// 바로 앞 요청과 같은 사람에게, 같은 순간에, 다른 서버로.
			u := r.hot[rng.IntN(len(r.hot))]
			prev.user, prev.instance = u, 0
			rec.user, rec.instance, rec.together = u, 1, true
			rec.points = 1 + rng.Int64N(100)
			pairWanted = false
			continue
		}
		switch {
		case scores%boostEvery == boostEvery/2:
			rec.user, rec.boost = top[rng.IntN(len(top))], true
			rec.points = 500 + rng.Int64N(1501)
			continue
		case rng.IntN(5) < 4 || len(cold) == 0:
			rec.user = r.hot[rng.IntN(len(r.hot))]
		default:
			rec.user = int32(cold[rng.IntN(len(cold))])
		}
		rec.points = 1 + rng.Int64N(100)
	}
	// 같은 순간에 두 번 점수를 얻은 사람은 1초쯤 뒤에 한 번 더 점수를 얻는다. 그 응답의 score 로 앞의 두 건이 모두 더해졌는지 본다.
	taken := map[int]bool{}
	for i := range r.recs {
		if !r.recs[i].together {
			continue
		}
		for j := i + gap; j < total; j++ {
			if later := &r.recs[j]; later.kind == kindScore && later.instance < 0 && !later.boost && !taken[j] {
				taken[j] = true
				later.user = r.recs[i].user
				break
			}
		}
	}
}

func userID(n int32) string { return fmt.Sprintf("u-%06d", n) }

// parseUser 는 응답에 나온 userId 를 사람 번호로 바꾼다. 채점기가 만든 사람이 아니면 거짓이다.
func (r *run) parseUser(id string) (int32, bool) {
	if len(id) != 8 || !strings.HasPrefix(id, "u-") {
		return 0, false
	}
	n, err := strconv.Atoi(id[2:])
	if err != nil || n < 0 || n >= r.users || userID(int32(n)) != id {
		return 0, false
	}
	return int32(n), true
}

// above 는 점수 sa 인 a 가 점수 sb 인 b 보다 랭킹에서 위인지다. 점수가 같으면 userId 가 사전순으로 앞선 쪽이 위다.
// userId 는 번호를 여섯 자리로 채운 것이라 번호의 순서와 사전순이 같다.
func above(sa int64, a int32, sb int64, b int32) bool { return sa > sb || (sa == sb && a < b) }

func scoreRequest(user int32, points int64, instance int, data int) problem.Request {
	return problem.Request{
		Instance:    instance,
		Method:      "POST",
		Path:        "/scores",
		Body:        []byte(fmt.Sprintf(`{"userId":%q,"points":%d}`, userID(user), points)),
		ContentType: "application/json",
		Data:        data,
	}
}

func topRequest(data int) problem.Request {
	return problem.Request{Instance: -1, Path: "/ranking/top", Data: data}
}

func userRequest(user int32, data int) problem.Request {
	return problem.Request{Instance: -1, Path: "/ranking/users/" + userID(user), Data: data}
}

func (r *run) Setup(ctx context.Context, env problem.Env) error {
	var reqs []problem.Request
	for from := 0; from < r.users; from += bulkSize {
		var b strings.Builder
		b.WriteString(`{"scores":[`)
		for u := from; u < min(from+bulkSize, r.users); u++ {
			if u > from {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `{"userId":%q,"points":%d}`, userID(int32(u)), r.initial[u])
		}
		b.WriteString(`]}`)
		reqs = append(reqs, problem.Request{
			Instance: -1, Method: "POST", Path: "/scores/bulk",
			Body: []byte(b.String()), ContentType: "application/json",
		})
	}
	// 서버마다 한 번에 하나씩 보낸다.
	n := max(1, env.Instances())
	for from := 0; from < len(reqs); from += n {
		batch := reqs[from:min(from+n, len(reqs))]
		for k := range batch {
			batch[k].Instance = k
		}
		for _, resp := range env.DoAll(ctx, batch) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if resp.Err != nil {
				if errors.Is(resp.Err, context.DeadlineExceeded) || isTimeout(resp.Err) {
					return fmt.Errorf("POST /scores/bulk 에 %g초 안에 응답하지 않았습니다", r.timeout.Seconds())
				}
				return errors.New("POST /scores/bulk 에 응답이 없습니다")
			}
			if resp.Status/100 != 2 {
				return fmt.Errorf("POST /scores/bulk 에 상태 %d 로 답했습니다(2xx 여야 합니다)", resp.Status)
			}
		}
	}
	return nil
}

// Warmup 은 조회만 한다. 채점하는 점수를 건드리지 않는다.
func (r *run) Warmup(i int) problem.Request {
	if i%2 == 0 {
		return topRequest(-1)
	}
	return userRequest(int32((i*7919+13)%r.users), -1)
}

func (r *run) Next(i int) problem.Request {
	rec := &r.recs[i]
	switch rec.kind {
	case kindScore:
		return scoreRequest(rec.user, rec.points, rec.instance, i)
	case kindTop:
		return topRequest(i)
	}
	return userRequest(rec.user, i)
}

// Together 는 같은 사람의 점수 두 건을 같은 순간에 보내게 한다.
func (r *run) Together(i int) bool { return r.recs[i].together }

func (r *run) Missed(req problem.Request, resp problem.Response) {
	i, _ := req.Data.(int)
	if i < 0 || i >= len(r.recs) {
		return
	}
	rec := &r.recs[i]
	rec.span = check.SpanOf(resp)
	if errors.Is(resp.Err, problem.ErrNotSent) {
		rec.state = notSent
		return
	}
	rec.state = unanswered
}

// view 는 응답을 어느 규칙으로 판정할지다. 서버를 껐다 켠 뒤에는 점수가 사라진 것을 R2 로 본다.
type view struct {
	shown string // 보인 점수가 범위를 벗어남, 있어야 할 사람이 없음(404)
	short string // 맨 위 열 명이 열 명보다 적음
	note  string // 근거 문장의 요청 뒤에 붙이는 말
}

var (
	duringLoad   = view{shown: ruleFresh, short: ruleTop}
	afterRestart = view{shown: ruleLost, short: ruleLost, note: "(서버를 껐다 켠 뒤)"}
)

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	i, _ := req.Data.(int)
	if i < 0 || i >= len(r.recs) {
		if check.Answered(resp) {
			return problem.Pass()
		}
		return problem.Fail()
	}
	rec := &r.recs[i]
	rec.span = check.SpanOf(resp)
	if !check.Answered(resp) {
		rec.state = unanswered
		return problem.Fail()
	}
	var v problem.Verdict
	switch rec.kind {
	case kindScore:
		rec.score, v = readScore(resp, rec.user, rec.points)
	case kindTop:
		rec.entries, v = r.readTop(resp, duringLoad)
	default:
		rec.score, rec.rank, v = readUser(resp, rec.user, duringLoad)
	}
	if v.Kind == problem.Violated {
		rec.state = broken
		return v
	}
	rec.state = answered
	return v
}

func readScore(resp problem.Response, user int32, points int64) (int64, problem.Verdict) {
	var body struct {
		Score *int64 `json:"score"`
	}
	if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.Score == nil {
		return 0, problem.Break(ruleFormat, fmt.Sprintf(
			"%s 에게 %d점을 더하는 POST /scores 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 정수 score 가 있어야 합니다)",
			userID(user), points, resp.Status, check.Clip(string(resp.Body), 60)))
	}
	return *body.Score, problem.Pass()
}

// readTop 은 맨 위 열 명 응답을 읽는다. 응답 하나만 보고 알 수 있는 위반은 여기서 돌려준다.
func (r *run) readTop(resp problem.Response, vw view) ([]entry, problem.Verdict) {
	what := "GET /ranking/top" + spaced(vw.note)
	bad := func(why string) ([]entry, problem.Verdict) {
		return nil, problem.Break(ruleFormat, fmt.Sprintf("%s 에 상태 %d, 본문 %q 로 답했습니다(%s)",
			what, resp.Status, check.Clip(string(resp.Body), 80), why))
	}
	var body struct {
		Entries *[]struct {
			Rank   *int64  `json:"rank"`
			UserID *string `json:"userId"`
			Score  *int64  `json:"score"`
		} `json:"entries"`
	}
	if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.Entries == nil {
		return bad("상태 200 과 entries 배열이 있어야 합니다")
	}
	raw := *body.Entries
	if len(raw) > topSize {
		return bad(fmt.Sprintf("entries 는 %d개 이하여야 합니다", topSize))
	}
	out := make([]entry, len(raw))
	seen := map[string]bool{}
	for k, e := range raw {
		if e.Rank == nil || e.UserID == nil || e.Score == nil {
			return bad("항목마다 rank, userId, score 가 있어야 합니다")
		}
		if *e.Rank != int64(k+1) {
			return bad(fmt.Sprintf("%d번째 항목의 rank 가 %d 입니다(%d 이어야 합니다)", k+1, *e.Rank, k+1))
		}
		if seen[*e.UserID] {
			return bad(fmt.Sprintf("%s 가 두 번 나옵니다", *e.UserID))
		}
		seen[*e.UserID] = true
		u, ok := r.parseUser(*e.UserID)
		if !ok {
			return nil, problem.Break(vw.shown, fmt.Sprintf("%s 에 점수를 보낸 적 없는 %q 가 %d점으로 나왔습니다",
				what, check.Clip(*e.UserID, 40), *e.Score))
		}
		out[k] = entry{user: u, score: *e.Score}
	}
	for k := 1; k < len(out); k++ {
		a, b := out[k-1], out[k]
		if !above(a.score, a.user, b.score, b.user) {
			return nil, problem.Break(ruleTop, fmt.Sprintf(
				"%s 에 %d위 %s(%d점) 다음에 %d위 %s(%d점)가 나왔습니다(점수가 높은 사람이, 같으면 userId 가 앞선 사람이 위여야 합니다)",
				what, k, userID(a.user), a.score, k+1, userID(b.user), b.score))
		}
	}
	if len(out) < topSize {
		return nil, problem.Break(vw.short, fmt.Sprintf("%s 의 entries 가 %d개입니다(랭킹에 %s명이 있으므로 %d개여야 합니다)",
			what, len(out), commas(r.users), topSize))
	}
	return out, problem.Pass()
}

func readUser(resp problem.Response, user int32, vw view) (score, rank int64, v problem.Verdict) {
	what := "GET /ranking/users/" + userID(user) + spaced(vw.note)
	if resp.Status == 404 {
		return 0, 0, problem.Break(vw.shown, what+" 에 상태 404 로 답했습니다(이 사람은 부하를 넣기 전에 점수를 받았습니다)")
	}
	var body struct {
		Rank  *int64 `json:"rank"`
		Score *int64 `json:"score"`
	}
	if resp.Status != 200 || json.Unmarshal(resp.Body, &body) != nil || body.Rank == nil || body.Score == nil || *body.Rank < 1 {
		return 0, 0, problem.Break(ruleFormat, fmt.Sprintf("%s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 1 이상의 정수 rank, 정수 score 가 있어야 합니다)",
			what, resp.Status, check.Clip(string(resp.Body), 60)))
	}
	return *body.Score, *body.Rank, problem.Pass()
}

func spaced(note string) string {
	if note == "" {
		return ""
	}
	return " " + note
}

// ── 범위 ────────────────────────────────────────────────────────────

// bounds 는 응답 기록으로 사람마다 점수의 범위를 계산한다.
type bounds struct {
	initial []int64
	tally   []*check.Tally // 점수 더하기를 보낸 적 없는 사람은 nil 이다. 처음 점수 그대로다
	still   []int32        // 점수 더하기를 보낸 적 없는 사람. 랭킹 순서로 늘어놓았다
	moved   []int32        // 보낸 적 있는 사람
}

func (r *run) bounds() *bounds {
	b := &bounds{initial: r.initial, tally: make([]*check.Tally, r.users)}
	for _, rec := range r.recs {
		if rec.kind != kindScore || rec.state == notSent {
			continue
		}
		t := b.tally[rec.user]
		if t == nil {
			t = &check.Tally{}
			b.tally[rec.user] = t
			b.moved = append(b.moved, rec.user)
		}
		t.Add(rec.span, rec.points, rec.state == answered)
	}
	for u := range r.users {
		if b.tally[u] == nil {
			b.still = append(b.still, int32(u))
		}
	}
	sort.Slice(b.still, func(i, j int) bool {
		x, y := b.still[i], b.still[j]
		return above(r.initial[x], x, r.initial[y], y)
	})
	sort.Slice(b.moved, func(i, j int) bool { return b.moved[i] < b.moved[j] })
	return b
}

// gained 는 v 가 조회 q 에 보일 수 있는 점수 가운데 처음 점수에 더해진 부분의 범위다.
func (b *bounds) gained(v int32, q check.Span) (lo, hi int64) {
	if t := b.tally[v]; t != nil {
		return t.Sure(q.Sent - slack), t.Maybe(q.Done)
	}
	return 0, 0
}

func (b *bounds) lo(v int32, q check.Span) int64 {
	g, _ := b.gained(v, q)
	return b.initial[v] + g
}

func (b *bounds) hi(v int32, q check.Span) int64 {
	_, g := b.gained(v, q)
	return b.initial[v] + g
}

// stillAbove 는 점수 더하기를 보낸 적 없는 사람 가운데 (s, u) 보다 위인 사람의 수다.
func (b *bounds) stillAbove(s int64, u int32) int {
	return sort.Search(len(b.still), func(k int) bool {
		v := b.still[k]
		return !above(b.initial[v], v, s, u)
	})
}

// query 는 랭킹 조회 하나의 응답이다.
type query struct {
	top     bool
	user    int32
	span    check.Span
	score   int64
	rank    int64
	entries []entry
}

func (q query) what(vw view) string {
	if q.top {
		return fmt.Sprintf("%s초에 보낸 GET /ranking/top%s", check.Secs(q.span.Sent), spaced(vw.note))
	}
	return fmt.Sprintf("%s초에 보낸 GET /ranking/users/%s%s", check.Secs(q.span.Sent), userID(q.user), spaced(vw.note))
}

type adder func(rule, format string, args ...any)

// checkShown 은 조회에 보인 점수가 그 사람의 범위 안인지 본다(R3, 서버를 껐다 켠 뒤에는 R2).
func (b *bounds) checkShown(qs []query, vw view, add adder) {
	one := func(q query, v int32, s int64) {
		gLo, gHi := b.gained(v, q.span)
		lo, hi := b.initial[v]+gLo, b.initial[v]+gHi
		if s < lo || s > hi {
			add(vw.shown, "%s 에 %s 의 점수가 %d 로 나왔습니다. 처음 점수 %d 에 %s초까지 응답을 받은 점수 더하기를 모두 더하면 %d, 응답을 받기 전에 보낸 점수 더하기까지 모두 더하면 %d 입니다",
				q.what(vw), userID(v), s, b.initial[v], check.Secs(q.span.Sent-slack), lo, hi)
		}
	}
	for _, q := range qs {
		if q.top {
			for _, e := range q.entries {
				one(q, e.user, e.score)
			}
			continue
		}
		one(q, q.user, q.score)
	}
}

// checkMissing 은 맨 위 열 명에 들어 있어야 할 사람이 빠졌는지 본다(R4).
// 목록에 없는 사람이 확실히 가진 점수만으로도 열 번째 사람보다 위라면 빠진 것이다.
func (b *bounds) checkMissing(qs []query, vw view, add adder) {
	if len(qs) == 0 {
		return
	}
	// 끝까지 확실히 얻은 점수로도 어떤 응답의 열 번째에 미치지 못하는 사람은 볼 필요가 없다.
	floor := qs[0].entries[topSize-1].score
	for _, q := range qs {
		floor = min(floor, q.entries[topSize-1].score)
	}
	var cands []int32
	for _, v := range b.still {
		if b.initial[v] < floor {
			break
		}
		cands = append(cands, v)
	}
	for _, v := range b.moved {
		if b.initial[v]+b.tally[v].Sure(1<<62) >= floor {
			cands = append(cands, v)
		}
	}
	for _, q := range qs {
		tenth := q.entries[topSize-1]
	scan:
		for _, v := range cands {
			for _, e := range q.entries {
				if e.user == v {
					continue scan
				}
			}
			if lo := b.lo(v, q.span); above(lo, v, tenth.score, tenth.user) {
				add(ruleTop, "%s 에 %s 가 없습니다. 열 번째로 나온 %s 는 %d점인데, %s 는 처음 점수 %d 에 %s초까지 응답을 받은 점수 더하기만 더해도 %d점입니다",
					q.what(vw), userID(v), userID(tenth.user), tenth.score, userID(v), b.initial[v], check.Secs(q.span.Sent-slack), lo)
				break
			}
		}
	}
}

// checkRanks 는 한 사람 조회의 rank 가 그 사람보다 위일 수 있는 사람 수와 맞는지 본다(R5).
func (b *bounds) checkRanks(qs []query, vw view, add adder) {
	for _, q := range qs {
		u := q.user
		lo, hi := b.lo(u, q.span), b.hi(u, q.span)
		sure, maybe := b.stillAbove(hi, u), b.stillAbove(lo, u)
		for _, v := range b.moved {
			if v == u {
				continue
			}
			if above(b.lo(v, q.span), v, hi, u) {
				sure++
			}
			if above(b.hi(v, q.span), v, lo, u) {
				maybe++
			}
		}
		if q.rank-1 < int64(sure) || q.rank-1 > int64(maybe) {
			want := fmt.Sprintf("%d 이상 %d 이하", sure+1, maybe+1)
			if sure == maybe {
				want = strconv.Itoa(sure + 1)
			}
			add(ruleRank, "%s 에 rank %d 로 답했습니다. 그때 이 사람보다 확실히 위인 사람이 %d명, 위일 수 있는 사람이 %d명이라 rank 는 %s 이어야 합니다",
				q.what(vw), q.rank, sure, maybe, want)
		}
	}
}

// ── 확인 ────────────────────────────────────────────────────────────

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}
	b := r.bounds()

	// ── 응답 기록으로 확인 ──────────────────────────────────────────
	// 점수 더하기의 score 는 그 요청까지의 합이다. 그 요청 자신은 Maybe(Done) 에 들어 있고 Sure(Sent) 에는 없다.
	var tops, ones []query
	for _, rec := range r.recs {
		if rec.state != answered {
			continue
		}
		switch rec.kind {
		case kindScore:
			t := b.tally[rec.user]
			lo := r.initial[rec.user] + t.Sure(rec.span.Sent) + rec.points
			hi := r.initial[rec.user] + t.Maybe(rec.span.Done)
			if rec.score < lo || rec.score > hi {
				add(ruleLost, "%s초에 보낸 POST /scores(%s, points %d)에 score %d 로 답했습니다. 그때까지 얻은 점수의 합은 %d 이상 %d 이하입니다",
					check.Secs(rec.span.Sent), userID(rec.user), rec.points, rec.score, lo, hi)
			}
		case kindTop:
			tops = append(tops, query{top: true, span: rec.span, entries: rec.entries})
		case kindUser:
			ones = append(ones, query{user: rec.user, span: rec.span, score: rec.score, rank: rec.rank})
		}
	}
	all := append(append([]query(nil), tops...), ones...)
	b.checkShown(all, duringLoad, add)
	b.checkMissing(r.sample(tops, maxTopChecks), duringLoad, add)
	b.checkRanks(r.sample(ones, maxRankChecks), duringLoad, add)

	// ── 부하가 끝난 뒤 서버에 물어서 확인 ───────────────────────────
	if !check.Sleep(ctx, settle) {
		return vs
	}
	picks := r.finalPicks(b)
	r.askFinal(ctx, env, b, picks, duringLoad, add)
	if ctx.Err() != nil {
		return vs
	}

	// ── 서버를 껐다 켠 뒤에 다시 확인 ───────────────────────────────
	if err := env.RestartApp(ctx); err != nil {
		if ctx.Err() == nil {
			add(ruleLost, "서버를 껐다 켰더니 다시 준비되지 않아 점수가 남아 있는지 확인하지 못했습니다(%v)", err)
		}
		return vs
	}
	r.askFinal(ctx, env, b, picks, afterRestart, add)
	return vs
}

// askFinal 은 맨 위 열 명과 picks 의 순위를 물어보고, 부하 구간의 응답과 같은 방법으로 확인한다.
// 부하가 끝나고 1초 넘게 지났으므로 응답을 받지 못한 점수 더하기가 없는 사람은 범위의 폭이 없다.
func (r *run) askFinal(ctx context.Context, env problem.Env, b *bounds, picks []int32, vw view, add adder) {
	reqs := []problem.Request{topRequest(-1)}
	for _, u := range picks {
		reqs = append(reqs, userRequest(u, -1))
	}
	qs := make([]query, len(reqs))
	replies := check.Ask(ctx, env, reqs, func(i int, resp problem.Response) check.Reply {
		q := &qs[i]
		q.span = check.SpanOf(resp)
		var v problem.Verdict
		if i == 0 {
			q.top = true
			q.entries, v = r.readTop(resp, vw)
		} else {
			q.user = picks[i-1]
			q.score, q.rank, v = readUser(resp, q.user, vw)
		}
		if v.Kind == problem.Violated {
			add(v.Rule, "%s", v.Evidence)
			return check.Broken
		}
		return check.Read
	})
	if ctx.Err() != nil {
		return
	}
	var tops, ones []query
	for i, rep := range replies {
		switch {
		case rep == check.NoReply:
			add("", "%s%s", reqs[i].Path, spaced(vw.note))
		case rep != check.Read:
		case i == 0:
			tops = append(tops, qs[i])
		default:
			ones = append(ones, qs[i])
		}
	}
	b.checkShown(append(append([]query(nil), tops...), ones...), vw, add)
	b.checkMissing(tops, vw, add)
	b.checkRanks(ones, vw, add)
}

// finalPicks 는 부하가 끝난 뒤 순위를 물어볼 사람을 고른다. 같은 순간에 두 번 점수를 얻은 사람, 점수를 얻은 사람,
// 아무나의 순서로 채운다. 같은 씨앗이면 같은 사람을 고른다.
func (r *run) finalPicks(b *bounds) []int32 {
	seen := map[int32]bool{}
	var picks []int32
	take := func(list []int32, upTo int) {
		for _, u := range list {
			if len(picks) >= upTo {
				return
			}
			if !seen[u] {
				seen[u] = true
				picks = append(picks, u)
			}
		}
	}
	var paired []int32
	for _, rec := range r.recs {
		if rec.together {
			paired = append(paired, rec.user)
		}
	}
	take(r.shuffled(paired), finalPaired)
	take(r.shuffled(append([]int32(nil), b.moved...)), finalMoved)
	anyone := make([]int32, 0, finalUsers*2)
	for range finalUsers * 2 {
		anyone = append(anyone, int32(r.rng.IntN(r.users)))
	}
	take(anyone, finalUsers)
	return picks
}

func (r *run) shuffled(list []int32) []int32 {
	r.rng.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
	return list
}

// sample 은 응답이 너무 많으면 limit 개만 고른다. 같은 씨앗이면 같은 것을 고른다.
func (r *run) sample(qs []query, limit int) []query {
	if len(qs) <= limit {
		return qs
	}
	qs = append([]query(nil), qs...)
	r.rng.Shuffle(len(qs), func(i, j int) { qs[i], qs[j] = qs[j], qs[i] })
	return qs[:limit]
}

func commas(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
