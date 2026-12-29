// Package cache 는 느린 원본과 캐시 문제(009-cache)의 채점 내용이다.
//
// 상품 정보는 원본에 있고, 원본은 채점기가 흉내 낸다. 원본은 느리고(0.15초), 한 번에 16개까지만 받고,
// 값이 계속 바뀌고, 높은 단계에서는 몇 초 동안 죽는다. 채점기는 원본의 값이 언제 몇 번째였는지와
// 서버가 원본을 언제 불렀는지를 그대로 안다.
//
// 규칙은 두 가지 방법으로 확인한다.
//   - 응답 하나: 답한 값이 원본에 있던 값인지(R1), 요청을 보낸 무렵의 값인지(R2) 바로 본다.
//   - 원본이 받은 요청: 부하가 끝난 뒤 상품별로 모아, 2초짜리 구간 어디에서든 4번을 넘었는지 본다(R3).
package cache

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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
	ruleFormat = "R1"
	ruleFresh  = "R2"
	ruleCalls  = "R3"
)

// 원본의 동작. 설계서에 적힌 수치다.
const (
	originDelay = 150 * time.Millisecond
	originSlots = 16
)

// 규칙의 수치.
const (
	freshFor     = 2 * time.Second  // 평소에 허용하는 값의 나이
	freshForDown = 10 * time.Second // 원본이 죽어 있던 무렵에 허용하는 값의 나이
	afterDown    = 2 * time.Second  // 원본이 살아난 뒤에도 느슨하게 보는 시간
	callWindow   = 2 * time.Second
	callLimit    = 4
)

// 판정의 여유. 설계서에 적힌 수치다.
const (
	// serverSlack 은 값이 너무 오래됐는지(R2)와 원본을 너무 자주 불렀는지(R3)를 볼 때의 여유다.
	// 채점기가 아는 것은 원본이 값을 답한 순간과 원본에 호출이 닿은 순간이다. 서버가 그 답을 읽은 순간은 그보다 늦고,
	// 서버가 원본을 부른 순간은 그보다 이르다. CPU 제한에 걸린 서버는 한 번에 수십 ms 를 멈추므로 그 차이가 그만큼 벌어진다.
	// 이만큼은 서버가 규칙을 어긴 것으로 보지 않는다.
	serverSlack = 200 * time.Millisecond
	// clockSlack 은 아직 원본에 없던 값으로 답했는지 볼 때의 여유다. 원본의 값이 바뀐 시각과 응답을 받은 시각은
	// 채점기가 같은 시계로 잰 것이라 작게 둔다.
	clockSlack = 50 * time.Millisecond
)

// 요청 계획의 수치.
const (
	hotSize       = 20  // 요청이 몰리는 상품 수. 어느 상품인지는 씨앗으로 정한다
	zipfExponent  = 1.1 // 몰리는 상품 안에서의 쏠림
	tailPerSecMax = 15  // 나머지 상품에 가는 요청은 초당 이 수까지(단계의 rate 의 10% 를 넘지 않는다)
	missingEvery  = 30  // 이 가운데 한 건은 없는 상품
	missingCount  = 20  // 되풀이해서 묻는 없는 상품의 수
	burstWindow   = 200 * time.Millisecond
	rushRunMax    = 30 // 몇 초마다 한 상품에 이어서 보내는 요청 수(단계의 rate/5 를 넘지 않는다)
	warmLead      = 2 * time.Second
	hotGapMin     = 1 * time.Second // 몰리는 상품의 값이 바뀌는 간격
	hotGapMax     = 3 * time.Second
	tailGapMean   = 100 * time.Second // 나머지 상품의 값이 바뀌는 평균 간격
	scheduleExtra = 30 * time.Second  // 채점 구간이 끝난 뒤로도 시각표를 이만큼 더 만든다
)

// 테스트에서 짧게 줄일 수 있게 변수로 둔다.
var (
	downAt    = 8 * time.Second // 원본이 죽기 시작하는 시각(채점 구간 시작부터)
	rushEvery = 3 * time.Second // 처음 몰린 뒤로 이 간격마다 새 상품 하나에 요청이 몰린다
)

type cacheProblem struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("009-cache/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		n := lv.Params["products"]
		if n < hotSize+rushCount(lv)+100 || n >= 900000 {
			panic(fmt.Sprintf("009-cache %d단계: products 가 너무 적거나(몰리는 상품 + 따로 떼어 둘 상품 + 100) 없는 상품의 번호(900000~)와 겹친다", lv.Level))
		}
		if down := lv.Params["down_sec"]; down > 0 && downAt+time.Duration(down)*time.Second+afterDown > time.Duration(lv.DurationSec)*time.Second {
			panic(fmt.Sprintf("009-cache %d단계: 원본이 살아난 뒤 채점 구간이 %v 이상 남아야 한다", lv.Level, afterDown))
		}
	}
	problem.Register(&cacheProblem{meta: m})
}

func (c *cacheProblem) Meta() problem.Meta { return c.meta }

// rushCount 는 처음 몰리는 것과 그 뒤로 몇 초마다 몰리는 것을 합한 횟수다. 그만큼 상품을 따로 떼어 둔다.
func rushCount(lv problem.Level) int {
	return 1 + int(time.Duration(lv.DurationSec)*time.Second/rushEvery)
}

// productID 는 n번 상품의 id 다. 1번이 가장 인기 있다.
func productID(n int) string { return fmt.Sprintf("p-%06d", n) }

// missingID 는 원본에 없는 m번째 상품의 id 다.
func missingID(m int) string { return fmt.Sprintf("p-9%05d", m) }

// target 은 요청 하나가 묻는 상품이다. 양수면 있는 상품의 번호, 음수면 -(없는 상품의 순번+1).
type target int32

func (t target) id() string {
	if t < 0 {
		return missingID(int(-t) - 1)
	}
	return productID(int(t))
}

type run struct {
	products int
	down     time.Duration
	downFrom time.Duration // down > 0 일 때만 뜻이 있다
	downTo   time.Duration

	// 상품마다 값이 바뀌는 시각. n번 상품은 changes[offsets[n-1]:offsets[n]] 이다.
	changes []time.Duration
	offsets []int32
	salt    uint64
	byRank  []int32 // 인기 순위(1부터) → 상품 번호
	rankOf  []int32 // 상품 번호 → 인기 순위

	plan      []target
	instances []int8 // -1 이면 채점기가 번갈아 고른다
	warmup    []target

	clock    check.Clock
	inFlight atomic.Int32
	mu       sync.Mutex
	calls    []call // 채점 구간이 시작한 뒤 원본이 받은 요청
}

type call struct {
	at     time.Duration
	id     string
	status int // 원본이 답한 상태. 아직 답하지 않았으면 0
}

func (c *cacheProblem) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	r := &run{
		products: lv.Params["products"],
		down:     time.Duration(lv.Params["down_sec"]) * time.Second,
		salt:     rng.Uint64(),
	}
	r.downFrom, r.downTo = downAt, downAt+r.down
	r.byRank, r.rankOf = make([]int32, r.products+1), make([]int32, r.products+1)
	for i, n := range rng.Perm(r.products) {
		r.byRank[i+1], r.rankOf[n+1] = int32(n+1), int32(i+1)
	}
	r.buildSchedule(time.Duration(lv.DurationSec)*time.Second+burstWindow+scheduleExtra, rng)
	// 계획은 인기 순위로 만들고 상품 번호로 바꾼다.
	r.plan, r.instances, r.warmup = buildPlan(lv, r.products, r.down, rng)
	for _, list := range [][]target{r.plan, r.warmup} {
		for i, t := range list {
			if t > 0 {
				list[i] = target(r.byRank[t])
			}
		}
	}
	return r
}

// ── 원본의 값 ────────────────────────────────────────────────────────

// buildSchedule 은 상품마다 값이 바뀌는 시각을 미리 정한다. 몰리는 상품은 1~3초마다, 나머지는 드물게 바뀐다.
func (r *run) buildSchedule(until time.Duration, rng *rand.Rand) {
	r.offsets = make([]int32, r.products+1)
	r.changes = make([]time.Duration, 0, r.products*int(until/tailGapMean+1)+hotSize*int(until/hotGapMin))
	for n := 1; n <= r.products; n++ {
		var t time.Duration
		if r.rankOf[n] <= hotSize {
			t = time.Duration(rng.Int64N(int64(hotGapMax)))
			for ; t < until; t += hotGapMin + time.Duration(rng.Int64N(int64(hotGapMax-hotGapMin))) {
				r.changes = append(r.changes, t)
			}
		} else {
			for t = time.Duration(rng.ExpFloat64() * float64(tailGapMean)); t < until; t += time.Duration(rng.ExpFloat64() * float64(tailGapMean)) {
				r.changes = append(r.changes, t)
			}
		}
		r.offsets[n] = int32(len(r.changes))
	}
}

func (r *run) changesOf(n int) []time.Duration { return r.changes[r.offsets[n-1]:r.offsets[n]] }

// versionAt 은 n번 상품이 at 시각에 몇 번째 값이었는지다. 채점 구간이 시작하기 전은 1 이다.
func (r *run) versionAt(n int, at time.Duration) int {
	if at < 0 {
		return 1
	}
	ch := r.changesOf(n)
	return 1 + sort.Search(len(ch), func(i int) bool { return ch[i] > at })
}

// changedAt 은 n번 상품이 v번째 값이 된 시각이다(v 는 2 이상).
func (r *run) changedAt(n, v int) time.Duration { return r.changesOf(n)[v-2] }

func (r *run) lastVersion(n int) int { return 1 + len(r.changesOf(n)) }

// priceOf 는 n번 상품의 v번째 값의 가격이다. 바로 앞 값과는 늘 다르다.
func (r *run) priceOf(n, v int) int64 {
	h := mix(r.salt ^ uint64(n))
	a, step := h%990, 1+(h>>20)%989
	return 1000 + 100*int64((a+uint64(v)*step)%990)
}

func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// parseProduct 는 id 가 있는 상품이면 그 번호를, 아니면 0 을 돌려준다.
// 번호는 숫자 여섯 자리로만 받는다. 같은 상품을 다른 글자열(p-+00042 같은 것)로 물을 수 없다.
func (r *run) parseProduct(id string) int {
	digits, ok := strings.CutPrefix(id, "p-")
	if !ok || len(digits) != 6 {
		return 0
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0
		}
	}
	n, _ := strconv.Atoi(digits)
	if n < 1 || n > r.products {
		return 0
	}
	return n
}

func (r *run) isDown(at time.Duration) bool {
	return r.down > 0 && at >= r.downFrom && at < r.downTo
}

// ── 원본 ────────────────────────────────────────────────────────────

func (r *run) Started(at time.Time) { r.clock.Start(at) }

func (r *run) Stubs() map[string]http.Handler {
	return map[string]http.Handler{"origin": http.HandlerFunc(r.serveOrigin)}
}

func (r *run) serveOrigin(w http.ResponseWriter, req *http.Request) {
	id, ok := strings.CutPrefix(req.URL.Path, "/products/")
	if req.Method != http.MethodGet || !ok || id == "" || strings.Contains(id, "/") {
		reply(w, http.StatusNotFound, `{"error":"NOT_FOUND"}`)
		return
	}
	arrived := r.clock.Now()
	slot := -1
	if arrived != check.NotStarted {
		r.mu.Lock()
		slot = len(r.calls)
		r.calls = append(r.calls, call{at: arrived, id: id})
		r.mu.Unlock()
	}
	if r.isDown(arrived) {
		reply(w, http.StatusServiceUnavailable, `{"error":"DOWN"}`)
		r.answered(slot, http.StatusServiceUnavailable)
		return
	}
	if r.inFlight.Add(1) > originSlots {
		r.inFlight.Add(-1)
		reply(w, http.StatusServiceUnavailable, `{"error":"BUSY"}`)
		r.answered(slot, http.StatusServiceUnavailable)
		return
	}
	defer r.inFlight.Add(-1)
	select {
	case <-time.After(originDelay):
	case <-req.Context().Done():
		return
	}
	n := r.parseProduct(id)
	if n == 0 {
		reply(w, http.StatusNotFound, `{"error":"NOT_FOUND"}`)
		r.answered(slot, http.StatusNotFound)
		return
	}
	v := r.versionAt(n, r.clock.Now())
	reply(w, http.StatusOK, fmt.Sprintf(`{"id":%q,"price":%d,"version":%d}`, id, r.priceOf(n, v), v))
	r.answered(slot, http.StatusOK)
}

// answered 는 원본이 받은 요청 기록에 답한 상태를 적는다.
func (r *run) answered(slot, status int) {
	if slot < 0 {
		return
	}
	r.mu.Lock()
	r.calls[slot].status = status
	r.mu.Unlock()
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// ── 요청 계획 ────────────────────────────────────────────────────────

// buildPlan 은 채점 구간과 준비 구간에 어떤 상품을 어느 서버에 물을지 정한다.
//
//   - 대부분은 인기 순위가 높은 상품 몇 개에 몰리고(지프 분포), 일부는 나머지 상품 가운데 아무것이나 묻는다.
//     여기서 상품은 인기 순위로 적는다. 상품 번호로는 NewLevelRun 이 바꾼다.
//   - 서른 건에 한 건은 없는 상품을 묻는다. 없는 상품은 몇 개뿐이라 되풀이된다.
//   - 처음 몰리는 구간과 그 뒤로 몇 초마다는, 한 번도 묻지 않은 상품 하나에 요청이 이어진다.
//   - 원본이 죽기 2초 전부터 살아날 때까지는 따뜻한 묶음(가장 인기 있는 상품들)만 묻는다.
//     죽기 전 2초 안에서는 묶음의 상품마다 두 서버에 차례로 한 번씩 먼저 묻는다.
func buildPlan(lv problem.Level, products int, down time.Duration, rng *rand.Rand) (plan []target, instances []int8, warmup []target) {
	total := lv.Requests()
	plan = make([]target, total)
	instances = make([]int8, total)
	at := func(i int) time.Duration {
		if i < lv.Burst {
			return time.Duration(float64(i) * float64(burstWindow) / float64(lv.Burst))
		}
		after := time.Duration(0)
		if lv.Burst > 0 {
			after = burstWindow
		}
		return after + time.Duration(float64(i-lv.Burst)*float64(time.Second)/float64(lv.Rate))
	}
	firstAt := func(t time.Duration) int { return sort.Search(total, func(i int) bool { return at(i) >= t }) }

	hot := zipfCDF(hotSize)
	tailShare := float64(min(tailPerSecMax, max(1, lv.Rate/10))) / float64(lv.Rate)
	rushes := rushCount(lv)
	tailHi := products - rushes // 이보다 낮은 순위는 몰리는 요청용으로 떼어 둔다
	pick := func() target {
		if rng.IntN(missingEvery) == 0 {
			return target(-1 - rng.IntN(missingCount))
		}
		if rng.Float64() < tailShare {
			return target(hotSize + 1 + rng.IntN(tailHi-hotSize))
		}
		return target(1 + pickCDF(hot, rng.Float64()))
	}
	for i := range plan {
		plan[i], instances[i] = pick(), -1
	}

	// 따뜻한 묶음만 묻는 구간.
	warmFrom, warmTo := total, total
	if down > 0 {
		warmFrom, warmTo = firstAt(downAt-warmLead), firstAt(downAt+down)
		size := min(hotSize, (firstAt(downAt)-warmFrom)/2)
		warm := zipfCDF(size)
		for j, i := 0, warmFrom; i < warmTo; i, j = i+1, j+1 {
			if j < 2*size {
				plan[i] = target(1 + j/2)
			} else {
				plan[i] = target(1 + pickCDF(warm, rng.Float64()))
			}
			instances[i] = int8(j % 2)
		}
	}

	// 몰리는 요청. 상품은 순위가 가장 낮은 것부터 하나씩 쓴다.
	rushProduct := products
	for i := 0; i < lv.Burst; i++ {
		plan[i] = target(rushProduct)
	}
	run := min(rushRunMax, max(1, lv.Rate/5))
	for k := 1; k < rushes; k++ {
		rushProduct--
		from := firstAt(time.Duration(k) * rushEvery)
		to := min(from+run, total)
		if from >= total || (to > warmFrom && from < warmTo) {
			continue
		}
		for i := from; i < to; i++ {
			plan[i] = target(rushProduct)
		}
	}

	warmup = make([]target, lv.Rate*lv.WarmupSec)
	for i := range warmup {
		warmup[i] = pick()
	}
	return plan, instances, warmup
}

// zipfCDF 는 1..n 번째가 뽑힐 누적 확률이다. k번째의 무게는 1/k^지수다.
func zipfCDF(n int) []float64 {
	cdf := make([]float64, n)
	sum := 0.0
	for k := 1; k <= n; k++ {
		sum += math.Pow(float64(k), -zipfExponent)
		cdf[k-1] = sum
	}
	for k := range cdf {
		cdf[k] /= sum
	}
	return cdf
}

// pickCDF 는 u(0 이상 1 미만)에 해당하는 칸의 순번(0부터)이다.
func pickCDF(cdf []float64, u float64) int {
	return min(sort.SearchFloat64s(cdf, u), len(cdf)-1)
}

func productRequest(t target, instance int8, data any) problem.Request {
	return problem.Request{Instance: int(instance), Path: "/products/" + t.id(), Data: data}
}

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func (r *run) Warmup(i int) problem.Request {
	return productRequest(r.warmup[i%len(r.warmup)], -1, nil)
}

func (r *run) Next(i int) problem.Request {
	return productRequest(r.plan[i], r.instances[i], r.plan[i])
}

// ── 응답 하나 ────────────────────────────────────────────────────────

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	if resp.Status >= 500 {
		return problem.Fail()
	}
	t := req.Data.(target)
	id := t.id()
	if t < 0 {
		if resp.Status != http.StatusNotFound {
			return problem.Break(ruleFormat, fmt.Sprintf("원본에 없는 상품 %s 를 물었더니 상태 %d, 본문 %q 로 답했습니다(404 여야 합니다)",
				id, resp.Status, check.Clip(string(resp.Body), 60)))
		}
		return problem.Pass()
	}
	n := int(t)
	if resp.Status != http.StatusOK {
		return problem.Break(ruleFormat, fmt.Sprintf("원본에 있는 상품 %s 를 물었더니 상태 %d, 본문 %q 로 답했습니다(있는 상품에는 상태 200 으로 답하고, 규칙에 맞게 답할 수 없으면 5xx 로 답해야 합니다)",
			id, resp.Status, check.Clip(string(resp.Body), 60)))
	}
	body, wrong := parseBody(resp.Body)
	if wrong != "" {
		return problem.Break(ruleFormat, fmt.Sprintf("원본에 있는 상품 %s 를 물었더니 상태 200, 본문 %q 로 답했습니다(%s)",
			id, check.Clip(string(resp.Body), 60), wrong))
	}
	v := *body.Version
	switch {
	case *body.ID != id:
		return problem.Break(ruleFormat, fmt.Sprintf("상품 %s 를 물었더니 id 를 %q 로 답했습니다", id, check.Clip(*body.ID, 30)))
	case v < 1 || v > r.lastVersion(n):
		return problem.Break(ruleFormat, fmt.Sprintf("상품 %s 를 물었더니 version %d 로 답했습니다. 원본에 그런 version 은 없었습니다", id, v))
	case *body.Price != r.priceOf(n, v):
		return problem.Break(ruleFormat, fmt.Sprintf("상품 %s 를 물었더니 version %d, price %d 로 답했습니다. 원본에서 version %d 의 가격은 %d 였습니다",
			id, v, *body.Price, v, r.priceOf(n, v)))
	}
	return r.checkFresh(n, v, check.SpanOf(resp))
}

// productBody 는 상품 조회 응답의 본문이다.
type productBody struct {
	ID      *string `json:"id"`
	Price   *int64  `json:"price"`
	Version *int    `json:"version"`
}

// parseBody 는 본문을 읽는다. 설계서의 형식이 아니면 무엇이 다른지를 wrong 에 적어 돌려준다.
func parseBody(raw []byte) (body productBody, wrong string) {
	if err := json.Unmarshal(raw, &body); err != nil {
		var te *json.UnmarshalTypeError
		if errors.As(err, &te) {
			field := te.Field
			if i := strings.LastIndexByte(field, '.'); i >= 0 {
				field = field[i+1:]
			}
			switch field {
			case "id":
				return body, "id 값이 글자열이 아닙니다"
			case "price", "version":
				return body, field + " 값을 정수로 읽을 수 없습니다"
			}
		}
		return body, "본문을 id, price, version 이 든 JSON 객체로 읽을 수 없습니다"
	}
	var missing []string
	if body.ID == nil {
		missing = append(missing, "id")
	}
	if body.Price == nil {
		missing = append(missing, "price")
	}
	if body.Version == nil {
		missing = append(missing, "version")
	}
	if len(missing) > 0 {
		return body, "본문에 " + strings.Join(missing, ", ") + " 값이 없습니다"
	}
	return body, ""
}

// checkFresh 는 응답의 version 이 요청 구간에 맞는 값인지 본다.
//
//   - 아직 원본에 없던 값이면 위반이다. 응답을 받은 시각에서 clockSlack 뒤까지도 원본에 없던 값이다.
//   - 너무 오래된 값이면 위반이다. 보낸 시각의 freshFor 전보다 serverSlack 더 앞선 때에 원본이 이미 다음 값으로
//     바뀌어 있었으면 그렇다. 서버가 그 값을 언제 받았는지는 채점기가 알 수 없으므로 보지 않는다.
//   - 원본이 죽어 있던 무렵의 요청은 freshFor 대신 freshForDown 으로 본다. 응답을 받은 시각이 원본이 죽은 뒤이고,
//     보낸 시각이 원본이 살아나고 afterDown 이 지나기 전인 요청이다. 이 두 시각을 볼 때도 serverSlack 을 둔다.
func (r *run) checkFresh(n, v int, span check.Span) problem.Verdict {
	id := productID(n)
	if latest := r.versionAt(n, span.Done+clockSlack); v > latest {
		return problem.Break(ruleFresh, fmt.Sprintf("상품 %s 를 %s초에 물었더니 %s초에 version %d 로 답했습니다. 원본은 %s초에야 version %d 가 됐습니다",
			id, check.Secs(span.Sent), check.Secs(span.Done), v, check.Secs(r.changedAt(n, v)), v))
	}
	died := r.down > 0 && span.Done >= r.downFrom-serverSlack
	graceEnd := r.downTo + afterDown + serverSlack
	age := freshFor
	if died && span.Sent <= graceEnd {
		age = freshForDown
	}
	floor := span.Sent - age - serverSlack
	need := r.versionAt(n, floor)
	if v >= need {
		return problem.Pass()
	}
	// 근거에는 판정에 쓴 시각을 그대로 적는다: 보낸 시각, 견준 시각(floor), 원본의 값이 바뀐 시각.
	ev := fmt.Sprintf("상품 %s 를 %s초에 물었더니 version %d 로 답했습니다. 보내기 %s초 전보다 %s초(여유) 더 앞선 %s초에도 원본은 이미 version %d 로 바뀌어 있었습니다(%s초에 바뀜)",
		id, check.Secs(span.Sent), v, plain(age), plain(serverSlack), check.Secs(floor), need, check.Secs(r.changedAt(n, need)))
	switch {
	case died && age == freshForDown:
		ev += fmt.Sprintf(". 원본이 %s초부터 %s초까지 죽어 있었기 때문에 %s초 전 값까지 되는 요청이었습니다",
			check.Secs(r.downFrom), check.Secs(r.downTo), plain(freshForDown))
	case died:
		ev += fmt.Sprintf(". 원본은 %s초부터 %s초까지 죽어 있었습니다. %s초 전 값까지 되는 것은 살아난 뒤 %s초에 여유 %s초를 더한 %s초까지 보낸 요청입니다",
			check.Secs(r.downFrom), check.Secs(r.downTo), plain(freshForDown), plain(afterDown), plain(serverSlack), check.Secs(graceEnd))
	}
	return problem.Break(ruleFresh, ev)
}

// plain 은 길이를 "2", "0.2" 처럼 초로 적는다. 근거 문장에 규칙의 수치를 옮길 때 쓴다.
func plain(d time.Duration) string { return strconv.FormatFloat(d.Seconds(), 'g', -1, 64) }

// ── 부하가 끝난 뒤 ───────────────────────────────────────────────────

func (r *run) Verify(context.Context, problem.Env) []problem.Violation {
	r.mu.Lock()
	byID := map[string][]call{}
	for _, c := range r.calls {
		byID[c.id] = append(byID[c.id], c)
	}
	r.mu.Unlock()

	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var vs []problem.Violation
	for _, id := range ids {
		w := busiest(byID[id])
		if len(w) <= callLimit {
			continue
		}
		refused := 0
		for _, c := range w {
			if c.status >= 500 {
				refused++
			}
		}
		vs = append(vs, problem.Violation{Rule: ruleCalls, Evidence: fmt.Sprintf(
			"원본이 상품 %s 에 대한 요청을 %s초부터 %s초까지 %d번 받았습니다(두 서버가 부른 것을 합쳐 셌고, 그 가운데 %d번은 503 으로 답했습니다. %s초 동안 %d번까지이고, 여유 %s초를 빼 %s초 안에 도착한 것만 함께 셌습니다)",
			check.Clip(id, 30), check.Secs(w[0].at), check.Secs(w[len(w)-1].at), len(w), refused,
			plain(callWindow), callLimit, plain(serverSlack), plain(callWindow-serverSlack))})
	}
	return vs
}

// busiest 는 원본이 받은 시각으로 늘어놓았을 때, 길이 callWindow 에서 serverSlack 을 뺀 구간에 가장 많이 들어 있는 호출들이다.
// 구간을 여유만큼 줄여서 보므로, 서버가 부른 간격보다 원본에 닿은 간격이 조금 좁아진 것은 세지 않는다.
func busiest(calls []call) []call {
	sort.Slice(calls, func(i, j int) bool { return calls[i].at < calls[j].at })
	window := callWindow - serverSlack
	from, to := 0, 0
	j := 0
	for i := range calls {
		for j < len(calls) && calls[j].at < calls[i].at+window {
			j++
		}
		if j-i > to-from {
			from, to = i, j
		}
	}
	return calls[from:to]
}
