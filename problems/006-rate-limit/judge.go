// Package ratelimit 은 호출 한도 문제(006-rate-limit)의 채점 내용이다.
//
// 클라이언트마다 토큰 통 모양의 한도가 있다. 채점기는 세 종류의 클라이언트로 부른다.
//   - 얌전한 곳: 한도의 절반 이하로 고르게 부른다. 한 번도 막히면 안 된다.
//   - 쏟아붓는 곳: 한도의 두 배에서 다섯 배로 계속 부른다. 일부 호출은 두 건을 같은 순간에 서로 다른 서버로 보낸다.
//   - 몰아서 부르는 곳: 통이 가득 찰 만큼 쉬었다가 burst 의 세 배를 몰아서 부른다.
//
// 요청 계획은 단계를 시작할 때 씨앗으로 모두 정한다. 응답에 따라 달라지지 않는다.
// 응답은 요청 차례의 자리에 적어 두었다가, 부하가 끝난 뒤 클라이언트마다 모아서 본다.
//   - 넘겨 통과시켰는지: 보낸 시각과 응답을 받은 시각이 모두 어떤 구간 안에 든 ALLOWED 만 센다. 그 호출들은 그 구간 안에서 처리됐다.
//   - 덜 통과시켰는지: 응답을 받지 못한 호출은 통과했을 수도 있다고 보고 ALLOWED 와 함께 센다.
//
// 마지막으로 서버를 껐다 켜고, 쉬고 있던 클라이언트 몇 곳으로 한꺼번에 불러 등록한 한도가 남아 있는지 본다.
package ratelimit

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"time"

	"loadleague/internal/check"
	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat = "R1"
	ruleOver   = "R2"
	ruleUnder  = "R3"
	ruleKeep   = "R4"
)

// 설계서가 준 여유. 넘겨 통과시키는 쪽은 1.1배 + 1, 덜 통과시키는 쪽은 0.9배다.
const (
	overSlack  = 1.1
	underSlack = 0.9
)

// overWindows 는 넘겨 통과시켰는지 보는 구간의 길이다. 채점 구간 전체도 따로 본다.
var overWindows = []time.Duration{time.Second, 2 * time.Second, 5 * time.Second}

// 준비 구간에서만 쓰는 클라이언트. 채점하는 클라이언트의 통을 건드리지 않는다.
const (
	warmupClients   = 20
	warmupPerSecond = 50
	warmupBurst     = 100
)

// 서버를 껐다 켠 뒤 확인하는 클라이언트 수와, 그 전에 서버를 데우려고 준비 구간의 클라이언트로 부르는 수.
const (
	restartClients   = 5
	restartWarmCalls = 40
)

// restartCalls 는 서버를 껐다 켠 뒤 한 곳에 한꺼번에 보내는 호출 수다. burst 보다 넉넉히 많다.
func restartCalls(c *client) int { return 2*c.burst + 20 }

type rateLimit struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("006-rate-limit/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		if lv.Burst != 0 {
			panic(fmt.Sprintf("006-rate-limit %d단계: burst 는 쓰지 않는다", lv.Level))
		}
		if err := feasible(lv.Rate, lv.DurationSec, lv.Params["clients"]); err != nil {
			panic(fmt.Sprintf("006-rate-limit %d단계: %v", lv.Level, err))
		}
	}
	problem.Register(&rateLimit{meta: m})
}

func (p *rateLimit) Meta() problem.Meta { return p.meta }

func (p *rateLimit) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	rng := rand.New(rand.NewPCG(seed, uint64(lv.Level)))
	pl, err := newPlan(lv.Rate, lv.DurationSec, lv.Params["clients"], rng)
	if err != nil {
		// init 에서 단계의 수치를 확인했으므로 여기에 오지 않는다.
		panic(fmt.Sprintf("006-rate-limit %d단계의 요청 계획을 세우지 못했다: %v", lv.Level, err))
	}
	r := &run{plan: pl, rng: rng, records: make([]record, len(pl.owner))}
	r.now = r.clock.Now
	return r
}

// ── 요청 계획 ─────────────────────────────────────────────────────

type kind uint8

const (
	polite  kind = iota // 한도의 절반 이하로 고르게 부른다
	flood               // 한도의 두 배에서 다섯 배로 계속 부른다
	burster             // 쉬었다가 burst 의 세 배를 몰아서 부른다
)

func (k kind) String() string {
	switch k {
	case polite:
		return "얌전한 곳"
	case flood:
		return "쏟아붓는 곳"
	}
	return "몰아서 부르는 곳"
}

// client 는 채점하는 클라이언트 하나다.
type client struct {
	name      string
	kind      kind
	perSecond int
	burst     int
	speed     float64 // 계획한 평균 속도(초당 건수)
	calls     []int   // 이 클라이언트의 요청 차례. 앞에서부터
	groups    []int   // burster: 몰아 부르기마다 calls 안의 시작 위치
	oneSide   bool    // flood: 앞 절반은 한 서버로만, 뒤 절반은 다른 서버로만 부른다
}

// group 은 몰아 부르기 g 번째의 요청 차례들이다.
func (c *client) group(g int) []int {
	end := len(c.calls)
	if g+1 < len(c.groups) {
		end = c.groups[g+1]
	}
	return c.calls[c.groups[g]:end]
}

type plan struct {
	rate     int
	clients  []client
	owner    []int32 // 차례마다 부르는 클라이언트
	together []bool  // 차례 i 를 바로 앞 차례와 같은 순간에 보내는지
	server   []int8  // 차례마다 보낼 서버(0부터)
}

// 종류별 비율(열에 몇)과 계획에 쓰는 값들.
const (
	floodTenths   = 3
	bursterTenths = 2

	politeMinSpeed = 0.5
	politeMaxSpeed = 5.0

	floodMinPerSecond = 2
	floodMaxPerSecond = 20
	floodMinTimes     = 2.0 // 한도의 몇 배로 부르는지
	floodMaxTimes     = 5.0
	floodMinBurst     = 5
	floodMaxBurst     = 50
	floodPairShare    = 0.3 // 쏟아붓는 곳의 호출 가운데 앞 호출과 같은 순간에 다른 서버로 보내는 몫
	floodOneSideEvery = 3   // 쏟아붓는 곳 가운데 몇 곳에 한 곳을 한쪽 서버로만 부르게 하는지
	pairLookahead     = 8   // 함께 보낼 두 차례를 찾아 앞으로 살펴보는 빈 차례 수

	burstMinPerSecond = 2
	burstMaxPerSecond = 10
	burstMinBurst     = 10
	burstMaxBurst     = 100
	burstTimes        = 3 // 한 번에 몰아 부르는 수는 burst 의 몇 배인지
	// 몰아 부를 때는 짝수 번째 차례만 쓴다. 다른 클라이언트의 호출이 그동안 끊기지 않게 하려는 것이다.
	burstSpread = 2
	// 몰아 부르기 사이에 쉬는 시간은 burst/perSecond + restMargin 초보다 길다.
	restMargin = 1.2

	// 계획의 총량을 전체 차례 수보다 조금 작게 잡는다. 남는 차례는 쏟아붓는 곳이 채운다.
	planHeadroom = 0.97
	// 몰아 부르는 호출은 전체 차례의 이만큼을 넘지 않는다. 짝수 번째 차례가 몰아 부르기로 모두 차지 않게 한다.
	burstShare = 0.25
)

// counts 는 클라이언트 수를 종류별로 나눈다.
func counts(clients int) (nPolite, nFlood, nBurst int) {
	nFlood = (clients*floodTenths + 5) / 10
	nBurst = (clients*bursterTenths + 5) / 10
	return clients - nFlood - nBurst, nFlood, nBurst
}

// feasible 은 모든 클라이언트를 가장 작은 값으로 잡아도 단계의 요청 수 안에 들어가는지 본다.
func feasible(rate, seconds, clients int) error {
	if clients < 10 {
		return fmt.Errorf("params.clients 는 10 이상이어야 한다: %d", clients)
	}
	np, nf, nb := counts(clients)
	least := float64(seconds) * (float64(np)*politeMinSpeed + float64(nf)*(floodMinTimes*1.1)*floodMinPerSecond)
	least += float64(nb * burstTimes * burstMinBurst)
	if least > planHeadroom*float64(rate*seconds) {
		return fmt.Errorf("클라이언트 %d곳을 가장 작게 불러도 %.0f건이라 요청 수 %d건에 들어가지 않는다", clients, least, rate*seconds)
	}
	return nil
}

// draw 는 클라이언트마다 뽑아 두는 난수다. 계획의 크기를 맞추는 동안 같은 값을 쓴다.
type draw struct {
	kind       kind
	u1, u2, u3 float64
	perSecond  int // burster 의 perSecond
	burst      int // flood 의 burst
}

// shape 는 크기 λ(0~1)에서 클라이언트 하나의 값이다. λ 가 클수록 더 많이 부른다.
type shape struct {
	speed     float64 // polite: 초당 건수, flood: 초당 건수
	times     float64 // flood: 한도의 몇 배로 부르는지
	burst     int     // burster
	bursts    int     // burster: 몰아 부르는 횟수
	perSecond int     // burster
}

func shapeOf(d draw, lambda float64, rate, seconds int) shape {
	switch d.kind {
	case polite:
		return shape{speed: politeMinSpeed + (politeMaxSpeed-politeMinSpeed)*lambda*d.u1}
	case flood:
		times := floodMinTimes*1.1 + (floodMaxTimes*0.96-floodMinTimes*1.1)*lambda*d.u1
		ps := floodMinPerSecond + (floodMaxPerSecond*0.95-floodMinPerSecond)*lambda*d.u2
		return shape{speed: times * ps, times: times}
	}
	b := burstMinBurst + int(math.Round(float64(burstMaxBurst-burstMinBurst)*lambda*d.u1))
	most := maxBursts(b, d.perSecond, rate, seconds)
	n := 1 + int(math.Round(float64(most-1)*lambda*d.u2))
	return shape{burst: b, bursts: n, perSecond: d.perSecond}
}

// burstSlots 는 몰아 부르기 한 번이 차지하는 차례 수의 어림값이다.
func burstSlots(b int) int { return burstTimes * b * burstSpread }

func restSlots(b, ps, rate int) int {
	return int(math.Ceil((float64(b)/float64(ps) + restMargin) * float64(rate)))
}

// maxBursts 는 채점 구간 안에 몰아 부르기를 몇 번까지 넣을 수 있는지다.
func maxBursts(b, ps, rate, seconds int) int {
	room := int(0.95 * float64(rate*seconds))
	n := (room + restSlots(b, ps, rate)) / (burstSlots(b) + restSlots(b, ps, rate))
	return max(1, n)
}

// demand 는 크기 lambda 에서 종류별로 부르는 수의 합이다. 몰아서 부르는 곳은 크기를 burstCap 까지만 키운다.
func demand(draws []draw, lambda, burstCap float64, rate, seconds int) (calm, bursts float64) {
	for _, d := range draws {
		if d.kind == burster {
			s := shapeOf(d, min(lambda, burstCap), rate, seconds)
			bursts += float64(burstTimes * s.burst * s.bursts)
			continue
		}
		calm += shapeOf(d, lambda, rate, seconds).speed * float64(seconds)
	}
	return calm, bursts
}

// largest 는 ok 가 참인 가장 큰 크기(0~1)를 찾는다. ok 는 크기가 클수록 거짓이 되어야 한다.
func largest(ok func(lambda float64) bool) float64 {
	lo, hi := 0.0, 1.0
	for range 40 {
		if mid := (lo + hi) / 2; ok(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo
}

// newPlan 은 단계 하나의 요청 계획을 세운다. 차례 i 는 i/rate 초에 나간다.
//
// 먼저 클라이언트마다 보낼 속도를 정하고, 한도는 그 속도에 맞춰 정한다. 차례는 얌전한 곳, 몰아서 부르는 곳,
// 쏟아붓는 곳의 순서로 채운다. 얌전한 곳은 바라는 차례가 이미 찼으면 가장 가까운 빈 차례로 민다.
func newPlan(rate, seconds, clients int, rng *rand.Rand) (*plan, error) {
	if err := feasible(rate, seconds, clients); err != nil {
		return nil, err
	}
	total := rate * seconds
	np, nf, nb := counts(clients)
	kinds := make([]kind, 0, clients)
	for range np {
		kinds = append(kinds, polite)
	}
	for range nf {
		kinds = append(kinds, flood)
	}
	for range nb {
		kinds = append(kinds, burster)
	}
	rng.Shuffle(len(kinds), func(i, j int) { kinds[i], kinds[j] = kinds[j], kinds[i] })
	draws := make([]draw, clients)
	for i, k := range kinds {
		draws[i] = draw{
			kind: k, u1: rng.Float64(), u2: rng.Float64(), u3: rng.Float64(),
			perSecond: burstMinPerSecond + rng.IntN(burstMaxPerSecond-burstMinPerSecond+1),
			burst:     floodMinBurst + rng.IntN(floodMaxBurst-floodMinBurst+1),
		}
	}

	// 전체 요청 수에 맞는 크기를 찾는다.
	burstCap := largest(func(l float64) bool {
		_, b := demand(draws, l, l, rate, seconds)
		return b <= burstShare*float64(total)
	})
	lambda := largest(func(l float64) bool {
		calm, b := demand(draws, l, burstCap, rate, seconds)
		return calm+b <= planHeadroom*float64(total)
	})

	pl := &plan{rate: rate, clients: make([]client, clients), owner: make([]int32, total), together: make([]bool, total), server: make([]int8, total)}
	for i := range pl.owner {
		pl.owner[i], pl.server[i] = -1, -1
	}
	shapes := make([]shape, clients)
	for i, d := range draws {
		if d.kind == burster {
			shapes[i] = shapeOf(d, min(lambda, burstCap), rate, seconds)
		} else {
			shapes[i] = shapeOf(d, lambda, rate, seconds)
		}
		pl.clients[i] = client{name: clientID(i), kind: d.kind}
	}
	D := float64(seconds)

	// 얌전한 곳: 고른 간격으로 놓는다.
	for i := range pl.clients {
		c := &pl.clients[i]
		if c.kind != polite {
			continue
		}
		s := shapes[i].speed
		c.speed = s
		c.perSecond = max(2, int(math.Ceil(2*s)))
		c.burst = max(5, c.perSecond)
		for t := rng.Float64() / s; t < D; t += 1 / s {
			pl.owner[pl.nearestFree(int(t*float64(rate)))] = int32(i)
		}
	}

	// 몰아서 부르는 곳: 쉬었다가 burst 의 세 배를 짝수 번째의 빈 차례에 이어서 부른다.
	bursters := 0
	for _, i := range rng.Perm(clients) {
		c := &pl.clients[i]
		if c.kind != burster {
			continue
		}
		first := bursters % 2 // 첫 묶음을 보낼 서버. 클라이언트마다 번갈아 정해 두 서버의 몫을 맞춘다
		bursters++
		sh := shapes[i]
		c.perSecond, c.burst = sh.perSecond, sh.burst
		rest := restSlots(sh.burst, sh.perSecond, rate)
		span := sh.bursts*burstSlots(sh.burst) + (sh.bursts-1)*rest
		from := int(draws[i].u3 * float64(max(0, int(0.95*float64(total))-span)))
		var groups [][]int
		for g := 0; g < sh.bursts; g++ {
			slots := pl.take(from, burstTimes*sh.burst, burstSpread)
			if slots == nil && g == 0 {
				slots = pl.take(0, burstTimes*sh.burst, burstSpread)
			}
			if slots == nil && g == 0 {
				slots = pl.take(0, burstTimes*sh.burst, 1)
			}
			if slots == nil {
				break
			}
			// 묶음 하나는 통째로 한 서버로 보내고, 묶음마다 서버를 바꾼다.
			for _, s := range slots {
				pl.owner[s], pl.server[s] = int32(i), int8((first+g)%2)
			}
			groups = append(groups, slots)
			from = slots[len(slots)-1] + rest + 1
		}
		if len(groups) == 0 {
			return nil, fmt.Errorf("%s 의 몰아 부르기를 넣을 차례가 없다", c.name)
		}
		for _, g := range groups {
			c.groups = append(c.groups, len(c.calls))
			c.calls = append(c.calls, g...)
		}
		c.speed = float64(len(c.calls)) / D
	}

	// 쏟아붓는 곳: 남은 차례를 모두 나눠 갖는다. 빈 차례를 앞에서부터 세었을 때 고른 간격이 되게 놓는다.
	var free []int
	for s, o := range pl.owner {
		if o < 0 {
			free = append(free, s)
		}
	}
	var floods []int
	weight := 0.0
	for i := range pl.clients {
		if pl.clients[i].kind == flood {
			floods = append(floods, i)
			weight += shapes[i].speed
		}
	}
	quota := make([]int, clients)
	given := 0
	type rem struct {
		i    int
		frac float64
	}
	var rems []rem
	for _, i := range floods {
		exact := float64(len(free)) * shapes[i].speed / weight
		quota[i] = int(exact)
		given += quota[i]
		rems = append(rems, rem{i, exact - float64(quota[i])})
	}
	sort.SliceStable(rems, func(a, b int) bool { return rems[a].frac > rems[b].frac })
	for k := 0; given < len(free); k++ {
		quota[rems[k%len(rems)].i]++
		given++
	}
	type event struct {
		at     float64
		client int
		pair   bool
	}
	var events []event
	for k, i := range floods {
		pairs := int(floodPairShare * float64(quota[i]))
		if k%floodOneSideEvery == floodOneSideEvery-1 {
			// 한쪽 서버로만 부르는 곳은 두 서버로 함께 보내는 짝을 만들지 않는다.
			pl.clients[i].oneSide = true
			pairs = 0
		}
		singles := quota[i] - 2*pairs
		n := singles + pairs
		isPair := make([]bool, n)
		for _, j := range rng.Perm(n)[:pairs] {
			isPair[j] = true
		}
		phase := rng.Float64()
		for j := 0; j < n; j++ {
			events = append(events, event{at: (float64(j) + phase) / float64(n), client: i, pair: isPair[j]})
		}
	}
	sort.SliceStable(events, func(a, b int) bool { return events[a].at < events[b].at })
	// 두 건을 함께 보내는 차례는 붙어 있는 빈 차례 둘이어야 한다. 바로 다음에 없으면 조금 앞에서 찾고, 건너뛴 차례는 뒤의 호출이 쓴다.
	next := 0
	var spare []int
	takeOne := func() int {
		if len(spare) > 0 {
			s := spare[0]
			spare = spare[1:]
			return s
		}
		next++
		return free[next-1]
	}
	for _, ev := range events {
		if !ev.pair {
			pl.owner[takeOne()] = int32(ev.client)
			continue
		}
		k := next
		for k+1 < len(free) && k < next+pairLookahead && free[k+1] != free[k]+1 {
			k++
		}
		if k+1 >= len(free) || free[k+1] != free[k]+1 {
			pl.owner[takeOne()] = int32(ev.client)
			pl.owner[takeOne()] = int32(ev.client)
			continue
		}
		spare = append(spare, free[next:k]...)
		next = k + 2
		pl.owner[free[k]], pl.server[free[k]] = int32(ev.client), 0
		pl.owner[free[k+1]], pl.server[free[k+1]] = int32(ev.client), 1
		pl.together[free[k+1]] = true
	}
	// 끝에서 남은 차례는 바로 앞 차례의 쏟아붓는 곳이 부른다.
	for _, s := range append(spare, free[next:]...) {
		for p := s - 1; p >= 0; p-- {
			if o := pl.owner[p]; o >= 0 && pl.clients[o].kind == flood {
				pl.owner[s] = o
				break
			}
		}
	}
	quota = make([]int, clients)
	for _, o := range pl.owner {
		if o >= 0 {
			quota[o]++
		}
	}
	for _, i := range floods {
		c := &pl.clients[i]
		v := float64(quota[i]) / D
		lo := max(floodMinPerSecond, int(math.Ceil(v/floodMaxTimes)))
		hi := min(floodMaxPerSecond, int(math.Floor(v/floodMinTimes)))
		if lo > hi {
			return nil, fmt.Errorf("%s 는 초당 %.1f건을 부르는데 맞는 perSecond 가 없다", c.name, v)
		}
		c.speed = v
		c.perSecond = min(hi, max(lo, int(math.Round(v/shapes[i].times))))
		c.burst = draws[i].burst
	}

	// 한쪽 서버로만 부르는 곳: 앞 절반은 한 서버, 뒤 절반은 다른 서버. 클라이언트마다 시작하는 서버를 번갈아 정한다.
	sides := 0
	for _, i := range floods {
		if !pl.clients[i].oneSide {
			continue
		}
		start := int8(sides % 2)
		sides++
		for s, o := range pl.owner {
			if int(o) != i {
				continue
			}
			pl.server[s] = start
			if 2*s >= total {
				pl.server[s] = 1 - start
			}
		}
	}

	// 나머지 호출도 클라이언트마다 두 서버를 번갈아 쓴다. 차례의 짝홀로 고르면 빈 차례가 홀수 쪽에 몰린 곳에서 한 서버로 쏠린다.
	turn := make([]int8, clients)
	for s, o := range pl.owner {
		if o >= 0 && pl.server[s] < 0 {
			pl.server[s] = turn[o]
			turn[o] = 1 - turn[o]
		}
	}
	for s, o := range pl.owner {
		if o < 0 {
			return nil, fmt.Errorf("%d번째 차례가 비었다", s)
		}
		if c := &pl.clients[o]; c.kind != burster {
			c.calls = append(c.calls, s)
		}
	}
	return pl, nil
}

// nearestFree 는 want 에서 가장 가까운 빈 차례다.
func (pl *plan) nearestFree(want int) int {
	n := len(pl.owner)
	want = min(max(want, 0), n-1)
	for d := 0; d < n; d++ {
		if s := want + d; s < n && pl.owner[s] < 0 {
			return s
		}
		if s := want - d; s >= 0 && pl.owner[s] < 0 {
			return s
		}
	}
	panic("빈 차례가 없다")
}

// take 는 from 부터 step 칸마다 빈 차례를 count 개 고른다. step 이 2 이면 짝수 번째 차례만 본다.
// 몰아 부르기가 여럿 겹쳐도 홀수 번째 차례는 다른 클라이언트의 몫으로 남는다. 끝까지 가도 모자라면 nil 이다.
func (pl *plan) take(from, count, step int) []int {
	out := make([]int, 0, count)
	for s := from + from%step; s < len(pl.owner) && len(out) < count; s += step {
		if pl.owner[s] < 0 {
			out = append(out, s)
		}
	}
	if len(out) < count {
		return nil
	}
	return out
}

// instance 는 차례 i 를 보낼 서버다. 같은 순간에 보내는 두 호출은 서버 1 과 서버 2 로 나눠 보낸다.
// 몰아 부르기의 묶음과 일부 쏟아붓는 곳은 한동안 한 서버로만 보내고, 나머지는 클라이언트마다 번갈아 정해 둔다.
func (pl *plan) instance(i int) int { return int(pl.server[i]) }

// plannedAt 은 차례 i 를 보내기로 한 시각이다.
func (pl *plan) plannedAt(i int) time.Duration {
	for i > 0 && pl.together[i] {
		i--
	}
	return time.Duration(float64(i) * float64(time.Second) / float64(pl.rate))
}

func clientID(i int) string { return fmt.Sprintf("c-%04d", i+1) }

// ── 채점 ──────────────────────────────────────────────────────────

type outcome uint8

const (
	unsent  outcome = iota // 적힌 것이 없다(보내기 전에 채점이 멈췄다)
	allowed                // 200 ALLOWED
	limited                // 429 LIMITED
	unknown                // 응답이 없거나, 5xx 이거나, 형식이 틀렸다. 통과했는지 알 수 없다
)

// record 는 요청 하나의 결과다. 시각은 채점 구간 시작부터 잰 값이다.
type record struct {
	outcome outcome
	span    check.Span
}

type run struct {
	plan    *plan
	rng     *rand.Rand
	records []record // 요청 차례마다. Classify 와 Missed 가 자기 자리만 쓰므로 잠그지 않는다
	clock   check.Clock
	now     func() time.Duration // 채점 구간 시작부터 흐른 시간. 테스트에서 바꾼다
}

func callRequest(clientID string, instance, seq int) problem.Request {
	return problem.Request{
		Instance:    instance,
		Method:      "POST",
		Path:        "/calls",
		Body:        []byte(`{"clientId":"` + clientID + `"}`),
		ContentType: "application/json",
		Data:        seq,
	}
}

func registerRequest(id string, perSecond, burst int) problem.Request {
	return problem.Request{
		Instance:    -1,
		Method:      "PUT",
		Path:        "/clients/" + id,
		Body:        []byte(fmt.Sprintf(`{"perSecond":%d,"burst":%d}`, perSecond, burst)),
		ContentType: "application/json",
	}
}

func warmupID(i int) string { return fmt.Sprintf("w-%02d", i%warmupClients+1) }

func (r *run) Setup(ctx context.Context, env problem.Env) error {
	var reqs []problem.Request
	for _, c := range r.plan.clients {
		reqs = append(reqs, registerRequest(c.name, c.perSecond, c.burst))
	}
	for i := range warmupClients {
		reqs = append(reqs, registerRequest(warmupID(i), warmupPerSecond, warmupBurst))
	}
	for i, resp := range env.DoAll(ctx, reqs) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if resp.Err != nil {
			return fmt.Errorf("%s 에 응답이 없습니다", reqs[i].Path)
		}
		if resp.Status/100 != 2 {
			return fmt.Errorf("PUT %s 에 상태 %d 로 답했습니다(2xx 여야 합니다)", reqs[i].Path, resp.Status)
		}
	}
	return nil
}

func (r *run) Warmup(i int) problem.Request { return callRequest(warmupID(i), -1, -1) }

func (r *run) Next(i int) problem.Request {
	return callRequest(r.plan.clients[r.plan.owner[i]].name, r.plan.instance(i), i)
}

// Together 는 쏟아붓는 곳의 호출 일부를 바로 앞 호출과 같은 순간에 보내게 한다.
func (r *run) Together(i int) bool { return r.plan.together[i] }

func (r *run) Started(at time.Time) { r.clock.Start(at) }

// readCall 은 호출 하나의 응답을 읽는다. 형식이 틀렸으면 근거 문장을 함께 돌려준다.
func readCall(resp problem.Response) (outcome, string) {
	if !check.Answered(resp) {
		return unknown, ""
	}
	var body struct {
		Result string `json:"result"`
	}
	_ = json.Unmarshal(resp.Body, &body)
	switch {
	case resp.Status == 200 && body.Result == "ALLOWED":
		return allowed, ""
	case resp.Status == 429 && body.Result == "LIMITED":
		return limited, ""
	}
	return unknown, fmt.Sprintf("상태 %d, 본문 %q 로 답했습니다(200 과 ALLOWED, 또는 429 와 LIMITED 여야 합니다)",
		resp.Status, check.Clip(string(resp.Body), 60))
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	i := req.Data.(int)
	res, broken := readCall(resp)
	r.records[i] = record{outcome: res, span: check.SpanOf(resp)}
	switch {
	case resp.Status >= 500:
		return problem.Fail()
	case broken != "":
		return problem.Break(ruleFormat, r.plan.clients[r.plan.owner[i]].name+" 의 호출에 "+broken)
	}
	return problem.Pass()
}

func (r *run) Missed(req problem.Request, resp problem.Response) {
	if i, ok := req.Data.(int); ok && i >= 0 {
		r.records[i] = record{outcome: unknown, span: check.SpanOf(resp)}
	}
}

func overLimit(c *client, d time.Duration) float64 {
	return (float64(c.burst)+float64(c.perSecond)*d.Seconds())*overSlack + 1
}

func (c *client) label() string {
	return fmt.Sprintf("%s(perSecond %d, burst %d)", c.name, c.perSecond, c.burst)
}

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}
	for i := range r.plan.clients {
		c := &r.plan.clients[i]
		r.checkOver(c, add)
		switch c.kind {
		case polite:
			r.checkPolite(c, add)
		case flood:
			r.checkFlood(c, add)
		case burster:
			r.checkBursts(c, add)
		}
	}
	if ctx.Err() != nil {
		return vs
	}
	r.checkRestart(ctx, env, add)
	return vs
}

type addFunc func(rule, format string, args ...any)

// checkOver 는 어느 구간에서도 한도를 넘겨 통과시키지 않았는지 본다(R2).
func (r *run) checkOver(c *client, add addFunc) {
	var spans []check.Span
	for _, i := range c.calls {
		if rec := r.records[i]; rec.outcome == allowed {
			spans = append(spans, rec.span)
		}
	}
	if len(spans) <= c.burst {
		return // 어느 구간에서도 넘을 수 없는 수다
	}
	for _, w := range overWindows {
		if n, at := check.MaxWithin(spans, w); float64(n) > overLimit(c, w) {
			add(ruleOver, "%s 의 호출 가운데 %s초부터 %g초 동안(%s초까지) 보내고 응답을 받은 %d건에 ALLOWED 로 답했습니다(넘으면 안 되는 수 %.1f건)",
				c.label(), check.Secs(at), w.Seconds(), check.Secs(at+w), n, overLimit(c, w))
			return
		}
	}
	first, last := spans[0], spans[0]
	for _, s := range spans {
		first.Sent = min(first.Sent, s.Sent)
		last.Done = max(last.Done, s.Done)
	}
	if d := last.Done - first.Sent; float64(len(spans)) > overLimit(c, d) {
		add(ruleOver, "%s 의 호출 가운데 %s초부터 %s초 사이(%s초 동안)에 ALLOWED 로 답한 것이 %d건입니다(넘으면 안 되는 수 %.1f건)",
			c.label(), check.Secs(first.Sent), check.Secs(last.Done), check.Secs(d), len(spans), overLimit(c, d))
	}
}

// checkPolite 는 한도의 절반 이하로 부르는 클라이언트를 막지 않았는지 본다(R3).
//
// 채점기나 서버가 잠깐 멈추면 계획보다 호출이 몰릴 수 있으므로, 실제로 보낸 시각으로 다시 따진다.
// 가득 찬 통에서 시작한 토큰 통의 토큰 수는 t 시각에 min over a ≤ t (burst + perSecond × (t − a) − (a, t] 에 쓴 토큰) 이다.
// LIMITED 를 받은 호출 [S, D] 에 대해, 어떤 a 에서 그 사이에 처리됐을 수 있는 호출로 통이 비었을 수 있으면 위반이 아니다.
// 설계서의 여유(0.9배)를 통의 크기와 속도에 넣는다. 답을 받지 못한 호출은 보낸 뒤 언제든 처리됐을 수 있다.
func (r *run) checkPolite(c *client, add addFunc) {
	var limitedAt []check.Span
	var allowedSpans []check.Span
	var unknownSent []time.Duration
	for _, i := range c.calls {
		switch rec := r.records[i]; rec.outcome {
		case limited:
			limitedAt = append(limitedAt, rec.span)
		case allowed:
			allowedSpans = append(allowedSpans, rec.span)
		case unknown:
			unknownSent = append(unknownSent, rec.span.Sent)
		}
	}
	for _, l := range limitedAt {
		empty, near := couldBeEmpty(c, l, allowedSpans, unknownSent)
		if empty {
			continue
		}
		// 근거에는 통이 비는 데 가장 가까웠던 구간과, 그 구간에서 통을 비우는 데 필요했던 수를 적는다.
		// 고르게 부르는 곳이라면 대개 막힌 호출 자신의 구간이다.
		window := "이 호출을 보내고 응답을 받는 사이"
		bound := fmt.Sprintf("%d × %g − 1", c.burst, underSlack)
		if near.from < l.Sent {
			window = check.Secs(near.from) + "초부터 이 호출의 응답까지"
			bound = fmt.Sprintf("(%d + %d × %s초) × %g − 1", c.burst, c.perSecond, check.Secs(l.Sent-near.from), underSlack)
		}
		add(ruleUnder, "%s 는 %s초에 보낸 호출에 LIMITED 를 받았는데, 통이 비어 있었을 수 없습니다. 통을 비울 만큼 통과한 구간이 없습니다: 가장 가까운 것이 %s인데, 그사이 통과했을 수 있는 호출은 %d건이고 통을 비우려면 %s = %.1f건보다 많아야 합니다(이 클라이언트에 LIMITED 로 답한 호출 %d건)",
			c.label(), check.Secs(l.Sent), window, near.passed, bound, near.tokens-1, len(limitedAt))
		return
	}
}

// lookback 은 LIMITED 를 받은 호출 앞의 한 구간을 따져 본 결과다.
type lookback struct {
	from   time.Duration // 구간의 시작. 이때 통이 가득 차 있었다고 보고 따진다
	passed int           // from 부터 그 호출의 응답 전까지 통과했을 수 있는 호출
	tokens float64       // from 부터 그 호출을 보낼 때까지 통에 있을 수 있던 토큰. 설계서의 여유를 넣은 값이다
}

// couldBeEmpty 는 LIMITED 를 받은 호출 l 을 처리할 때 통이 비어 있었을 수 있는지다.
// 비어 있었을 수 없으면, 따져 본 구간 가운데 통이 비는 데 가장 가까웠던 것을 함께 돌려준다. 근거 문장에 쓴다.
func couldBeEmpty(c *client, l check.Span, allowedSpans []check.Span, unknownSent []time.Duration) (bool, lookback) {
	base := 0 // 답을 받지 못한 호출 가운데 l 의 응답 전에 보낸 것. 어느 a 에서든 셀 수 있다
	for _, s := range unknownSent {
		if s < l.Done {
			base++
		}
	}
	// a 를 l.Sent 와, 그보다 앞서 응답을 받은 ALLOWED 의 받은 시각들에 맞춰 본다. a 가 작아질수록 셀 수 있는 호출이 는다.
	var dones []time.Duration
	atOrAfter := 0 // 응답을 l.Sent 이후에 받은 ALLOWED 가운데 l 의 응답 전에 보낸 것
	for _, s := range allowedSpans {
		if s.Sent >= l.Done {
			continue
		}
		if s.Done >= l.Sent {
			atOrAfter++
		} else {
			dones = append(dones, s.Done)
		}
	}
	near := lookback{passed: -1}
	// empty 는 a 부터 count 건이 통과했다면 통이 비었을 수 있는지다. 아니면 그 구간이 가장 가까운 것인지 적어 둔다.
	empty := func(count int, a time.Duration) bool {
		tokens := underSlack * (float64(c.burst) + float64(c.perSecond)*(l.Sent-a).Seconds())
		if float64(count+1) > tokens {
			return true
		}
		if near.passed < 0 || tokens-float64(count) < near.tokens-float64(near.passed) {
			near = lookback{from: a, passed: count, tokens: tokens}
		}
		return false
	}
	if empty(base+atOrAfter, l.Sent) {
		return true, lookback{}
	}
	sort.Slice(dones, func(i, j int) bool { return dones[i] > dones[j] })
	for k, at := range dones {
		if empty(base+atOrAfter+k+1, at) {
			return true, lookback{}
		}
	}
	return false, near
}

// tally 는 호출들 가운데 ALLOWED 의 수와, 통과했는지 알 수 없는 호출의 수다.
func (r *run) tally(calls []int) (ok, maybe int) {
	for _, i := range calls {
		switch r.records[i].outcome {
		case allowed:
			ok++
		case unknown, unsent:
			maybe++
		}
	}
	return ok, maybe
}

// sentSpans 는 실제로 보낸 호출들의 구간을 보낸 시각 순서로 돌려준다.
func (r *run) sentSpans(calls []int) []check.Span {
	var out []check.Span
	for _, i := range calls {
		if rec := r.records[i]; rec.outcome != unsent {
			out = append(out, rec.span)
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Sent < out[b].Sent })
	return out
}

// checkFlood 는 한도보다 많이 부르는 클라이언트가 한도만큼은 통과했는지 본다(R3).
//
// LIMITED 로 답한 순간에는 통이 비어 있었다. 빈 통이 (0.9 × burst − 1)/perSecond 초 안에 다시 LIMITED 로 답했다면 그사이
// 통이 넘친 적이 없으므로, 그동안 찬 토큰은 모두 쓰였어야 한다. 이렇게 이어지는 LIMITED 들을 한 사슬로 묶고,
// 사슬의 처음과 끝 사이에 통과했을 수 있는 호출이 찬 만큼(설계서의 여유 0.9배)에 모자라면 위반이다.
// 서버가 요청을 묶어 두면 LIMITED 의 구간이 길어져 사슬이 끊기고, 그 구간은 판정하지 않는다.
func (r *run) checkFlood(c *client, add addFunc) {
	var lims, allowedSpans []check.Span
	var unknownSent []time.Duration
	for _, i := range c.calls {
		switch rec := r.records[i]; rec.outcome {
		case limited:
			lims = append(lims, rec.span)
		case allowed:
			allowedSpans = append(allowedSpans, rec.span)
		case unknown:
			unknownSent = append(unknownSent, rec.span.Sent)
		}
	}
	if len(lims) < 2 {
		return
	}
	sort.Slice(lims, func(a, b int) bool { return lims[a].Sent < lims[b].Sent })
	allowedSent := make([]time.Duration, len(allowedSpans))
	allowedDone := make([]time.Duration, len(allowedSpans))
	for k, s := range allowedSpans {
		allowedSent[k], allowedDone[k] = s.Sent, s.Done
	}
	sortDurations(allowedSent)
	sortDurations(allowedDone)
	sortDurations(unknownSent)
	link := time.Duration((underSlack*float64(c.burst) - 1) / float64(c.perSecond) * float64(time.Second))
	judgeChain := func(j0, j1 check.Span) bool {
		span := j1.Sent - j0.Done
		if span <= 0 {
			return true
		}
		need := underSlack*float64(c.perSecond)*span.Seconds() - 1
		// ALLOWED 가운데 j1 의 응답 전에 보냈고 j0 를 보낸 뒤에 응답을 받은 것. 받은 시각은 보낸 시각보다 뒤이므로
		// (j1.Done 전에 보냄) − (j0.Sent 까지 응답을 받음) 으로 센다.
		maybe := below(allowedSent, j1.Done) - atMost(allowedDone, j0.Sent) + below(unknownSent, j1.Done)
		if float64(maybe) >= need {
			return true
		}
		// 통과한 수는 정수이므로, 채워야 하는 수는 need 를 올림한 값이다. need 가 0.04 처럼 작아도 한 건은 있어야 한다.
		add(ruleUnder, "%s 는 %s초에 응답을 받은 LIMITED 부터 %s초에 보낸 LIMITED 까지 %s초 동안 LIMITED 를 이어서 받았는데, 그사이 통과했을 수 있는 호출이 %d건입니다(%d × %s초 × %g − 1 = %.2f건 이상이어야 하므로 적어도 %d건)",
			c.label(), check.Secs(j0.Done), check.Secs(j1.Sent), check.Secs(span), maybe, c.perSecond, check.Secs(span), underSlack, need, int(math.Ceil(need)))
		return false
	}
	start := 0
	for k := 1; k <= len(lims); k++ {
		if k < len(lims) && lims[k].Done-lims[k-1].Sent < link {
			continue
		}
		if !judgeChain(lims[start], lims[k-1]) {
			return
		}
		start = k
	}
}

func sortDurations(xs []time.Duration) { sort.Slice(xs, func(a, b int) bool { return xs[a] < xs[b] }) }

// below 는 정렬된 xs 가운데 x 보다 작은 것의 수다.
func below(xs []time.Duration, x time.Duration) int {
	return sort.Search(len(xs), func(i int) bool { return xs[i] >= x })
}

// atMost 는 정렬된 xs 가운데 x 이하인 것의 수다.
func atMost(xs []time.Duration, x time.Duration) int {
	return sort.Search(len(xs), func(i int) bool { return xs[i] > x })
}

// checkBursts 는 쉬었다가 몰아서 부를 때 통에 찬 만큼은 통과했는지 본다(R3).
// 앞 묶음의 마지막 응답을 받은 뒤부터 이번 묶음의 첫 요청을 보내기까지 쉰 시간만큼 통이 찼다고 본다.
// 앞에서 답을 받지 못한 호출은 서버가 쉬는 동안 늦게 처리해 토큰을 썼을 수 있으므로 그만큼 덜 요구한다.
//
// 묶음의 응답을 다 받기 전에 뒤 묶음의 호출이 나갔으면 그 묶음은 판정하지 않는다. 채점기나 서버가 쉬는 시간보다 길게 멈추면
// 그렇게 되는데, 그때는 서버가 뒤 묶음의 호출을 먼저 처리해 통의 토큰을 그쪽에 썼을 수 있다.
func (r *run) checkBursts(c *client, add addFunc) {
	sent := make([][]check.Span, len(c.groups)) // 묶음마다 실제로 보낸 호출의 구간. 보낸 시각 순서다
	for g := range c.groups {
		sent[g] = r.sentSpans(c.group(g))
	}
	lastDone := time.Duration(-1)
	unanswered := 0
	for g := range c.groups {
		calls, spans := c.group(g), sent[g]
		if len(spans) == 0 {
			continue
		}
		need := float64(c.burst) * underSlack
		rested := "처음으로"
		if lastDone >= 0 {
			gap := spans[0].Sent - lastDone
			need = min(float64(c.burst), float64(c.perSecond)*gap.Seconds()) * underSlack
			rested = check.Secs(gap) + "초 쉬었다가"
		}
		need -= 1 + float64(unanswered) // 토큰은 한 개씩 쓰므로 하나를 덜 요구한다
		// done 은 이 묶음의 마지막 응답을 받은 시각이다. 뒤 묶음의 첫 호출이 그 뒤에 나갔어야 두 묶음이 섞이지 않는다.
		done := spans[0].Done
		for _, s := range spans {
			done = max(done, s.Done)
		}
		mixed := false
		for _, later := range sent[g+1:] {
			if len(later) > 0 && later[0].Sent <= done {
				mixed = true
			}
		}
		ok, maybe := r.tally(calls)
		if !mixed && float64(ok+maybe) < need {
			add(ruleUnder, "%s 가 %s %s초부터 %d건을 몰아서 불렀는데, ALLOWED 가 %d건(응답이 없던 호출 %d건)입니다(적어도 %.1f건이어야 합니다)",
				c.label(), rested, check.Secs(spans[0].Sent), len(calls), ok, maybe, need)
		}
		lastDone = max(lastDone, done)
		for _, i := range calls {
			if o := r.records[i].outcome; o == unknown || o == unsent {
				unanswered++
			}
		}
	}
}

// checkRestart 는 서버를 껐다 켠 뒤에도 등록한 한도대로 통과시키는지 본다(R4). 넘겨 통과시킨 것은 R2 다.
func (r *run) checkRestart(ctx context.Context, env problem.Env, add addFunc) {
	var picked []*client
	for _, i := range r.rng.Perm(len(r.plan.clients)) {
		if c := &r.plan.clients[i]; c.kind == polite && len(picked) < restartClients {
			picked = append(picked, c)
		}
	}
	if err := env.RestartApp(ctx); err != nil {
		if ctx.Err() == nil {
			add(ruleKeep, "서버를 껐다 켰더니 다시 준비되지 않아 한도가 남아 있는지 확인하지 못했습니다(%v)", err)
		}
		return
	}
	// 통이 가득 찰 만큼 쉬게 한다. 서버를 껐다 켜는 동안 이미 쉬었으면 바로 보낸다.
	wait := time.Duration(0)
	for _, c := range picked {
		last := time.Duration(0)
		for _, s := range r.sentSpans(c.calls) {
			last = max(last, s.Done)
		}
		rest := time.Duration((float64(c.burst)/float64(c.perSecond) + 1) * float64(time.Second))
		wait = max(wait, last+rest-r.now())
	}
	if wait > 0 && !check.Sleep(ctx, wait) {
		return
	}
	// 막 다시 뜬 서버는 첫 호출들이 느리다. 준비 구간의 클라이언트로 먼저 불러 둔다.
	var warm []problem.Request
	for i := range restartWarmCalls {
		warm = append(warm, callRequest(warmupID(i), -1, -1))
	}
	env.DoAll(ctx, warm)
	var reqs []problem.Request
	for _, c := range picked {
		for range restartCalls(c) {
			reqs = append(reqs, callRequest(c.name, -1, -1))
		}
	}
	resps := env.DoAll(ctx, reqs)
	if ctx.Err() != nil {
		return
	}
	at := 0
	for _, c := range picked {
		n := restartCalls(c)
		mine := resps[at : at+n]
		at += n
		ok, maybe, errs, failed, missing := 0, 0, 0, 0, 0
		span := check.Span{Sent: mine[0].SentAt, Done: mine[0].DoneAt}
		broken, failStatus := "", 0
		for _, resp := range mine {
			span.Sent, span.Done = min(span.Sent, resp.SentAt), max(span.Done, resp.DoneAt)
			res, why := readCall(resp)
			switch {
			case resp.Err != nil:
				errs++
				maybe++
			case resp.Status >= 500:
				failed++
				failStatus = resp.Status
				maybe++
			case resp.Status == 404:
				missing++
			case res == allowed:
				ok++
			case res == limited:
			case broken == "":
				broken = why
			}
		}
		took := span.Done - span.Sent
		switch {
		case missing > 0:
			add(ruleKeep, "서버를 껐다 켠 뒤 등록해 둔 %s 의 호출 %d건 가운데 %d건에 상태 404 로 답했습니다", c.name, n, missing)
		case errs == n:
			add("", "POST /calls (서버를 껐다 켠 뒤 %s)", c.name)
		case maybe == n:
			add(ruleKeep, "서버를 껐다 켠 뒤 %s 의 호출 %d건 가운데 %d건에 상태 %d 같은 5xx 로 답하고 나머지에는 응답이 없었습니다",
				c.name, n, failed, failStatus)
		case broken != "":
			add(ruleFormat, "서버를 껐다 켠 뒤 %s 의 호출에 %s", c.name, broken)
		case float64(ok+maybe) < float64(c.burst)*underSlack-1:
			add(ruleKeep, "서버를 껐다 켠 뒤, 쉬고 있던 %s 로 %d건을 한꺼번에 불렀는데 ALLOWED 가 %d건(응답이 없던 호출 %d건)입니다(적어도 %.1f건이어야 합니다)",
				c.label(), n, ok, maybe, float64(c.burst)*underSlack-1)
		case float64(ok) > overLimit(c, took):
			// 한도는 남아 있지만 넘겨 통과시켰다.
			add(ruleOver, "서버를 껐다 켠 뒤, 쉬고 있던 %s 로 %d건을 %s초 동안 한꺼번에 불렀는데 ALLOWED 가 %d건입니다(넘으면 안 되는 수 %.1f건)",
				c.label(), n, check.Secs(took), ok, overLimit(c, took))
		}
	}
}
