// Package shuffled 는 뒤바뀌어 오는 이벤트 문제(014-shuffled-events)의 채점 내용이다.
//
// 채점기는 상품마다 일어난 일(등록, 이름과 가격의 변경, 판매, 삭제)을 먼저 모두 정해 두고, 앞뒤로 어긋난 순서로
// 묶어서 보낸다. 묶음의 일부에는 이미 보낸 이벤트가 다시 들어 있다. 그 사이사이에 상품을 하나씩 조회한다.
//
// 어떤 이벤트를 언제 보냈고 언제 200 을 받았는지를 채점기가 안다. 그래서 조회 하나를 두고 이벤트를 셋으로 나눌 수 있다.
//
//   - 확실: 조회를 보내기 1초 전보다 앞서 200 을 받았다. 반영되어 있어야 한다.
//   - 가능: 조회의 응답을 받기 전에 보냈다. 반영되어 있어도 되고 아니어도 된다.
//   - 그 밖: 조회의 응답을 받은 뒤에 보냈거나 보내지 않았다. 반영되어 있을 수 없다.
//
// 보인 이름과 가격, 팔린 수, 404 를 이 구분에 맞춰 본다. 부하가 끝나면 200 을 받지 못한 묶음을 다시 보내서 모든 이벤트를
// 확실한 것으로 만든 뒤, 모든 상품을 이벤트가 전부 반영된 값과 맞춰 본다. 서버를 강제로 끄는 단계에서는 그 전에 묶음을
// 한꺼번에 보내고, 그 답이 오는 도중에 껐다 켠다.
package shuffled

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"loadleague/internal/check"
	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const (
	ruleFormat = "R1"
	ruleNewest = "R2"
	ruleSold   = "R3"
	ruleShown  = "R4"
	ruleLost   = "R5"
)

// unit 은 설계서의 1초다. 규칙의 시간은 모두 이것의 배수로 적는다. 테스트에서 줄여 한 단계를 빠르게 돌린다.
var unit = time.Second

func units(n float64) time.Duration { return time.Duration(n * float64(unit)) }

// 규칙의 수치.
const (
	shownWithin   = 1   // 이벤트에 200 으로 답한 뒤 이만큼 안에 조회에 보여야 한다
	restartWithin = 5   // 서버를 강제로 껐다 켠 뒤에는, 다시 준비되고 이만큼이 지난 뒤에 조회한다
	settleExtra   = 0.1 // 마지막 확인은 위의 시간이 지나고 이만큼 더 기다렸다가 한다
)

// 마지막 확인에 쓰는 시간의 한도. 답이 아주 느린 서버를 끝없이 기다리지 않는다. 다 묻지 못한 것은 "확인하지 못함"이 된다.
// 통과할 수 있는 서버는 200 을 받지 못한 묶음이 몇 개뿐이고 조회의 응답도 1초 안쪽이라, 여기에 걸리지 않는다.
const (
	resendLimit = 60 * time.Second
	askLimit    = 90 * time.Second
)

// 서버를 강제로 끄는 단계에서, 부하가 끝난 뒤에 더 보내는 묶음. 끄는 순간에 서버가 처리하고 있는 요청이 있게 한다.
const (
	lastPosts   = 100 // 한꺼번에 보내는 묶음의 수
	lastAnswers = 10  // 200 을 이만큼 받으면 끈다
	lastWait    = 1   // 그만큼 받지 못해도 이만큼(초)이 지나면 끈다
)

// 채점 구간의 자리를 나누는 수치. 비율은 백분율이다.
const (
	blockSize    = 10 // 이만큼의 요청마다
	blockLookups = 2  // 이만큼이 조회다. 나머지는 이벤트 묶음이다

	pairShare = 5  // 바로 앞과 똑같은 묶음을 같은 순간에 다른 서버로 보내는 비율(묶음 가운데)
	mixShare  = 10 // 앞서 보낸 이벤트가 반쯤 섞인 묶음의 비율(묶음 가운데)
	mixFrom   = 1  // 이만큼(초) 전부터
	mixUntil  = 6  // 이만큼(초) 전까지 보낸 묶음에서 다시 보낼 이벤트를 고른다

	recentShare = 70 // 조회 가운데, 얼마 전에 보낸 묶음에 들어 있던 상품을 묻는 비율
	recentFrom  = 1  // 이만큼(초) 전부터
	recentUntil = 3  // 이만큼(초) 전까지 보낸 묶음에서 고른다
	oddShare    = 15 // 조회 가운데, 등록을 아직 보내지 않았거나 삭제를 이미 보낸 상품을 묻는 비율. 나머지는 아무 상품이다
)

// 일어난 일을 만드는 수치. 시각은 채점 구간 안에서 그 일이 일어난 때(초)이고, 비율은 백분율이다.
const (
	span = 20 // 일은 0초부터 이때까지 일어난다. 단계의 duration_sec 과 같아야 한다

	openShare = 60 // 처음 openUntil 초 안에 등록되는 상품. 나머지는 그 뒤로 lastOpen 초까지 등록된다
	openUntil = 3
	lastOpen  = 16
	goneShare = 8 // 삭제되는 상품
	goneFrom  = 2 // 등록되고 이만큼(초) 뒤부터
	goneUntil = 10

	soldShare  = 60 // 등록과 삭제를 뺀 일 가운데 판매
	priceShare = 22 // 가격 변경. 나머지는 이름 변경이다

	rankOffset = 5 // 인기 순위가 r(0부터)인 상품은 1/(r+rankOffset) 에 비례해서 고른다
)

// 이벤트가 늦게 오는 정도(초). 보내는 순서는 "일어난 때 + 늦어짐"의 차례다.
const (
	lateShare     = 85 // 이만큼(%)은 0~lateUntil 초 늦는다
	lateUntil     = 2
	veryLateShare = 3 // 이만큼(%)은 veryLateFrom~veryLateUntil 초 늦는다. 나머지는 제때 온다
	veryLateFrom  = 3
	veryLateUntil = 8

	// CREATED 는 대부분 제때 오고, 일부만 늦는다. DELETED 는 늘 제때 온다. 그래야 그 뒤에 예전 이벤트가 온다.
	openLateShare = 15
	openLateFrom  = 1
	openLateUntil = 4

	// 삭제되는 상품 이만큼에 하나는 CREATED 가 DELETED 보다 늦게 온다. 저절로는 드물게만 생겨서 따로 만든다.
	crossEvery = 4
	crossGap   = 0.3 // 그때 CREATED 는 DELETED 보다 이만큼(초)은 늦다
)

type shuffled struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("014-shuffled-events/problem.json 을 읽지 못했다: " + err.Error())
	}
	for _, lv := range m.Levels {
		products, batch := lv.Params["products"], lv.Params["batch"]
		switch {
		case lv.Burst != 0 || lv.DurationSec != span || lv.Rate < blockSize || m.App.Instances < 2:
			panic(fmt.Sprintf("014-shuffled-events %d단계: burst 없이 %d초 동안, 초당 %d건 이상을 서버 두 대 이상에 보내야 한다", lv.Level, span, blockSize))
		case batch < 2 || batch > 50 || batch%2 != 0:
			panic(fmt.Sprintf("014-shuffled-events %d단계: batch 는 2~50 의 짝수여야 한다", lv.Level))
		case products < 50 || products > 999_999 || lv.Requests()*batch < 10*products:
			panic(fmt.Sprintf("014-shuffled-events %d단계: products 는 50~999999 이고, 상품마다 이벤트가 여럿 있을 만큼이어야 한다", lv.Level))
		}
	}
	problem.Register(&shuffled{meta: m})
}

func (p *shuffled) Meta() problem.Meta { return p.meta }

// ── 일어난 일 ────────────────────────────────────────────────────

type kind uint8

const (
	created kind = iota
	nameChanged
	priceChanged
	soldSome
	deleted
)

var kindNames = [...]string{"CREATED", "NAME_CHANGED", "PRICE_CHANGED", "SOLD", "DELETED"}

// event 는 상품 하나에 일어난 일 하나다. 종류에 따라 name, price, quantity 가운데 쓰는 것만 채운다.
type event struct {
	kind     kind
	quantity uint8
	product  int32
	version  int32
	price    int32
	name     string
}

// story 는 상품들에 일어난 일 전부다.
type story struct {
	products int
	events   []event // 일어난 순서
	order    []int32 // events 의 번호를 보내는 순서로 늘어놓은 것
}

// goods 는 상품 하나의 다음 이벤트를 만드는 데 필요한 것이다.
//
// 한 상품 안에서 가격끼리, 이름끼리 겹치지 않아야 보인 값으로 몇 번 이벤트의 값인지 알 수 있다. valueCount 는 소수라서,
// 0 이 아닌 간격으로 건너뛰며 고르면 valueCount 번 안에는 같은 수가 다시 나오지 않는다.
type goods struct {
	version          int32
	price, priceStep int32
	name, nameStep   int32
	word             string
}

const valueCount = 9973

var words = [...]string{
	"mug", "lamp", "desk", "chair", "clock", "vase", "bowl", "plate",
	"towel", "pillow", "basket", "mirror", "candle", "kettle", "blanket", "shelf",
}

func newGoods(rng *rand.Rand) goods {
	return goods{
		price: rng.Int32N(valueCount), priceStep: 1 + rng.Int32N(valueCount-1),
		name: rng.Int32N(valueCount), nameStep: 1 + rng.Int32N(valueCount-1),
		word: words[rng.IntN(len(words))],
	}
}

// nextPrice 는 100 부터 100 단위로 100만 아래의 가격이다.
func (g *goods) nextPrice() int32 {
	g.price = (g.price + g.priceStep) % valueCount
	return 100 * (1 + g.price)
}

// nextName 은 mug-4821 처럼 낱말과 네 자리 수다.
func (g *goods) nextName() string {
	g.name = (g.name + g.nameStep) % valueCount
	n := g.name
	var buf [16]byte
	b := append(buf[:0], g.word...)
	return string(append(b, '-', byte('0'+n/1000), byte('0'+n/100%10), byte('0'+n/10%10), byte('0'+n%10)))
}

// turn 은 고를 수 있는 상품이 바뀌는 순간이다. 상품이 등록되거나 삭제된다.
type turn struct {
	at      float64
	late    float64 // CREATED 가 늦게 오는 만큼
	product int32
	gone    bool
}

// newStory 는 상품 products 개에 일어난 일 total 건을 만들고, 보내는 순서를 정한다.
//
// 이벤트가 단계마다 수만 개이고, 채점기의 테스트는 이 계획을 수천 번 세워 본다. 그래서 난수 하나를 여러 번 나눠 쓴다.
func newStory(rng *rand.Rand, products, total int) story {
	list := make([]goods, products)
	weight := make([]float64, products)
	for rank, p := range rng.Perm(products) {
		list[p] = newGoods(rng)
		weight[p] = 1 / float64(rank+rankOffset)
	}

	// 등록과 삭제(turns)를 뺀 일은 전체 시간에 고르게 일어난다. 그때 등록돼 있고 삭제되지 않은 상품 가운데 하나를 인기에 따라 고른다.
	st := story{products: products, events: make([]event, total), order: make([]int32, total)}
	turns := newTurns(rng, products)
	rest := total - len(turns)
	gap := span / float64(rest)
	open := make([]int32, 0, products) // 지금 고를 수 있는 상품
	sum := make([]float64, 0, products)
	all := 0.0 // sum 은 open 의 무게를 앞에서부터 더한 값이고, all 은 그 끝 값이다

	// 보내는 순서는 1000분의 1초 단위로 정한다. ticks 는 이벤트마다 "일어난 때 + 늦어짐"이다.
	const perSec = 1000
	ticks := make([]int32, total)

	done, next := 0, 0                        // 지금까지 일어난 일의 수, turns 에서 다음에 볼 것
	at := gap * part(rng.Uint64()%1000, 1000) // 등록과 삭제를 뺀 다음 일이 일어나는 때
	for n := range st.events {
		var e event
		arrival := at
		if next < len(turns) && (turns[next].at <= at || done == rest) {
			t := turns[next]
			next++
			e.product, arrival = t.product, t.at+t.late
			if !t.gone {
				e.kind, e.price, e.name = created, list[t.product].nextPrice(), list[t.product].nextName()
				open = append(open, t.product)
				all += weight[t.product]
				sum = append(sum, all)
			} else {
				e.kind = deleted
				k := slices.Index(open, t.product)
				open = append(open[:k], open[k+1:]...)
				sum, all = sum[:0], 0
				for _, p := range open {
					all += weight[p]
					sum = append(sum, all)
				}
			}
		} else {
			// bits 를 100, 9, 100, 10000, 1000 으로 차례로 나눈 나머지를 하나씩 쓴다.
			bits := rng.Uint64()
			what, much := int(bits%100), uint8(bits/100%9)
			how, late := int(bits/900%100), part(bits/90_000%10_000, 10_000)
			jitter := part(bits/900_000_000%1000, 1000)
			e.product = open[placeOf(sum, rng.Float64()*all)]
			switch {
			case what < soldShare:
				e.kind, e.quantity = soldSome, 1+much
			case what < soldShare+priceShare:
				e.kind, e.price = priceChanged, list[e.product].nextPrice()
			default:
				e.kind, e.name = nameChanged, list[e.product].nextName()
			}
			switch {
			case how < lateShare:
				arrival += lateUntil * late
			case how < lateShare+veryLateShare:
				arrival += veryLateFrom + (veryLateUntil-veryLateFrom)*late
			}
			done++
			at = gap * (float64(done) + jitter)
		}
		g := &list[e.product]
		g.version++
		e.version = g.version
		st.events[n], ticks[n] = e, int32(arrival*perSec)
	}

	// ticks 의 차례로 늘어놓는다. 같으면 일어난 순서를 따른다.
	from := make([]int32, (span+veryLateUntil+1)*perSec)
	for _, t := range ticks {
		from[t+1]++
	}
	for t := 1; t < len(from); t++ {
		from[t] += from[t-1]
	}
	for n, t := range ticks {
		st.order[from[t]] = int32(n)
		from[t]++
	}
	return st
}

// part 는 n분의 x 다.
func part(x, n uint64) float64 { return float64(x) / float64(n) }

// placeOf 는 앞에서부터 더한 값 sum 에서 x 가 놓이는 자리다.
func placeOf(sum []float64, x float64) int {
	lo, hi := 0, len(sum)-1
	for lo < hi {
		if mid := (lo + hi) / 2; sum[mid] < x {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// newTurns 는 상품마다 등록되는 때와 삭제되는 때, CREATED 가 늦게 오는 정도를 정한다. 시각순으로 돌려준다.
func newTurns(rng *rand.Rand, products int) []turn {
	between := func(from, to float64) float64 { return from + (to-from)*rng.Float64() }
	gone := products * goneShare / 100
	turns := make([]turn, products, products+gone)
	for k, p := range rng.Perm(products) {
		t := &turns[k]
		t.product = int32(p)
		switch {
		case k == 0:
			t.at = 0 // 처음부터 고를 수 있는 상품이 하나는 있어야 한다. 이 상품은 삭제하지 않는다
		case k < products*openShare/100:
			t.at = between(0, openUntil)
		default:
			t.at = between(openUntil, lastOpen)
		}
		if rng.IntN(100) < openLateShare {
			t.late = between(openLateFrom, openLateUntil)
		}
	}
	for n, k := range rng.Perm(products - 1)[:gone] {
		opened := &turns[1+k]
		// 삭제된 뒤에도 예전 이벤트가 올 틈이 있도록, 끝나기 0.5초 전까지는 삭제된다.
		after := between(goneFrom, min(goneUntil, span-0.5-opened.at))
		if n%crossEvery == 0 {
			// 일찍 삭제돼야 CREATED 가 openLateUntil 초 안에 그보다 늦게 올 수 있다.
			after = between(goneFrom, openLateUntil-1)
			opened.late = between(after+crossGap, openLateUntil)
		}
		turns = append(turns, turn{at: opened.at + after, product: opened.product, gone: true})
	}
	sort.Slice(turns, func(i, j int) bool { return turns[i].at < turns[j].at })
	return turns
}

func productID(prefix string, p int32) string { return string(appendID(nil, prefix, p)) }

// appendID 는 p-000123 처럼 앞부분과 여섯 자리 수를 적는다.
func appendID(b []byte, prefix string, p int32) []byte {
	b = append(append(b, prefix...), '-')
	for place := int32(100_000); place > 0; place /= 10 {
		b = append(b, byte('0'+p/place%10))
	}
	return b
}

// body 는 이벤트들을 POST /events 의 본문으로 적는다. 이름은 영문자와 숫자뿐이라 그대로 적어도 된다.
func (st *story) body(prefix string, batch []int32) []byte {
	b := append(make([]byte, 0, 110*len(batch)), `{"events":[`...)
	for k, n := range batch {
		e := st.events[n]
		if k > 0 {
			b = append(b, ',')
		}
		b = appendID(append(b, `{"productId":"`...), prefix, e.product)
		b = strconv.AppendInt(append(b, `","version":`...), int64(e.version), 10)
		b = append(append(append(b, `,"type":"`...), kindNames[e.kind]...), '"')
		if e.kind == created || e.kind == nameChanged {
			b = append(append(append(b, `,"name":"`...), e.name...), '"')
		}
		if e.kind == created || e.kind == priceChanged {
			b = strconv.AppendInt(append(b, `,"price":`...), int64(e.price), 10)
		}
		if e.kind == soldSome {
			b = strconv.AppendInt(append(b, `,"quantity":`...), int64(e.quantity), 10)
		}
		b = append(b, '}')
	}
	return append(b, "]}"...)
}

// ── 요청 계획 ────────────────────────────────────────────────────

// step 은 채점 구간의 요청 하나다. lookup 이면 product 의 조회, 아니면 batch 를 보낸다.
type step struct {
	lookup   bool
	together bool // 바로 앞 요청과 똑같은 묶음을, 같은 순간에, 다른 서버로 보낸다
	mixed    bool // 앞서 보낸 이벤트가 섞여 있는 묶음이다
	instance int8 // 보낼 서버. -1 이면 번갈아 고른다
	product  int32
	batch    int32 // r.batches 의 번호
}

type state uint8

const (
	notSent  state = iota // 서버에 가지 않았다
	unsure                // 보냈는데 설계서대로 된 답을 받지 못했다. 서버가 처리했는지 모른다
	answered              // 설계서대로 답했다
)

// record 는 채점 구간의 요청 하나에 일어난 일이다. 그 요청의 Classify, Missed 만 쓴다.
type record struct {
	state state
	span  check.Span
	shown shown // 조회에 보인 것
}

// shown 은 GET /products/{productId} 의 답이다.
type shown struct {
	notFound bool
	name     string
	price    int64
	sold     int64
}

type run struct {
	rng   *rand.Rand
	rate  int
	batch int  // 묶음 하나에 든 이벤트 수
	crash bool // 부하가 끝나면 서버를 강제로 껐다 켠다

	main    story     // 채점하는 이벤트
	batches [][]int32 // 묶음. main.events 의 번호가 들어 있다
	steps   []step
	recs    []record // steps 와 같은 순서
	last    []int32  // 서버를 강제로 끄는 도중에 보내는 묶음. batches 의 번호. 끄지 않는 단계에는 없다

	warmups  int   // 준비 구간의 요청 수
	warm     story // 준비 구간에 보내는 이벤트. 처음 보낼 때 만든다. 조회하지 않고, 판정하지 않는다
	warmOnce sync.Once

	clock check.Clock

	// 시각과 관계된 일이다. 테스트에서 바꿔 끼운다.
	now   func() time.Duration                      // 채점 구간이 시작한 뒤로 흐른 시간
	pause func(context.Context, time.Duration) bool // 기다린다. 채점이 중단되면 거짓이다
	kill  func(context.Context, problem.Env, []problem.Request) ([]problem.Response, error)
}

func (p *shuffled) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	r := &run{
		rng:     rand.New(rand.NewPCG(seed, uint64(lv.Level))),
		rate:    lv.Rate,
		batch:   lv.Params["batch"],
		crash:   lv.Params["crash"] == 1,
		steps:   make([]step, lv.Requests()),
		recs:    make([]record, lv.Requests()),
		warmups: lv.Rate * lv.WarmupSec,
	}
	r.now, r.pause, r.kill = r.clock.Now, check.Sleep, crashWhileSending
	room := r.layout()
	if r.crash {
		room += lastPosts * r.batch
	}
	r.main = newStory(r.rng, lv.Params["products"], room)
	r.fill()
	return r
}

// layout 은 채점 구간의 자리를 조회와 묶음으로 나누고, 이미 보낸 이벤트를 다시 보낼 자리를 고른다.
// 새 이벤트가 들어갈 자리의 수를 돌려준다. 이벤트를 꼭 그만큼(과 서버를 끄는 도중에 보낼 만큼) 만들어서, 모두 한 번은 나가게 한다.
func (r *run) layout() int {
	total := len(r.steps)
	for from := 0; from < total; from += blockSize {
		for _, k := range r.rng.Perm(blockSize)[:blockLookups] {
			if from+k < total {
				r.steps[from+k].lookup = true
			}
		}
	}
	var posts []int
	for i := range r.steps {
		r.steps[i].instance = -1
		if !r.steps[i].lookup {
			posts = append(posts, i)
		}
	}
	share := func(percent int) int { return (len(posts)*percent + 50) / 100 }
	pairs, mixes := share(pairShare), share(mixShare)
	room := len(posts) * r.batch
	taken := make([]bool, total)
	for _, k := range r.rng.Perm(len(posts)) {
		i := posts[k]
		switch {
		case taken[i]:
		case pairs > 0 && i+1 < total && !r.steps[i+1].lookup && !taken[i+1]:
			pairs--
			taken[i], taken[i+1] = true, true
			r.steps[i].instance, r.steps[i+1].instance = 0, 1
			r.steps[i+1].together = true
			room -= r.batch
		case mixes > 0 && i >= mixFrom*r.rate+blockSize:
			// 이만큼 뒤의 자리면, 다시 보낼 이벤트를 고를 묶음이 앞에 있다.
			mixes--
			taken[i] = true
			r.steps[i].mixed = true
			room -= r.batch / 2
		}
	}
	return room
}

// fill 은 자리마다 보낼 묶음과 조회할 상품을 정한다. 보내는 순서의 끝에 남은 이벤트는 서버를 강제로 끄는 도중에 보낸다.
func (r *run) fill() {
	events, rng := r.main.events, r.rng
	next := 0 // main.order 에서 다음에 보낼 새 이벤트

	// 조회할 상품을 고르는 데 쓴다. 지금 자리의 앞까지 보낸 것만 적는다.
	opened := make([]bool, r.main.products) // CREATED 를 보냈다
	var early, gone []int32                 // CREATED 를 아직 보내지 않은 채 다른 이벤트를 보낸 상품, DELETED 를 보낸 상품

	for i := range r.steps {
		st := &r.steps[i]
		if st.lookup {
			st.product = r.pickProduct(i, early, gone)
			continue
		}
		if st.together {
			st.batch = r.steps[i-1].batch
			continue
		}
		size := r.batch
		if st.mixed {
			size -= r.batch / 2
		}
		fresh := r.main.order[next : next+size]
		next += size
		batch := fresh
		if st.mixed {
			from := r.batches[r.steps[r.earlierPost(i, mixFrom, mixUntil)].batch]
			batch = make([]int32, 0, r.batch)
			for _, k := range rng.Perm(len(from))[:r.batch/2] {
				batch = append(batch, from[k])
			}
			batch = append(batch, fresh...)
		}
		for _, n := range fresh {
			switch e := &events[n]; {
			case e.kind == created:
				opened[e.product] = true
				if k := slices.Index(early, e.product); k >= 0 {
					early = append(early[:k], early[k+1:]...)
				}
			case e.kind == deleted:
				gone = append(gone, e.product)
			case !opened[e.product] && !slices.Contains(early, e.product):
				early = append(early, e.product)
			}
		}
		shuffle(rng, batch)
		st.batch = int32(len(r.batches))
		r.batches = append(r.batches, batch)
	}
	for ; next < len(r.main.order); next += r.batch {
		batch := r.main.order[next : next+r.batch]
		shuffle(rng, batch)
		r.last = append(r.last, int32(len(r.batches)))
		r.batches = append(r.batches, batch)
	}
}

// shuffle 은 묶음 안의 차례를 섞는다. 난수 하나를 열 번씩 나눠 쓴다.
func shuffle(rng *rand.Rand, batch []int32) {
	var bits uint64
	for k := len(batch) - 1; k > 0; k-- {
		if (len(batch)-1-k)%10 == 0 {
			bits = rng.Uint64()
		}
		n := uint64(k + 1)
		j := bits % n
		bits /= n
		batch[k], batch[j] = batch[j], batch[k]
	}
}

// pickProduct 는 i번째 자리에서 조회할 상품을 고른다. 고르려는 상품이 없으면 아무 상품이나 고른다.
func (r *run) pickProduct(i int, early, gone []int32) int32 {
	x := r.rng.IntN(100)
	switch {
	case x < recentShare:
		if k := r.earlierPost(i, recentFrom, recentUntil); k >= 0 {
			batch := r.batches[r.steps[k].batch]
			return r.main.events[batch[r.rng.IntN(len(batch))]].product
		}
	case x < recentShare+oddShare:
		if len(early) > 0 && (len(gone) == 0 || r.rng.IntN(2) == 0) {
			return early[r.rng.IntN(len(early))]
		}
		if len(gone) > 0 {
			return gone[r.rng.IntN(len(gone))]
		}
	}
	return int32(r.rng.IntN(r.main.products))
}

// earlierPost 는 i번째 자리보다 from~until 초 전의 자리 가운데 묶음을 보내는 자리 하나를 고른다. 없으면 -1 이다.
func (r *run) earlierPost(i, from, until int) int {
	lo, hi := max(i-until*r.rate, 0), i-from*r.rate
	if hi < lo {
		return -1
	}
	at := lo + r.rng.IntN(hi-lo+1)
	for k := at; k <= hi; k++ {
		if !r.steps[k].lookup {
			return k
		}
	}
	for k := at - 1; k >= lo; k-- {
		if !r.steps[k].lookup {
			return k
		}
	}
	return -1
}

func postRequest(body []byte, instance int, data any) problem.Request {
	return problem.Request{
		Instance: instance, Method: http.MethodPost, Path: "/events",
		Body: body, ContentType: "application/json", Data: data,
	}
}

func lookupRequest(p int32, data any) problem.Request {
	return problem.Request{Instance: -1, Path: "/products/" + productID("p", p), Data: data}
}

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func (r *run) Started(at time.Time) { r.clock.Start(at) }

// Warmup 은 상품 번호가 w- 로 시작하는 이벤트를 보낸다. 채점 구간과 묶음의 비율이 같게, 다섯 건에 한 건은 준비 확인을 보낸다.
func (r *run) Warmup(i int) problem.Request {
	const every = blockSize / blockLookups
	at := (i - i/every - 1) * r.batch // 묶음을 보내는 자리면 warm.order 에서 이 묶음이 시작하는 곳
	if i%every == 0 || i >= r.warmups {
		return problem.Request{Instance: -1, Path: "/health"}
	}
	r.warmOnce.Do(func() {
		// 준비 구간은 짧으니 상품도 적게 둔다.
		posts := r.warmups - (r.warmups+every-1)/every
		r.warm = newStory(r.rng, max(r.main.products/4, 12), posts*r.batch)
	})
	return postRequest(r.warm.body("w", r.warm.order[at:at+r.batch]), -1, nil)
}

func (r *run) Next(i int) problem.Request {
	st := r.steps[i]
	if st.lookup {
		return lookupRequest(st.product, i)
	}
	return postRequest(r.main.body("p", r.batches[st.batch]), int(st.instance), i)
}

// Together 는 똑같은 묶음을 같은 순간에 두 서버로 보내게 한다.
func (r *run) Together(i int) bool { return r.steps[i].together }

// ── 응답 기록 ────────────────────────────────────────────────────

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	i, ok := req.Data.(int)
	if !ok {
		return problem.Pass()
	}
	rec := &r.recs[i]
	rec.span, rec.state = check.SpanOf(resp), unsure
	if !check.Answered(resp) {
		return problem.Fail()
	}
	st := r.steps[i]
	if !st.lookup {
		if !accepted(resp) {
			return problem.Break(ruleFormat, badPost(resp, len(r.batches[st.batch])))
		}
		rec.state = answered
		return problem.Pass()
	}
	if rec.shown, ok = readProduct(resp); !ok {
		return problem.Break(ruleFormat, badLookup(resp, st.product))
	}
	rec.state = answered
	return problem.Pass()
}

// Missed 는 응답을 받지 못한 요청을 "처리됐는지 모르는 요청"으로 적는다. 보내지 못한 요청은 서버가 받은 적이 없다.
func (r *run) Missed(req problem.Request, resp problem.Response) {
	if i, ok := req.Data.(int); ok && !errors.Is(resp.Err, problem.ErrNotSent) {
		r.recs[i].span, r.recs[i].state = check.SpanOf(resp), unsure
	}
}

// accepted 는 POST /events 에 설계서대로 답했는지다.
func accepted(resp problem.Response) bool {
	var body struct {
		Result string `json:"result"`
	}
	return resp.Status == http.StatusOK && json.Unmarshal(resp.Body, &body) == nil && body.Result == "OK"
}

func badPost(resp problem.Response, size int) string {
	return fmt.Sprintf("%s초에 보낸 POST /events(이벤트 %d개)에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 result OK 여야 합니다)",
		check.Secs(resp.SentAt), size, resp.Status, check.Clip(string(resp.Body), 60))
}

// readProduct 는 GET /products/{productId} 의 답을 읽는다. 상태 404 는 본문을 보지 않는다.
func readProduct(resp problem.Response) (shown, bool) {
	if resp.Status == http.StatusNotFound {
		return shown{notFound: true}, true
	}
	var body struct {
		Name  *string `json:"name"`
		Price *int64  `json:"price"`
		Sold  *int64  `json:"sold"`
	}
	if resp.Status != http.StatusOK || json.Unmarshal(resp.Body, &body) != nil ||
		body.Name == nil || body.Price == nil || body.Sold == nil {
		return shown{}, false
	}
	return shown{name: *body.Name, price: *body.Price, sold: *body.Sold}, true
}

func badLookup(resp problem.Response, p int32) string {
	return fmt.Sprintf("%s초에 보낸 GET /products/%s 에 상태 %d, 본문 %q 로 답했습니다(상태 404 이거나, 상태 200 과 글자열 name, 정수 price, 정수 sold 여야 합니다)",
		check.Secs(resp.SentAt), productID("p", p), resp.Status, check.Clip(string(resp.Body), 80))
}

// ── 판정 ─────────────────────────────────────────────────────────

const never = time.Duration(1<<63 - 1)

// journal 은 이벤트마다 언제 보냈고 언제 200 을 받았는지다. 이벤트 하나가 여러 묶음에 들어 있을 수 있다.
type journal struct {
	firstSent []time.Duration // 처음 보낸 시각. 보낸 적이 없으면 never
	firstAck  []time.Duration // 처음 200 을 받은 시각. 받은 적이 없으면 never
	lastDone  []time.Duration // 이 이벤트가 든 묶음 모두에 답을 받은 시각. 200 을 받지 못한 묶음이 있으면 never
	lastAck   time.Duration   // 모든 묶음 가운데 마지막 200 을 받은 시각
}

// newJournal 은 채점 구간의 기록을 모은다.
func (r *run) newJournal() *journal {
	n := len(r.main.events)
	j := &journal{firstSent: make([]time.Duration, n), firstAck: make([]time.Duration, n), lastDone: make([]time.Duration, n)}
	for e := range n {
		j.firstSent[e], j.firstAck[e] = never, never
	}
	for i, st := range r.steps {
		if !st.lookup {
			j.add(r.batches[st.batch], r.recs[i].state, r.recs[i].span)
		}
	}
	return j
}

// add 는 묶음 하나를 보낸 것을 적는다. 200 을 받지 못한 묶음은 서버가 언제 처리할지 모른다.
func (j *journal) add(batch []int32, st state, span check.Span) {
	if st == notSent {
		return
	}
	for _, e := range batch {
		j.firstSent[e] = min(j.firstSent[e], span.Sent)
		if st == answered {
			j.firstAck[e] = min(j.firstAck[e], span.Done)
			j.lastDone[e] = max(j.lastDone[e], span.Done)
		} else {
			j.lastDone[e] = never
		}
	}
	if st == answered {
		j.lastAck = max(j.lastAck, span.Done)
	}
}

// deeds 는 상품 하나의 이벤트를 무엇을 정하는지에 따라 나눈 것이다. main.events 의 번호이고, version 의 차례다.
type deeds struct {
	created, deleted     int32 // 삭제되지 않는 상품의 deleted 는 -1
	names, prices, sales []int32
}

func (st *story) deeds() []deeds {
	out := make([]deeds, st.products)
	for p := range out {
		out[p].created, out[p].deleted = -1, -1
	}
	for n, e := range st.events {
		d, n := &out[e.product], int32(n)
		switch e.kind {
		case created:
			d.created = n
			d.names, d.prices = append(d.names, n), append(d.prices, n)
		case nameChanged:
			d.names = append(d.names, n)
		case priceChanged:
			d.prices = append(d.prices, n)
		case soldSome:
			d.sales = append(d.sales, n)
		case deleted:
			d.deleted = n
		}
	}
	return out
}

// sight 는 조회 하나와 거기에 보인 것이다.
type sight struct {
	product int32
	span    check.Span
	shown   shown
	final   string // 마지막 확인의 조회면 그것이 언제인지(근거 문장의 앞에 붙인다). 부하 중의 조회면 비어 있다
}

// sure 는 이벤트 e 가 이 조회에 확실히 반영되어 있어야 하는지다.
func (q sight) sure(j *journal, e int32) bool {
	return e >= 0 && j.firstAck[e] < q.span.Sent-units(shownWithin)
}

// may 는 이벤트 e 가 이 조회에 반영되어 있을 수 있는지다. 조회는 보낸 때와 응답을 받은 때 사이의 어느 순간에 처리됐다.
func (q sight) may(j *journal, e int32) bool {
	return e >= 0 && j.firstSent[e] <= q.span.Done
}

// judge 는 조회에 보인 것을 기록과 맞춰 보고 위반을 모은다.
//
// 마지막 확인에서는 모든 이벤트에 200 을 받은 뒤라 확실한 것과 가능한 것이 같고, 보여야 하는 값이 하나로 정해진다.
// 끝내 200 을 받지 못한 이벤트가 있으면 그만큼의 폭이 남는다.
type judge struct {
	events []event
	deeds  []deeds
	j      *journal
	vs     []problem.Violation
}

func (g *judge) add(rule, format string, args ...any) {
	g.vs = append(g.vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
}

// see 는 조회 하나를 본다.
func (g *judge) see(q sight) {
	d := &g.deeds[q.product]
	asked := fmt.Sprintf("%s%s초에 보낸 GET /products/%s", q.final, check.Secs(q.span.Sent), productID("p", q.product))
	done := check.Secs(q.span.Done)
	switch {
	case q.shown.notFound:
		if q.sure(g.j, d.created) && !q.may(g.j, d.deleted) {
			rule := ruleShown
			if q.final != "" {
				rule = ruleLost // 이벤트를 모두 받은 뒤라, 등록이 빠진 것이다
			}
			g.add(rule, "%s 에 상태 404 로 답했습니다. 이 상품의 CREATED 에 %s에 200 으로 답했고, 조회의 응답을 받은 %s초까지 DELETED 는 보내지 않았습니다",
				asked, g.ackedAt(q, d.created), done)
		}
	case !q.may(g.j, d.created):
		g.add(ruleShown, "%s 에 상태 200 으로 답했습니다. 그 응답을 받은 %s초까지 이 상품의 CREATED 를 보내지 않았습니다", asked, done)
	case q.sure(g.j, d.deleted):
		g.add(ruleShown, "%s 에 상태 200 으로 답했습니다. 이 상품의 DELETED 에 %s에 200 으로 답했습니다", asked, g.ackedAt(q, d.deleted))
	default:
		g.value(q, asked, value{
			name: "price", object: "price 를", shown: strconv.FormatInt(q.shown.price, 10), setBy: d.prices,
			same: func(e *event) bool { return int64(e.price) == q.shown.price },
			text: func(e *event) string { return strconv.Itoa(int(e.price)) },
		})
		g.value(q, asked, value{
			name: "name", object: "name 을", shown: strconv.Quote(check.Clip(q.shown.name, 40)), setBy: d.names,
			same: func(e *event) bool { return e.name == q.shown.name },
			text: func(e *event) string { return strconv.Quote(e.name) },
		})
		g.sold(q, asked, d.sales)
	}
}

// ackedAt 은 이벤트 e 에 200 으로 답한 때를 "조회보다 2.145초 앞선 10.200초" 처럼 적는다.
func (g *judge) ackedAt(q sight, e int32) string {
	at := g.j.firstAck[e]
	return fmt.Sprintf("조회보다 %s초 앞선 %s초", check.Secs(q.span.Sent-at), check.Secs(at))
}

// value 는 조회에 보인 name 이나 price 다.
type value struct {
	name, object string  // 근거 문장에 쓰는 이름. object 는 조사를 붙인 것이다
	shown        string  // 보인 값
	setBy        []int32 // 이 값을 정하는 이벤트들. version 의 차례다
	same         func(*event) bool
	text         func(*event) string // 이벤트가 정한 값
}

// value 는 보인 값이 확실한 이벤트 가운데 가장 새것이 정한 값이거나, 그보다 새로운 가능한 이벤트의 값인지 본다.
func (g *judge) value(q sight, asked string, v value) {
	from, newest := int32(-1), int32(-1) // 보인 값을 정한 이벤트, 확실한 이벤트 가운데 가장 새것
	for k := len(v.setBy) - 1; k >= 0; k-- {
		e := v.setBy[k]
		if from < 0 && v.same(&g.events[e]) && q.may(g.j, e) {
			from = e // 한 상품 안에서는 값이 겹치지 않으므로 하나뿐이다
		}
		if newest < 0 && q.sure(g.j, e) {
			newest = e
		}
	}
	if from < 0 {
		g.add(ruleNewest, "%s 에 %s %s 로 답했습니다. 그 응답을 받은 %s초까지 보낸 이벤트 가운데 이 상품의 %s 그 값으로 정한 것은 없습니다",
			asked, v.name, v.shown, check.Secs(q.span.Done), v.object)
		return
	}
	old := &g.events[from]
	if newest < 0 || g.events[newest].version <= old.version {
		return
	}
	want := &g.events[newest]
	say := fmt.Sprintf("%s 에 %s %s 로 답했습니다. 이것은 %d번 이벤트의 값인데, %s %s 로 정한 %d번 이벤트에 %s에 200 으로 답했습니다",
		asked, v.name, v.shown, old.version, v.object, v.text(want), want.version, g.ackedAt(q, newest))
	if q.final == "" {
		g.add(ruleNewest, "%s", say)
		return
	}
	// 예전 이벤트가 든 묶음에 모두 답을 받은 뒤에야 새 이벤트를 보냈다면, 예전 이벤트가 새 이벤트보다 나중에 처리됐을 수 없다.
	// 새 이벤트가 빠진 것이다. 그렇지 않으면 순서를 잘못 다룬 것으로 본다.
	began, done := g.j.firstSent[newest], g.j.lastDone[from]
	switch {
	case done == never:
		g.add(ruleNewest, "%s. %d번 이벤트가 든 묶음 가운데 200 을 받지 못한 것이 있습니다", say, old.version)
	case done >= began:
		g.add(ruleNewest, "%s. %d번 이벤트는 %s초에 처음 보냈고, %d번 이벤트가 든 묶음의 마지막 답은 %s초에 받았습니다",
			say, want.version, check.Secs(began), old.version, check.Secs(done))
	default:
		g.add(ruleLost, "%s. %d번 이벤트는 %s초에 처음 보냈고, %d번 이벤트가 든 묶음의 마지막 답은 그 전인 %s초에 받았습니다",
			say, want.version, check.Secs(began), old.version, check.Secs(done))
	}
}

// sold 는 보인 sold 가 확실한 판매의 합과 가능한 판매의 합 사이인지 본다.
func (g *judge) sold(q sight, asked string, sales []int32) {
	var low, high int64
	for _, e := range sales {
		n := int64(g.events[e].quantity)
		if q.sure(g.j, e) {
			low += n
		}
		if q.may(g.j, e) {
			high += n
		}
	}
	if low <= q.shown.sold && q.shown.sold <= high {
		return
	}
	rule := ruleSold
	if q.final != "" && q.shown.sold < low {
		rule = ruleLost
	}
	g.add(rule, "%s 에 sold %d 로 답했습니다. %s초까지 200 으로 답한 판매를 한 번씩 더하면 %d, 조회의 응답을 받은 %s초까지 보낸 판매를 한 번씩 더하면 %d 입니다",
		asked, q.shown.sold, check.Secs(max(q.span.Sent-units(shownWithin), 0)), low, check.Secs(q.span.Done), high)
}

// ── 부하가 끝난 뒤 ───────────────────────────────────────────────

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	// 1. params.crash 가 1 인 단계에서는, 묶음을 한꺼번에 보내고 그 답이 오는 도중에 서버를 강제로 껐다 켠다.
	final := "부하가 끝난 뒤 "
	var restarted time.Duration // 두 서버가 모두 다시 준비된 때
	var crashErr error
	var last []problem.Response
	if r.crash {
		reqs := make([]problem.Request, len(r.last))
		for k, b := range r.last {
			reqs[k] = r.post(parcel{batch: b, instance: k % env.Instances()})
		}
		last, crashErr = r.kill(ctx, env, reqs)
		restarted = r.now()
		final = "서버를 강제로 껐다 켠 뒤 "
	}
	if ctx.Err() != nil {
		return nil
	}

	// 2. 부하 중의 조회를 본다. 서버에 묻지 않는다.
	g := &judge{events: r.main.events, deeds: r.main.deeds(), j: r.newJournal()}
	for i, st := range r.steps {
		if rec := &r.recs[i]; st.lookup && rec.state == answered {
			g.see(sight{product: st.product, span: rec.span, shown: rec.shown})
		}
	}
	if crashErr != nil {
		g.add("", "서버를 강제로 껐다 켰더니 다시 준비되지 않았습니다(%v)", crashErr)
		return g.vs
	}

	// 3. 200 을 받지 못한 묶음을 모두 다시 보낸다.
	var unanswered []parcel
	for i, st := range r.steps {
		if !st.lookup && r.recs[i].state != answered {
			unanswered = append(unanswered, parcel{batch: st.batch, instance: int(st.instance)})
		}
	}
	for k, resp := range last {
		if !g.took(r.batches[r.last[k]], resp) {
			unanswered = append(unanswered, parcel{batch: r.last[k], instance: k % env.Instances()})
		}
	}
	r.resend(ctx, env, g, unanswered)
	if ctx.Err() != nil {
		return g.vs
	}

	// 4. 모든 이벤트가 반영되어 있어야 하는 때까지 기다린다.
	until := g.j.lastAck + units(shownWithin)
	if r.crash {
		until = max(until, restarted+units(restartWithin))
	}
	if wait := until + units(settleExtra) - r.now(); wait > 0 && !r.pause(ctx, wait) {
		return g.vs
	}

	// 5. 모든 상품을 조회한다.
	r.askAll(ctx, env, g, final)
	return g.vs
}

// parcel 은 부하가 끝난 뒤에 보내는 묶음 하나다.
type parcel struct {
	batch    int32 // r.batches 의 번호
	instance int   // 보낼 서버. -1 이면 번갈아 고른다
}

func (r *run) post(p parcel) problem.Request {
	return postRequest(r.main.body("p", r.batches[p.batch]), p.instance, nil)
}

// crashWhileSending 은 묶음들을 한꺼번에 보내고, 그 답이 오는 도중에 서버를 강제로 껐다 켠다. 응답은 reqs 와 같은 순서다.
// 꺼지는 순간에 서버가 처리하고 있던 요청은 응답 없이 끝난다.
func crashWhileSending(ctx context.Context, env problem.Env, reqs []problem.Request) ([]problem.Response, error) {
	out := make([]problem.Response, len(reqs))
	ended := make(chan bool, len(reqs)) // 요청이 끝날 때마다, 200 을 받았는지를 넣는다
	var wg sync.WaitGroup
	for k, req := range reqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[k] = env.Do(ctx, req)
			ended <- accepted(out[k])
		}()
	}
	timeout, got := time.After(units(lastWait)), 0
answers:
	for range reqs {
		select {
		case ok := <-ended:
			if ok {
				got++
			}
			if got == lastAnswers {
				break answers
			}
		case <-timeout:
			break answers
		}
	}
	err := env.CrashApp(ctx)
	wg.Wait()
	return out, err
}

// took 은 부하가 끝난 뒤에 보낸 묶음 하나의 답을 적는다. 200 을 받았으면 참이다.
func (g *judge) took(batch []int32, resp problem.Response) bool {
	st := unsure
	switch {
	case !check.Answered(resp):
	case accepted(resp):
		st = answered
	default:
		g.add(ruleFormat, "%s", badPost(resp, len(batch)))
	}
	g.j.add(batch, st, check.SpanOf(resp))
	return st == answered
}

// resend 는 200 을 받지 못한 묶음을 다시 보내고, 그 결과를 기록에 더한다.
func (r *run) resend(ctx context.Context, env problem.Env, g *judge, list []parcel) {
	if len(list) == 0 {
		return
	}
	reqs := make([]problem.Request, len(list))
	for k, p := range list {
		reqs[k] = r.post(p)
	}
	limited, cancel := context.WithTimeout(ctx, resendLimit)
	defer cancel()
	began := r.now()
	replies := check.Ask(limited, env, reqs, func(k int, resp problem.Response) check.Reply {
		if !g.took(r.batches[list[k].batch], resp) {
			return check.Broken
		}
		return check.Read
	})
	if ctx.Err() != nil {
		return
	}
	for k, reply := range replies {
		if reply == check.NoReply {
			g.j.add(r.batches[list[k].batch], unsure, check.Span{Sent: began, Done: never})
			g.add("", "POST /events")
		}
	}
}

// askAll 은 모든 상품을 조회해서 기록과 맞춰 본다.
func (r *run) askAll(ctx context.Context, env problem.Env, g *judge, final string) {
	reqs := make([]problem.Request, r.main.products)
	for p := range reqs {
		reqs[p] = lookupRequest(int32(p), nil)
	}
	limited, cancel := context.WithTimeout(ctx, askLimit)
	defer cancel()
	replies := check.Ask(limited, env, reqs, func(p int, resp problem.Response) check.Reply {
		s, ok := readProduct(resp)
		if !ok {
			g.add(ruleFormat, "%s", badLookup(resp, int32(p)))
			return check.Broken
		}
		g.see(sight{product: int32(p), span: check.SpanOf(resp), shown: s, final: final})
		return check.Read
	})
	if ctx.Err() != nil {
		return
	}
	for p, reply := range replies {
		if reply == check.NoReply {
			g.add("", "%s", "GET "+reqs[p].Path)
		}
	}
}
