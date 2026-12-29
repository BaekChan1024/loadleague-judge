// Package scheduled 는 예약 이체 문제(013-scheduled-transfer)의 채점 내용이다.
//
// 서버는 정한 시각(runAt)이 되면 은행에 이체를 보낸다. 은행은 채점기가 직접 흉내 낸다(Stubs). 그래서 어떤 이체가 언제
// 몇 번 은행에 닿았고 그 돈이 언제 나갔는지를 채점기가 그대로 안다. 은행은 단계마다 정해진 시각표대로 답이 없거나,
// 죽거나, 느려진다.
//
// 규칙은 세 가지로 확인한다.
//   - 응답 기록: 예약, 취소, 조회에 언제 무엇이라고 답했는지.
//   - 은행의 장부: 부하가 끝나고 모든 이체의 기한이 지나기를 기다린 뒤, 어떤 이체가 언제 은행에 닿았는지.
//   - 서버 상태: 그 뒤에 조회 API 로 물어본 이체의 상태.
//
// 시계를 둘 쓴다. runAt 은 벽시계의 시각이고, 응답과 장부의 시각은 채점 구간 시작부터 흐른 시간이다. 채점하는 동안 PC 의
// 시계가 고쳐지면 둘이 어긋난다. 그래서 벽시계를 읽을 때마다 흐른 시간과 견줘 두고, 어긋난 만큼 서버에 유리하게 본다. 너무
// 많이 어긋났으면 판정하지 않는다("두 시계" 절).
package scheduled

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
	ruleEarly  = "R2"
	ruleOnTime = "R3"
	ruleOnce   = "R4"
	ruleTruth  = "R5"
	ruleAlone  = "R6"
)

const bankName = "bank"

// unit 은 설계서의 1초다. 시각표와 기한은 모두 이것의 배수로 적는다. 테스트에서 줄여 한 단계를 빠르게 돌린다.
var unit = time.Second

func units(n float64) time.Duration { return time.Duration(n * float64(unit)) }

// millis 는 벽시계에 더하는 시간이다. runAt 이 밀리초라 밀리초로 센다.
func millis(n float64) int64 { return units(n).Round(time.Millisecond).Milliseconds() }

// 시각표. 채점 구간 시작부터의 초다. 은행의 상태가 이어지는 길이는 단계의 params 에 있다(0 이면 그 일은 없다).
//
// 5초의 몰림은 "응답 없음"이, 10초의 몰림은 "죽음"이 덮는다. 15초의 몰림은 은행이 정상일 때 온다. 20초의 몰림은 부하가 끝나는
// 순간에 온다. 앞의 세 몰림은 기한(R3, 여유까지 9.2초, 14.7초, 18.2초)이 모두 은행이 정상일 때 끝나고, 서버를 끄기 전이다.
// 그래서 어느 단계에서든 기한을 끝까지 엄격하게 본다. 은행의 상태를 바꾸는 시각을 고칠 때는 이것이 지켜져야 한다.
const (
	silentFrom    = 4   // "응답 없음"
	downFrom      = 9.5 // "죽음"
	crashSlowSpan = 1.5 // crash 단계: 부하가 끝나기 이만큼 전부터 느리다
)

// crowdAt 은 이체가 몰리는 시각이다. 한 시각에 params.crowd 건이 몰린다.
var crowdAt = [...]float64{5, 10, 15, 20}

// 은행이 돈을 보내고 답하는 데 걸리는 시간.
const (
	normalDelay = 0.05 // 정상
	slowDelay   = 1.5  // 느림
	silentHold  = 5    // 응답 없음: 이만큼 뒤에 연결을 끊는다
)

// 규칙의 수치.
const (
	sendWithin    = 3    // R3: 은행이 정상이던 시간으로 이만큼 안에 보내야 한다
	restartWithin = 10   // R3: 강제 종료 뒤 다시 준비된 때부터
	slack         = 0.2  // 채점기가 잰 시각으로 따지는 것에 두는 여유
	recordLag     = 2    // R5: 기한이 지나고 이만큼 뒤부터는 보낸 이체를 SENT 로 답해야 한다
	recheckPause  = 0.5  // 마지막 조회의 답이 장부와 다르면 이만큼 쉬었다가 다시 묻는다
	recheckFor    = 3    // 다시 묻는 것은 이만큼까지
	clockNoise    = 0.02 // 벽시계가 흐른 시간과 이만큼까지 어긋난 것은 여유(slack)에 맡긴다
	clockLimit    = 1    // 이만큼 넘게 어긋나면 이 단계를 판정하지 않는다
)

// 마지막 조회에서 묻는 이체 수의 한도.
const (
	maxBookedChecks = 1000 // 예약에 SCHEDULED 로 답한 이체
	maxOtherChecks  = 500  // 예약의 응답을 받지 못했지만 서버가 받은 것이 분명한 이체와 준비 구간의 이체
)

type scheduledTransfer struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("013-scheduled-transfer/problem.json 을 읽지 못했다: " + err.Error())
	}
	if len(m.Stubs) != 1 || m.Stubs[0].Name != bankName || m.App.Instances != 2 {
		panic("013-scheduled-transfer: stubs 는 bank 하나, 서버는 두 대여야 한다")
	}
	for _, lv := range m.Levels {
		pr := lv.Params
		if lv.Burst != 0 || float64(lv.DurationSec) != crowdAt[len(crowdAt)-1] ||
			silentFrom+float64(pr["silent_sec"]) > downFrom || downFrom+float64(pr["down_sec"]) > float64(lv.DurationSec)-crashSlowSpan {
			panic(fmt.Sprintf("013-scheduled-transfer %d단계: burst 없이 %g초여야 하고, 은행의 상태가 서로 겹치지 않아야 한다", lv.Level, crowdAt[len(crowdAt)-1]))
		}
		if room := crowdRoom(lv.Rate); pr["crowd"] < 1 || pr["crowd"] > room {
			panic(fmt.Sprintf("013-scheduled-transfer %d단계: 한 시각에 몰리는 이체는 1~%d건이어야 한다. %d건이다", lv.Level, room, pr["crowd"]))
		}
	}
	problem.Register(&scheduledTransfer{meta: m})
}

func (p *scheduledTransfer) Meta() problem.Meta { return p.meta }

// ── 이체와 요청의 기록 ─────────────────────────────────────────────

// transfer 는 채점기가 예약하는 이체 하나다.
type transfer struct {
	id, from, to string
	amount       int64

	// 계획. 시각은 채점 구간 시작부터의 초다.
	asked float64 // 예약하는 시각
	at    float64 // 보낼 시각. 준비 구간의 이체는 예약하는 순간부터 잰다
	crowd bool    // 몰리는 이체다
	keep  bool    // 취소할 이체로 고르지 않는다
	drops bool    // 은행이 "응답 없음"일 때 첫 요청이 오면 은행에 닿지 않은 것으로 한다

	booked           int32   // 예약하는 칸(run.steps 의 번호). 준비 구간의 이체는 -1 이다
	cancels, lookups []int32 // 취소하고 조회하는 칸들

	// 요청을 만들 때 정하는 보낼 시각. 하나는 예약에 적어 보내는 값이고, 하나는 그것을 채점 구간 시작부터 흐른 시간으로
	// 적은 것이다. 기한처럼 응답이나 장부의 시각과 견주는 것은 뒤의 것으로 센다. 벽시계가 고쳐져도 움직이지 않는다.
	runAt int64
	goes  time.Duration
}

type kind uint8

const (
	book kind = iota
	cancel
	look
)

// step 은 채점 구간의 요청 하나다.
type step struct {
	kind   kind
	tr     int32 // run.list 의 번호
	second bool  // 바로 앞 칸과 같은 이체의 취소이고, 같은 순간에 다른 서버로 보낸다
}

// said 는 요청 하나에 서버가 무엇이라고 답했는지다.
type said uint8

const (
	notSent   said = iota // 서버에 가지 않았다
	unsure                // 답이 없거나, 5xx 이거나, 형식이 틀렸다. 서버가 처리했는지 모른다
	scheduled             // 예약과 조회의 SCHEDULED
	paid                  // 조회의 SENT
	cancelled             // 취소와 조회의 CANCELLED
	tooLate               // 취소의 TOO_LATE
	notFound              // 취소와 조회의 404
)

func (s said) String() string {
	return [...]string{"보내지 않음", "답 없음", "SCHEDULED", "SENT", "CANCELLED", "TOO_LATE", "상태 404"}[s]
}

// answer 는 요청 하나의 결과다.
type answer struct {
	said said
	span check.Span
}

// ref 는 run.steps 의 번호다. 요청의 Data 로 실어 보낸다.
type ref int32

type run struct {
	lv  problem.Level
	rng *rand.Rand

	list   []*transfer          // 채점 구간의 이체. 예약하는 순서
	warm   []*transfer          // 준비 구간의 이체
	owner  map[string]*transfer // transferId 로 찾는다
	shared [][]*transfer        // 같은 계좌에서 나가는 이체들. 둘 이상인 계좌만
	steps  []step
	got    []answer // steps 와 같은 순서. 그 요청의 Classify, Missed 만 쓴다

	clock   check.Clock
	startMs int64            // 채점 구간이 시작한 순간의 벽시계(밀리초)
	born    time.Time        // 두 시계를 견주는 기준
	wallNow func() time.Time // 벽시계. 테스트에서 바꾼다
	drift   drift

	bank    *bank
	spells  []spell     // 은행이 정상이 아닌 때. 시각순이고 겹치지 않는다
	settled atomic.Bool // Verify 가 은행을 정상으로 돌렸다
}

func (p *scheduledTransfer) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	r := &run{
		lv:      lv,
		rng:     rand.New(rand.NewPCG(seed, uint64(lv.Level))),
		owner:   map[string]*transfer{},
		born:    time.Now(),
		wallNow: time.Now,
	}
	r.startMs = r.born.UnixMilli() // Started 가 고쳐 적는다
	r.bank = &bank{run: r, books: map[string]*record{}, tried: map[string]bool{}}

	pr := lv.Params
	add := func(m mode, from float64, length int) {
		if length > 0 {
			r.spells = append(r.spells, spell{m, units(from), units(from + float64(length))})
		}
	}
	add(silent, silentFrom, pr["silent_sec"])
	add(down, downFrom, pr["down_sec"])
	if pr["crash"] == 1 {
		r.spells = append(r.spells, spell{slow, units(float64(lv.DurationSec) - crashSlowSpan), never})
	}
	r.plan()
	return r
}

// ── 부하의 계획 ───────────────────────────────────────────────────
//
// 어떤 칸에 무엇을 보내고 어떤 이체를 언제로 예약할지는 시작하기 전에 다 정한다. 서버의 응답에 따라 바뀌지 않는다.

// 계획의 수치. 단위가 적혀 있지 않은 것은 초다.
const (
	blockSize   = 10   // 이만큼의 칸마다 취소 하나와 조회 하나를 넣는다. 나머지는 예약이다
	minLead     = 1.05 // 예약은 보낼 시각보다 적어도 이만큼 앞선다
	maxLead     = 4    // 몰리지 않는 이체는 길어야 이만큼 뒤로 예약한다
	crowdLead   = 6    // 몰리는 이체는 그 시각의 이만큼 앞부터 예약한다
	warmMaxLead = 2    // 준비 구간의 이체는 길어야 이만큼 뒤로 예약한다
	afterEnd    = 1    // 서버를 끄지 않는 단계: 보낼 시각은 부하가 끝나고 이만큼 뒤까지다(마지막 칸의 예약은 0.05초쯤 넘을 수 있다)

	settledIn = 0.5 // 예약하고 이만큼 지난 이체만 취소한다. 한 번 더 취소할 때도 앞 취소에서 이만큼 띄운다
	lookAfter = 0.3 // 예약하고 이만큼 지난 이체만 조회한다
	nearby    = 0.3 // 보낼 시각의 "바로 앞뒤"

	earlyShare = 45 // 취소의 백분율: 보낼 시각보다 0.5~2.5초 앞
	nearShare  = 45 // 취소의 백분율: 보낼 시각의 바로 앞뒤. 나머지는 보낼 시각보다 0.5~2초 뒤
	twinShare  = 30 // 바로 앞뒤에 보내는 취소의 백분율: 같은 순간에 두 서버로
	againEvery = 10 // 취소한 이체 이만큼에 한 건은 한 번 더 취소한다

	maxPerAccount = 5   // 한 시각에 한 계좌에서 나가는 이체의 한도
	pairedShare   = 0.3 // 몰리지 않는 예약 가운데, 같은 계좌에서 둘씩 조금 다른 시각에 나가는 것
	minGapMs      = 5   // 그 둘의 보낼 시각의 차이(밀리초)
	maxGapMs      = 100
	partnerRoom   = 0.4 // 짝을 예약할 칸이 이만큼의 시간 안에는 온다고 본다
	openPairEvery = 4   // 짝 이만큼에 하나만 취소할 이체로 고를 수 있다. 취소한 이체는 순서(R6)를 따지지 않아서다

	dropShare = 0.2 // 은행이 "응답 없음"일 때 첫 요청이 닿지 않는 이체

	minAmount = 100
	maxAmount = 1_000_000
)

// crowdRoom 은 이 속도에서 한 시각에 몰리게 할 수 있는 이체 수다. 몰리는 이체를 예약할 수 있는 칸이 가장 적은 5초의 몰림에
// 맞춘다. 열 칸 가운데 예약은 적어도 일곱이고, 구간이 열 칸 묶음의 중간에서 끝나는 것을 한 묶음으로 친다.
func crowdRoom(rate int) int {
	return int(float64(rate)*(crowdAt[0]-minLead)*0.7) - blockSize
}

type aim uint8

const (
	early aim = iota
	near
	late
)

type (
	// crowdSlot 은 몰리는 이체를 예약하는 칸이다.
	crowdSlot struct {
		at   float64
		from string
	}
	// repeat 은 한 번 더 취소할 이체다.
	repeat struct {
		tr    int32
		ready float64
	}
	// half 는 같은 계좌의 짝을 기다리는 이체다. ready 부터 last 까지의 칸에서 예약하는 이체가 그 짝이 되어 at 에 나간다.
	half struct {
		from            string
		at, ready, last float64
		keep            bool
	}
)

// draft 는 계획을 세우는 동안만 쓴다. 시각은 모두 채점 구간 시작부터의 초다.
type draft struct {
	*run
	aims   []aim // 칸마다, 취소라면 언제 보내는 취소인지
	crowds map[int]crowdSlot
	used   map[string]bool // 이미 쓴 계좌
	byTime [][]int32       // 이체를 보낼 시각의 0.1초 단위로 모은 것. 고를 때 훑는 양을 줄인다
	again  []repeat
	open   []half
	credit float64 // 짝을 이만큼 더 만들어야 한다
	pairs  int     // 지금까지 만든 짝
	fates  int     // 지금까지 취소하기로 한 이체
	found  []int32
}

func (r *run) plan() {
	d := &draft{run: r, crowds: map[int]crowdSlot{}, used: map[string]bool{}, byTime: make([][]int32, (r.lv.DurationSec+maxLead)*10+2)}
	r.steps = make([]step, r.lv.Requests())
	r.got = make([]answer, len(r.steps))
	d.aims = make([]aim, len(r.steps))
	for i := range r.lv.Rate * r.lv.WarmupSec {
		tr := d.transfer('w', i)
		tr.booked, tr.from = -1, d.account()
		tr.at = minLead + r.rng.Float64()*(warmMaxLead-minLead)
		r.warm = append(r.warm, tr)
	}
	d.layout()
	for _, c := range crowdAt {
		d.gather(c)
	}
	for i := range r.steps {
		d.fill(i)
	}

	place := map[string]int{}
	var groups [][]*transfer
	for _, tr := range append(append([]*transfer(nil), r.warm...), r.list...) {
		n, ok := place[tr.from]
		if !ok {
			n = len(groups)
			place[tr.from], groups = n, append(groups, nil)
		}
		groups[n] = append(groups[n], tr)
	}
	drops := r.rng.Float64()
	for _, g := range groups {
		if len(g) > 1 {
			r.shared = append(r.shared, g)
		}
		if g[0].booked < 0 {
			continue // 준비 구간의 이체다
		}
		// 한 계좌에서는 많아야 하나만 고른다. 잇달아 닿지 않으면, 답을 3초쯤 기다리는 서버가 그 계좌의 다음 이체를 기한 안에
		// 보낼 수 없다.
		if drops += dropShare * float64(len(g)); drops >= 1 {
			drops--
			g[r.rng.IntN(len(g))].drops = true
		}
	}
}

func (d *draft) slotTime(i int) float64 { return float64(i) / float64(d.lv.Rate) }

// latest 는 가장 늦은 보낼 시각이다. 서버를 강제로 끄는 단계에서는 maxLead 말고는 막지 않는다. 꺼져 있는 동안 보낼 시각이
// 지나가는 이체와, 금방 다시 뜨는 서버라면 다시 뜬 뒤에 보낼 시각이 오는 이체가 함께 있게 하려는 것이다. 이 단계에서는 다시
// 준비된 뒤 10초를 기다리므로 채점이 길어지지 않는다.
func (d *draft) latest() float64 {
	if d.lv.Params["crash"] == 1 {
		return float64(d.lv.DurationSec + maxLead)
	}
	return float64(d.lv.DurationSec + afterEnd)
}

// toMillis 는 초를 밀리초까지만 남긴다.
func toMillis(sec float64) float64 { return math.Round(sec*1000) / 1000 }

// isCrowdTime 은 이체가 몰리는 시각인지다. 몰리지 않는 이체가 우연히 그 시각에 겹치지 않게 하는 데 쓴다.
func isCrowdTime(sec float64) bool {
	for _, c := range crowdAt {
		if sec == c {
			return true
		}
	}
	return false
}

// numbered 는 "t-000123" 처럼 머리글자와 여섯 자리 수를 이은 글자열이다.
func numbered(head byte, n int) string {
	b := []byte{head, '-', '0', '0', '0', '0', '0', '0'}
	for i := len(b) - 1; i > 1; i-- {
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b)
}

// transfer 는 새 이체를 만든다. 나가는 계좌와 보낼 시각은 부르는 쪽이 정한다.
func (d *draft) transfer(head byte, n int) *transfer {
	tr := &transfer{
		id:     numbered(head, n),
		to:     numbered('b', d.rng.IntN(1_000_000)),
		amount: minAmount + d.rng.Int64N(maxAmount-minAmount+1),
	}
	d.owner[tr.id] = tr
	return tr
}

// account 는 아직 쓰지 않은 계좌를 고른다.
func (d *draft) account() string {
	for {
		id := numbered('a', d.rng.IntN(1_000_000))
		if !d.used[id] {
			d.used[id] = true
			return id
		}
	}
}

// layout 은 칸마다 예약, 취소, 조회 가운데 무엇을 보낼지 정한다.
func (d *draft) layout() {
	total := len(d.steps)
	for from := 0; from < total; from += blockSize {
		c, l := d.rng.IntN(blockSize), d.rng.IntN(blockSize-1)
		if l >= c {
			l++
		}
		if from+c < total {
			d.steps[from+c].kind = cancel
		}
		if from+l < total {
			d.steps[from+l].kind = look
		}
	}
	for i := range d.steps {
		if d.steps[i].kind != cancel || d.steps[i].second {
			continue
		}
		switch n := d.rng.IntN(100); {
		case n < earlyShare:
			d.aims[i] = early
		case n < earlyShare+nearShare:
			d.aims[i] = near
			if d.rng.IntN(100) < twinShare && i+1 < total && d.steps[i+1].kind == book {
				d.steps[i+1] = step{kind: cancel, second: true}
			}
		default:
			d.aims[i] = late
		}
	}
}

// gather 는 c 초에 몰리는 이체를 예약할 칸을 고르고 계좌를 준다. 절반은 저마다 다른 계좌이고, 나머지 절반은 둘에서 다섯씩
// 한 계좌다.
func (d *draft) gather(c float64) {
	var free []int
	for i := range d.steps {
		if t := d.slotTime(i); t >= c-crowdLead && t < c-minLead && d.steps[i].kind == book {
			free = append(free, i)
		}
	}
	crowd := d.lv.Params["crowd"]
	if len(free) < crowd {
		panic(fmt.Sprintf("013-scheduled-transfer %d단계: %g초에 몰리는 이체 %d건을 예약할 칸이 %d개뿐이다", d.lv.Level, c, crowd, len(free)))
	}
	d.rng.Shuffle(len(free), func(i, j int) { free[i], free[j] = free[j], free[i] })
	picked := free[:crowd]
	for len(picked) > 0 {
		size := 1
		if left := len(picked); left <= crowd/2 && left > 1 {
			size = min(left, 2+d.rng.IntN(maxPerAccount-1))
			if left-size == 1 { // 한 건만 남기지 않는다
				if size < maxPerAccount {
					size++
				} else {
					size--
				}
			}
		}
		from := d.account()
		for _, i := range picked[:size] {
			d.crowds[i] = crowdSlot{at: c, from: from}
		}
		picked = picked[size:]
	}
}

// fill 은 i번째 칸에서 다룰 이체를 정한다. 취소할 것이 없으면 조회로, 조회할 것도 없으면 예약으로 바꾼다.
func (d *draft) fill(i int) {
	st, now := &d.steps[i], d.slotTime(i)
	if st.kind == cancel {
		if st.second {
			return // 앞 칸에서 함께 정했다
		}
		twin := i+1 < len(d.steps) && d.steps[i+1].second
		if j, ok := d.pickCancel(now, d.aims[i], twin); ok {
			st.tr = j
			d.list[j].cancels = append(d.list[j].cancels, int32(i))
			if twin {
				d.steps[i+1].tr = j
				d.list[j].cancels = append(d.list[j].cancels, int32(i+1))
			}
			return
		}
		st.kind = look
		if twin {
			d.steps[i+1] = step{kind: look}
		}
	}
	if st.kind == look {
		if j, ok := d.pickLook(now); ok {
			st.tr = j
			d.list[j].lookups = append(d.list[j].lookups, int32(i))
			return
		}
		st.kind = book
	}

	tr := d.transfer('t', len(d.list))
	tr.asked, tr.booked = now, int32(i)
	if c, ok := d.crowds[i]; ok {
		tr.at, tr.from, tr.crowd = c.at, c.from, true
	} else {
		d.credit += pairedShare / 2
		if h, ok := d.partner(now); ok {
			tr.at, tr.from, tr.keep = h.at, h.from, h.keep
		} else {
			longest := max(minLead, min(maxLead, d.latest()-now))
			tr.at, tr.from = crowdAt[0], d.account()
			for isCrowdTime(tr.at) {
				tr.at = toMillis(now + minLead + d.rng.Float64()*(longest-minLead))
			}
			d.await(tr)
		}
	}
	st.tr = int32(len(d.list))
	d.list = append(d.list, tr)
	b := min(int(tr.at*10), len(d.byTime)-1)
	d.byTime[b] = append(d.byTime[b], st.tr)
}

// await 는 tr 과 같은 계좌에서 조금 앞이나 뒤에 나갈 짝을 기다리게 한다. 짝을 예약할 틈이 없는 이체면 다음 이체로 넘긴다.
func (d *draft) await(tr *transfer) {
	if d.credit < 1 {
		return
	}
	gap := float64(minGapMs+d.rng.IntN(maxGapMs-minGapMs+1)) / 1000
	if d.rng.IntN(2) == 0 {
		gap = -gap // 나중에 예약하는 쪽이 먼저 나간다
	}
	h := half{from: tr.from, at: toMillis(tr.at + gap)}
	h.last = h.at - minLead
	room := h.last - partnerRoom - tr.asked
	if room < 0 || h.at > d.latest() || isCrowdTime(h.at) {
		return
	}
	d.credit--
	d.pairs++
	h.keep = d.pairs%openPairEvery != 0
	tr.keep = h.keep
	h.ready = tr.asked + d.rng.Float64()*room
	d.open = append(d.open, h)
}

// partner 는 지금 예약하는 이체가 짝이 되어 줄 이체를 찾는다. 때가 지난 것은 버린다.
func (d *draft) partner(now float64) (half, bool) {
	var hit half
	ok := false
	keep := d.open[:0]
	for _, h := range d.open {
		switch {
		case now > h.last:
		case !ok && h.ready <= now:
			hit, ok = h, true
		default:
			keep = append(keep, h)
		}
	}
	d.open = keep
	return hit, ok
}

// between 은 보낼 시각이 from 과 to 사이인 이체 가운데 fits 를 만족하는 것들이다. 다음에 부르면 덮어쓴다.
func (d *draft) between(from, to float64, fits func(tr *transfer) bool) []int32 {
	d.found = d.found[:0]
	for b := max(0, int(from*10)); b < len(d.byTime) && float64(b) <= to*10; b++ {
		for _, j := range d.byTime[b] {
			if tr := d.list[j]; tr.at >= from && tr.at <= to && fits(tr) {
				d.found = append(d.found, j)
			}
		}
	}
	return d.found
}

func (d *draft) pickCancel(now float64, a aim, twin bool) (int32, bool) {
	if !twin && len(d.again) > 0 && d.again[0].ready <= now {
		j := d.again[0].tr
		d.again = d.again[1:]
		return j, true
	}
	fresh := func(tr *transfer) bool { return !tr.keep && len(tr.cancels) == 0 && tr.asked <= now-settledIn }
	var found []int32
	switch a {
	case early:
		found = d.between(now+0.5, now+2.5, fresh)
	case late:
		found = d.between(now-2, now-0.5, fresh)
	case near:
		// 몰리는 시각 근처에서는 몰리는 이체를 고른다.
		found = d.between(now-nearby, now+nearby, func(tr *transfer) bool { return tr.crowd && fresh(tr) })
		if len(found) == 0 {
			found = d.between(now-nearby, now+nearby, fresh)
		}
	}
	if len(found) == 0 {
		return 0, false
	}
	j := found[d.rng.IntN(len(found))]
	if d.fates++; d.fates%againEvery == againEvery/2 {
		d.again = append(d.again, repeat{tr: j, ready: now + settledIn})
	}
	return j, true
}

// pickLook 은 조회할 이체를 고른다. 3분의 1은 보낼 시각 앞, 3분의 1은 보낼 시각부터 1초까지, 3분의 1은 그 뒤다.
//
// 마지막에 은행이 느려진 뒤에는 보낼 시각부터 1초까지를 더 자주 고르고, 느려진 뒤에 나가는 이체로 좁힌다. 보내는 중인 이체의
// 답은 그때만 볼 수 있는데, 그 구간이 짧다.
func (d *draft) pickLook(now float64) (int32, bool) {
	end := d.latest() + 1
	from, to := now, end
	slowFrom := float64(d.lv.DurationSec) - crashSlowSpan
	slowed := d.lv.Params["crash"] == 1 && now > slowFrom
	part := d.rng.IntN(3)
	if slowed && part != 1 {
		part = d.rng.IntN(3)
	}
	switch part {
	case 1:
		from, to = now-1, now
		if slowed {
			from = max(from, slowFrom)
		}
	case 2:
		from, to = 0, now-1
	}
	known := func(tr *transfer) bool { return tr.asked <= now-lookAfter }
	// 아무 이체나 뽑아 보고 맞는 것을 쓴다. 맞는 것이 드물면 훑어서 고른다.
	for range min(40, len(d.list)) {
		j := d.rng.IntN(len(d.list))
		if tr := d.list[j]; tr.at >= from && tr.at <= to && known(tr) {
			return int32(j), true
		}
	}
	found := d.between(from, to, known)
	if len(found) == 0 {
		found = d.between(0, end, known)
	}
	if len(found) == 0 {
		return 0, false
	}
	return found[d.rng.IntN(len(found))], true
}

// ── 두 시계 ──────────────────────────────────────────────────────
//
// 서버는 벽시계를 보고 runAt 에 맞춰 보낸다. 채점기는 흐른 시간으로 잰다. 채점하는 동안 PC 의 시계가 고쳐지면(시각 동기화,
// 절전에서 깨어남) 제때 보낸 서버가 이르거나 늦은 것처럼 보인다. 드문 일이 아니다. Docker 를 가상 머신에서 돌리는 PC 한 대의
// 시각 동기화 기록(30초마다 한 번, 8만 번)을 세어 보니, 1초 넘게 바뀐 것이 0.3%(대부분 2초쯤)이고 0.02~1초 바뀐 것이 0.6%였다.
// 다섯 단계를 채점하는 데 6분쯤 걸리므로 열 번에 한 번은 겪는 셈이다.
//
// 벽시계가 어긋난 폭이 s 면, 서버가 본 "지금"과 채점기가 아는 "지금"의 차이도 s 를 넘지 못한다. 그래서 벽시계와 견줘야 하는
// 것에는 s 만큼을 서버에 유리하게 더해서 본다. s 가 clockLimit 을 넘으면 견주는 뜻이 없다. 서버의 잘못이 아니므로 그 단계는
// 판정하지 않고 다시 재게 한다.

// slipNow 는 벽시계와 견줘야 하는 것에 서버에 유리하게 더할 폭이다. 두 번째 값이 거짓이면 너무 많이 어긋나 견줄 수 없다.
func (r *run) slipNow() (time.Duration, bool) {
	switch size := r.drift.size(); {
	case size <= units(clockNoise):
		return 0, true
	case size > units(clockLimit):
		return 0, false
	default:
		return size, true
	}
}

// clockLost 는 PC 의 시계가 너무 많이 바뀌어 이 단계를 판정할 수 없다는 뜻이다.
func (r *run) clockLost() problem.Violation {
	return problem.Violation{HostFault: true, Evidence: fmt.Sprintf(
		"채점하는 동안 PC 의 시계가 %.2f초 바뀌어, 정한 시각에 보냈는지 확인하지 못했습니다", r.drift.size().Seconds())}
}

// drift 는 벽시계가 흐른 시간보다 얼마나 앞서 있는지를 잰 값들의 범위다. 시계가 고쳐지지 않았다면 늘 같은 값이다.
// 처음과 끝만 견주면 고쳐졌다가 되돌아온 것을 놓치므로, 벽시계를 읽을 때마다 넣는다.
type drift struct {
	mu     sync.Mutex
	seen   bool
	lo, hi time.Duration
}

func (d *drift) add(v time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.seen {
		d.seen, d.lo, d.hi = true, v, v
		return
	}
	d.lo, d.hi = min(d.lo, v), max(d.hi, v)
}

// size 는 채점하는 동안 벽시계가 흐른 시간과 가장 크게 어긋난 폭이다.
func (d *drift) size() time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.hi - d.lo
}

// wallMs 는 벽시계를 밀리초로 읽는다. 읽을 때마다 흐른 시간과 견줘 둔다.
func (r *run) wallMs() int64 {
	for tries := 1; ; tries++ {
		before := time.Since(r.born)
		wall := r.wallNow()
		if time.Since(r.born)-before <= time.Millisecond {
			// Round(0) 은 흐른 시간을 떼고 벽시계만 남긴다.
			r.drift.add(wall.Round(0).Sub(r.born.Round(0)) - before)
			return wall.UnixMilli()
		}
		// 두 시계를 읽는 사이에 멈칫했다. 어긋난 것처럼 보이므로 다시 읽고, 자꾸 그러면 견주지 않고 넘어간다.
		if tries == 20 {
			return wall.UnixMilli()
		}
	}
}

// since 는 벽시계의 시각을 채점 구간 시작부터 흐른 시간으로 옮긴다. PC 의 시계가 고쳐지지 않았을 때만 맞다. 근거 문장에 쓴다.
func (r *run) since(wallMs int64) time.Duration {
	return time.Duration(wallMs-r.startMs) * time.Millisecond
}

// ── 요청과 응답 ───────────────────────────────────────────────────

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func (r *run) Started(at time.Time) {
	r.startMs = at.UnixMilli()
	r.clock.Start(at)
}

func (r *run) Stubs() map[string]http.Handler {
	return map[string]http.Handler{bankName: r.bank.handler()}
}

func bookRequest(tr *transfer, data any) problem.Request {
	return problem.Request{
		Instance:    -1,
		Method:      "POST",
		Path:        "/transfers",
		Body:        []byte(fmt.Sprintf(`{"transferId":%q,"from":%q,"to":%q,"amount":%d,"runAt":%d}`, tr.id, tr.from, tr.to, tr.amount, tr.runAt)),
		ContentType: "application/json",
		Data:        data,
	}
}

func (r *run) Warmup(i int) problem.Request {
	if i >= len(r.warm) {
		return problem.Request{Instance: -1, Path: "/health"}
	}
	tr := r.warm[i]
	tr.runAt = r.wallMs() + millis(tr.at)
	return bookRequest(tr, nil)
}

func (r *run) Next(i int) problem.Request {
	st := r.steps[i]
	tr := r.list[st.tr]
	switch st.kind {
	case cancel:
		instance := -1
		switch {
		case st.second:
			instance = 1
		case i+1 < len(r.steps) && r.steps[i+1].second:
			instance = 0
		}
		return problem.Request{Instance: instance, Method: "POST", Path: "/transfers/" + tr.id + "/cancel", Data: ref(i)}
	case look:
		return problem.Request{Instance: -1, Path: "/transfers/" + tr.id, Data: ref(i)}
	}
	tr.runAt, tr.goes = r.startMs+millis(tr.at), units(tr.at)
	// runAt 은 언제나 보내는 때보다 1초 이상 뒤다. 채점기가 멈칫했거나 시계가 고쳐져 그렇지 않게 됐으면 뒤로 미룬다.
	if now := r.wallMs(); tr.runAt < now+millis(1) {
		tr.runAt, tr.goes = now+millis(minLead), r.clock.Now()+units(minLead)
	}
	return bookRequest(tr, ref(i))
}

// Together 는 같은 이체의 취소 둘을 같은 순간에 보내게 한다.
func (r *run) Together(i int) bool { return r.steps[i].second }

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	i, ok := req.Data.(ref)
	if !ok {
		return problem.Pass()
	}
	got := &r.got[i]
	got.said, got.span = unsure, check.SpanOf(resp)
	if resp.Status >= 500 {
		return problem.Fail()
	}
	var body struct {
		Result string `json:"result"`
		Error  string `json:"error"`
	}
	_ = json.Unmarshal(resp.Body, &body)
	tr := r.list[r.steps[i].tr]
	switch r.steps[i].kind {
	case book:
		if resp.Status != http.StatusAccepted || body.Result != "SCHEDULED" {
			return problem.Break(ruleFormat, fmt.Sprintf(
				"POST /transfers (%s) 에 상태 %d, 본문 %q 로 답했습니다(상태 202 와 result SCHEDULED 여야 합니다)",
				tr.id, resp.Status, check.Clip(string(resp.Body), 60)))
		}
		got.said = scheduled
	case cancel:
		switch {
		case resp.Status == http.StatusOK && body.Result == "CANCELLED":
			got.said = cancelled
		case resp.Status == http.StatusConflict && body.Error == "TOO_LATE":
			got.said = tooLate
		case resp.Status == http.StatusNotFound:
			got.said = notFound
		default:
			return problem.Break(ruleFormat, fmt.Sprintf(
				"POST %s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 result CANCELLED, 또는 상태 409 와 error TOO_LATE 여야 합니다)",
				req.Path, resp.Status, check.Clip(string(resp.Body), 60)))
		}
	case look:
		s, ok := readStatus(resp)
		if !ok {
			return problem.Break(ruleFormat, fmt.Sprintf(
				"GET %s 에 상태 %d, 본문 %q 로 답했습니다(상태 200 과 SCHEDULED, SENT, CANCELLED 가운데 하나인 status 여야 합니다)",
				req.Path, resp.Status, check.Clip(string(resp.Body), 60)))
		}
		if s == paid && !r.bank.paid(tr.id) {
			return problem.Break(ruleTruth, fmt.Sprintf(
				"%s초에 GET %s 에 SENT 로 답했는데, 그때 은행은 아직 이 이체의 돈을 보내지 않았습니다", check.Secs(resp.DoneAt), req.Path))
		}
		got.said = s
	}
	return problem.Pass()
}

// readStatus 는 GET /transfers/{id} 의 답을 읽는다.
func readStatus(resp problem.Response) (said, bool) {
	if resp.Status == http.StatusNotFound {
		return notFound, true
	}
	var body struct {
		Status string `json:"status"`
	}
	if resp.Status != http.StatusOK || json.Unmarshal(resp.Body, &body) != nil {
		return unsure, false
	}
	switch body.Status {
	case "SCHEDULED":
		return scheduled, true
	case "SENT":
		return paid, true
	case "CANCELLED":
		return cancelled, true
	}
	return unsure, false
}

// Missed 는 응답을 받지 못한 요청을 "처리됐는지 모르는 요청"으로 적는다. 보내지 못한 요청은 서버가 받은 적이 없다.
func (r *run) Missed(req problem.Request, resp problem.Response) {
	if i, ok := req.Data.(ref); ok && !errors.Is(resp.Err, problem.ErrNotSent) {
		r.got[i] = answer{said: unsure, span: check.SpanOf(resp)}
	}
}

// ── 은행 ─────────────────────────────────────────────────────────

type mode uint8

const (
	normal mode = iota
	silent
	down
	slow
)

const never = time.Duration(1<<63 - 1)

// spell 은 은행이 정상이 아닌 때 하나다. 끝이 never 면 Verify 가 정상으로 돌릴 때까지다.
type spell struct {
	mode     mode
	from, to time.Duration
}

// modeAt 은 t 시각의 은행 상태다. 준비 구간과 Verify 가 정상으로 돌린 뒤에는 정상이다.
func (r *run) modeAt(t time.Duration) mode {
	if t < 0 || r.settled.Load() {
		return normal
	}
	for _, s := range r.spells {
		if s.from <= t && t < s.to {
			return s.mode
		}
	}
	return normal
}

// order 는 은행에 온 POST /sends 의 본문이다.
type order struct {
	id, from, to string
	amount       int64
}

// receipt 는 은행이 받은 이체 하나다. 503 으로 답한 것은 받은 것이 아니다.
type receipt struct {
	at   time.Duration // 받은 시각
	paid time.Duration // 돈을 보낸 시각. 아직이면 never
}

// record 는 한 transferId 로 은행에 온 것을 모은 것이다. 은행에 닿지 않은 요청(bank.lose)은 들어 있지 않다.
type record struct {
	firstMs int64     // 처음 닿은 요청의 벽시계 시각. 503 으로 답한 것도 넣는다
	taken   []receipt // 은행이 받은 것. 받은 순서
	wrong   *order    // 예약과 다른 값으로 온 요청 가운데 처음 것
}

// bank 는 은행을 흉내 낸다. 같은 이체가 다시 와도 또 받는다.
type bank struct {
	run *run

	mu        sync.Mutex
	books     map[string]*record
	tried     map[string]bool // 이 이체의 요청이 온 적이 있다. 은행에 닿지 않은 것도 넣는다
	strangers []string        // 채점기의 계획에 없는 transferId. 처음 온 순서
}

func (b *bank) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sends", b.serveSend)
	mux.HandleFunc("GET /sends/{transferId}", b.serveLookup)
	return mux
}

func (b *bank) serveSend(w http.ResponseWriter, req *http.Request) {
	var body struct {
		TransferID string `json:"transferId"`
		From       string `json:"from"`
		To         string `json:"to"`
		Amount     *int64 `json:"amount"`
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil ||
		body.TransferID == "" || body.From == "" || body.To == "" || body.Amount == nil {
		writeJSON(w, http.StatusBadRequest, `{"error":"BAD_REQUEST"}`)
		return
	}
	o := order{id: body.TransferID, from: body.From, to: body.To, amount: *body.Amount}
	at, wall := b.run.clock.Now(), b.run.wallMs()
	m := b.run.modeAt(at)
	if b.lose(o.id, m) {
		hang(w)
		return
	}
	switch m {
	case down:
		b.refuse(o, wall)
		writeJSON(w, http.StatusServiceUnavailable, `{"error":"DOWN"}`)
	case silent:
		b.take(o, wall, receipt{at: at, paid: at})
		hang(w)
	default:
		n := b.take(o, wall, receipt{at: at, paid: never})
		wait := units(normalDelay)
		if m == slow {
			wait = units(slowDelay)
		}
		time.Sleep(wait) // 보낸 쪽이 연결을 끊어도 처리한다. 요청의 context 를 보지 않는다
		b.pay(o.id, n)
		writeJSON(w, http.StatusOK, `{"result":"OK"}`)
	}
}

// lose 는 이 요청을 은행에 닿지 않은 것으로 할지다. "응답 없음"일 때, 그러기로 정해 둔 이체의 첫 요청만 그렇다.
// 보낸 쪽에는 답이 없는 것으로만 보인다. 은행은 받은 적이 없으므로 아무 데도 적지 않는다.
func (b *bank) lose(id string, m mode) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	first := !b.tried[id]
	b.tried[id] = true
	tr := b.run.owner[id]
	return first && m == silent && tr != nil && tr.drops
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

// arrived 는 닿은 요청을 적고 그 이체의 기록을 돌려준다. b.mu 를 잡은 채로 부른다.
func (b *bank) arrived(o order, wall int64) *record {
	rec := b.books[o.id]
	tr := b.run.owner[o.id]
	if rec == nil {
		rec = &record{firstMs: wall}
		b.books[o.id] = rec
		if tr == nil {
			b.strangers = append(b.strangers, o.id)
		}
	}
	if tr != nil && rec.wrong == nil && (o.from != tr.from || o.to != tr.to || o.amount != tr.amount) {
		rec.wrong = &o
	}
	return rec
}

func (b *bank) refuse(o order, wall int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.arrived(o, wall)
}

// take 는 이체를 받는다. 그때부터 조회에 보인다. 그 이체의 몇 번째 것인지를 돌려준다.
func (b *bank) take(o order, wall int64, rc receipt) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec := b.arrived(o, wall)
	rec.taken = append(rec.taken, rc)
	return len(rec.taken) - 1
}

// pay 는 돈을 보낸 시각을 적는다. 답과 조회의 DONE 은 반드시 이 뒤에 나간다.
func (b *bank) pay(id string, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.books[id].taken[n].paid = b.run.clock.Now()
}

func (b *bank) serveLookup(w http.ResponseWriter, req *http.Request) {
	if b.run.modeAt(b.run.clock.Now()) == down {
		writeJSON(w, http.StatusServiceUnavailable, `{"error":"DOWN"}`)
		return
	}
	id := req.PathValue("transferId")
	status := "NONE"
	switch {
	case b.paid(id):
		status = "DONE"
	case b.has(id):
		status = "PROCESSING"
	}
	writeJSON(w, http.StatusOK, fmt.Sprintf(`{"status":%q}`, status))
}

// has 는 은행이 이 이체를 받았는지다.
func (b *bank) has(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec := b.books[id]
	return rec != nil && len(rec.taken) > 0
}

// paid 는 은행이 이 이체의 돈을 보냈는지다.
func (b *bank) paid(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rec := b.books[id]; rec != nil {
		for _, rc := range rec.taken {
			if rc.paid != never {
				return true
			}
		}
	}
	return false
}

// ledger 는 은행의 장부를 한 번에 찍은 것이다. taken 은 받은 시각순이다.
type ledger struct {
	books     map[string]record
	strangers []string
}

func (b *bank) snapshot() ledger {
	b.mu.Lock()
	defer b.mu.Unlock()
	led := ledger{books: make(map[string]record, len(b.books)), strangers: append([]string(nil), b.strangers...)}
	for id, rec := range b.books {
		c := *rec
		c.taken = append([]receipt(nil), rec.taken...)
		sort.SliceStable(c.taken, func(i, j int) bool { return c.taken[i].at < c.taken[j].at })
		led.books[id] = c
	}
	return led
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
	tNormal  time.Duration // 은행을 정상으로 돌린 때
}

type addFunc func(rule, format string, args ...any)

func (r *run) Verify(ctx context.Context, env problem.Env) []problem.Violation {
	var vs []problem.Violation
	add := func(rule, format string, args ...any) {
		vs = append(vs, problem.Violation{Rule: rule, Evidence: fmt.Sprintf(format, args...)})
	}

	// PC 의 시계가 이미 너무 많이 바뀌었으면 볼 수 있는 것이 없다.
	r.wallMs()
	if _, ok := r.slipNow(); !ok {
		return []problem.Violation{r.clockLost()}
	}

	// 1. 4단계부터는 서버를 강제로 껐다 켠다. 은행은 아직 느린 상태다.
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
			// 서버가 꺼지기 전에 보낸 이체는 서버가 없어도 은행에 닿는다. 그것까지 장부에 오를 때까지 기다렸다가 센다.
			if !check.Sleep(ctx, units(slowDelay+slack)) {
				return vs
			}
			if n := r.countUnsent(); n > 0 {
				add(ruleOnTime, "서버를 강제로 껐다 켰더니 다시 준비되지 않았고(%v), %s초가 되도록 은행이 받지 못한 이체가 %d건 있습니다",
					err, check.Secs(r.clock.Now()), n)
			} else {
				add("", "서버를 강제로 껐다 켰더니 다시 준비되지 않았습니다(%v)", err)
			}
			return vs
		}
	}

	// 2. 은행을 정상으로 돌린다.
	mk.tNormal = r.clock.Now()
	r.settled.Store(true)

	// 3. 이체마다 R3 의 기한을 구하고, 마지막 기한이 지나기를 기다린다. 다 보냈더라도 끝까지 기다린다. 보내면 안 되는 이체가
	//    뒤늦게 오는지도 봐야 한다. 기다리는 동안 PC 의 시계가 고쳐지면 기한도 그만큼 뒤로 가므로 다시 구한다. 마지막 기한이
	//    지난 뒤에 시계가 바뀌는 것은 판정과 상관이 없어서 보지 않는다.
	var (
		slip    time.Duration
		dues    []due
		lastDue time.Duration
	)
	for {
		r.wallMs()
		var ok bool
		if slip, ok = r.slipNow(); !ok {
			return append(vs, r.clockLost())
		}
		dues, lastDue = r.dueTimes(mk, slip)
		wait := lastDue - r.clock.Now()
		if wait <= 0 {
			break
		}
		if !check.Sleep(ctx, wait) {
			return vs
		}
	}
	// 서버가 아는 것이 장부를 따라올 시간을 준다.
	if wait := askFrom(mk, lastDue) - r.clock.Now(); wait > 0 && !check.Sleep(ctx, wait) {
		return vs
	}

	// 4. 은행의 장부와 응답 기록으로 확인한다.
	r.judge(r.bank.snapshot(), dues, slip, add)
	if ctx.Err() != nil {
		return vs
	}

	// 5. 서버에 물어서 장부와 맞춰 본다(R5).
	r.checkLookups(ctx, env, add)
	return vs
}

// booking 은 이 이체의 예약에 답한 것이다. 준비 구간의 이체는 응답을 받지 못한 예약처럼 본다.
func (r *run) booking(tr *transfer) answer {
	if tr.booked < 0 {
		return answer{said: unsure}
	}
	return r.got[tr.booked]
}

// owed 는 서버가 꼭 보내야 하는 이체인지다(R3). 예약에 SCHEDULED 로 답했고, 취소를 요청한 적이 없거나 취소에 TOO_LATE 로만
// 답한 이체다.
func (r *run) owed(tr *transfer) bool {
	if r.booking(tr).said != scheduled {
		return false
	}
	for _, i := range tr.cancels {
		if s := r.got[i].said; s != notSent && s != tooLate {
			return false
		}
	}
	return true
}

// countUnsent 는 꼭 보내야 하고 정한 시각도 지났는데 은행이 받지 못한 이체의 수다.
func (r *run) countUnsent() int {
	n := 0
	for _, tr := range r.list {
		if r.owed(tr) && tr.goes < r.clock.Now() && !r.bank.has(tr.id) {
			n++
		}
	}
	return n
}

// due 는 이체 하나의 기한(R3)이다. 0 이면 꼭 보내야 하는 이체가 아니다.
type due struct {
	at   time.Duration
	from time.Duration // 이때부터 셌다
	what countFrom
}

// countFrom 은 기한을 무엇부터 셌는지다.
type countFrom uint8

const (
	fromRunAt   countFrom = iota
	fromAnswer            // 예약에 답한 때. runAt 보다 늦게 답했다
	fromRestart           // 강제로 끈 서버가 다시 준비된 때
)

// dueTimes 는 이체마다 R3 의 기한을 구한다. list 와 같은 순서다.
// 두 번째 값은 가장 늦은 기한이다. 응답을 받지 못한 예약과 취소한 이체도 기한이 있는 것처럼 세어 넣는다. 서버에 묻기 전에
// 그만큼은 기다려 주려는 것이다.
//
// slip 은 PC 의 시계가 고쳐진 폭이다. 서버가 본 runAt 은 그만큼 뒤일 수 있다. 기한에 더하지 않고 세기 시작하는 때에 더한다.
// 그 뒤에 은행이 정상이 아닌 때가 있으면 기한은 slip 보다 더 밀린다.
func (r *run) dueTimes(mk marks, slip time.Duration) ([]due, time.Duration) {
	dues := make([]due, len(r.list))
	lastDue := time.Duration(0)
	for i, tr := range r.list {
		booked := r.booking(tr)
		if booked.said == notSent {
			continue
		}
		d := due{from: tr.goes + slip}
		if booked.span.Done > d.from {
			d.from, d.what = booked.span.Done, fromAnswer
		}
		// 여유도 은행이 정상이던 시간으로 센다. 그러지 않으면 기한이 꼭 차는 순간에 은행이 죽을 때 여유가 없는 것과 같다.
		d.at = r.dueBy(d.from, units(sendWithin+slack), mk.tNormal)
		// 서버를 끄는 순간에 기한이 아직 지나지 않은 이체만, 다시 준비된 때부터 restartWithin 초 뒤로 늘린다.
		if again := mk.tRestart + units(restartWithin+slack); mk.crash && d.at > mk.tCrash && again > d.at {
			d = due{at: again, from: mk.tRestart, what: fromRestart}
		}
		lastDue = max(lastDue, d.at)
		if r.owed(tr) {
			dues[i] = d
		}
	}
	return dues, lastDue
}

// dueText 는 근거 문장에 적는 기한이다. runAt 에서 3초 뒤가 아니면 어떻게 셌는지를 함께 적는다.
func (r *run) dueText(d due, slip time.Duration) string {
	var how []string
	switch d.what {
	case fromRestart:
		how = append(how, "다시 준비된 "+check.Secs(d.from)+"초부터 셈")
	case fromAnswer:
		how = append(how, "예약에 답한 "+check.Secs(d.from)+"초부터 셈")
	case fromRunAt:
		if slip > 0 {
			how = append(how, "채점하는 동안 PC 의 시계가 바뀐 "+check.Secs(slip)+"초를 더함")
		}
	}
	for _, s := range r.spells {
		if d.what != fromRestart && s.from < d.at && s.to > d.from {
			how = append(how, "은행이 정상이 아니던 "+check.Secs(s.from)+"~"+check.Secs(s.to)+"초를 빼고 셈")
		}
	}
	text := check.Secs(d.at) + "초"
	if len(how) > 0 {
		text += "(" + strings.Join(how, ", ") + ")"
	}
	return text
}

// dueBy 는 from 부터 은행이 정상이던 시간을 need 만큼 쌓은 시각이다. settledAt 부터는 은행이 늘 정상이다.
func (r *run) dueBy(from, need, settledAt time.Duration) time.Duration {
	t := from
	for _, s := range r.spells {
		end := min(s.to, settledAt)
		if end <= s.from || end <= t {
			continue
		}
		if s.from > t {
			if s.from-t >= need {
				break
			}
			need -= s.from - t
		}
		t = end
	}
	return t + need
}

// askFrom 은 서버에 조회를 묻기 시작하는 시각이다. 마지막 기한이 지나고 recordLag 초 뒤다.
// 서버를 강제로 껐다 켠 단계에서는 늘어난 기한이 하나도 없더라도, 다시 뜬 서버에 그만큼(restartWithin 초와 여유)의 시간을 준다.
func askFrom(mk marks, lastDue time.Duration) time.Duration {
	if mk.crash {
		lastDue = max(lastDue, mk.tRestart+units(restartWithin+slack))
	}
	return lastDue + units(recordLag)
}

// when 은 근거 문장에 적는 시각이다. 채점 구간이 시작하기 전이면 시각 대신 "준비 구간"이라고 적는다.
func when(d time.Duration) string {
	if d < 0 {
		return "준비 구간"
	}
	return check.Secs(d) + "초"
}

// judge 는 은행의 장부와 응답 기록만으로 규칙을 본다. 서버에는 묻지 않는다. dues 는 dueTimes 가 구한 기한이다.
// 벽시계와 견줘야 하는 것(R2, R3, 정한 시각 전의 취소, R6 의 순서)은 PC 의 시계가 고쳐진 폭(slip)만큼 서버에 유리하게 본다.
func (r *run) judge(led ledger, dues []due, slip time.Duration, add addFunc) {
	for _, id := range led.strangers {
		add(ruleFormat, "은행에 채점기가 예약한 적 없는 transferId %q 로 이체를 보냈습니다", check.Clip(id, 60))
	}
	for i, tr := range r.list {
		rec := led.books[tr.id]
		if r.booking(tr).said == notSent {
			// 예약을 보내지 못했다. 서버가 알 수 없는 transferId 다.
			if rec.firstMs != 0 {
				add(ruleFormat, "은행에 채점기가 예약한 적 없는 transferId %q 로 이체를 보냈습니다", tr.id)
			}
			continue
		}
		r.judgeSends(tr, rec, slip, add)
		if d := dues[i]; d.at > 0 {
			r.judgeDeadline(tr, rec, d, slip, add)
		}
		r.judgeAnswers(tr, rec, slip, add)
	}
	for _, group := range r.shared {
		r.judgeAccount(group, led, slip, add)
	}
	// 준비 구간의 이체는 맨 뒤에 본다. 화면에는 규칙마다 앞의 근거 몇 개만 나오는데, 준비 구간의 일은 시각을 적을 수 없다.
	for _, tr := range r.warm {
		r.judgeSends(tr, led.books[tr.id], slip, add)
	}
}

// judgeSends 는 이체 하나가 은행에 그대로(R1), 이르지 않게(R2), 한 번만(R4) 닿았는지 본다.
func (r *run) judgeSends(tr *transfer, rec record, slip time.Duration, add addFunc) {
	if w := rec.wrong; w != nil {
		add(ruleFormat, "%s 의 예약은 from %s, to %s, amount %d 인데, 은행에는 from %q, to %q, amount %d 로 보냈습니다",
			tr.id, tr.from, tr.to, tr.amount, check.Clip(w.from, 40), check.Clip(w.to, 40), w.amount)
	}
	ahead, spare := time.Duration(tr.runAt-rec.firstMs)*time.Millisecond, units(slack)+slip
	if rec.firstMs != 0 && ahead > spare {
		add(ruleEarly, "%s 의 이체가 runAt 보다 %s초 일찍 은행에 닿았습니다(runAt %s, 닿은 시각 %s. %s초까지는 위반이 아닙니다)",
			tr.id, check.Secs(ahead), when(r.since(tr.runAt)), when(r.since(rec.firstMs)), check.Secs(spare))
	}
	if n := len(rec.taken); n > 1 {
		add(ruleOnce, "은행이 %s 의 이체를 %d번 받았습니다(%s)", tr.id, n, times(rec.taken))
	}
}

// times 는 은행이 받은 시각들을 셋까지 적는다.
func times(list []receipt) string {
	var out []string
	for _, rc := range list[:min(3, len(list))] {
		out = append(out, when(rc.at))
	}
	if len(list) > 3 {
		out = append(out, "…")
	}
	return strings.Join(out, ", ")
}

// judgeDeadline 은 꼭 보내야 하는 이체를 기한 안에 보냈는지 본다(R3).
func (r *run) judgeDeadline(tr *transfer, rec record, d due, slip time.Duration, add addFunc) {
	switch {
	case len(rec.taken) == 0:
		// 꼭 보내야 하는 이체(owed)에 보낸 취소는 모두 TOO_LATE 로 답을 받은 것이다.
		refused := ""
		if r.askedCancel(tr, never) {
			refused = ". 취소에는 TOO_LATE 로 답했습니다"
		}
		add(ruleOnTime, "%s 의 runAt 은 %s이고 기한은 %s인데, %s초가 되도록 은행이 이 이체를 받지 못했습니다%s",
			tr.id, when(r.since(tr.runAt)), r.dueText(d, slip), check.Secs(r.clock.Now()), refused)
	case rec.taken[0].at > d.at:
		add(ruleOnTime, "%s 의 runAt 은 %s이고 기한은 %s인데, 은행은 %s초에 이 이체를 받았습니다",
			tr.id, when(r.since(tr.runAt)), r.dueText(d, slip), check.Secs(rec.taken[0].at))
	}
}

// calledOff 는 이 이체의 취소에 CANCELLED 로 답한 것 가운데 가장 먼저 받은 응답이다.
func (r *run) calledOff(tr *transfer) (answer, bool) {
	var out answer
	found := false
	for _, i := range tr.cancels {
		if a := r.got[i]; a.said == cancelled && (!found || a.span.Done < out.span.Done) {
			out, found = a, true
		}
	}
	return out, found
}

// askedCancel 은 at 보다 먼저 이 이체의 취소를 보낸 적이 있는지다. 보내지 못한 것은 뺀다.
func (r *run) askedCancel(tr *transfer, at time.Duration) bool {
	for _, i := range tr.cancels {
		if a := r.got[i]; a.said != notSent && a.span.Sent < at {
			return true
		}
	}
	return false
}

// judgeAnswers 는 이체 하나의 취소와 조회에 답한 것이 예약(R1), 은행의 장부, 서로의 답(R5)과 맞는지 본다.
func (r *run) judgeAnswers(tr *transfer, rec record, slip time.Duration, add addFunc) {
	booked := r.booking(tr)
	// known 은 a 를 보내기 전에 예약의 응답을 이미 받았는지다.
	known := func(a answer) bool { return booked.said == scheduled && booked.span.Before(a.span) }

	// CANCELLED 로 답한 이체는 보내지 않는다. 이것을 어겼으면 그 이체의 다른 답들이 엇갈리는 것은 따로 세지 않는다.
	gone, isGone := r.calledOff(tr)
	broken := false
	if len(rec.taken) > 0 {
		where, ans, ok := "취소", gone, isGone
		for _, i := range tr.lookups {
			// 취소의 답을 받지 못했어도 조회에 CANCELLED 로 답했으면 취소한 이체다.
			if a := r.got[i]; !ok && a.said == cancelled && r.askedCancel(tr, a.span.Done) {
				where, ans, ok = "조회", a, true
			}
		}
		if ok {
			broken = true
			add(ruleTruth, "%s 의 %s에 %s초에 CANCELLED 로 답했는데, 은행이 이 이체를 %s에 받았습니다",
				tr.id, where, check.Secs(ans.span.Done), when(rec.taken[0].at))
		}
	}

	for _, i := range tr.cancels {
		a := r.got[i]
		switch a.said {
		case notFound:
			if known(a) {
				add(ruleFormat, "%s 의 예약에 %s초에 SCHEDULED 로 답했는데, %s초에 보낸 취소에 상태 404 로 답했습니다",
					tr.id, check.Secs(booked.span.Done), check.Secs(a.span.Sent))
			}
		case tooLate:
			// 정한 시각보다 먼저 은행에 닿았다면 답은 장부와 맞다. 이르게 보낸 것은 R2 로 센다.
			sent := len(rec.taken) > 0 && rec.taken[0].at <= a.span.Done
			switch {
			case known(a) && !sent && a.span.Done+units(slack)+slip < tr.goes:
				add(ruleTruth, "%s 의 취소에 %s초에 TOO_LATE 로 답했는데, runAt 은 %s이고 은행은 그때까지 이 이체를 받은 적이 없습니다",
					tr.id, check.Secs(a.span.Done), when(r.since(tr.runAt)))
			case isGone && !broken && gone.span.Before(a.span):
				add(ruleTruth, "%s 의 취소에 %s초에 CANCELLED 로 답했는데, %s초에 다시 보낸 취소에는 TOO_LATE 로 답했습니다",
					tr.id, check.Secs(gone.span.Done), check.Secs(a.span.Sent))
			}
		}
	}
	for _, i := range tr.lookups {
		a := r.got[i]
		switch a.said {
		case notFound:
			if known(a) {
				add(ruleFormat, "%s 의 예약에 %s초에 SCHEDULED 로 답했는데, %s초에 보낸 GET /transfers/%s 에 상태 404 로 답했습니다",
					tr.id, check.Secs(booked.span.Done), check.Secs(a.span.Sent), tr.id)
			}
		case cancelled:
			if !r.askedCancel(tr, a.span.Done) {
				add(ruleTruth, "%s초에 GET /transfers/%s 에 CANCELLED 로 답했는데, 그때까지 이 이체의 취소를 요청한 적이 없습니다",
					check.Secs(a.span.Done), tr.id)
			}
		case scheduled, paid:
			if isGone && !broken && gone.span.Before(a.span) {
				add(ruleTruth, "%s 의 취소에 %s초에 CANCELLED 로 답했는데, %s초에 보낸 GET /transfers/%s 에 %s 로 답했습니다",
					tr.id, check.Secs(gone.span.Done), check.Secs(a.span.Sent), tr.id, a.said)
			}
		}
	}
}

// judgeAccount 는 한 계좌에서 나간 이체들이 하나씩, 정한 시각의 순서로 은행에 닿았는지 본다(R6).
func (r *run) judgeAccount(group []*transfer, led ledger, slip time.Duration, add addFunc) {
	type sent struct {
		tr *transfer
		receipt
	}
	var all []sent
	for _, tr := range group {
		for _, rc := range led.books[tr.id].taken {
			all = append(all, sent{tr, rc})
		}
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].at < all[j].at })

	// 겹침: 앞 이체의 돈이 나가기 전에 다른 이체가 닿았다. 은행은 돈을 보낸 시각을 적은 뒤에 답하므로 여유를 두지 않는다.
	overlapped := map[[2]*transfer]bool{}
	for j, y := range all {
		if y.at < 0 {
			continue // 준비 구간에 닿은 것끼리는 앞뒤를 모른다
		}
		counted := false
		for i := j - 1; i >= 0; i-- {
			x := all[i]
			if x.tr == y.tr || y.at >= x.paid {
				continue
			}
			overlapped[[2]*transfer{x.tr, y.tr}], overlapped[[2]*transfer{y.tr, x.tr}] = true, true
			if counted {
				continue
			}
			counted = true
			until := "아직 돈을 보내지 않았는데,"
			if x.paid != never {
				until = check.Secs(x.paid) + "초에 돈을 보냈는데, 그 전인"
			}
			add(ruleAlone, "%s 에서 나가는 이체가 겹쳤습니다. 은행이 %s 의 이체를 %s에 받아 %s %s초에 %s 의 이체도 받았습니다",
				x.tr.from, x.tr.id, when(x.at), until, check.Secs(y.at), y.tr.id)
		}
	}

	// 순서: runAt 이 이른 이체가 더 늦게 닿았다. 서버가 뒤 이체를 보낼 때 앞 이체를 이미 알고 있던 것이 확실할 때만 본다.
	for i, a := range group {
		for _, b := range group[i+1:] {
			x, y := a, b
			if x.runAt > y.runAt {
				x, y = y, x
			}
			if x.runAt == y.runAt || overlapped[[2]*transfer{x, y}] || !r.ordered(x) || !r.ordered(y) ||
				r.booking(x).span.Done+units(slack)+slip >= x.goes {
				continue
			}
			tx, ty := led.books[x.id].taken, led.books[y.id].taken
			if len(tx) == 0 || len(ty) == 0 || tx[0].at <= ty[0].at {
				continue // 앞 이체가 끝내 오지 않은 것은 R3 로 센다
			}
			add(ruleAlone, "%s 에서 나가는 이체의 순서가 바뀌었습니다. 은행은 runAt 이 %s초인 %s 의 이체를 %s에 받고, runAt 이 %s초인 %s 의 이체는 그 뒤인 %s에 받았습니다",
				x.from, check.Secs(r.since(y.runAt)), y.id, when(ty[0].at), check.Secs(r.since(x.runAt)), x.id, when(tx[0].at))
		}
	}
}

// ordered 는 같은 계좌의 다른 이체와 순서를 따지는 이체인지다. 예약에 SCHEDULED 로 답했고 취소를 요청한 적이 없는 이체다.
func (r *run) ordered(tr *transfer) bool {
	return r.booking(tr).said == scheduled && !r.askedCancel(tr, never)
}

// lookedUp 은 마지막 조회에서 이체 하나를 물어본 결과다.
type lookedUp struct {
	reply  check.Reply
	said   said
	before bool // 묻기 전에 은행이 이미 돈을 보냈다
	after  bool // 답을 받은 뒤에 보니 은행이 돈을 보냈다
	times  int  // 물은 횟수
}

// checkLookups 는 이체를 골라 GET /transfers/{id} 로 묻고 은행의 장부, 취소의 답과 맞춰 본다. askFrom 이 정한 때가 지난 뒤에
// 부른다. 다르면 잠깐씩 쉬며 다시 묻고, 끝까지 다를 때만 위반이다.
func (r *run) checkLookups(ctx context.Context, env problem.Env, add addFunc) {
	var booked, others []*transfer
	for _, tr := range append(append([]*transfer(nil), r.list...), r.warm...) {
		switch r.booking(tr).said {
		case scheduled:
			booked = append(booked, tr)
		case unsure:
			if _, gone := r.calledOff(tr); gone || r.bank.paid(tr.id) {
				others = append(others, tr)
			}
		}
	}
	asked := append(r.sample(booked, maxBookedChecks), r.sample(others, maxOtherChecks)...)

	results := make([]lookedUp, len(asked))
	pending := make([]int, len(asked))
	for i := range asked {
		pending[i] = i
	}
	began := r.clock.Now()
	stop := began + units(recheckFor)
	lastAsk := began // 마지막으로 묻기 시작한 시각. 근거 문장에 쓴다
	for {
		lastAsk = r.clock.Now()
		reqs := make([]problem.Request, len(pending))
		for j, i := range pending {
			reqs[j] = problem.Request{Instance: -1, Path: "/transfers/" + asked[i].id}
			results[i] = lookedUp{before: r.bank.paid(asked[i].id), times: results[i].times + 1}
		}
		replies := check.Ask(ctx, env, reqs, func(j int, resp problem.Response) check.Reply {
			s, ok := readStatus(resp)
			if !ok {
				return check.Broken
			}
			results[pending[j]].said = s
			return check.Read
		})
		if ctx.Err() != nil {
			return
		}
		var again []int
		for j, i := range pending {
			res := &results[i]
			res.reply, res.after = replies[j], r.bank.paid(asked[i].id)
			// 아직 나가지 않은 돈을 SENT 로 답한 것은 다시 물을 것이 없다.
			if res.reply == check.Read && res.said != paid && r.mismatch(asked[i], *res) != "" {
				again = append(again, i)
			}
		}
		if len(again) == 0 || r.clock.Now()+units(recheckPause) > stop || !check.Sleep(ctx, units(recheckPause)) {
			break
		}
		pending = again
	}
	if ctx.Err() != nil {
		return
	}

	for i, tr := range asked {
		switch res := results[i]; res.reply {
		case check.NoReply:
			add("", "GET /transfers/%s", tr.id)
		case check.Broken:
			add(ruleFormat, "GET /transfers/%s 가 설계서대로 답하지 않았습니다(상태 200 과 SCHEDULED, SENT, CANCELLED 가운데 하나인 status 여야 합니다)", tr.id)
		default:
			what := r.mismatch(tr, res)
			if what == "" {
				continue
			}
			rule := ruleTruth
			if res.said == notFound && !res.before {
				rule = ruleFormat
			}
			// 다시 물은 이체는 마지막 차례까지 빠짐없이 물었다. 한 번만 물었으면 다시 물었다는 말을 붙이지 않는다.
			if res.times > 1 && res.said != paid {
				what += fmt.Sprintf("(%s초에 걸쳐 %d번 물어도 같았습니다)", check.Secs(lastAsk-began), res.times)
			}
			add(rule, "%s", what)
		}
	}
}

// mismatch 는 마지막 조회의 답이 은행의 장부, 취소의 답과 어떻게 다른지다. 맞으면 빈 글자열이다.
// CANCELLED 로 답했는데 은행도 받은 이체는 이미 셌으므로 보지 않는다.
func (r *run) mismatch(tr *transfer, res lookedUp) string {
	gone, isGone := r.calledOff(tr)
	if isGone && r.bank.has(tr.id) {
		return ""
	}
	path := "GET /transfers/" + tr.id
	switch {
	case res.said == paid:
		if !res.after {
			return path + " 에 SENT 로 답했는데, 은행은 이 이체의 돈을 보낸 적이 없습니다"
		}
	case res.before:
		return fmt.Sprintf("%s 에 %s 로 답했는데, 은행은 묻기 전에 이미 이 이체의 돈을 보냈습니다", path, res.said)
	case res.said == notFound:
		if r.booking(tr).said == scheduled {
			return "예약에 SCHEDULED 로 답한 이체인데 " + path + " 에 상태 404 로 답했습니다"
		}
	case isGone && res.said != cancelled:
		return fmt.Sprintf("%s 의 취소에 %s초에 CANCELLED 로 답했는데, %s 에 %s 로 답했습니다", tr.id, check.Secs(gone.span.Done), path, res.said)
	case res.said == cancelled && !r.askedCancel(tr, never):
		return path + " 에 CANCELLED 로 답했는데, 이 이체의 취소를 요청한 적이 없습니다"
	}
	return ""
}

// sample 은 너무 많으면 limit 개만 고른다. 같은 씨앗이면 같은 것을 고른다.
func (r *run) sample(list []*transfer, limit int) []*transfer {
	if len(list) <= limit {
		return list
	}
	r.rng.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
	return list[:limit]
}
