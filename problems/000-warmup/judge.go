// Package warmup 은 몸풀기 문제(000-warmup)의 채점 내용이다.
// 채점기가 참가자의 PC 에서 처음부터 끝까지 도는지 확인하는 것이 목적이라, 서버는 상태를 갖지 않는다.
package warmup

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"

	"loadleague/internal/problem"
)

//go:embed problem.json
var metaJSON []byte

const ruleAdd = "R1"

type warmup struct {
	meta problem.Meta
}

func init() {
	var m problem.Meta
	if err := json.Unmarshal(metaJSON, &m); err != nil {
		panic("000-warmup/problem.json 을 읽지 못했다: " + err.Error())
	}
	problem.Register(&warmup{meta: m})
}

func (w *warmup) Meta() problem.Meta { return w.meta }

func (w *warmup) NewLevelRun(lv problem.Level, seed uint64) problem.LevelRun {
	return &run{rng: rand.New(rand.NewPCG(seed, uint64(lv.Level)))}
}

type run struct {
	rng *rand.Rand
}

type operands struct {
	a, b int
}

const maxOperand = 1_000_000

func (r *run) Setup(context.Context, problem.Env) error { return nil }

func (r *run) Warmup(int) problem.Request { return r.next() }

func (r *run) Next(int) problem.Request { return r.next() }

func (r *run) next() problem.Request {
	op := operands{
		a: r.rng.IntN(2*maxOperand+1) - maxOperand,
		b: r.rng.IntN(2*maxOperand+1) - maxOperand,
	}
	return problem.Request{
		Instance: -1,
		Path:     fmt.Sprintf("/add?a=%d&b=%d", op.a, op.b),
		Data:     op,
	}
}

func (r *run) Classify(req problem.Request, resp problem.Response) problem.Verdict {
	if resp.Status >= 500 {
		return problem.Fail()
	}
	op := req.Data.(operands)
	want := strconv.Itoa(op.a + op.b)
	got := strings.TrimSpace(string(resp.Body))
	if resp.Status == 200 && got == want {
		return problem.Pass()
	}
	return problem.Break(ruleAdd, fmt.Sprintf(
		"a=%d, b=%d 를 보냈는데 상태 %d, 본문 %q 를 받았습니다(맞는 답: 상태 200, 본문 %q)",
		op.a, op.b, resp.Status, clip(got, 40), want))
}

func (r *run) Verify(context.Context, problem.Env) []problem.Violation { return nil }

func clip(s string, n int) string {
	rs := []rune(s)
	if len(rs) <= n {
		return s
	}
	return string(rs[:n]) + "…"
}
