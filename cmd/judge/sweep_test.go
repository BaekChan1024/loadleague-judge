package main

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"loadleague/internal/problem"
)

// 채점할 때마다 씨앗을 새로 뽑는다(53비트 난수). 문제마다 그 씨앗으로 단계의 요청을 모두 정하는데,
// 어떤 씨앗에서 그 계획이 서지 않으면 채점기가 참가자의 PC 에서 죽는다. 그래서 등록된 모든 문제의 모든 단계를
// 여러 씨앗으로 세워 보고, 준비 구간과 채점 구간의 요청을 끝까지 만들어 본다.
func TestEveryProblemPlansEveryLevelForManySeeds(t *testing.T) {
	seeds, full := 300, 10
	if testing.Short() {
		seeds, full = 8, 2
	}
	for n, p := range problem.All() {
		m := p.Meta()
		// 문제마다 따로, 함께 돈다. 한 줄로 돌면 문제가 늘수록 go test 의 시간 한도에 가까워진다.
		t.Run(m.ID, func(t *testing.T) {
			t.Parallel()
			pick := rand.New(rand.NewPCG(20261226, uint64(n)))
			for _, lv := range m.Levels {
				for k := range seeds {
					// 작은 수, 그리고 채점기가 실제로 뽑는 범위(53비트)의 수를 섞는다.
					seed := uint64(k + 1)
					if k >= 5 {
						seed = pick.Uint64()>>11 | 1
					}
					if err := planOnce(p, lv, seed, k < full); err != nil {
						t.Errorf("%s %d단계, 씨앗 %d: %v", m.ID, lv.Level, seed, err)
						break
					}
				}
			}
		})
	}
}

// planOnce 는 단계 하나의 계획을 세운다. everyRequest 면 요청을 처음부터 끝까지 만들어 본다.
func planOnce(p problem.Problem, lv problem.Level, seed uint64, everyRequest bool) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("계획을 세우다 죽었다: %v", r)
		}
	}()
	run := p.NewLevelRun(lv, seed)
	if sp, ok := run.(problem.StubProvider); ok {
		handlers := sp.Stubs()
		for _, sb := range p.Meta().Stubs {
			if handlers[sb.Name] == nil {
				return fmt.Errorf("바깥 서비스 %s 의 동작이 없다", sb.Name)
			}
		}
	}
	if !everyRequest {
		return nil
	}
	pairer, _ := run.(problem.Pairer)
	for i := range lv.Rate * lv.WarmupSec {
		if req := run.Warmup(i); req.Path == "" {
			return fmt.Errorf("준비 구간의 %d번째 요청에 주소가 없다", i)
		}
	}
	for i := range lv.Requests() {
		if req := run.Next(i); req.Path == "" {
			return fmt.Errorf("채점 구간의 %d번째 요청에 주소가 없다", i)
		}
		if pairer != nil && i == 0 && pairer.Together(0) {
			return fmt.Errorf("첫 요청을 앞 요청과 같은 시각에 보내라고 한다")
		}
		if pairer != nil {
			pairer.Together(i)
		}
	}
	return nil
}
