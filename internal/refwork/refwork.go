// Package refwork 는 PC 의 빠르기를 잴 때 기준 서버가 요청 하나마다 하는 일이다.
//
// 서버가 흔히 하는 일(JSON 을 만들고 다시 읽고, 맵을 고치고, 해시를 낸다)을 흉내 낸다. 계산만 하는 벤치마크로 재면 서버가
// 하는 일보다 PC 의 차이가 크게 나와 지나치게 보정한다. 이 일의 모양이나 양을 바꾸면 기준값(engine 의 referenceCostMicros)도
// 다시 재야 하므로, 결과를 테스트로 고정해 둔다.
package refwork

import (
	"encoding/json"
	"hash/fnv"
	"strconv"
)

// UnitsPerRequest 는 요청 하나에서 Unit 을 하는 횟수다.
const UnitsPerRequest = 420

type order struct {
	ID       int64    `json:"id"`
	User     string   `json:"user"`
	Items    []string `json:"items"`
	Quantity int      `json:"quantity"`
	Price    float64  `json:"price"`
	Note     string   `json:"note"`
}

// Unit 은 일의 단위 하나다.
func Unit(seed int64, counts map[string]int) uint64 {
	o := order{ID: seed, User: "u-" + strconv.FormatInt(seed%4096, 10), Items: []string{"a", "bb", "ccc", "dddd"}, Quantity: int(seed % 7), Price: float64(seed%1000) / 3, Note: "first-come coupon"}
	raw, _ := json.Marshal(o)
	var back order
	_ = json.Unmarshal(raw, &back)
	counts[back.User]++
	if len(counts) > 512 {
		for k := range counts {
			delete(counts, k)
			break
		}
	}
	h := fnv.New64a()
	_, _ = h.Write(raw)
	return h.Sum64()
}

// Request 는 요청 하나의 일이다. 새 맵에서 Unit 을 UnitsPerRequest 번 하고 결과를 합친다.
func Request(seed int64) uint64 {
	counts := map[string]int{}
	var sum uint64
	for i := int64(0); i < UnitsPerRequest; i++ {
		sum ^= Unit(seed+i, counts)
	}
	return sum
}
