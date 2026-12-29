package refwork

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// 기준 서버의 일이 몰래 바뀌면 기준값과 맞지 않게 된다. 결과를 고정해 둔다.
// 이 값이 바뀌어야 한다면 기준값(referenceCostMicros)과 보정 버전(calibrationVersion)도 함께 바꾼다.
func TestRequestIsPinned(t *testing.T) {
	for seed, want := range map[int64]uint64{
		0:         0x5fbfc3e678c364c7,
		1:         0xd8e67920245a381c,
		42:        0x6125c91deffb53f6,
		4095:      0xf92b38bc2b77ad70,
		123456789: 0x90834129c9c8ee90,
	} {
		if got := Request(seed); got != want {
			t.Errorf("Request(%d) = %#x, %#x 여야 한다", seed, got, want)
		}
	}
	if got := Unit(7, map[string]int{}); got != 0x7af280dd7a136eac {
		t.Errorf("Unit(7) = %#x", got)
	}
	if UnitsPerRequest != 420 {
		t.Errorf("UnitsPerRequest = %d", UnitsPerRequest)
	}
}

func TestUnitKeepsTheMapSmall(t *testing.T) {
	counts := map[string]int{}
	for i := int64(0); i < 5000; i++ {
		Unit(i, counts)
	}
	if len(counts) > 513 {
		t.Fatalf("맵이 %d 개까지 자랐다", len(counts))
	}
}

func TestHandler(t *testing.T) {
	srv := httptest.NewServer(Handler())
	defer srv.Close()
	for path, want := range map[string]int{"/health": 200, "/work?seed=42": 200, "/work": 400, "/work?seed=x": 400} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: %d", path, resp.StatusCode)
		}
		if path == "/work?seed=42" && string(body) != "6125c91deffb53f6" {
			t.Errorf("본문 %q", body)
		}
	}
}
