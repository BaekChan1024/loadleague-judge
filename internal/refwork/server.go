package refwork

import (
	"net/http"
	"runtime"
	"strconv"
	"time"
)

// Handler 는 기준 서버의 경로다. GET /health 는 200, GET /work?seed=N 은 Request(N) 을 하고 그 결과를 짧게 돌려준다.
func Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /work", func(w http.ResponseWriter, r *http.Request) {
		seed, err := strconv.ParseInt(r.URL.Query().Get("seed"), 10, 64)
		if err != nil {
			http.Error(w, "seed must be an integer", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(strconv.FormatUint(Request(seed), 16)))
	})
	return mux
}

// Serve 는 기준 서버를 띄운다. 스레드 하나로만 돈다. 여러 스레드로 돌면 PC 의 코어 수에 따라 CPU 를 더 쓰게 되어,
// 재려는 것(코어 하나의 빠르기)에 다른 것이 섞인다.
func Serve(addr string) error {
	runtime.GOMAXPROCS(1)
	srv := &http.Server{Addr: addr, Handler: Handler(), ReadHeaderTimeout: 5 * time.Second}
	return srv.ListenAndServe()
}
