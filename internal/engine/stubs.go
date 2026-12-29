package engine

import (
	"fmt"
	"net"
	"net/http"
	"time"

	"loadleague/internal/problem"
)

// 문제에 따라 서버가 바깥의 다른 서비스를 불러야 한다(원본 서버, 결제 대행사, 이벤트를 받는 쪽).
// 그 서비스는 채점기가 직접 흉내 낸다. 채점기 컨테이너가 채점용 네트워크에 그 이름으로도 붙어 있어서(newStack),
// 서버가 이름으로 부르면 채점기 안의 이 서버들이 받는다. 무엇을 언제 받았는지 채점기가 그대로 알 수 있다.

// startStubs 는 문제의 외부 서비스들을 띄운다. 서버 컨테이너보다 먼저 떠 있어야 한다. 돌려준 함수는 모두 내린다.
func startStubs(m problem.Meta, run problem.LevelRun) (func(), error) {
	if len(m.Stubs) == 0 {
		return func() {}, nil
	}
	provider, ok := run.(problem.StubProvider)
	if !ok {
		return nil, fmt.Errorf("문제 %s 에 외부 서비스가 적혀 있는데 그 동작이 없습니다", m.ID)
	}
	handlers := provider.Stubs()
	var servers []*http.Server
	stop := func() {
		for _, srv := range servers {
			_ = srv.Close()
		}
	}
	for _, sb := range m.Stubs {
		h := handlers[sb.Name]
		if h == nil {
			stop()
			return nil, fmt.Errorf("문제 %s 의 외부 서비스 %s 에 동작이 없습니다", m.ID, sb.Name)
		}
		ln, err := net.Listen("tcp", fmt.Sprintf(":%d", sb.Port))
		if err != nil {
			stop()
			return nil, fmt.Errorf("외부 서비스 %s 를 %d번 포트에 띄우지 못했습니다: %w", sb.Name, sb.Port, err)
		}
		srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, srv)
		go func() { _ = srv.Serve(ln) }()
	}
	return stop, nil
}
