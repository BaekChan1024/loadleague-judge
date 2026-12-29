package engine

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"

	"loadleague/internal/problem"
)

type stubRun struct {
	problem.LevelRun
	handlers map[string]http.Handler
}

func (r stubRun) Stubs() map[string]http.Handler { return r.handlers }

type plainRun struct{ problem.LevelRun }

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func get(t *testing.T, port int) (string, error) {
	t.Helper()
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/", port), nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b), nil
}

func TestStartStubsServesEachNameOnItsPortUntilStopped(t *testing.T) {
	a, b := freePort(t), freePort(t)
	m := problem.Meta{ID: "999-test", Stubs: []problem.Stub{{Name: "origin", Port: a}, {Name: "backup", Port: b}}}
	say := func(s string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, s) })
	}
	stop, err := startStubs(m, stubRun{handlers: map[string]http.Handler{"origin": say("origin"), "backup": say("backup")}})
	if err != nil {
		t.Fatal(err)
	}
	for port, want := range map[int]string{a: "origin", b: "backup"} {
		if got, err := get(t, port); err != nil || got != want {
			t.Errorf("%d번 포트: %q, %v", port, got, err)
		}
	}
	stop()
	if _, err := get(t, a); err == nil {
		t.Error("내린 뒤에도 답한다")
	}
}

func TestStartStubsNeedsABehaviourForEveryName(t *testing.T) {
	port := freePort(t)
	m := problem.Meta{ID: "999-test", Stubs: []problem.Stub{{Name: "origin", Port: port}}}
	if _, err := startStubs(m, plainRun{}); err == nil || !strings.Contains(err.Error(), "동작이 없습니다") {
		t.Errorf("동작을 주지 않는 문제: %v", err)
	}
	if _, err := startStubs(m, stubRun{handlers: map[string]http.Handler{"other": http.NotFoundHandler()}}); err == nil || !strings.Contains(err.Error(), "origin") {
		t.Errorf("이름이 다른 동작: %v", err)
	}
	// 외부 서비스가 없는 문제는 아무것도 띄우지 않는다.
	stop, err := startStubs(problem.Meta{ID: "999-test"}, plainRun{})
	if err != nil {
		t.Fatal(err)
	}
	stop()
}

func TestStartStubsReportsABusyPort(t *testing.T) {
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	m := problem.Meta{ID: "999-test", Stubs: []problem.Stub{{Name: "origin", Port: port}}}
	_, err = startStubs(m, stubRun{handlers: map[string]http.Handler{"origin": http.NotFoundHandler()}})
	if err == nil || !strings.Contains(err.Error(), "띄우지 못했습니다") {
		t.Errorf("이미 쓰는 포트: %v", err)
	}
}
