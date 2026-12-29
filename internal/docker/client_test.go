package docker

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

// fakeDocker 는 유닉스 소켓에서 듣는 가짜 Docker 다. 받은 요청을 기록하고 정해 둔 답을 준다.
func fakeDocker(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "d.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })
	return New(sock)
}

func TestContainerCreateSendsLimits(t *testing.T) {
	var got map[string]any
	var path, name string
	c := fakeDocker(t, func(w http.ResponseWriter, r *http.Request) {
		path, name = r.URL.Path, r.URL.Query().Get("name")
		json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"Id":"abc123"}`)
	})
	id, err := c.ContainerCreate(context.Background(), ContainerSpec{
		Name: "ll-x-app-1", Image: "img:1", Env: []string{"PORT=8080"},
		Labels: map[string]string{"loadleague": "1"}, Network: "ll-x", Aliases: []string{"app-1"},
		NanoCPUs: 500_000_000, MemoryBytes: 256 << 20, PidsLimit: 4096,
	})
	if err != nil || id != "abc123" {
		t.Fatalf("id=%q err=%v", id, err)
	}
	if path != "/containers/create" || name != "ll-x-app-1" {
		t.Fatalf("path=%q name=%q", path, name)
	}
	hc := got["HostConfig"].(map[string]any)
	if hc["NanoCpus"].(float64) != 5e8 || hc["Memory"].(float64) != float64(256<<20) || hc["MemorySwap"] != hc["Memory"] {
		t.Fatalf("자원 제한이 틀리다: %v", hc)
	}
	if hc["NetworkMode"] != "ll-x" || got["Image"] != "img:1" {
		t.Fatalf("이미지나 네트워크가 틀리다: %v", got)
	}
	ep := got["NetworkingConfig"].(map[string]any)["EndpointsConfig"].(map[string]any)["ll-x"].(map[string]any)
	if ep["Aliases"].([]any)[0] != "app-1" {
		t.Fatalf("별칭이 틀리다: %v", ep)
	}
}

func TestErrorsCarryDockerMessage(t *testing.T) {
	c := fakeDocker(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `{"message":"No such image: nope:1"}`)
	})
	_, err := c.ImageInspect(context.Background(), "nope:1")
	if !IsNotFound(err) || !strings.Contains(err.Error(), "No such image: nope:1") {
		t.Fatalf("err=%v", err)
	}
	// 없는 것을 지우는 것은 오류가 아니다.
	if err := c.ContainerRemove(context.Background(), "gone"); err != nil {
		t.Fatalf("없는 컨테이너를 지울 때 오류가 났다: %v", err)
	}
}

func TestImagePullReportsErrorInsideStream(t *testing.T) {
	var query string
	c := fakeDocker(t, func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.RawQuery
		io.WriteString(w, `{"status":"Pulling from x"}`+"\n"+`{"error":"pull access denied"}`+"\n")
	})
	err := c.ImagePull(context.Background(), "someone/app")
	if err == nil || !strings.Contains(err.Error(), "pull access denied") {
		t.Fatalf("err=%v", err)
	}
	if !strings.Contains(query, "tag=latest") {
		t.Fatalf("태그가 없으면 latest 하나만 받아야 한다: %s", query)
	}
}

func TestListFiltersByLabel(t *testing.T) {
	var filters string
	c := fakeDocker(t, func(w http.ResponseWriter, r *http.Request) {
		filters = r.URL.Query().Get("filters")
		io.WriteString(w, `[{"Id":"c1","Names":["/ll-a-app-1"]}]`)
	})
	cs, err := c.ContainerList(context.Background(), "loadleague=1")
	if err != nil || len(cs) != 1 || cs[0].ID != "c1" {
		t.Fatalf("cs=%v err=%v", cs, err)
	}
	if filters != `{"label":["loadleague=1"]}` {
		t.Fatalf("라벨로 걸러야 한다: %s", filters)
	}
}

func TestDemux(t *testing.T) {
	var b bytes.Buffer
	frame := func(stream byte, s string) {
		hdr := make([]byte, 8)
		hdr[0] = stream
		binary.BigEndian.PutUint32(hdr[4:], uint32(len(s)))
		b.Write(hdr)
		b.WriteString(s)
	}
	frame(1, "listening on 8080\n")
	frame(2, "Exception in thread\n")
	if got := demux(&b); got != "listening on 8080\nException in thread\n" {
		t.Fatalf("%q", got)
	}
}

func TestHasTagOrDigest(t *testing.T) {
	for ref, want := range map[string]bool{
		"app": false, "app:1": true, "someone/app": false, "localhost:5000/app": false,
		"localhost:5000/app:2": true, "app@sha256:abcd": true,
	} {
		if got := hasTagOrDigest(ref); got != want {
			t.Errorf("hasTagOrDigest(%q) = %v", ref, got)
		}
	}
}

func TestStatsInspectAndInfoReadLimits(t *testing.T) {
	var statsQuery string
	c := fakeDocker(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/containers/c1/stats":
			statsQuery = r.URL.RawQuery
			io.WriteString(w, `{"read":"2026-12-23T14:09:59.912697428Z","cpu_stats":{"cpu_usage":{"total_usage":1154614000},
				"throttling_data":{"periods":23,"throttled_periods":21,"throttled_time":1051912000}},
				"memory_stats":{"usage":327680,"stats":{"anon":65536,"inactive_file":0}}}`)
		case "/containers/c1/json":
			io.WriteString(w, `{"Id":"c1","HostConfig":{"NanoCpus":500000000,"CpuQuota":0,"CpuPeriod":0,"Memory":134217728,"MemorySwap":134217728}}`)
		case "/info":
			io.WriteString(w, `{"NCPU":5,"CpuCfsQuota":true,"MemoryLimit":false}`)
		}
	})
	ctx := context.Background()
	s, err := c.ContainerStats(ctx, "c1")
	if err != nil || s.Read.IsZero() || *s.CPUStats.CPUUsage.TotalUsage != 1154614000 ||
		*s.CPUStats.ThrottlingData.ThrottledTime != 1051912000 || *s.MemoryStats.Usage != 327680 || s.MemoryStats.Stats["anon"] != 65536 {
		t.Fatalf("s=%+v err=%v", s, err)
	}
	if !strings.Contains(statsQuery, "stream=false") || !strings.Contains(statsQuery, "one-shot=true") {
		t.Fatalf("한 번만 읽어야 한다: %s", statsQuery)
	}
	ci, err := c.ContainerInspect(ctx, "c1")
	if err != nil || ci.HostConfig != (HostConfig{NanoCPUs: 5e8, Memory: 128 << 20, MemorySwap: 128 << 20}) {
		t.Fatalf("hc=%+v err=%v", ci.HostConfig, err)
	}
	info, err := c.Info(ctx)
	if err != nil || !info.CPUCfsQuota || info.MemoryLimit {
		t.Fatalf("info=%+v err=%v", info, err)
	}
}
