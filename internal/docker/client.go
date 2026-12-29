// Package docker 는 채점기가 쓰는 만큼만 구현한 Docker Engine API 클라이언트다.
//
// 표준 라이브러리만으로 유닉스 소켓에 HTTP 요청을 보낸다. 경로에 API 버전을 붙이지 않아서
// 데몬이 자기 기본 버전으로 응답한다. 오래된 Docker 와 최신 Docker 양쪽에서 같은 요청이 통한다.
package docker

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// DefaultSocket 은 채점기 컨테이너 안에서 보이는 Docker 소켓 경로다.
const DefaultSocket = "/var/run/docker.sock"

type Client struct {
	hc *http.Client
}

func New(socket string) *Client {
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		},
		MaxIdleConns:    4,
		IdleConnTimeout: 30 * time.Second,
	}
	return &Client{hc: &http.Client{Transport: tr}}
}

// APIError 는 Docker 가 4xx, 5xx 로 답했을 때의 오류다.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("%s (Docker HTTP %d)", e.Message, e.Status) }

func IsNotFound(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Status == http.StatusNotFound
}

func (c *Client) call(ctx context.Context, method, path string, q url.Values, in any) (*http.Response, error) {
	u := "http://docker" + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Docker 에 연결하지 못했습니다: %w", err)
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
		var m struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(raw, &m) != nil || m.Message == "" {
			m.Message = strings.TrimSpace(string(raw))
		}
		return nil, &APIError{Status: resp.StatusCode, Message: m.Message}
	}
	return resp, nil
}

func (c *Client) do(ctx context.Context, method, path string, q url.Values, in, out any) error {
	resp, err := c.call(ctx, method, path, q, in)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

type Version struct {
	Version       string `json:"Version"`
	APIVersion    string `json:"ApiVersion"`
	MinAPIVersion string `json:"MinAPIVersion"`
	Os            string `json:"Os"`
	Arch          string `json:"Arch"`
	KernelVersion string `json:"KernelVersion"`
}

func (c *Client) Version(ctx context.Context) (Version, error) {
	var v Version
	return v, c.do(ctx, http.MethodGet, "/version", nil, nil, &v)
}

type Info struct {
	NCPU            int    `json:"NCPU"`
	MemTotal        int64  `json:"MemTotal"`
	OperatingSystem string `json:"OperatingSystem"`
	Architecture    string `json:"Architecture"`
	KernelVersion   string `json:"KernelVersion"`
	ServerVersion   string `json:"ServerVersion"`
	// 데몬이 컨테이너에 CPU 와 메모리 제한을 걸 수 있는지다. 둘 중 하나라도 거짓이면 제한을 줘도 무시된다.
	CPUCfsQuota bool `json:"CpuCfsQuota"`
	MemoryLimit bool `json:"MemoryLimit"`
}

func (c *Client) Info(ctx context.Context) (Info, error) {
	var v Info
	return v, c.do(ctx, http.MethodGet, "/info", nil, nil, &v)
}

type Image struct {
	ID           string   `json:"Id"`
	RepoDigests  []string `json:"RepoDigests"`
	Architecture string   `json:"Architecture"`
	Os           string   `json:"Os"`
	Size         int64    `json:"Size"`
}

func (c *Client) ImageInspect(ctx context.Context, ref string) (Image, error) {
	var v Image
	return v, c.do(ctx, http.MethodGet, "/images/"+ref+"/json", nil, nil, &v)
}

// ImagePull 은 공개 이미지를 내려받는다. 로그인이 필요한 저장소는 다루지 않는다.
func (c *Client) ImagePull(ctx context.Context, ref string) error {
	q := url.Values{"fromImage": {ref}}
	if !hasTagOrDigest(ref) {
		q.Set("tag", "latest")
	}
	resp, err := c.call(ctx, http.MethodPost, "/images/create", q, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// 진행 상황이 JSON 줄로 이어서 온다. 끝까지 읽어야 내려받기가 끝나고, 실패는 줄 안의 error 로 온다.
	dec := json.NewDecoder(resp.Body)
	for {
		var line struct {
			Error string `json:"error"`
		}
		if err := dec.Decode(&line); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if line.Error != "" {
			return errors.New(line.Error)
		}
	}
}

func hasTagOrDigest(ref string) bool {
	if strings.Contains(ref, "@") {
		return true
	}
	last := ref[strings.LastIndex(ref, "/")+1:]
	return strings.Contains(last, ":")
}

// ContainerSpec 은 컨테이너 하나를 만들 때 채점기가 정하는 것들이다.
type ContainerSpec struct {
	Name        string
	Image       string
	Cmd         []string // 비어 있으면 이미지의 기본 명령
	Env         []string
	Labels      map[string]string
	Network     string
	Aliases     []string
	NanoCPUs    int64 // CPU 개수 × 10^9
	MemoryBytes int64
	PidsLimit   int64
}

func (c *Client) ContainerCreate(ctx context.Context, s ContainerSpec) (string, error) {
	body := map[string]any{
		"Image":  s.Image,
		"Cmd":    nilIfEmpty(s.Cmd),
		"Env":    s.Env,
		"Labels": s.Labels,
		"HostConfig": map[string]any{
			"NetworkMode": s.Network,
			"NanoCpus":    s.NanoCPUs,
			"Memory":      s.MemoryBytes,
			// 스왑을 메모리 제한과 같게 두면 제한을 넘는 만큼 스왑으로 버티지 못한다.
			"MemorySwap":    s.MemoryBytes,
			"PidsLimit":     s.PidsLimit,
			"RestartPolicy": map[string]any{"Name": "no"},
		},
		"NetworkingConfig": map[string]any{
			"EndpointsConfig": map[string]any{
				s.Network: map[string]any{"Aliases": s.Aliases},
			},
		},
	}
	var out struct {
		ID string `json:"Id"`
	}
	err := c.do(ctx, http.MethodPost, "/containers/create", url.Values{"name": {s.Name}}, body, &out)
	return out.ID, err
}

func nilIfEmpty(v []string) []string {
	if len(v) == 0 {
		return nil
	}
	return v
}

func (c *Client) ContainerStart(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodPost, "/containers/"+id+"/start", nil, nil, nil)
}

// ContainerStop 은 종료 신호를 보내고 waitSec 초까지 기다린다. 그래도 끝나지 않으면 강제로 끝낸다.
func (c *Client) ContainerStop(ctx context.Context, id string, waitSec int) error {
	return c.do(ctx, http.MethodPost, "/containers/"+id+"/stop", url.Values{"t": {strconv.Itoa(waitSec)}}, nil, nil)
}

// ContainerKill 은 컨테이너를 곧바로 끝낸다(SIGKILL). 프로그램이 뒷정리할 틈이 없다.
func (c *Client) ContainerKill(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodPost, "/containers/"+id+"/kill", url.Values{"signal": {"SIGKILL"}}, nil, nil)
}

func (c *Client) ContainerRemove(ctx context.Context, id string) error {
	err := c.do(ctx, http.MethodDelete, "/containers/"+id, url.Values{"force": {"1"}, "v": {"1"}}, nil, nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}

type ContainerState struct {
	Status    string `json:"Status"`
	Running   bool   `json:"Running"`
	OOMKilled bool   `json:"OOMKilled"`
	ExitCode  int    `json:"ExitCode"`
	Error     string `json:"Error"`
}

// HostConfig 는 Docker 가 컨테이너에 실제로 건 자원 제한이다.
type HostConfig struct {
	NanoCPUs   int64 `json:"NanoCpus"`
	CPUQuota   int64 `json:"CpuQuota"`
	CPUPeriod  int64 `json:"CpuPeriod"`
	Memory     int64 `json:"Memory"`
	MemorySwap int64 `json:"MemorySwap"`
}

type Container struct {
	ID              string         `json:"Id"`
	Name            string         `json:"Name"`
	Image           string         `json:"Image"` // 이미지 ID
	State           ContainerState `json:"State"`
	HostConfig      HostConfig     `json:"HostConfig"`
	NetworkSettings struct {
		Networks map[string]struct {
			IPAddress string `json:"IPAddress"`
		} `json:"Networks"`
	} `json:"NetworkSettings"`
}

func (c *Client) ContainerInspect(ctx context.Context, id string) (Container, error) {
	var v Container
	return v, c.do(ctx, http.MethodGet, "/containers/"+id+"/json", nil, nil, &v)
}

// Stats 는 컨테이너의 자원 사용량을 한 번 읽은 값이다. 채점기가 쓰는 필드만 둔다.
// 숫자가 빠져 올 수 있어서(꺼진 컨테이너, 오래된 Docker) 포인터로 받는다.
type Stats struct {
	Read     time.Time `json:"read"`
	CPUStats struct {
		CPUUsage struct {
			TotalUsage *uint64 `json:"total_usage"` // 나노초
		} `json:"cpu_usage"`
		ThrottlingData struct {
			ThrottledTime *uint64 `json:"throttled_time"` // 나노초
		} `json:"throttling_data"`
	} `json:"cpu_stats"`
	MemoryStats struct {
		Usage *uint64           `json:"usage"`
		Stats map[string]uint64 `json:"stats"`
	} `json:"memory_stats"`
}

// ContainerStats 는 자원 사용량을 한 번만 읽는다. one-shot 이 없으면 Docker 가 두 번 읽느라 1초쯤 기다린다.
func (c *Client) ContainerStats(ctx context.Context, id string) (Stats, error) {
	var v Stats
	q := url.Values{"stream": {"false"}, "one-shot": {"true"}}
	return v, c.do(ctx, http.MethodGet, "/containers/"+id+"/stats", q, nil, &v)
}

type ContainerSummary struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"`
	Labels map[string]string `json:"Labels"`
}

// ContainerList 는 멈춘 것까지 포함해, 라벨이 붙은 컨테이너만 돌려준다.
func (c *Client) ContainerList(ctx context.Context, label string) ([]ContainerSummary, error) {
	var v []ContainerSummary
	q := url.Values{"all": {"1"}, "filters": {labelFilter(label)}}
	return v, c.do(ctx, http.MethodGet, "/containers/json", q, nil, &v)
}

// ContainerLogs 는 표준 출력과 표준 오류의 마지막 tail 줄을 합쳐 돌려준다.
func (c *Client) ContainerLogs(ctx context.Context, id string, tail int) (string, error) {
	q := url.Values{"stdout": {"1"}, "stderr": {"1"}, "tail": {strconv.Itoa(tail)}}
	resp, err := c.call(ctx, http.MethodGet, "/containers/"+id+"/logs", q, nil)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	return demux(resp.Body), nil
}

// demux 는 Docker 가 표준 출력과 표준 오류를 섞어 보내는 형식을 푼다.
// 조각마다 8바이트 머리(종류 1, 빈칸 3, 길이 4)가 붙는다.
func demux(r io.Reader) string {
	var out bytes.Buffer
	hdr := make([]byte, 8)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			return out.String()
		}
		n := int64(binary.BigEndian.Uint32(hdr[4:]))
		if _, err := io.CopyN(&out, r, n); err != nil {
			return out.String()
		}
	}
}

type NetworkSummary struct {
	ID   string `json:"Id"`
	Name string `json:"Name"`
}

func (c *Client) NetworkCreate(ctx context.Context, name string, labels map[string]string) (string, error) {
	body := map[string]any{"Name": name, "Driver": "bridge", "Labels": labels}
	var out struct {
		ID string `json:"Id"`
	}
	err := c.do(ctx, http.MethodPost, "/networks/create", nil, body, &out)
	return out.ID, err
}

func (c *Client) NetworkList(ctx context.Context, label string) ([]NetworkSummary, error) {
	var v []NetworkSummary
	q := url.Values{"filters": {labelFilter(label)}}
	return v, c.do(ctx, http.MethodGet, "/networks", q, nil, &v)
}

// NetworkConnect 는 컨테이너를 네트워크에 붙인다. aliases 를 주면 그 이름으로도 찾을 수 있다.
func (c *Client) NetworkConnect(ctx context.Context, network, container string, aliases []string) error {
	body := map[string]any{"Container": container}
	if len(aliases) > 0 {
		body["EndpointConfig"] = map[string]any{"Aliases": aliases}
	}
	return c.do(ctx, http.MethodPost, "/networks/"+network+"/connect", nil, body, nil)
}

func (c *Client) NetworkDisconnect(ctx context.Context, network, container string) error {
	body := map[string]any{"Container": container, "Force": true}
	err := c.do(ctx, http.MethodPost, "/networks/"+network+"/disconnect", nil, body, nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}

func (c *Client) NetworkRemove(ctx context.Context, network string) error {
	err := c.do(ctx, http.MethodDelete, "/networks/"+network, nil, nil, nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}

func labelFilter(label string) string {
	b, _ := json.Marshal(map[string][]string{"label": {label}})
	return string(b)
}
