// judge 는 loadleague 의 채점기다. 컨테이너로 실행하며, Docker 소켓으로 제출 서버를 띄우고 내린다.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"loadleague/internal/docker"
	"loadleague/internal/engine"
	"loadleague/internal/problem"
	"loadleague/internal/refwork"

	_ "loadleague/problems/000-warmup"
	_ "loadleague/problems/001-coupon"
)

// version 은 이미지를 만들 때 -ldflags 로 채운다.
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "run":
		return cmdRun(args[1:], stdout, stderr)
	case "reference":
		// 보정할 때 채점기가 띄우는 기준 서버다. 사람이 쓰는 명령이 아니라 사용법에는 적지 않는다.
		if err := refwork.Serve(":8080"); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	case "list":
		for _, p := range problem.All() {
			m := p.Meta()
			fmt.Fprintf(stdout, "%s  v%d  %s  (%d단계)\n", m.ID, m.Version, m.Title, len(m.Levels))
		}
		return 0
	case "describe":
		return cmdDescribe(args[1:], stdout, stderr)
	case "version":
		fmt.Fprintf(stdout, "채점기 %s · 결과 파일 형식 %d\n", version, engine.FormatVersion)
		return 0
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	}
	fmt.Fprintf(stderr, "알 수 없는 명령입니다: %s\n\n", args[0])
	usage(stderr)
	return 2
}

func usage(w io.Writer) {
	fmt.Fprint(w, `사용법:
  run <문제> --image <이미지>   제출한 서버를 채점한다
      --level N                 N단계까지만 채점한다
      --note "설명"             결과 파일에 남길 PC 설명 (예: "M1 Pro 16GB")
      --seed N                  요청을 만드는 난수 씨앗. 같은 값이면 같은 요청이 나간다
  list                          문제 목록
  describe <문제>               문제의 서버 조건, 규칙, 단계
  version                       채점기 버전
`)
}

func cmdRun(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || len(args[0]) == 0 || args[0][0] == '-' {
		fmt.Fprintln(stderr, "채점할 문제를 적어 주세요. 예: run 000-warmup --image my-server")
		return 2
	}
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	image := fs.String("image", "", "제출할 서버의 이미지")
	level := fs.Int("level", 0, "이 단계까지만 채점")
	note := fs.String("note", "", "결과 파일에 남길 PC 설명")
	seed := fs.Uint64("seed", 0, "난수 씨앗")
	results := fs.String("results", "/results", "결과 파일을 둘 폴더")
	socket := fs.String("socket", docker.DefaultSocket, "Docker 소켓 경로")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if *image == "" {
		fmt.Fprintln(stderr, "--image 로 제출할 서버의 이미지를 적어 주세요.")
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	_, files, err := engine.Run(ctx, engine.Options{
		ProblemID:    args[0],
		Image:        *image,
		ResultsDir:   *results,
		Socket:       *socket,
		MaxLevel:     *level,
		Seed:         *seed,
		Note:         *note,
		JudgeVersion: version,
		Out:          stdout,
	})
	if err != nil {
		if engine.IsInterrupted(err) {
			fmt.Fprintln(stderr, "\n채점을 멈췄습니다. 만든 컨테이너는 지웠고 결과 파일은 남기지 않았습니다.")
			return 130
		}
		fmt.Fprintf(stderr, "\n채점하지 못했습니다: %v\n", err)
		return 1
	}
	// 채점기는 컨테이너 안의 경로에 쓴다. 실행 스크립트가 PC 쪽 폴더를 알려 주면 그 경로로 보여 준다.
	if host := os.Getenv("LOADLEAGUE_RESULTS_HOST"); host != "" {
		files.Result = filepath.Join(host, filepath.Base(files.Result))
		files.Latest = filepath.Join(host, filepath.Base(files.Latest))
	}
	fmt.Fprintf(stdout, "결과 파일: %s\n", files.Result)
	fmt.Fprintf(stdout, "랭킹에 올릴 사본: %s\n", files.Latest)
	return 0
}

func cmdDescribe(args []string, stdout, stderr io.Writer) int {
	if len(args) != 1 {
		fmt.Fprintln(stderr, "문제를 하나 적어 주세요. 예: describe 000-warmup")
		return 2
	}
	p, ok := problem.Get(args[0])
	if !ok {
		fmt.Fprintf(stderr, "문제 %q 가 없습니다.\n", args[0])
		return 1
	}
	m := p.Meta()
	fmt.Fprintf(stdout, "%s v%d · %s\n\n", m.ID, m.Version, m.Title)
	fmt.Fprintf(stdout, "서버 조건\n  %d대, 한 대에 CPU %g개 · 메모리 %dMB\n", m.App.Instances, m.App.CPUs, m.App.MemoryMB)
	fmt.Fprintf(stdout, "  %d번 포트, 시작 후 %d초 안에 GET %s 가 200\n", m.App.Port, m.App.StartTimeoutSec, m.App.HealthPath)
	fmt.Fprintf(stdout, "  요청 하나의 제한 시간 %dms\n", m.RequestTimeoutMs)
	for _, pt := range m.Parts {
		fmt.Fprintf(stdout, "  함께 뜨는 것: %s (%s), CPU %g개 · 메모리 %dMB\n", pt.Name, pt.Image, pt.CPUs, pt.MemoryMB)
	}
	for _, sb := range m.Stubs {
		fmt.Fprintf(stdout, "  함께 뜨는 것: %s (채점기가 흉내 내는 %s, %d번 포트)\n", sb.Name, sb.Title, sb.Port)
	}
	fmt.Fprintln(stdout)
	fmt.Fprintln(stdout, "규칙")
	for _, r := range m.Rules {
		fmt.Fprintf(stdout, "  %s  %s\n", r.ID, r.Text)
	}
	fmt.Fprintln(stdout, "\n단계")
	for _, lv := range m.Levels {
		fmt.Fprintf(stdout, "  %d단계  %s  성공률 %g%% 이상, p99 %dms 이하\n",
			lv.Level, engine.LoadText(lv), lv.MinSuccessRate*100, lv.MaxP99Ms)
	}
	return 0
}
