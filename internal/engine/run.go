// Package engine 은 채점 한 번을 처음부터 끝까지 진행한다.
// 제출 서버를 띄우고, 단계마다 부하를 넣고, 규칙과 기준을 확인하고, 결과 파일을 남긴다.
package engine

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"
	"time"

	"loadleague/internal/docker"
	"loadleague/internal/problem"
)

// maxLagP99 는 채점기가 요청을 늦게 보내도 되는 한도다. 보내기 지연의 p99 가 이 값을 넘으면
// 요청 100건 중 1건 넘게 제때 나가지 못한 것이라, p99 응답 시간도 믿을 수 없다. 그 단계는 무효로 한다.
const maxLagP99 = 20 * time.Millisecond

// maxAttempts 는 한 단계를 재는 횟수의 한도다(첫 시도 포함). 다시 재는 경우는 셋이다.
//   - 무효: 채점기가 요청을 제때 보내지 못했다.
//   - 잠깐 느려짐: 대부분의 시간에는 기준을 지켰는데 몇 초만 느렸다.
//   - 조금 넘김: 기준을 넘겼지만 차이가 작다.
//
// 셋 다 서버와 상관없이 PC 의 상태 때문에 생길 수 있다. 다른 작업이 돌고 있는 PC 에서 재 본 것:
// 같은 서버를 다섯 번 재니 한 번은 10초 중 3초가 느려져 떨어졌고, 같은 서버의 같은 단계 p99 가
// PC 가 한가할 때 360ms, 바쁠 때 1,014ms 였다. 기준을 크게 넘긴 서버는 다시 재지 않고 바로 실패다.
const maxAttempts = 3

// spareConnLife 는 몰리는 구간을 위해 미리 맺어 둔 연결을 채점 구간이 시작한 뒤 얼마나 들고 있을지다.
// 몰리는 구간(BurstWindow)은 훨씬 짧다. 그 뒤로는 필요한 연결을 그때 새로 맺는다.
const spareConnLife = 3 * time.Second

// steadyShare 는 "잠깐 느려짐"으로 보는 기준이다. 1초 단위로 나눠 봤을 때 이 비율 이상의 초가
// 기준을 지켰다면, 나머지 초의 느려짐은 잠깐이었다고 본다.
const steadyShare = 0.7

// "조금 넘김"으로 보는 범위다. p99 가 기준의 marginP99 배 이하이고, 성공률이 기준보다 marginSuccess 넘게
// 모자라지 않을 때다.
const (
	marginP99     = 1.5
	marginSuccess = 0.005
)

// retry 는 단계를 다시 재는 이유다.
type retry uint8

const (
	retryNone      retry = iota
	retryInvalid         // 채점기가 요청을 제때 보내지 못했거나, PC 에 생긴 일 때문에 판정할 수 없다
	retryTransient       // 잠깐 느려졌다
	retryMarginal        // 기준을 조금 넘겼다
)

type Options struct {
	ProblemID    string
	Image        string
	ResultsDir   string
	Socket       string
	MaxLevel     int    // 0 이면 마지막 단계까지
	Seed         uint64 // 0 이면 새로 뽑는다
	Note         string // 결과 파일에 남길 PC 설명
	JudgeVersion string
	Out          io.Writer
}

// Files 는 채점이 남긴 결과 파일의 경로다.
type Files struct {
	Result string // <문제>-<시각>.json
	Latest string // <문제>.json. 가장 최근 결과의 사본
}

// Run 은 채점을 진행하고 결과와 결과 파일 경로를 돌려준다.
// 서버가 단계에서 떨어지는 것은 오류가 아니다. 오류는 채점 자체를 못 했을 때만 돌려준다.
func Run(ctx context.Context, o Options) (*Result, Files, error) {
	p, ok := problem.Get(o.ProblemID)
	if !ok {
		var ids []string
		for _, q := range problem.All() {
			ids = append(ids, q.Meta().ID)
		}
		return nil, Files{}, fmt.Errorf("문제 %q 가 없습니다. 있는 문제: %s", o.ProblemID, strings.Join(ids, ", "))
	}
	m := p.Meta()
	out := o.Out
	dc := docker.New(o.Socket)

	ver, err := dc.Version(ctx)
	if err != nil {
		return nil, Files{}, fmt.Errorf("%w\n채점기를 실행할 때 -v /var/run/docker.sock:/var/run/docker.sock 을 주었는지 확인해 주세요", err)
	}
	info, err := dc.Info(ctx)
	if err != nil {
		return nil, Files{}, err
	}
	if err := checkLimitSupport(info); err != nil {
		return nil, Files{}, err
	}
	img, err := resolveImage(ctx, dc, o.Image, out)
	if err != nil {
		return nil, Files{}, err
	}

	seed := o.Seed
	if seed == 0 {
		seed = randomSeed()
	}
	res := &Result{
		Format:     FormatVersion,
		Judge:      JudgeInfo{Version: o.JudgeVersion},
		Problem:    ProblemInfo{ID: m.ID, Version: m.Version},
		Submission: Submission{Image: o.Image, ImageID: img.ID, RepoDigests: nonNil(img.RepoDigests)},
		Machine: Machine{
			OS: info.OperatingSystem, Arch: info.Architecture, CPUs: info.NCPU,
			MemoryMB: info.MemTotal >> 20, Kernel: info.KernelVersion, Docker: ver.Version, Note: o.Note,
		},
		Seed:      seed,
		StartedAt: time.Now().UTC(),
		Levels:    []LevelResult{},
	}

	fmt.Fprintf(out, "loadleague 채점기 %s\n", o.JudgeVersion)
	fmt.Fprintf(out, "문제: %s v%d · %s\n", m.ID, m.Version, m.Title)
	fmt.Fprintf(out, "제출 이미지: %s (%s)\n", o.Image, shortID(img.ID))
	fmt.Fprintf(out, "이 PC: %s · CPU %d개 · 메모리 %.1fGB · Docker %s\n",
		info.OperatingSystem, info.NCPU, float64(info.MemTotal)/(1<<30), ver.Version)
	if a, b := normArch(img.Architecture), normArch(info.Architecture); a != "" && b != "" && a != b {
		fmt.Fprintf(out, "주의: 이미지는 %s 용인데 이 PC 는 %s 입니다. 에뮬레이션으로 돌아 훨씬 느리게 측정됩니다.\n", a, b)
	}

	// 채점은 한 번에 하나만 돈다고 보고, 시작할 때 지난 채점이 남긴 것을 지운다. 채점기를 고치면서 여러 개를 함께
	// 돌려 볼 때는 서로의 컨테이너를 지우게 되므로, 이 환경 변수로 끈다.
	if os.Getenv("LOADLEAGUE_KEEP_OTHERS") == "" {
		if n := cleanupStale(ctx, dc); n > 0 {
			fmt.Fprintf(out, "지난 채점에서 남은 컨테이너·네트워크 %d개를 지웠습니다.\n", n)
		}
	}
	st, err := newStack(ctx, dc, m, o.Image, randomID())
	if err != nil {
		return nil, Files{}, err
	}
	defer func() {
		// 채점이 중단돼도 만든 것은 지우고 끝낸다.
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		st.close(cctx)
	}()

	// 1단계 전에 한 번, 이 PC 의 빠르기를 잰다.
	cal, samples, err := st.calibrate(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, Files{}, ctx.Err()
		}
		return nil, Files{}, fmt.Errorf("이 PC 의 빠르기를 재지 못해 채점하지 않습니다: %w", err)
	}
	st.factor = cal.Factor
	res.Calibration = cal
	for _, line := range calibrationText(cal, samples) {
		fmt.Fprintln(out, line)
	}

	fmt.Fprintf(out, "서버 조건: %d대 · 한 대에 CPU %s, 메모리 %dMB\n", m.App.Instances, cpuText(m.App.CPUs, cal.Factor), m.App.MemoryMB)
	need := float64(m.App.Instances) * st.cpus(m.App.CPUs)
	for _, pt := range m.Parts {
		fmt.Fprintf(out, "함께 뜨는 것: %s (%s) · CPU %s, 메모리 %dMB\n", pt.Name, pt.Image, cpuText(pt.CPUs, cal.Factor), pt.MemoryMB)
		need += st.cpus(pt.CPUs)
	}
	for _, sb := range m.Stubs {
		fmt.Fprintf(out, "함께 뜨는 것: %s (채점기가 흉내 내는 %s)\n", sb.Name, sb.Title)
	}
	// 채점기도 CPU 를 쓴다. 서버와 부품의 제한을 다 채우고 나면 채점기 몫이 없는 PC 에서는 무효가 자주 난다.
	if float64(info.NCPU) < need+1 {
		fmt.Fprintf(out, "주의: Docker 에 배정된 CPU 가 %d개입니다. 서버와 부품이 %s개까지 쓰므로 채점기 몫이 모자랄 수 있습니다.\n", info.NCPU, trimFloat(need))
	}

	for _, lv := range m.Levels {
		if o.MaxLevel > 0 && lv.Level > o.MaxLevel {
			break
		}
		var lr LevelResult
		for attempt := 1; ; attempt++ {
			var again retry
			lr, again, err = runLevel(ctx, st, p, lv, seed, out)
			if err != nil {
				return nil, Files{}, err
			}
			lr.Attempts = attempt
			if again == retryNone {
				break
			}
			if attempt == maxAttempts {
				if again == retryInvalid {
					fmt.Fprintf(out, "    %d번 재도 같았습니다. Docker 에 배정한 CPU 를 늘리거나 다른 작업을 끄고 다시 실행해 주세요.\n", maxAttempts)
				} else {
					fmt.Fprintf(out, "    %d번 재도 기준을 지키지 못했습니다.\n", maxAttempts)
				}
				break
			}
			switch again {
			case retryInvalid:
				fmt.Fprintf(out, "    서버와 상관없는 문제라 이 단계를 다시 잽니다(%d/%d).\n", attempt+1, maxAttempts)
			case retryTransient:
				fmt.Fprintf(out, "    계속 느린 것이 아니라 잠깐 느려진 것이라, PC 가 멈칫했을 수 있습니다. 이 단계를 다시 잽니다(%d/%d).\n", attempt+1, maxAttempts)
			case retryMarginal:
				fmt.Fprintf(out, "    기준을 조금 넘겼습니다. PC 의 상태에 따라 달라질 수 있는 차이라 이 단계를 다시 잽니다(%d/%d).\n", attempt+1, maxAttempts)
			}
		}
		res.Levels = append(res.Levels, lr)
		if lr.Verdict != VerdictPassed {
			break
		}
		res.PassedLevel = lv.Level
	}
	res.FinishedAt = time.Now().UTC()
	res.Limits = st.applied

	// 처음 잰 빠르기로 CPU 제한을 정했다. 그 뒤에 PC 가 빨라졌다면 서버가 CPU 를 더 받은 것이라 결과를 남기지 않는다.
	again, err := st.recheck(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, Files{}, ctx.Err()
		}
		return nil, Files{}, fmt.Errorf("채점이 끝난 뒤 이 PC 의 빠르기를 다시 재지 못했습니다: %w", err)
	}
	res.Calibration.RecheckCostUs = again
	if tooGenerous(cal.Factor, again) {
		return nil, Files{}, fmt.Errorf("채점하는 동안 PC 가 빨라졌습니다. 기준 서버가 요청 하나에 쓴 CPU 시간이 처음에는 %sμs, 끝난 뒤에는 %sμs 였습니다.\n"+
			"처음 잰 값으로 CPU 제한을 정했기 때문에 서버가 CPU 를 더 받았습니다. 이 결과는 남기지 않습니다.\n"+
			"PC 에서 다른 작업을 멈추고 다시 채점해 주세요.", comma(cal.HostCostUs), comma(again))
	}
	if slowedDown(cal.HostCostUs, again) {
		fmt.Fprintf(out, "\n보정: 채점하는 동안 PC 가 느려졌습니다(처음 %sμs, 끝난 뒤 %sμs). 다시 채점하면 결과가 나아질 수 있습니다.\n",
			comma(cal.HostCostUs), comma(again))
	}

	path, latest, err := writeResult(o.ResultsDir, res)
	if err != nil {
		return res, Files{}, fmt.Errorf("결과 파일을 쓰지 못했습니다: %w", err)
	}
	fmt.Fprintln(out)
	switch last := len(m.Levels); {
	case res.PassedLevel == 0:
		fmt.Fprintln(out, "결과: 통과한 단계가 없습니다")
	case res.PassedLevel == last:
		fmt.Fprintf(out, "결과: %d단계까지 모두 통과\n", res.PassedLevel)
	default:
		fmt.Fprintf(out, "결과: %d단계까지 통과\n", res.PassedLevel)
	}
	return res, Files{Result: path, Latest: latest}, nil
}

// runLevel 은 단계 하나를 한 번 잰다. 두 번째 값은 이 결과를 그대로 받아들이지 말고 다시 재 볼 이유다.
func runLevel(ctx context.Context, st *stack, p problem.Problem, lv problem.Level, seed uint64, out io.Writer) (LevelResult, retry, error) {
	m := p.Meta()
	lr := LevelResult{
		Level: lv.Level, Burst: lv.Burst, Rate: lv.Rate, DurationSec: lv.DurationSec,
		Reasons: []string{}, Violations: []RuleViolation{},
	}
	fmt.Fprintf(out, "\n[%d단계] %s\n", lv.Level, LoadText(lv))

	// 외부 서비스가 있는 문제면 서버보다 먼저 띄워 둔다. 서버가 뜨면서 불러 볼 수도 있다.
	run := p.NewLevelRun(lv, seed)
	stopStubs, err := startStubs(m, run)
	if err != nil {
		return lr, retryNone, err
	}
	defer stopStubs()

	// 단계마다 서버와 부품을 새로 띄운다. 앞 단계의 상태가 다음 단계에 남지 않는다.
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		st.removeAll(cctx)
	}()
	if len(m.Parts) > 0 {
		began := time.Now()
		if err := st.startParts(ctx); err != nil {
			return lr, retryNone, err
		}
		fmt.Fprintf(out, "  부품 시작: 준비됨 (%.1f초)\n", time.Since(began).Seconds())
	}
	if err := st.startApps(ctx); err != nil {
		return lr, retryNone, err
	}
	took, fail, err := st.waitHealthy(ctx)
	if err != nil {
		return lr, retryNone, err
	}
	lr.StartupMs = took.Milliseconds()
	if fail != nil {
		fmt.Fprintln(out, "  서버 시작: 준비되지 않음")
		lr.Verdict, lr.Reasons = VerdictFailed, []string{fail.reason}
		printVerdict(out, lr, fail.logs)
		return lr, retryNone, nil
	}
	fmt.Fprintf(out, "  서버 시작: 준비됨 (%.1f초)\n", took.Seconds())

	timeout := time.Duration(m.RequestTimeoutMs) * time.Millisecond
	hc, pool := newHTTPClient(m.MaxInFlight, timeout)
	defer hc.CloseIdleConnections()
	defer pool.close()
	targets := st.targets()
	env := &liveEnv{st: st, hc: hc, timeout: timeout}
	watch := watchClock()
	defer watch.stop()

	if err := run.Setup(ctx, env); err != nil {
		if ctx.Err() != nil {
			return lr, retryNone, ctx.Err()
		}
		lr.Verdict, lr.Reasons = VerdictFailed, []string{"부하를 넣기 전 준비 요청에 서버가 설계서대로 답하지 않았습니다: " + err.Error()}
		printVerdict(out, lr, "")
		return lr, retryNone, nil
	}

	plan := loadPlan{rate: lv.Rate, timeout: timeout, maxInFlight: m.MaxInFlight, targets: targets}
	if lv.WarmupSec > 0 {
		fmt.Fprintf(out, "  준비 구간: %d초 (결과에 넣지 않음)\n", lv.WarmupSec)
		warm := plan
		warm.duration, warm.next = time.Duration(lv.WarmupSec)*time.Second, run.Warmup
		runLoad(ctx, hc, warm)
		if ctx.Err() != nil {
			return lr, retryNone, ctx.Err()
		}
		// 준비 구간에서 이미 꺼진 서버에는 부하를 더 넣지 않는다.
		if f := st.stopped(ctx, "준비 구간에서"); f != nil {
			lr.Verdict, lr.Reasons = VerdictFailed, []string{f.reason}
			printVerdict(out, lr, f.logs)
			return lr, retryNone, nil
		}
	}
	if lv.Burst > 0 {
		// 몰리는 구간의 요청이 쓸 연결을 미리 맺어 둔다.
		pool.preconnect(ctx, st.addrs(), (lv.Burst+len(targets)-1)/len(targets))
		if ctx.Err() != nil {
			return lr, retryNone, ctx.Err()
		}
	}
	plan.burst = lv.Burst
	if pairer, ok := run.(problem.Pairer); ok {
		plan.together = pairer.Together
	}
	plan.duration, plan.next, plan.classify = time.Duration(lv.DurationSec)*time.Second, run.Next, run.Classify
	if tracker, ok := run.(problem.Tracker); ok {
		plan.missed = tracker.Missed
	}
	mt := startMeter(ctx, st.dc, st.containerIDs())
	// 여기서부터의 시각이 문제가 보는 모든 응답의 기준이다.
	plan.start = time.Now()
	env.base = plan.start
	if clocked, ok := run.(problem.Clocked); ok {
		clocked.Started(plan.start)
	}
	// 미리 맺어 둔 연결은 몰리는 구간의 것이다. 그 구간이 지나고도 남은 것은 닫는다. 쓰지 않고 두면 서버가 먼저 끊거나
	// (오래 조용한 연결), 서버를 껐다 켠 뒤에는 죽은 연결이 되어, 나중에 그 연결을 집어 든 요청이 서버 탓이 아닌 실패를 한다.
	spare := time.AfterFunc(spareConnLife, pool.close)
	o := runLoad(ctx, hc, plan)
	spare.Stop()
	pool.close()
	uses := mt.finish()
	if ctx.Err() != nil {
		return lr, retryNone, ctx.Err()
	}
	lr.Resources = levelResources(len(st.apps), st.partNames(), uses)
	seconds := lv.DurationSec
	if lv.Burst > 0 {
		seconds++ // 몰리는 구간만큼 전체가 길어진다
	}
	stats := computeStats(o, seconds)
	fillStats(&lr, stats)
	fmt.Fprintf(out, "  부하: %s건 보냄\n", comma(stats.planned-stats.shed))

	found := map[string]*ruleHits{}
	for rule, h := range o.violations {
		found[rule] = h
	}
	// 부하를 받는 중에 서버가 꺼졌는지는 상태 확인보다 먼저 본다. 상태 확인이 서버를 껐다 켜는 문제에서는
	// 꺼졌던 서버가 다시 떠서 그 흔적이 사라진다. 꺼진 서버에는 상태를 물어도 답이 없으니 확인은 건너뛴다.
	crash := st.stopped(ctx, "부하를 받는 중에")
	var violations []problem.Violation
	if crash == nil {
		verifyBegan := time.Now()
		violations = run.Verify(ctx, env)
		if took := time.Since(verifyBegan); took >= time.Second {
			fmt.Fprintf(out, "  상태 확인: %.1f초\n", took.Seconds())
		}
		// 서버를 껐다 켜는 일이 Docker 쪽에서 실패했다면 서버의 잘못이 아니다. 그때 문제가 적은 위반은 쓰지 않고,
		// 이 단계를 판정하지 않은 채 채점을 멈춘다.
		if err := env.infraErr(); err != nil && ctx.Err() == nil {
			return lr, retryNone, fmt.Errorf("%d단계의 상태를 확인하다가 채점기가 서버를 껐다 켜지 못했습니다. 서버가 아니라 Docker 쪽의 오류라 판정하지 않습니다: %w", lv.Level, err)
		}
	}
	var unverified, hostFaults []string
	for _, v := range violations {
		if v.HostFault {
			hostFaults = append(hostFaults, v.Evidence)
			continue
		}
		if v.Rule == "" {
			unverified = append(unverified, v.Evidence)
			continue
		}
		h := found[v.Rule]
		if h == nil {
			h = &ruleHits{}
			found[v.Rule] = h
		}
		h.count++
		if len(h.evidence) < maxEvidencePerRule {
			h.evidence = append(h.evidence, v.Evidence)
		}
	}
	if ctx.Err() != nil {
		return lr, retryNone, ctx.Err()
	}
	lr.Violations = ruleViolations(m, found)
	if jump := watch.stop(); jump > clockJump && len(lr.Violations) > 0 {
		hostFaults = append(hostFaults, fmt.Sprintf("채점하는 동안 PC 의 시계가 %.2f초 바뀌었습니다", jump.Seconds()))
	}

	if crash == nil {
		crash = st.stopped(ctx, "부하가 끝난 뒤 상태를 확인하는 중에")
	}
	if crash != nil {
		lr.Reasons = append(lr.Reasons, crash.reason)
	} else if len(unverified) > 0 && len(hostFaults) == 0 {
		// 서버가 꺼진 것이 아닌데도 규칙을 지켰는지 확인하지 못했다. 알 수 없으므로 통과시키지 않는다.
		lr.Reasons = append(lr.Reasons, unverifiedReason(unverified))
	}
	var again retry
	lr.Verdict, lr.Reasons, again = decide(lv, stats, lr.Violations, lr.Reasons, hostFaults)

	// 무효일 때는 채점기가 늦게 보내고 늦게 받은 것이라, 잰 값이 서버의 성능을 말해 주지 않는다.
	if lr.Verdict != VerdictInvalid {
		fmt.Fprintf(out, "  성공률 %s%% (기준 %s%% 이상)\n", pct(stats.successRate), pct(lv.MinSuccessRate))
		fmt.Fprintf(out, "  응답 시간 p99 %sms (기준 %dms 이하) · p90 %sms · p50 %sms\n",
			fmtMs(stats.p99), lv.MaxP99Ms, fmtMs(stats.p90), fmtMs(stats.p50))
	}
	printResources(out, st.applied, lr.Resources)
	logs := ""
	if crash != nil {
		logs = crash.logs
	}
	printVerdict(out, lr, logs)
	return lr, again, nil
}

// LoadText 는 단계의 부하를 한 줄로 적는다.
func LoadText(lv problem.Level) string {
	if lv.Burst > 0 {
		return fmt.Sprintf("처음 %s초 동안 %s건, 이어서 초당 %s건 × %d초",
			trimFloat(BurstWindow.Seconds()), comma(lv.Burst), comma(lv.Rate), lv.DurationSec)
	}
	return fmt.Sprintf("초당 %s건 × %d초", comma(lv.Rate), lv.DurationSec)
}

func ruleViolations(m problem.Meta, found map[string]*ruleHits) []RuleViolation {
	out := []RuleViolation{}
	for rule, h := range found {
		out = append(out, RuleViolation{Rule: rule, Text: m.RuleText(rule), Count: h.count, Evidence: h.evidence})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Rule < out[j].Rule })
	return out
}

// unverifiedReason 은 문제가 "확인하지 못함"(규칙 번호 없이)으로 넘긴 것들을 이유 한 줄로 적는다.
//
// 문제는 두 가지를 넘긴다. 답이 없던 확인 요청은 "GET /accounts/a-000123" 처럼 요청으로 적고,
// 그 밖의 경우(서버가 다시 준비되지 않았다, 시간 안에 끝나지 않았다)는 무슨 일이 있었는지를 문장으로 적는다.
// 문장이 있으면 그 문장을 그대로 앞에 둔다. 답은 했는데 확인을 못 한 경우를 "서버가 답하지 않아"라고 적지 않기 위해서다.
func unverifiedReason(list []string) string {
	isRequest := func(s string) bool {
		for _, head := range []string{"GET ", "POST ", "PUT ", "DELETE ", "PATCH ", "/"} {
			if strings.HasPrefix(s, head) {
				return true
			}
		}
		return false
	}
	var requests []string
	said := ""
	for _, s := range list {
		switch {
		case isRequest(s):
			requests = append(requests, s)
		case said == "":
			said = s
		}
	}
	unanswered := ""
	if len(requests) > 0 {
		unanswered = fmt.Sprintf("부하가 끝난 뒤 상태를 확인하는 요청 %s건에 서버가 답하지 않아, 규칙을 지켰는지 확인하지 못했습니다(예: %s)",
			comma(len(requests)), requests[0])
	}
	switch {
	case said == "":
		return unanswered
	case unanswered == "":
		return "부하가 끝난 뒤 규칙을 지켰는지 확인하지 못했습니다: " + said
	}
	return "부하가 끝난 뒤 규칙을 지켰는지 확인하지 못했습니다: " + said + ". " + unanswered
}

// decide 는 단계의 통과 여부와 이유, 그리고 다시 재 볼 이유를 정한다. crashes 는 서버가 꺼졌을 때의 이유이고,
// hostFaults 는 채점한 PC 에 생긴 일 때문에 판정할 수 없는 이유다(problem.Violation 의 HostFault).
//
// 서버 종료는 채점기나 PC 의 상태와 상관없이 실패이고, 다시 재지 않는다.
// 그 밖의 경우에는 먼저 채점기가 부하를 제때 만들었는지 보고, 만들지 못했으면 판정하지 않는다. 규칙 위반으로 보이는
// 것이 있어도 같다: 시각으로 따지는 규칙(몇 초 안에, 1초에 몇 번)은 채점기가 멈칫하면 채점기가 잰 시각이 어긋나서
// 맞는 서버가 어긴 것처럼 보일 수 있다. 정말 어긴 서버라면 다시 쟀을 때도 어긴다.
// 채점기가 제때 보냈는데 규칙을 어겼다면 실패이고, 다시 재지 않는다.
func decide(lv problem.Level, st levelStats, violations []RuleViolation, crashes, hostFaults []string) (string, []string, retry) {
	reasons := []string{}
	for _, v := range violations {
		reasons = append(reasons, fmt.Sprintf("규칙 %s 위반 %s건: %s", v.Rule, comma(v.Count), v.Text))
	}
	if len(crashes) > 0 {
		return VerdictFailed, append(reasons, crashes...), retryNone
	}
	var invalid []string
	if st.lagP99 > maxLagP99 {
		invalid = append(invalid, fmt.Sprintf(
			"채점기가 요청을 제때 보내지 못해 이 단계는 판정하지 않습니다(보내기 지연 p99 %sms, 허용 %dms)",
			fmtMs(st.lagP99), maxLagP99.Milliseconds()))
	}
	for _, f := range hostFaults {
		invalid = append(invalid, "서버와 상관없는 일이 생겨 이 단계는 판정하지 않습니다: "+f)
	}
	if len(invalid) > 0 {
		if len(violations) > 0 {
			seen := make([]string, len(violations))
			for i, v := range violations {
				seen[i] = fmt.Sprintf("%s %s건", v.Rule, comma(v.Count))
			}
			why := "채점기가 늦은 단계에서는"
			if len(hostFaults) > 0 {
				why = "이런 단계에서는"
			}
			invalid = append(invalid, fmt.Sprintf(
				"규칙 위반으로 보이는 응답이 있었지만(%s), %s 시각이 어긋나 생긴 것일 수 있어 판정에 쓰지 않습니다",
				strings.Join(seen, ", "), why))
		}
		return VerdictInvalid, invalid, retryInvalid
	}
	if len(reasons) > 0 {
		return VerdictFailed, reasons, retryNone
	}
	if st.successRate < lv.MinSuccessRate {
		reasons = append(reasons, fmt.Sprintf("성공률 %s%% (기준 %s%% 이상). 실패 %s건: %s",
			pct(st.successRate), pct(lv.MinSuccessRate), comma(st.planned-st.ok), failureBreakdown(st)))
	}
	limit := time.Duration(lv.MaxP99Ms) * time.Millisecond
	if st.p99 > limit {
		reasons = append(reasons, fmt.Sprintf("p99 응답 시간 %sms (기준 %dms 이하)", fmtMs(st.p99), lv.MaxP99Ms))
	}
	if len(reasons) == 0 {
		return VerdictPassed, reasons, retryNone
	}

	// 어디가 느렸는지를 이유에 덧붙이고, 다시 재 볼 만한지 정한다.
	steady, total, firstSlow := steadySeconds(lv, st)
	mostlySteady := total > 0 && float64(steady) >= steadyShare*float64(total)
	burstSlow := lv.Burst > 0 && firstSlow
	switch {
	case mostlySteady && burstSlow:
		// 요청이 몰리는 구간이 느린 것은 서버가 그 요청을 처리한 결과다. 잠깐 느려진 것으로 보지 않는다.
		reasons = append(reasons, fmt.Sprintf("%d초 가운데 요청이 몰린 처음 1초를 포함한 %d초가 느렸고, 나머지 %d초는 기준을 지켰습니다", total, total-steady, steady))
	case mostlySteady:
		reasons = append(reasons, fmt.Sprintf("%d초 가운데 %d초는 기준을 지켰고 %d초가 느렸습니다", total, steady, total-steady))
		return VerdictFailed, reasons, retryTransient
	}
	if float64(st.p99) <= marginP99*float64(limit) && st.successRate >= lv.MinSuccessRate-marginSuccess {
		return VerdictFailed, reasons, retryMarginal
	}
	return VerdictFailed, reasons, retryNone
}

// steadySeconds 는 1초 단위로 나눴을 때 성공률과 p99 기준을 둘 다 지킨 초가 몇 개인지 센다.
// firstSlow 는 첫 1초가 기준을 넘겼는지다. 몰리는 구간이 있는 단계에서는 그 구간이 첫 1초에 들어 있다.
func steadySeconds(lv problem.Level, st levelStats) (steady, total int, firstSlow bool) {
	limit := time.Duration(lv.MaxP99Ms) * time.Millisecond
	for _, t := range st.timeline {
		if t.planned == 0 {
			continue
		}
		total++
		if float64(t.ok)/float64(t.planned) >= lv.MinSuccessRate && t.p99 <= limit {
			steady++
		} else if t.second == 0 {
			firstSlow = true
		}
	}
	return steady, total, firstSlow
}

func failureBreakdown(st levelStats) string {
	var parts []string
	add := func(n int, label string) {
		if n > 0 {
			parts = append(parts, fmt.Sprintf("%s %s건", label, comma(n)))
		}
	}
	add(st.timeouts, "시간 초과")
	add(st.connErrors, "연결 실패")
	add(st.serverErrors, "서버 오류(5xx)")
	add(st.shed, "응답이 밀려 보내지 못함")
	add(st.otherErrors, "기타")
	add(st.planned-st.handled, "채점 중단")
	return strings.Join(parts, ", ")
}

func printVerdict(out io.Writer, lr LevelResult, logs string) {
	switch lr.Verdict {
	case VerdictPassed:
		fmt.Fprintln(out, "  → 통과")
		return
	case VerdictInvalid:
		fmt.Fprintln(out, "  → 무효")
	default:
		fmt.Fprintln(out, "  → 실패")
	}
	for _, r := range lr.Reasons {
		fmt.Fprintf(out, "    - %s\n", r)
	}
	for _, v := range lr.Violations {
		for _, e := range v.Evidence {
			fmt.Fprintf(out, "      %s 근거: %s\n", v.Rule, e)
		}
	}
	if logs != "" {
		fmt.Fprintln(out, "    서버 로그의 마지막 부분:")
		for _, line := range strings.Split(logs, "\n") {
			fmt.Fprintf(out, "      | %s\n", line)
		}
	}
}

func resolveImage(ctx context.Context, dc *docker.Client, ref string, out io.Writer) (docker.Image, error) {
	img, err := dc.ImageInspect(ctx, ref)
	if err == nil {
		return img, nil
	}
	if !docker.IsNotFound(err) {
		return img, err
	}
	fmt.Fprintf(out, "이미지 %s 가 이 PC 에 없어 내려받습니다.\n", ref)
	if perr := dc.ImagePull(ctx, ref); perr != nil {
		if ctx.Err() != nil {
			return img, ctx.Err()
		}
		return img, fmt.Errorf("이미지 %q 를 찾지 못했습니다. docker build -t %s <서버 폴더> 로 먼저 만들어 주세요 (%v)", ref, ref, perr)
	}
	return dc.ImageInspect(ctx, ref)
}

func randomID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func randomSeed() uint64 {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	// 결과 파일을 읽는 쪽(자바스크립트 등)에서 정밀도를 잃지 않도록 53비트 안에서 뽑는다.
	if s := binary.LittleEndian.Uint64(b) >> 11; s != 0 {
		return s
	}
	return 1
}

func nonNil(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

func shortID(id string) string {
	id = strings.TrimPrefix(id, "sha256:")
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func normArch(a string) string {
	switch a {
	case "aarch64", "arm64":
		return "arm64"
	case "x86_64", "amd64":
		return "amd64"
	}
	return a
}

// pct 는 비율을 백분율로 적는다. 반올림하면 99.996% 가 100% 로 보여 기준을 넘은 것처럼 읽히므로 버린다.
func pct(r float64) string {
	v := math.Floor(r*10000+1e-9) / 100
	return trimFloat(v)
}

func fmtMs(d time.Duration) string {
	return fmt.Sprintf("%.1f", float64(d)/float64(time.Millisecond))
}

// cpuText 는 CPU 제한을 적는다. 보정으로 줄였으면 문제의 값과 건 값을 함께 적는다: "1개 → 0.77개".
func cpuText(cpus, factor float64) string {
	if factor < 1 {
		return fmt.Sprintf("%s개 → %s개", trimFloat(cpus), trimFloat(cpus*factor))
	}
	return trimFloat(cpus) + "개"
}

func trimFloat(v float64) string {
	s := fmt.Sprintf("%.2f", v)
	s = strings.TrimRight(s, "0")
	return strings.TrimRight(s, ".")
}

func comma(n int) string {
	s := fmt.Sprintf("%d", n)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var b strings.Builder
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

// IsInterrupted 는 Run 의 오류가 사용자가 채점을 멈춰서 생긴 것인지 알려 준다.
func IsInterrupted(err error) bool {
	return errors.Is(err, context.Canceled)
}
