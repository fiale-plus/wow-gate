package adapter

import (
	"bufio"
	"context"
	"os/exec"
	"strings"
	"testing"
)

func TestURLs(t *testing.T) {
	u := ExtractURLs("https://github.com/a/b/pull/1., https://github.com/a/b/pull/1 https://app.circleci.com/pipelines/x/2")
	if len(u) != 2 || u[0].Kind != "pr_url" || u[1].Kind != "ci_url" {
		t.Fatalf("%+v", u)
	}
}
func TestQuota(t *testing.T) {
	if !IsQuotaText("RESOURCE_EXHAUSTED") || !IsQuotaText("429") || IsQuotaText("fine") {
		t.Fatal("quota detection")
	}
}
func TestRegistry(t *testing.T) {
	r := DefaultRegistry()
	if _, ok := r.Get("mock"); !ok || len(r.Names()) != 1 || len(r.All()) != 1 {
		t.Fatal("registry")
	}
}
func TestMockAPI(t *testing.T) {
	m := NewMockAdapter()
	x, e := m.InitMessages(JobSpec{Prompt: "hi"})
	if e != nil || len(x) != 1 {
		t.Fatal(e)
	}
	if _, e = m.SteerMessage("", "x"); e != nil {
		t.Fatal(e)
	}
	if _, e = m.SteerMessage("bad", "x"); e == nil {
		t.Fatal("expected mode error")
	}
	b, _ := m.AbortMessage()
	if string(b) != `{"type":"abort"}` {
		t.Fatal(string(b))
	}
	ev, e := m.ParseLine([]byte(`{"type":"quota","text":"rate limit","retry_after":60}`))
	if e != nil || !ev[0].IsQuotaError || ev[0].QuotaRetryAfterSec != 60 {
		t.Fatalf("%+v %v", ev, e)
	}
}
func runMock(t *testing.T, prompt string, interact bool) (int, string) {
	t.Helper()
	m := NewMockAdapter()
	bin, args, env := m.BuildCommand(JobSpec{JobID: "x", Prompt: prompt})
	cmd := exec.CommandContext(context.Background(), bin, args...)
	cmd.Env = append(cmd.Environ(), env...)
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(prompt, "WAIT_STEER") {
		in.Write([]byte("{}\n"))
		sc := bufio.NewScanner(out)
		var output strings.Builder
		sc.Scan()
		output.WriteString(sc.Text())
		sc.Scan()
		output.WriteString(sc.Text())
		in.Write([]byte(`{"type":"steer"}` + "\n"))
		for sc.Scan() {
			output.WriteString(sc.Text())
		}
		err := cmd.Wait()
		code := 0
		if err != nil {
			if x, ok := err.(*exec.ExitError); ok {
				code = x.ExitCode()
			}
		}
		return code, output.String()
	}
	in.Write([]byte("{}\n"))
	in.Close()
	sc := bufio.NewScanner(out)
	var output strings.Builder
	for sc.Scan() {
		output.WriteString(sc.Text())
	}
	err := cmd.Wait()
	code := 0
	if err != nil {
		if x, ok := err.(*exec.ExitError); ok {
			code = x.ExitCode()
		}
	}
	return code, output.String()
}
func TestMockProcess(t *testing.T) {
	for _, tc := range []struct {
		p    string
		code int
		want string
	}{{"hello", 0, "mock completed"}, {"MOCK_WAIT_STEER MOCK_EXIT_ON_STEER", 0, "steered"}, {"MOCK_FAIL:2", 2, "mock failure"}, {"MOCK_QUOTA", 1, "429"}} {
		c, o := runMock(t, tc.p, strings.Contains(tc.p, "WAIT_STEER"))
		if c != tc.code || !strings.Contains(o, tc.want) {
			t.Fatalf("%q: code=%d output=%q", tc.p, c, o)
		}
	}
}
