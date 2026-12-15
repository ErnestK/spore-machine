package main

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func buildChronicle(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "chronicle")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

func TestSubcommands(t *testing.T) {
	bin := buildChronicle(t)
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	for _, tc := range []struct {
		args []string
		want string // in the combined output
	}{
		{[]string{"run"}, "usage: chronicle <watch|collect|export-sporeprint>"},
		{[]string{"export-csv"}, "usage:"},
		{[]string{"render-video"}, "usage:"},
		{nil, "usage:"},
		// Known subcommands get as far as reading their settings.
		{[]string{"watch", "--settings", missing}, "read " + missing},
		{[]string{"collect", "--settings", missing}, "read " + missing},
		{[]string{"export-sporeprint", "--settings", missing}, "read " + missing},
	} {
		out, err := exec.Command(bin, tc.args...).CombinedOutput()
		if err == nil {
			t.Errorf("%v: exit 0, want an error", tc.args)
		}
		if !strings.Contains(string(out), tc.want) {
			t.Errorf("%v: output %q lacks %q", tc.args, out, tc.want)
		}
	}
}

func TestCollectDefaults(t *testing.T) {
	out, _ := exec.Command(buildChronicle(t), "collect", "-h").CombinedOutput()
	for _, want := range []string{"sporeprint.csv", "metrics.csv", "contact-timeout", "2s"} {
		if !strings.Contains(string(out), want) {
			t.Errorf("collect -h lacks %q:\n%s", want, out)
		}
	}
}
