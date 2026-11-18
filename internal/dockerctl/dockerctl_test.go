package dockerctl

import (
	"context"
	"os/exec"
	"testing"
	"time"
)

// With no Docker engine behind DOCKER_HOST the client is still created
// (connections are lazy), and calls fail with an error instead of hanging.
func TestNewWithUnreachableEngine(t *testing.T) {
	t.Setenv("DOCKER_HOST", "tcp://127.0.0.1:1")
	c, err := New()
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Engine(ctx); err == nil {
		t.Error("Engine() against an unreachable engine returned nil error")
	}
	if err := c.CreateNetwork(ctx, "x"); err == nil {
		t.Error("CreateNetwork() against an unreachable engine returned nil error")
	}
}

func TestCreateMachineNeedsANetwork(t *testing.T) {
	t.Setenv("DOCKER_HOST", "tcp://127.0.0.1:1")
	c, err := New()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.CreateMachine(context.Background(), MachineSpec{Name: "m", Image: "alpine"}); err == nil {
		t.Fatal("CreateMachine() without networks returned nil error")
	}
}

// shellQuote must hand any argument to `sh -c` unchanged: no word splitting,
// no expansion, quotes survive.
func TestShellQuoteRoundTripsThroughSh(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("no sh")
	}
	for _, in := range []string{
		"plain",
		"with space",
		"it's",
		"",
		"$(touch /tmp/should-not-exist)",
		"`id`",
		"a;b&&c|d",
		"--seed-contacts=a:7000,b:7000",
		"newline\nand tab\t",
		`back\slash "double"`,
	} {
		out, err := exec.Command("sh", "-c", "printf %s "+shellQuote(in)).Output()
		if err != nil {
			t.Fatalf("sh error for %q: %v", in, err)
		}
		if string(out) != in {
			t.Errorf("shellQuote(%q) round-tripped to %q", in, out)
		}
	}
}
