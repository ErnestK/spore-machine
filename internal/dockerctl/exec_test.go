package dockerctl

import (
	"context"
	"testing"
	"time"
)

// Against an unreachable engine the new calls fail with an error instead of
// hanging.
func TestNewCallsFailWithUnreachableEngine(t *testing.T) {
	t.Setenv("DOCKER_HOST", "tcp://127.0.0.1:1")
	c, err := New()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.StopMachine(ctx, "m"); err == nil {
		t.Error("StopMachine() returned nil error")
	}
	if err := c.Exec(ctx, "m", "/", []string{"true"}); err == nil {
		t.Error("Exec() returned nil error")
	}
	if _, err := c.ReadFile(ctx, "m", "/x"); err == nil {
		t.Error("ReadFile() returned nil error")
	}
}
