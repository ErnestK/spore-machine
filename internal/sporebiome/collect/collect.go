// Package collect runs one Chronicle collection for sporebiome: a container
// of its own, one pull from one live node, the files go into the run's
// directory, the container is removed.
package collect

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"

	"sporemachine/internal/dockerctl"
)

const (
	// Timeout is the budget of one collection, from creating the container to
	// the files on disk.
	Timeout = 10 * time.Second
	// NodeTimeout is how long Chronicle waits for one node's first answer
	// before the biome tries the next node.
	NodeTimeout = 2 * time.Second

	workdir = "/chronicle"
	// Extra time to fetch chronicle.log after a failed collection, so the
	// reason is visible next to error.txt.
	logGrace = 5 * time.Second
)

// Files taken out of the Chronicle container after a successful collection.
var Files = []string{"chronicle.db", "sporeprint.csv", "metrics.csv", "chronicle.log"}

// OptionalFiles are taken when present: gaps.txt exists only when some
// journal seq numbers are missing.
var OptionalFiles = []string{"gaps.txt"}

// Docker is what a collection needs from dockerctl.
type Docker interface {
	CreateMachine(ctx context.Context, spec dockerctl.MachineSpec) error
	CopyFile(ctx context.Context, machine, dir, name string, mode int64, data []byte) error
	Exec(ctx context.Context, machine, workdir string, cmd []string) error
	ReadFile(ctx context.Context, machine, path string) ([]byte, error)
	RemoveMachine(ctx context.Context, name string) error
}

type Collector struct {
	Timeout     time.Duration // 0 = Timeout
	NodeTimeout time.Duration // 0 = NodeTimeout

	Docker   Docker
	Image    string
	Networks []string // the common network and every zone network, so a cut does not cut Chronicle
	Binary   []byte   // the Chronicle binary built for the containers (Linux)
	NodePort int
	RunDir   string // <results>/<start>_<scenario>/

	// Base64 metrics encryption key pair, written into chronicle-settings.yaml.
	MetricsPublicKey  string
	MetricsPrivateKey string
}

// Label names a collection after its moment in the scenario, e.g. 08m00s.
func Label(at time.Duration) string {
	at = at.Round(time.Second)
	return fmt.Sprintf("%02dm%02ds", int(at/time.Minute), int(at%time.Minute/time.Second))
}

// Collect runs one collection into RunDir/label/, trying nodes (machine
// names) in the given order until one answers. On failure the error is also
// written to error.txt in that directory.
func (c *Collector) Collect(ctx context.Context, label string, nodes []string) error {
	out := filepath.Join(c.RunDir, label)
	if err := os.Mkdir(out, 0o755); err != nil {
		return fmt.Errorf("collect %s: %w", label, err)
	}
	err := c.collect(ctx, label, out, nodes)
	if err != nil {
		err = fmt.Errorf("collect %s: %w", label, err)
		if werr := os.WriteFile(filepath.Join(out, "error.txt"), []byte(err.Error()+"\n"), 0o644); werr != nil {
			log.Printf("sporebiome: %v", werr)
		}
	}
	log.Printf("sporebiome: run data: %s", c.RunDir)
	return err
}

func (c *Collector) collect(parent context.Context, label, out string, nodes []string) (err error) {
	if len(nodes) == 0 {
		return errors.New("no live machine with a node to ask")
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = Timeout
	}
	nodeTimeout := c.NodeTimeout
	if nodeTimeout <= 0 {
		nodeTimeout = NodeTimeout
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	name := "chronicle-" + label
	err = c.Docker.CreateMachine(ctx, dockerctl.MachineSpec{Name: name, Image: c.Image, Networks: c.Networks})
	// A name in use is somebody else's container: never touch it.
	if err == nil || !cerrdefs.IsConflict(err) {
		defer func() {
			rctx, rcancel := context.WithTimeout(context.WithoutCancel(parent), time.Minute)
			defer rcancel()
			if rerr := c.Docker.RemoveMachine(rctx, name); rerr != nil {
				log.Printf("sporebiome: %v", rerr)
			}
		}()
	}
	if err != nil {
		return err
	}
	if err := c.Docker.CopyFile(ctx, name, strings.TrimPrefix(workdir, "/"), "chronicle", 0o755, c.Binary); err != nil {
		return err
	}

	var tried []string
	for _, node := range nodes {
		if ctx.Err() != nil {
			break
		}
		tried = append(tried, node)
		if err := c.Docker.CopyFile(ctx, name, strings.TrimPrefix(workdir, "/"), "chronicle-settings.yaml", 0o600, c.settings(node)); err != nil {
			return err
		}
		script := fmt.Sprintf("exec ./chronicle collect --contact-timeout %s >> chronicle.log 2>&1", nodeTimeout)
		if err = c.Docker.Exec(ctx, name, workdir, []string{"sh", "-c", script}); err == nil {
			if err := c.fetch(ctx, name, out, Files); err != nil {
				return err
			}
			for _, f := range OptionalFiles {
				_ = c.fetch(ctx, name, out, []string{f})
			}
			return nil
		}
	}
	// Best effort: the log tells why the nodes did not answer.
	lctx, lcancel := context.WithTimeout(context.WithoutCancel(parent), logGrace)
	defer lcancel()
	_ = c.fetch(lctx, name, out, []string{"chronicle.log"})
	if ctx.Err() != nil {
		return fmt.Errorf("did not finish within %s (asked %v)", timeout, tried)
	}
	return fmt.Errorf("no node answered (asked %v): %w", tried, err)
}

func (c *Collector) settings(node string) []byte {
	return fmt.Appendf(nil, "metrics_encryption_public_key: %q\nmetrics_encryption_private_key: %q\nnode_address: %q\n",
		c.MetricsPublicKey, c.MetricsPrivateKey, fmt.Sprintf("%s:%d", node, c.NodePort))
}

func (c *Collector) fetch(ctx context.Context, name, out string, files []string) error {
	for _, f := range files {
		data, err := c.Docker.ReadFile(ctx, name, workdir+"/"+f)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(out, f), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}
