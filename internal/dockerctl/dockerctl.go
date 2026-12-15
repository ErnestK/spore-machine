// Package dockerctl is a thin wrapper over the Docker Engine SDK. It makes no
// decisions: sporebiome uses it to build and cut the machines, norn and
// primogenitor use it to install a node into a machine.
package dockerctl

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
)

// MachineSpec describes one machine container.
type MachineSpec struct {
	Name        string
	Image       string
	CPUs        float64  // CPU limit, 0 = unlimited
	MemoryBytes int64    // memory limit, 0 = unlimited
	Networks    []string // the first one is the primary, the rest are connected after start
	MountSocket bool     // mount the Docker socket so norn can install nodes
}

// Client talks to one Docker Engine.
type Client struct {
	cli *client.Client
}

// New connects to the engine named by DOCKER_HOST, or to the default socket
// when it is unset. The docker CLI "context" is not read.
func New() (*Client, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("dockerctl: connect: %w", err)
	}
	return &Client{cli: cli}, nil
}

func (c *Client) Close() error { return c.cli.Close() }

// Engine returns a short description of the engine for the biome's log.
func (c *Client) Engine(ctx context.Context) (string, error) {
	info, err := c.cli.Info(ctx)
	if err != nil {
		return "", fmt.Errorf("dockerctl: engine info: %w", err)
	}
	return fmt.Sprintf("%s at %s (server %s)", info.OperatingSystem, c.cli.DaemonHost(), info.ServerVersion), nil
}

// EnsureImage pulls the image when it is not present locally.
func (c *Client) EnsureImage(ctx context.Context, ref string) error {
	if _, err := c.cli.ImageInspect(ctx, ref); err == nil {
		return nil
	}
	rc, err := c.cli.ImagePull(ctx, ref, image.PullOptions{})
	if err != nil {
		return fmt.Errorf("dockerctl: pull %s: %w", ref, err)
	}
	defer rc.Close()
	_, err = io.Copy(io.Discard, rc)
	return err
}

func (c *Client) CreateNetwork(ctx context.Context, name string) error {
	if _, err := c.cli.NetworkCreate(ctx, name, network.CreateOptions{Driver: "bridge"}); err != nil {
		return fmt.Errorf("dockerctl: create network %s: %w", name, err)
	}
	return nil
}

func (c *Client) RemoveNetwork(ctx context.Context, name string) error {
	if err := c.cli.NetworkRemove(ctx, name); err != nil && !cerrdefs.IsNotFound(err) {
		return fmt.Errorf("dockerctl: remove network %s: %w", name, err)
	}
	return nil
}

// CreateMachine creates a container, starts it and connects it to its networks.
// The container holds itself alive with a base process and does nothing else.
func (c *Client) CreateMachine(ctx context.Context, spec MachineSpec) error {
	if len(spec.Networks) == 0 {
		return errors.New("dockerctl: machine needs at least one network")
	}
	hostCfg := &container.HostConfig{
		NetworkMode: container.NetworkMode(spec.Networks[0]),
		// Lets a norn reach the biome on the host by name on a Linux engine too;
		// Docker Desktop and OrbStack resolve the name by themselves.
		ExtraHosts: []string{"host.docker.internal:host-gateway"},
		Resources: container.Resources{
			NanoCPUs: int64(spec.CPUs * 1e9),
			Memory:   spec.MemoryBytes,
		},
	}
	if spec.MountSocket {
		hostCfg.Binds = []string{"/var/run/docker.sock:/var/run/docker.sock"}
	}
	cfg := &container.Config{
		Image:      spec.Image,
		Cmd:        []string{"tail", "-f", "/dev/null"},
		Hostname:   spec.Name,
		Entrypoint: []string{},
	}
	if _, err := c.cli.ContainerCreate(ctx, cfg, hostCfg, nil, nil, spec.Name); err != nil {
		return fmt.Errorf("dockerctl: create %s: %w", spec.Name, err)
	}
	if err := c.cli.ContainerStart(ctx, spec.Name, container.StartOptions{}); err != nil {
		return fmt.Errorf("dockerctl: start %s: %w", spec.Name, err)
	}
	for _, n := range spec.Networks[1:] {
		if err := c.Connect(ctx, n, spec.Name); err != nil {
			return err
		}
	}
	return nil
}

// StopMachine kills the container at once with SIGKILL: a stopped machine
// models a machine that dies, not one that shuts down cleanly. Its data is
// not removed.
func (c *Client) StopMachine(ctx context.Context, name string) error {
	if err := c.cli.ContainerKill(ctx, name, "KILL"); err != nil {
		return fmt.Errorf("dockerctl: kill %s: %w", name, err)
	}
	return nil
}

func (c *Client) RemoveMachine(ctx context.Context, name string) error {
	err := c.cli.ContainerRemove(ctx, name, container.RemoveOptions{Force: true})
	if err != nil && !cerrdefs.IsNotFound(err) {
		return fmt.Errorf("dockerctl: remove %s: %w", name, err)
	}
	return nil
}

func (c *Client) Connect(ctx context.Context, netName, machine string) error {
	if err := c.cli.NetworkConnect(ctx, netName, machine, nil); err != nil {
		return fmt.Errorf("dockerctl: connect %s to %s: %w", machine, netName, err)
	}
	return nil
}

func (c *Client) Disconnect(ctx context.Context, netName, machine string) error {
	if err := c.cli.NetworkDisconnect(ctx, netName, machine, true); err != nil {
		return fmt.Errorf("dockerctl: disconnect %s from %s: %w", machine, netName, err)
	}
	return nil
}

// File is one regular file to copy into a machine.
type File struct {
	Name string
	Mode int64
	Data []byte
}

// CopyFile writes one file with the given mode into dir inside the machine.
// dir has no leading slash: the archive is unpacked at "/", and the daemon's
// untar creates the missing parent directories.
func (c *Client) CopyFile(ctx context.Context, machine, dir, name string, mode int64, data []byte) error {
	return c.CopyFiles(ctx, machine, dir, []File{{Name: name, Mode: mode, Data: data}})
}

// CopyFiles writes several files into dir with one tar archive.
func (c *Client) CopyFiles(ctx context.Context, machine, dir string, files []File) error {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: dir + "/", Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
		return err
	}
	for _, f := range files {
		if err := tw.WriteHeader(&tar.Header{Name: dir + "/" + f.Name, Typeflag: tar.TypeReg, Mode: f.Mode, Size: int64(len(f.Data))}); err != nil {
			return err
		}
		if _, err := tw.Write(f.Data); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	if err := c.cli.CopyToContainer(ctx, machine, "/", &buf, container.CopyToContainerOptions{}); err != nil {
		return fmt.Errorf("dockerctl: copy to %s: %w", machine, err)
	}
	return nil
}

// ExecDetached starts a command inside the machine and returns without
// waiting for it to finish.
func (c *Client) ExecDetached(ctx context.Context, machine, workdir string, cmd []string) error {
	created, err := c.cli.ContainerExecCreate(ctx, machine, container.ExecOptions{Cmd: cmd, WorkingDir: workdir, Detach: true})
	if err != nil {
		return fmt.Errorf("dockerctl: exec create in %s: %w", machine, err)
	}
	if err := c.cli.ContainerExecStart(ctx, created.ID, container.ExecStartOptions{Detach: true}); err != nil {
		return fmt.Errorf("dockerctl: exec start in %s: %w", machine, err)
	}
	// A wrong-architecture binary or a missing shell fails at once inside the
	// container; look once shortly after the start so that is not silent.
	select {
	case <-time.After(time.Second):
	case <-ctx.Done():
		return ctx.Err()
	}
	if st, err := c.cli.ContainerExecInspect(ctx, created.ID); err == nil && !st.Running && st.ExitCode != 0 {
		return fmt.Errorf("dockerctl: command in %s exited with code %d right after start (see node.log)", machine, st.ExitCode)
	}
	return nil
}

// Exec runs a command inside the machine and waits for it to finish. A
// non-zero exit code is an error. When ctx ends first the wait is abandoned;
// the command may still be running inside the container.
func (c *Client) Exec(ctx context.Context, machine, workdir string, cmd []string) error {
	created, err := c.cli.ContainerExecCreate(ctx, machine, container.ExecOptions{Cmd: cmd, WorkingDir: workdir, Detach: true})
	if err != nil {
		return fmt.Errorf("dockerctl: exec create in %s: %w", machine, err)
	}
	if err := c.cli.ContainerExecStart(ctx, created.ID, container.ExecStartOptions{Detach: true}); err != nil {
		return fmt.Errorf("dockerctl: exec start in %s: %w", machine, err)
	}
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		st, err := c.cli.ContainerExecInspect(ctx, created.ID)
		if err != nil {
			return fmt.Errorf("dockerctl: exec inspect in %s: %w", machine, err)
		}
		if !st.Running {
			if st.ExitCode != 0 {
				return fmt.Errorf("dockerctl: command in %s exited with code %d", machine, st.ExitCode)
			}
			return nil
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ReadFile returns the content of one regular file inside the machine.
func (c *Client) ReadFile(ctx context.Context, machine, path string) ([]byte, error) {
	rc, _, err := c.cli.CopyFromContainer(ctx, machine, path)
	if err != nil {
		return nil, fmt.Errorf("dockerctl: copy %s from %s: %w", path, machine, err)
	}
	defer rc.Close()
	tr := tar.NewReader(rc)
	for {
		h, err := tr.Next()
		if err != nil {
			return nil, fmt.Errorf("dockerctl: copy %s from %s: %w", path, machine, err)
		}
		if h.Typeflag == tar.TypeReg {
			return io.ReadAll(tr)
		}
	}
}

// InstallNode copies the node binary and extra files (node.key,
// parent_leaf.pb) into dir with one tar and starts it there, detached, with
// its output in dir/node.log. dir is a clean directory named after the
// child's UUID, so nothing of an earlier node can mix in.
func (c *Client) InstallNode(ctx context.Context, machine, dir string, binary []byte, extra []File, args []string) error {
	files := append([]File{{Name: "node", Mode: 0o755, Data: binary}}, extra...)
	if err := c.CopyFiles(ctx, machine, strings.TrimPrefix(dir, "/"), files); err != nil {
		return err
	}
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = shellQuote(a)
	}
	script := "exec ./node " + strings.Join(quoted, " ") + " > node.log 2>&1"
	return c.ExecDetached(ctx, machine, dir, []string{"sh", "-c", script})
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
