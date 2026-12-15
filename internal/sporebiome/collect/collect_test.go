package collect

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"

	"sporemachine/internal/dockerctl"
)

// fakeDocker plays the Chronicle container: the node in the last settings
// file decides how "chronicle collect" ends.
type fakeDocker struct {
	mu        sync.Mutex
	calls     []string
	specs     []dockerctl.MachineSpec
	files     map[string][]byte // path inside the container -> content
	createErr error
	readErr   error
	// per node address: nil = answers, error = does not answer, "hang" = blocks until ctx
	nodes map[string]string
}

func newFake() *fakeDocker {
	return &fakeDocker{files: map[string][]byte{}, nodes: map[string]string{}}
}

func (f *fakeDocker) rec(format string, a ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf(format, a...))
}

func (f *fakeDocker) log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeDocker) CreateMachine(_ context.Context, spec dockerctl.MachineSpec) error {
	f.rec("create %s", spec.Name)
	f.mu.Lock()
	f.specs = append(f.specs, spec)
	f.mu.Unlock()
	return f.createErr
}

func (f *fakeDocker) CopyFile(_ context.Context, machine, dir, name string, _ int64, data []byte) error {
	f.rec("copy %s /%s/%s", machine, dir, name)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files["/"+dir+"/"+name] = data
	return nil
}

func (f *fakeDocker) settingsNode() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, line := range strings.Split(string(f.files[workdir+"/chronicle-settings.yaml"]), "\n") {
		if v, ok := strings.CutPrefix(line, "node_address: "); ok {
			return strings.Trim(v, `"`)
		}
	}
	return ""
}

func (f *fakeDocker) Exec(ctx context.Context, machine, _ string, cmd []string) error {
	node := f.settingsNode()
	f.rec("exec %s %s", machine, node)
	f.mu.Lock()
	f.files[workdir+"/chronicle.log"] = append(f.files[workdir+"/chronicle.log"], []byte("asked "+node+"\n")...)
	behaviour := f.nodes[node]
	f.mu.Unlock()
	switch behaviour {
	case "":
		f.mu.Lock()
		f.files[workdir+"/chronicle.db"] = []byte("db")
		f.files[workdir+"/sporeprint.csv"] = []byte("created_at_utc,node_id,parent_id,died_at_utc\n")
		f.files[workdir+"/metrics.csv"] = []byte("snapshot_at_utc,node_id\n")
		f.mu.Unlock()
		return nil
	case "hang":
		<-ctx.Done()
		return ctx.Err()
	default:
		return errors.New("exit code 1")
	}
}

func (f *fakeDocker) ReadFile(_ context.Context, machine, path string) ([]byte, error) {
	f.rec("read %s %s", machine, path)
	if f.readErr != nil {
		return nil, f.readErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.files[path]
	if !ok {
		return nil, errors.New("no such file")
	}
	return data, nil
}

func (f *fakeDocker) RemoveMachine(_ context.Context, name string) error {
	f.rec("remove %s", name)
	return nil
}

func newCollector(t *testing.T, d Docker) *Collector {
	t.Helper()
	return &Collector{
		Timeout:           time.Second,
		NodeTimeout:       200 * time.Millisecond,
		Docker:            d,
		Image:             "alpine:3.20",
		Networks:          []string{"common", "zone-a1", "zone-a2"},
		Binary:            []byte("bin"),
		NodePort:          7000,
		RunDir:            t.TempDir(),
		MetricsPublicKey:  "PUB",
		MetricsPrivateKey: "PRIVATE-METRICS-KEY",
	}
}

func readOut(t *testing.T, c *Collector, label, name string) (string, bool) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(c.RunDir, label, name))
	return string(data), err == nil
}

func TestLabel(t *testing.T) {
	for _, tc := range []struct {
		at   time.Duration
		want string
	}{
		{0, "00m00s"},
		{90 * time.Second, "01m30s"},
		{8 * time.Minute, "08m00s"},
		{75 * time.Minute, "75m00s"},
		{1500 * time.Millisecond, "00m02s"},
	} {
		if got := Label(tc.at); got != tc.want {
			t.Errorf("Label(%s) = %q, want %q", tc.at, got, tc.want)
		}
	}
}

func TestCollectFirstNodeAnswers(t *testing.T) {
	d := newFake()
	c := newCollector(t, d)
	if err := c.Collect(context.Background(), "01m30s", []string{"box-2", "box-3"}); err != nil {
		t.Fatal(err)
	}
	for _, f := range Files {
		if _, ok := readOut(t, c, "01m30s", f); !ok {
			t.Errorf("%s not taken out", f)
		}
	}
	if _, ok := readOut(t, c, "01m30s", "error.txt"); ok {
		t.Error("error.txt written on success")
	}
	calls := d.log()
	if calls[len(calls)-1] != "remove chronicle-01m30s" {
		t.Errorf("container not removed last: %v", calls)
	}
	if slices.Contains(calls, "exec chronicle-01m30s box-3:7000") {
		t.Error("asked a second node although the first answered")
	}
}

func TestCollectContainerIsOutsideTheWorld(t *testing.T) {
	d := newFake()
	c := newCollector(t, d)
	if err := c.Collect(context.Background(), "final", []string{"box-1"}); err != nil {
		t.Fatal(err)
	}
	spec := d.specs[0]
	if spec.Name != "chronicle-final" || spec.MountSocket {
		t.Errorf("spec = %+v, want chronicle-final without the Docker socket", spec)
	}
	if !slices.Equal(spec.Networks, []string{"common", "zone-a1", "zone-a2"}) {
		t.Errorf("networks = %v, want the common one and every zone", spec.Networks)
	}
}

func TestCollectTriesNextNodeWhenOneDoesNotAnswer(t *testing.T) {
	d := newFake()
	d.nodes["box-2:7000"] = "fail"
	c := newCollector(t, d)
	if err := c.Collect(context.Background(), "00m10s", []string{"box-2", "box-5"}); err != nil {
		t.Fatal(err)
	}
	calls := d.log()
	if !slices.Contains(calls, "exec chronicle-00m10s box-2:7000") || !slices.Contains(calls, "exec chronicle-00m10s box-5:7000") {
		t.Errorf("want box-2 then box-5 asked: %v", calls)
	}
	if _, ok := readOut(t, c, "00m10s", "metrics.csv"); !ok {
		t.Error("metrics.csv not taken out")
	}
	if _, ok := readOut(t, c, "00m10s", "sporeprint.csv"); !ok {
		t.Error("sporeprint.csv not taken out")
	}
}

func TestCollectPassesNodeTimeoutToChronicle(t *testing.T) {
	d := newFake()
	c := newCollector(t, d)
	var got []string
	ed := &execSpy{fakeDocker: d, cmds: &got}
	c.Docker = ed
	if err := c.Collect(context.Background(), "x", []string{"box-1"}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !strings.Contains(got[0], "--contact-timeout 200ms") {
		t.Errorf("command = %v, want --contact-timeout 200ms", got)
	}
}

type execSpy struct {
	*fakeDocker
	cmds *[]string
}

func (e *execSpy) Exec(ctx context.Context, machine, wd string, cmd []string) error {
	*e.cmds = append(*e.cmds, strings.Join(cmd, " "))
	return e.fakeDocker.Exec(ctx, machine, wd, cmd)
}

func TestCollectNoNodeAnswersWritesErrorAndLog(t *testing.T) {
	d := newFake()
	d.nodes["box-1:7000"] = "fail"
	d.nodes["box-2:7000"] = "fail"
	c := newCollector(t, d)
	err := c.Collect(context.Background(), "02m00s", []string{"box-1", "box-2"})
	if err == nil {
		t.Fatal("want an error")
	}
	msg, ok := readOut(t, c, "02m00s", "error.txt")
	if !ok || !strings.Contains(msg, "no node answered") {
		t.Errorf("error.txt = %q", msg)
	}
	if lg, ok := readOut(t, c, "02m00s", "chronicle.log"); !ok || !strings.Contains(lg, "box-2") {
		t.Errorf("chronicle.log not taken out for diagnosis: %q", lg)
	}
	if calls := d.log(); calls[len(calls)-1] != "remove chronicle-02m00s" {
		t.Errorf("container not removed: %v", calls)
	}
}

func TestCollectHangingNodesStopAtTheBudget(t *testing.T) {
	d := newFake()
	d.nodes["box-1:7000"] = "hang"
	d.nodes["box-2:7000"] = "hang"
	c := newCollector(t, d)
	c.Timeout = 300 * time.Millisecond
	start := time.Now()
	err := c.Collect(context.Background(), "late", []string{"box-1", "box-2"})
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("collection took %s with a budget of %s", took, c.Timeout)
	}
	if err == nil || !strings.Contains(err.Error(), "did not finish within") {
		t.Fatalf("err = %v", err)
	}
	if _, ok := readOut(t, c, "late", "error.txt"); !ok {
		t.Error("no error.txt")
	}
	if calls := d.log(); calls[len(calls)-1] != "remove chronicle-late" {
		t.Errorf("container not removed: %v", calls)
	}
}

func TestCollectCancelledByParentRemovesContainer(t *testing.T) {
	d := newFake()
	d.nodes["box-1:7000"] = "hang"
	c := newCollector(t, d)
	c.Timeout = 5 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	if err := c.Collect(ctx, "08m00s", []string{"box-1"}); err == nil {
		t.Fatal("a cancelled collection must not count as a success")
	}
	if _, ok := readOut(t, c, "08m00s", "sporeprint.csv"); ok {
		t.Error("files taken out of a cancelled collection")
	}
	if calls := d.log(); calls[len(calls)-1] != "remove chronicle-08m00s" {
		t.Errorf("container not removed: %v", calls)
	}
}

func TestCollectNameInUseIsNotOurs(t *testing.T) {
	d := newFake()
	d.createErr = fmt.Errorf("dockerctl: create: %w", cerrdefs.ErrConflict)
	c := newCollector(t, d)
	if err := c.Collect(context.Background(), "final", []string{"box-1"}); err == nil {
		t.Fatal("want an error")
	}
	if slices.Contains(d.log(), "remove chronicle-final") {
		t.Error("removed a container that is somebody else's")
	}
}

func TestCollectWithoutLiveNodes(t *testing.T) {
	d := newFake()
	c := newCollector(t, d)
	if err := c.Collect(context.Background(), "final", nil); err == nil {
		t.Fatal("want an error")
	}
	if _, ok := readOut(t, c, "final", "error.txt"); !ok {
		t.Error("no error.txt")
	}
	if len(d.log()) != 0 {
		t.Errorf("Docker touched without nodes: %v", d.log())
	}
}

func TestCollectNeverOverwritesADirectory(t *testing.T) {
	d := newFake()
	c := newCollector(t, d)
	dir := filepath.Join(c.RunDir, "01m00s")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sporeprint.csv"), []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Collect(context.Background(), "01m00s", []string{"box-1"}); err == nil {
		t.Fatal("want an error for an existing directory")
	}
	if data, _ := os.ReadFile(filepath.Join(dir, "sporeprint.csv")); string(data) != "old" {
		t.Errorf("existing file changed: %q", data)
	}
	if len(d.log()) != 0 {
		t.Errorf("Docker touched: %v", d.log())
	}
}

func TestCollectFailedCopyOutIsAnError(t *testing.T) {
	d := newFake()
	d.readErr = errors.New("copy failed")
	c := newCollector(t, d)
	if err := c.Collect(context.Background(), "final", []string{"box-1"}); err == nil {
		t.Fatal("want an error")
	}
	if _, ok := readOut(t, c, "final", "error.txt"); !ok {
		t.Error("no error.txt")
	}
}

// Security: chronicle-settings.yaml holds the metrics key pair and the node
// address only, and it never leaves the container or reaches the log.
func TestCollectSettingsAndKeyStayInsideTheContainer(t *testing.T) {
	var logs bytes.Buffer
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	d := newFake()
	d.nodes["box-1:7000"] = "fail"
	c := newCollector(t, d)
	_ = c.Collect(context.Background(), "a", []string{"box-1", "box-2"})

	settings := string(d.files[workdir+"/chronicle-settings.yaml"])
	for _, key := range []string{"metrics_encryption_public_key", "metrics_encryption_private_key", "node_address"} {
		if !strings.Contains(settings, key+":") {
			t.Errorf("settings lack %s: %q", key, settings)
		}
	}
	if strings.Contains(settings, "owner") {
		t.Errorf("settings carry an owner field: %q", settings)
	}
	for _, call := range d.log() {
		if strings.HasPrefix(call, "read ") && strings.Contains(call, "settings") {
			t.Errorf("settings copied out: %s", call)
		}
	}
	if strings.Contains(logs.String(), c.MetricsPrivateKey) {
		t.Error("metrics private key in the biome log")
	}
	err := filepath.WalkDir(c.RunDir, func(p string, e os.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		data, _ := os.ReadFile(p)
		if bytes.Contains(data, []byte(c.MetricsPrivateKey)) {
			t.Errorf("metrics private key in %s", p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
