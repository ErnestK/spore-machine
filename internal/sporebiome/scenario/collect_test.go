package scenario

import (
	"strings"
	"testing"
	"time"
)

func TestParseMetricsInterval(t *testing.T) {
	sc := parse(t, doc("network: {metrics_interval: 30s}\n", okSpawning, okMachines))
	if sc.Network.MetricsInterval.D != 30*time.Second {
		t.Errorf("metrics_interval = %s, want 30s", sc.Network.MetricsInterval.D)
	}
	if sc := parse(t, doc(okSpawning, okMachines)); sc.Network.MetricsInterval.D != 0 {
		t.Errorf("absent metrics_interval = %s, want 0 (network default)", sc.Network.MetricsInterval.D)
	}
}

func TestParseCollectChronicle(t *testing.T) {
	sc := parse(t, doc("duration: 2m\n", okSpawning, okMachines,
		"events:\n  - {at: 30s, kind: collect_chronicle}\n  - {at: 50%, kind: collect_chronicle}\n"))
	tl := sc.Timeline()
	if len(tl) != 2 || tl[0].Kind != KindCollectChronicle || tl[1].At != time.Minute {
		t.Errorf("timeline = %+v", tl)
	}
}

func TestParseRejectsNewRules(t *testing.T) {
	for _, tc := range []struct {
		name, doc, want string
	}{
		{"interval below a second", doc("network: {metrics_interval: 500ms}\n", okSpawning, okMachines), "metrics_interval"},
		{"interval not whole seconds", doc("network: {metrics_interval: 1500ms}\n", okSpawning, okMachines), "metrics_interval"},
		{"collect with target", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: collect_chronicle, target: {count: 1}}\n"), "collect_chronicle takes no target"},
		{"collect with for", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: collect_chronicle, for: 1m}\n"), "for is only for partition"},
		{"collect after duration", doc("duration: 1m\n", okSpawning, okMachines, "events:\n  - {at: 2m, kind: collect_chronicle}\n"), "ends after duration"},
		{"unknown kind names all three", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: start_chronicle}\n"), "stop_machine, partition or collect_chronicle"},
		{"name with a path", "name: ../../x\nseed: 1\n" + okSpawning + okMachines, "may only have letters"},
		{"name with a slash", "name: a/b\nseed: 1\n" + okSpawning + okMachines, "may only have letters"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(strings.NewReader(tc.doc))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

// Two collections at the same moment are the owner's business (no rule).
func TestParseAllowsTwoCollectionsAtOneMoment(t *testing.T) {
	parse(t, doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: collect_chronicle}\n  - {at: 1m, kind: collect_chronicle}\n"))
}

func TestShippedScenariosLoad(t *testing.T) {
	for _, p := range []string{"../../../scenarios/smoke-small.yaml", "../../../scenarios/stop-30-percent.yaml"} {
		sc, err := Load(p)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if sc.Network.MetricsInterval.D != 30*time.Second {
			t.Errorf("%s: metrics_interval = %s, want 30s", p, sc.Network.MetricsInterval.D)
		}
	}
}
