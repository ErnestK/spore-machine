package sporepb

import (
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestSpawnRulesNewFieldsRoundTrip(t *testing.T) {
	in := &Genesis{NetworkId: "n", SpawnRules: &SpawnRules{
		MaxGenerationDepth: 10, SpawnIntervalSeconds: 600, SpawnMode: SpawnMode_DOCKER,
		MaxChildrenPerNode: 5, ActiveListSize: 6, BiomeAddress: "host.docker.internal:7777",
	}}
	raw, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Genesis
	if err := proto.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(in, &out) {
		t.Errorf("round trip changed Genesis: %v vs %v", in, &out)
	}
}

// The 15-minute pause is gone: no field with its name, and its number stays reserved.
func TestSpawnRulesHasNoPauseField(t *testing.T) {
	d := (&SpawnRules{}).ProtoReflect().Descriptor()
	if d.Fields().ByName("batch_pause_seconds") != nil || d.Fields().ByName("max_children_per_batch") != nil {
		t.Error("an old spawn field is still in SpawnRules")
	}
	if f := d.Fields().ByName("max_children_per_node"); f == nil || f.Number() != 4 {
		t.Errorf("max_children_per_node = %v, want field number 4 (renamed in place)", f)
	}
	if !d.ReservedRanges().Has(5) {
		t.Error("field number 5 (batch_pause_seconds) is not reserved")
	}
}
