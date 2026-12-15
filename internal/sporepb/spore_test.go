package sporepb

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestSpawnRulesNewFieldsRoundTrip(t *testing.T) {
	in := &Genesis{NetworkId: "n", SpawnRules: &SpawnRules{
		SpawnIntervalSeconds: 600, SpawnMode: SpawnMode_DOCKER,
		ActiveListSize: 6, ActiveThresholdPercent: 60, BiomeAddress: "host.docker.internal:7777",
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

// Removed spawn fields are gone and their numbers stay reserved, so old
// encoded Genesis bytes are never misread: batch_pause_seconds (5),
// max_generation_depth (1) and max_children_per_node (4). Children are now
// limited by free active-list slots instead.
func TestSpawnRulesHasNoRemovedFields(t *testing.T) {
	d := (&SpawnRules{}).ProtoReflect().Descriptor()
	for _, name := range []string{"batch_pause_seconds", "max_children_per_batch", "max_children_per_node", "max_generation_depth"} {
		if d.Fields().ByName(protoreflect.Name(name)) != nil {
			t.Errorf("old spawn field %s is still in SpawnRules", name)
		}
	}
	for _, n := range []protoreflect.FieldNumber{1, 4, 5} {
		if !d.ReservedRanges().Has(n) {
			t.Errorf("field number %d is not reserved", n)
		}
	}
}
