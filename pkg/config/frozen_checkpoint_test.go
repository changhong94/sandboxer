package config

import (
	"reflect"
	"strings"
	"testing"
)

func TestFrozenCheckpointDescriptorParity(t *testing.T) {
	p := validPortableConfig()
	f, err := FreezePortable(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{"self", "bad://ref", "file://base@digest:" + strings.Repeat("a", 64)} {
		want, we := p.Checkpointed(ref)
		got, ge := f.Checkpointed(ref)
		if (we == nil) != (ge == nil) || !reflect.DeepEqual(want, got) {
			t.Fatal(ref, we, ge, want, got)
		}
		if ge == nil {
			got.Metadata = map[string]string{"mutated": "yes"}
			again, err := f.Checkpointed(ref)
			if err != nil || !reflect.DeepEqual(want, again) {
				t.Fatal("shared descriptor mutated", err)
			}
		}
	}
}
