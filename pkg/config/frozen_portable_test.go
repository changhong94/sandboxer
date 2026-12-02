package config

import (
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestFrozenPortableOwnsItsConfigAndPrivateResults(t *testing.T) {
	p := validPortableConfig()
	p.Metadata = map[string]string{"key": "original"}
	p.Launch.Env = map[string]string{"A": "B"}
	f, err := FreezePortable(p)
	if err != nil {
		t.Fatal(err)
	}
	p.Metadata["key"] = "caller change"
	p.Launch.Env["A"] = "caller change"
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, c, e := f.ApplyRestoreRules(restoreHostConfig(), FieldPresence{})
			if e != nil {
				t.Error(e)
				return
			}
			if c.Metadata["key"] != "original" || c.Launch.Env["A"] != "B" {
				t.Error("mutable input or peer leaked")
			}
			c.Metadata["key"] = "private"
			r.Launch.Env["A"] = "private"
		}()
	}
	wg.Wait()
	_, c, err := f.ApplyRestoreRules(restoreHostConfig(), FieldPresence{})
	if err != nil || c.Metadata["key"] != "original" || c.Launch.Env["A"] != "B" {
		t.Fatal("result mutated frozen state", err)
	}
}

func TestFrozenPortableKeepsPerHostAdmission(t *testing.T) {
	p := validPortableConfig()
	f, err := FreezePortable(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		change   func(*SandboxConfig)
		presence FieldPresence
	}{
		{"valid", func(*SandboxConfig) {}, FieldPresence{}},
		{"network", func(h *SandboxConfig) { h.Network.TAP = "unexpected" }, FieldPresence{}},
		{"runtime", func(h *SandboxConfig) { h.Boot.Runtime = "" }, FieldPresence{}},
		{"cpu", func(h *SandboxConfig) { h.Resources.Capacity.CPU = 999 }, restorePresence("resources.capacity.cpu")},
		{"launch", func(h *SandboxConfig) { h.Launch.Exec = "forbidden" }, FieldPresence{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := restoreHostConfig()
			tc.change(h)
			want, c0, we := ApplyRestoreRules(p, h, tc.presence)
			got, c1, ge := f.ApplyRestoreRules(h, tc.presence)
			if (we == nil) != (ge == nil) || we != nil && we.Error() != ge.Error() {
				t.Fatalf("admission mismatch %v %v", we, ge)
			}
			if !reflect.DeepEqual(want, got) || !reflect.DeepEqual(c0, c1) {
				t.Fatal("policy/result mismatch")
			}
		})
	}
	p.Metadata = map[string]string{"bad": strings.Repeat("x", MaxPortableScalarBytes+1)}
	if _, err := FreezePortable(p); err == nil {
		t.Fatal("oversized scalar admitted")
	}
	if _, err := FreezePortable(nil); err == nil {
		t.Fatal("nil admitted")
	}
}

func BenchmarkFrozenPortableRestoreRules(b *testing.B) {
	p := validPortableConfig()
	f, err := FreezePortable(p)
	if err != nil {
		b.Fatal(err)
	}
	h := restoreHostConfig()
	b.Run("ordinary", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := ApplyRestoreRules(p, h, FieldPresence{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("frozen", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := f.ApplyRestoreRules(h, FieldPresence{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
