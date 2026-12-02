package config

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestFrozenPublicationExactPrivateAndDurable(t *testing.T) {
	source := validPortableConfig()
	f, err := FreezePortable(source)
	if err != nil {
		t.Fatal(err)
	}
	want, err := MarshalPortableSandboxConfig(source)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		dir := t.TempDir()
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := f.PublishMatching(dir, source)
			if !ok || err != nil {
				t.Error(ok, err)
				return
			}
			got, err := os.ReadFile(filepath.Join(dir, SandboxRuntimeConfigName))
			if err != nil || !bytes.Equal(want, got) {
				t.Error("publication differs", err)
			}
			if _, err = f.PublishMatching(dir, source); err == nil {
				t.Error("overwrote immutable file")
			}
		}()
	}
	wg.Wait()
	source.Metadata = map[string]string{"changed": "value"}
	dir := t.TempDir()
	if ok, err := f.PublishMatching(dir, source); ok || err != nil {
		t.Fatal("changed config reused", ok, err)
	}
	if _, err := os.Stat(filepath.Join(dir, SandboxRuntimeConfigName)); !os.IsNotExist(err) {
		t.Fatal("mismatch published", err)
	}
	if f.Matches(nil) || (*FrozenPortable)(nil).Matches(source) {
		t.Fatal("nil matched")
	}
}
