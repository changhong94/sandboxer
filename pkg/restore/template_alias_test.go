package restore

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestPublishedTemplateAliasSharesCarrierAndExpiresWithEviction(t *testing.T) {
	root, state := templateTestDirs(t)
	ctx := context.Background()
	if ok, err := prepareTemplateMemory(ctx, root, state, "local:owner:8192", templateTestSource{}, 8192); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := publishTemplateAlias(ctx, root, "", "local:owner:8192", "manifest:owner:8192", 8192); err != nil {
		t.Fatal(err)
	}
	a, err := cachedComparisonMemory(ctx, root, "", "local:owner:8192", 8192)
	if err != nil || a == nil {
		t.Fatal(err)
	}
	b, err := cachedComparisonMemory(ctx, root, "", "manifest:owner:8192", 8192)
	if err != nil || b == nil {
		t.Fatal(err)
	}
	af, bf := a.(*templateComparison).file, b.(*templateComparison).file
	ai, _ := af.Stat()
	bi, _ := bf.Stat()
	if !os.SameFile(ai, bi) {
		t.Fatal("alias duplicated RAM carrier")
	}
	path := af.Name()
	a.Close()
	b.Close()
	if other, err := cachedComparisonMemory(ctx, root, "", "manifest:other-owner:8192", 8192); err != nil || other != nil {
		t.Fatal("cross-owner alias", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if missing, err := cachedComparisonMemory(ctx, root, "", "manifest:owner:8192", 8192); err != nil || missing != nil {
		t.Fatal("evicted carrier must miss", err)
	}
}

func TestTemplateAliasRejectsPathInjectionAndWritableRecord(t *testing.T) {
	root, state := templateTestDirs(t)
	ctx := context.Background()
	if ok, err := prepareTemplateMemory(ctx, root, state, "source", templateTestSource{}, 8192); err != nil || !ok {
		t.Fatal(ok, err)
	}
	dir := filepath.Join(root, "template-memory-cache-v1")
	path := filepath.Join(dir, templateIdentityName("dest")+".alias")
	if err := os.WriteFile(path, []byte("../../etc/passwd"), 0400); err != nil {
		t.Fatal(err)
	}
	if s, err := cachedComparisonMemory(ctx, root, "", "dest", 8192); err == nil {
		if s != nil {
			s.Close()
		}
		t.Fatal("invalid alias accepted")
	}
	os.Remove(path)
	if err := os.WriteFile(path, []byte(templateIdentityName("source")), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := cachedComparisonMemory(ctx, root, "", "dest", 8192); err == nil {
		t.Fatal("writable alias accepted")
	}
	os.Remove(path)
	if err := os.Symlink("/etc/passwd", path); err != nil {
		t.Fatal(err)
	}
	if _, err := cachedComparisonMemory(ctx, root, "", "dest", 8192); err == nil {
		t.Fatal("symlink alias accepted")
	}
}

func TestTemplateAliasChainUsesOriginalCarrierWithoutPinning(t *testing.T) {
	root, state := templateTestDirs(t)
	ctx := context.Background()
	if ok, err := prepareTemplateMemory(ctx, root, state, "local", templateTestSource{}, 8192); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := publishTemplateAlias(ctx, root, "", "missing", "unused", 8192); err != nil {
		t.Fatal(err)
	}
	if err := publishTemplateAlias(ctx, root, "", "local", "remote-a", 8192); err != nil {
		t.Fatal(err)
	}
	if err := publishTemplateAlias(ctx, root, "", "remote-a", "remote-b", 8192); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "template-memory-cache-v1")
	target, err := readTemplateAlias(dir, templateIdentityName("remote-b"))
	if err != nil {
		t.Fatal(err)
	}
	if target != filepath.Join(dir, templateIdentityName("local")+".ram") {
		t.Fatal("alias chain was not flattened", target)
	}
	if _, err := cachedComparisonMemory(ctx, root, "", "remote-b", 4096); err == nil {
		t.Fatal("capacity mismatch accepted")
	}
	names, err := filepath.Glob(filepath.Join(dir, "*.ram"))
	if err != nil || len(names) != 1 {
		t.Fatal("unexpected RAM duplication", names, err)
	}
	if _, err := os.Stat(filepath.Join(dir, templateIdentityName("unused")+".alias")); !os.IsNotExist(err) {
		t.Fatal("miss created alias", err)
	}
}
