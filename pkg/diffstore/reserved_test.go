package diffstore

import (
	"bytes"
	"context"
	"errors"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore/internal/versioned"
	"os"
	"path/filepath"
	"testing"
)

func TestBlankCheckpointEncryptedBindingAndIsolation(t *testing.T) {
	ctx := context.Background()
	key := [32]byte{1, 2, 3}
	size := int64(4 * cowBlockSize)
	base := &fakeReader{data: bytes.Repeat([]byte{42}, int(size))}
	var disks []*Disk
	var paths []string
	for i := 0; i < 2; i++ {
		path := filepath.Join(t.TempDir(), "private.diff")
		paths = append(paths, path)
		blank, err := PrepareBlankCheckpoint(path, size)
		if err != nil {
			t.Fatal(err)
		}
		defer blank.Close()
		if i == 1 {
			blank.StartVerification()
		}
		if _, err := versioned.Open(blank.fresh.tmpPath, versioned.Options{Key: &key}); err == nil {
			t.Fatal("unbound blank opened as disk")
		}
		init := DiffInit{CreateSize: size, Reserved: blank}
		options := []DiskOption{WithCheckpoint("id", "source"), WithDiffEncryption(key, true), WithDurableFlush()}
		disk, err := OpenDisk(path, base, init, options...)
		if err != nil {
			t.Fatal(err)
		}
		disks = append(disks, disk)
		defer disk.Close()
		if err = disk.FlushPrepared(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err = OpenDisk(path, base, init, options...); err == nil {
			t.Fatal("blank consumed twice")
		}
		got := make([]byte, 4)
		if _, err = disk.ReadAt(got, 0); err != nil || !bytes.Equal(got, []byte{42, 42, 42, 42}) {
			t.Fatal(got, err)
		}
		if _, err = disk.WriteAt([]byte{byte(i + 1)}, 0); err != nil {
			t.Fatal(err)
		}
		if err = disk.Drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for i, d := range disks {
		got := make([]byte, 1)
		if _, err := d.ReadAt(got, 0); err != nil || got[0] != byte(i+1) {
			t.Fatal("CoW isolation", got, err)
		}
	}
	if base.data[0] != 42 {
		t.Fatal("immutable base changed")
	}
	if err := disks[0].Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDisk(paths[0], base, DiffInit{Existing: true, CreateSize: size}, WithCheckpoint("id", "wrong"), WithDiffEncryption(key, true)); err == nil {
		t.Fatal("wrong base admitted")
	}
	if _, err := OpenDisk(paths[0], base, DiffInit{Existing: true, CreateSize: size}, WithCheckpoint("id", "source"), WithDiffEncryption([32]byte{9}, true)); err == nil {
		t.Fatal("wrong key admitted")
	}
	d, err := OpenDisk(paths[0], base, DiffInit{Existing: true, CreateSize: size}, WithCheckpoint("id", "source"), WithDiffEncryption(key, true))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	got := make([]byte, 1)
	if _, err = d.ReadAt(got, 0); err != nil || got[0] != 1 {
		t.Fatal("persistent state", got, err)
	}
}

func TestBlankCheckpointRejectsMutationAndBadGeometry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private.diff")
	b, err := PrepareBlankCheckpoint(path, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	b.StartVerification()
	options, _ := parseDiskOptions([]DiskOption{WithCheckpoint("id", "base"), WithDiffEncryption([32]byte{1}, true)})
	if _, err = b.bind(path, DiffInit{CreateSize: 8192}, options); err == nil {
		t.Fatal("wrong capacity")
	}
	f, err := os.OpenFile(b.fresh.tmpPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte{1}, 0)
	if err = errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	if _, err = b.bind(path, DiffInit{CreateSize: 4096}, options); err == nil {
		t.Fatal("modified blank admitted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("invalid binding published")
	}
}

func TestBlankCheckpointPublicationWaitsAndPropagatesSyncFailure(t *testing.T) {
	for _, fail := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "private.diff")
		b, err := PrepareBlankCheckpoint(path, 4096)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		options, _ := parseDiskOptions([]DiskOption{WithCheckpoint("id", "base"), WithDiffEncryption([32]byte{1}, true)})
		fresh, err := b.bind(path, DiffInit{CreateSize: 4096}, options)
		if err != nil {
			t.Fatal(err)
		}
		defer fresh.abort()
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		injected := errors.New("injected persistence failure")
		fresh.beforePublish = func(stage string) error {
			if stage == "before-sync" {
				close(entered)
				<-release
				if fail {
					return injected
				}
			}
			return nil
		}
		go func() { done <- fresh.publish() }()
		<-entered
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("published before durability barrier")
		}
		select {
		case <-done:
			t.Fatal("publication bypassed barrier")
		default:
		}
		close(release)
		err = <-done
		if fail {
			if !errors.Is(err, injected) {
				t.Fatal(err)
			}
			if _, err = os.Stat(path); !os.IsNotExist(err) {
				t.Fatal("published after sync failure")
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
}

func TestBlankCheckpointUnclaimedRetirementAndReplacedIdentity(t *testing.T) {
	for _, replacement := range []string{"none", "data", "lock"} {
		t.Run(replacement, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "private.diff")
			blank, err := PrepareBlankCheckpoint(path, 4096)
			if err != nil {
				t.Fatal(err)
			}
			temp, claim := blank.fresh.tmpPath, blank.fresh.claimPath
			if replacement != "none" {
				target := temp
				if replacement == "lock" {
					target = path + ".lock"
				}
				if err := os.Rename(target, target+".old"); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(target, []byte("replacement"), 0600); err != nil {
					t.Fatal(err)
				}
				options, _ := parseDiskOptions([]DiskOption{WithCheckpoint("id", "base"), WithDiffEncryption([32]byte{1}, true)})
				if _, err := blank.bind(path, DiffInit{CreateSize: 4096}, options); err == nil {
					t.Fatal("replaced identity accepted")
				}
				_ = blank.Close()
				got, err := os.ReadFile(target)
				if err != nil || string(got) != "replacement" {
					t.Fatalf("retirement touched replacement: %s %v", got, err)
				}
			} else {
				if err := blank.Close(); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(temp); !os.IsNotExist(err) {
					t.Fatal("unclaimed blank remains")
				}
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatal("retirement published disk")
			}
			// Claim markers may remain as zero-byte lock names. They must not
			// retain ownership: a fresh reservation on the same path must work.
			_ = claim
			if replacement == "none" {
				next, err := PrepareBlankCheckpoint(path, 4096)
				if err != nil {
					t.Fatal("claim leaked", err)
				}
				if err := next.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestBlankCheckpointVerificationCloseJoins(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private.diff")
	b, err := PrepareBlankCheckpoint(path, 8<<30)
	if err != nil {
		t.Fatal(err)
	}
	b.StartVerification()
	b.StartVerification()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err == nil {
		t.Fatal("unbound inode remains")
	}
}
