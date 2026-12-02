package versioned

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReservedVerificationGatesInitialization(t *testing.T) {
	for _, fail := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "blank")
		r, err := ReserveBlank(path, path+".lock", 4096)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		// Hold the verifier completion deterministically, without scheduling sleeps.
		r.verificationDone = make(chan struct{})
		s, err := r.BindVerifying(Options{DiffID: "disk", BaseID: "base", LogicalSize: 4096, LockPath: path + ".lock", Key: &[32]byte{1}, RequireEncryption: true})
		if err != nil {
			close(r.verificationDone)
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err = WaitInitialized(s, ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		header := make([]byte, 4096)
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.ReadAt(header, 0)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range header {
			if b != 0 {
				t.Fatal("header published before verification")
			}
		}
		injected := errors.New("verification failed")
		if fail {
			r.verificationErr = injected
		}
		close(r.verificationDone)
		err = WaitInitialized(s, context.Background())
		if fail {
			if !errors.Is(err, injected) {
				t.Fatal(err)
			}
			if _, err = s.ReadAt(make([]byte, 1), 0); !errors.Is(err, injected) {
				t.Fatal(err)
			}
			if _, err = s.WriteAt(make([]byte, 4096), 0); !errors.Is(err, injected) {
				t.Fatal(err)
			}
			if err = s.Sync(); !errors.Is(err, injected) {
				t.Fatal(err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
		s.Close()
	}
}
