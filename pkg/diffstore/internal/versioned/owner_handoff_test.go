package versioned

import (
	"errors"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// Dup retains the same open file description, as a child does between fork
// and exec. CLOEXEC does not release that reference until exec completes.
func TestInheritedDescriptionHandoff(t *testing.T) {
	d := t.TempDir()
	o, e := LockDirectory(d)
	if e != nil {
		t.Fatal(e)
	}
	inherited, e := unix.Dup(int(o.file.Fd()))
	if e != nil {
		t.Fatal(e)
	}
	defer unix.Close(inherited)
	if next, e := LockDirectory(d); e == nil {
		next.Close()
		t.Fatal("live owner must exclude writers")
	}
	if e = o.Close(); e != nil {
		t.Fatal(e)
	}
	next, e := LockDirectory(d)
	if e != nil {
		t.Fatalf("handoff blocked by inherited description: %v", e)
	}
	defer next.Close()
	if e = o.Close(); e != nil {
		t.Fatal(e)
	}
	if extra, e := LockDirectory(d); e == nil {
		extra.Close()
		t.Fatal("old Close must not unlock new owner")
	}
}

func TestOwnerBusyDiagnostics(t *testing.T) {
	d := t.TempDir()
	o, e := LockDirectory(d)
	if e != nil {
		t.Fatal(e)
	}
	defer o.Close()
	other, e := LockDirectory(d)
	if other != nil {
		other.Close()
		t.Fatal("unexpected owner")
	}
	if !errors.Is(e, ErrBusy) || !strings.Contains(e.Error(), ".owner.lock") || !strings.Contains(e.Error(), "offset=0") {
		t.Fatalf("lost lock identity: %v", e)
	}
}
