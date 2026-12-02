package restore

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestCatalogCloseCancellationJoinsPendingDurability(t *testing.T) {
	entered, release, cancelled, closed := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	readsDone := make(chan struct{})
	close(readsDone)
	var synced atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	p := &PreparedSources{done: readsDone, cancel: func() { cancel(); close(cancelled) }}
	p.stageReceipt = startSlotReceipt(func() error {
		close(entered)
		<-release
		synced.Store(true)
		return errors.New("injected durable failure")
	})
	p.metadataCleanup = func() {
		if !synced.Load() {
			t.Error("cleanup before persistence completed")
		}
	}
	<-entered
	go func() { p.Close(); close(closed) }()
	<-cancelled
	if ctx.Err() == nil {
		t.Fatal("cancellation did not propagate")
	}
	select {
	case <-closed:
		t.Fatal("close bypassed pending receipt")
	default:
	}
	close(release)
	<-closed
	if p.WaitSlotDurable() == nil {
		t.Fatal("failure lost")
	}
}

func TestCatalogClaimChecksCredentialAndConfiguration(t *testing.T) {
	done := make(chan struct{})
	close(done)
	opts := Options{SnapshotPath: "source", SnapshotRef: "ref", LocalRequired: true, CustomerKeyFn: func() ([32]byte, error) { return [32]byte{7}, nil }}
	p := &PreparedSources{opts: opts, key: [32]byte{7}, done: done}
	bad := opts
	bad.CustomerKeyFn = func() ([32]byte, error) { return [32]byte{9}, nil }
	if ok, err := p.claimPlan(bad); ok || err != nil || p.taken {
		t.Fatalf("bad key admitted: %t %v", ok, err)
	}
	bad = opts
	bad.LocalRequired = false
	if ok, err := p.claimPlan(bad); ok || err != nil || p.taken {
		t.Fatalf("bad config admitted: %t %v", ok, err)
	}
	if ok, err := p.claimPlan(opts); !ok || err != nil {
		t.Fatalf("valid retry: %t %v", ok, err)
	}
	if ok, err := p.claimPlan(opts); ok || err == nil {
		t.Fatal("second owner admitted")
	}
}
