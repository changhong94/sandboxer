package restore

import "testing"

func TestPlanClaimWithoutReaderTransfer(t *testing.T) {
	p, cfg, bases, opts := slotPlanFixture(t)
	p.taken = false
	opts.CustomerKeyFn = func() ([32]byte, error) { return [32]byte{}, nil }
	p.opts = *opts
	p.done = make(chan struct{})
	close(p.done)
	ok, err := p.claimPlan(*opts)
	if err != nil || !ok || !p.keepSourceReaders {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if ok, err = p.adoptSlotDisks(cfg, bases, opts); err != nil || !ok {
		t.Fatalf("writer: %v %v", ok, err)
	}
	if ok, _ = p.claimPlan(*opts); ok {
		t.Fatal("duplicate plan claim")
	}
}
