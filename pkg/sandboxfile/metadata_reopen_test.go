package sandboxfile

import (
	"bytes"
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/fetch"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"testing"
)

type rebindTestStream struct {
	sparse.Source
	reads, closes int
	fresh         *rebindTestStream
}

func (s *rebindTestStream) ReadAt(ctx context.Context, b []byte, off uint64) (int, error) {
	s.reads++
	return s.Source.ReadAt(ctx, b, off)
}
func (s *rebindTestStream) Close() error { s.closes++; return nil }
func (s *rebindTestStream) ReopenMetadata() (fetch.Stream, error) {
	s.fresh = &rebindTestStream{Source: s.Source}
	return s.fresh, nil
}
func TestReopenAllMetadataWithoutReads(t *testing.T) {
	source, err := BuildSource(dataSource(t, fakeEROFS()), []byte("{}"), erofsPortableBytes(t))
	if err != nil {
		t.Fatal(err)
	}
	s := &rebindTestStream{Source: source}
	r, err := Open(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	s.reads = 0
	n, err := r.ReopenMetadata()
	if err != nil {
		t.Fatal(err)
	}
	if s.reads != 0 || s.fresh.reads != 0 {
		t.Fatal("metadata reread")
	}
	if r.Portable != n.Portable || !bytes.Equal(r.RuntimeConfig, n.RuntimeConfig) || !bytes.Equal(r.ImageConfig, n.ImageConfig) || r.ArchiveBase != n.ArchiveBase {
		t.Fatal("cached metadata changed")
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	if s.closes != 1 || s.fresh.closes != 0 {
		t.Fatal("owners not independent")
	}
	if _, err = n.FullStream.ReadAt(context.Background(), make([]byte, 4), 0); err != nil {
		t.Fatal(err)
	}
	if err = n.Close(); err != nil {
		t.Fatal(err)
	}
	n.Close()
	if s.fresh.closes != 1 {
		t.Fatal("fresh owner not exactly once")
	}
}
