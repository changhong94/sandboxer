package restore

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCandidateShapeConcurrentValidationAndParameterIsolation(t *testing.T) {
	var memo candidateShape
	var count atomic.Int32
	key := shapeParameters{2, 8192, 8192, true}
	want := preparedShape{Capacity: 8192, Private: true}
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := memo.resolve(key, func() (preparedShape, error) {
				count.Add(1)
				return want, nil
			})
			if err != nil || v != want {
				t.Errorf("result: %+v %v", v, err)
			}
		}()
	}
	wg.Wait()
	if count.Load() != 1 {
		t.Fatal("repeated immutable validation", count.Load())
	}
	for _, k := range []shapeParameters{{1, 8192, 8192, true}, {2, 4096, 8192, true}, {2, 8192, 4096, true}, {2, 8192, 8192, false}} {
		failure := errors.New("different shape rejected")
		if _, err := memo.resolve(k, func() (preparedShape, error) { return preparedShape{}, failure }); !errors.Is(err, failure) {
			t.Fatal("different parameters reused original result", k)
		}
	}
}

func TestCandidateShapeFailureAndCandidateIsolation(t *testing.T) {
	var memo, other candidateShape
	bad := shapeParameters{1, 8192, 8192, true}
	good := shapeParameters{2, 8192, 8192, true}
	failure := errors.New("invalid topology")
	memo.resolve(bad, func() (preparedShape, error) { return preparedShape{}, failure })
	if _, err := memo.resolve(bad, func() (preparedShape, error) { t.Fatal("failed validation repeated"); return preparedShape{}, nil }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	want := preparedShape{Capacity: 8192, Private: true}
	if v, err := memo.resolve(good, func() (preparedShape, error) { return want, nil }); err != nil || v != want {
		t.Fatal("invalid first request poisoned valid shape", v, err)
	}
	if _, err := other.resolve(good, func() (preparedShape, error) { return preparedShape{}, failure }); !errors.Is(err, failure) {
		t.Fatal("candidate boundaries crossed")
	}
}
