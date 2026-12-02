package restore

import (
	"context"
	"errors"
	"testing"
)

func TestRAMStartupCancellationAndRepeatedRelease(t *testing.T) {
	release, err := acquireRAMStartup(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if leave, err := acquireRAMStartup(ctx); !errors.Is(err, context.Canceled) {
		leave()
		t.Fatalf("cancelled startup admitted: %v", err)
	}
	if leave, entered, err := acquireTemplateBuildTurn(context.Background(), true); entered || err != nil {
		if entered {
			leave()
		}
		t.Fatalf("initializing RAM lost its budget: %t %v", entered, err)
	}
	release()
	release() // Success path followed by outer error/lifetime cleanup is safe.
	next, err := acquireRAMStartup(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	next()
}
