package restore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	"github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/diffstore"
)

func TestBoundCurrentDependenciesRequiresClaimAndOwner(t *testing.T) {
	for _, mode := range []string{"valid", "not-taken", "closed", "not-owned", "no-slot", "not-bound", "wrong-slot", "wrong-directory", "retired-owner", "changed-source"} {
		t.Run(mode, func(t *testing.T) {
			storage, err := artifact.NewProcessStorage(nil)
			if err != nil {
				t.Fatal(err)
			}
			defer storage.Close()
			dir := t.TempDir()
			owner, err := diffstore.LockDirectory(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer owner.Close()
			proof, err := storage.PrepareCandidateCurrentDependencies(context.Background(), &config.PortableSandboxConfig{}, nil, dir)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "immutable")
			if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
				t.Fatal(err)
			}
			version, err := stageVersion(path)
			if err != nil {
				t.Fatal(err)
			}
			p := &PreparedSources{taken: true, sharedAccessOwned: true, storage: storage, shared: &sharedCandidate{blueprint: &candidateBlueprint{dependencies: proof}}, blankSlot: &slotBlanks{claimed: true, slotID: "slot-a", directory: dir}, stageFiles: map[string]StageFileVersion{path: version}}
			opts := Options{PathID: "slot-a", checkpointOwner: owner}
			switch mode {
			case "not-taken":
				p.taken = false
			case "closed":
				p.closed = true
			case "not-owned":
				p.sharedAccessOwned = false
			case "no-slot":
				p.blankSlot = nil
			case "not-bound":
				p.blankSlot.claimed = false
			case "wrong-slot":
				opts.PathID = "slot-b"
			case "wrong-directory":
				other, err := diffstore.LockDirectory(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				defer other.Close()
				opts.checkpointOwner = other
			case "retired-owner":
				owner.Close()
			case "changed-source":
				if err := os.WriteFile(path, []byte("changed"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			got, err := p.boundCurrentDependencies(&opts)
			if mode == "valid" {
				if err != nil || got == nil {
					t.Fatalf("valid claim rejected: %v", err)
				}
			} else if err == nil {
				t.Fatalf("%s accepted", mode)
			}
		})
	}
}
