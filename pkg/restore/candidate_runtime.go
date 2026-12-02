package restore

import (
	"context"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"path/filepath"
)

// Cache only an exact primary binding. Fallback selection is re-evaluated.
// The executable path retains its independent runtime envelope validation.
type candidateRuntimeBinding struct {
	configured, required, path string
	version                    StageFileVersion
	cacheable                  bool
}

func (b *candidateRuntimeBinding) matches(configured, required string) bool {
	if b == nil || !b.cacheable || b.configured != configured || b.required != required {
		return false
	}
	got, err := stageVersion(b.path)
	return err == nil && got == b.version
}
func (p *PreparedSources) prepareCandidateRuntime(ctx context.Context, configured, required string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if p == nil || p.shared == nil {
		return ResolveRuntimeBinding(ctx, configured, required)
	}
	e := p.shared
	e.runtimeOnce.Do(func() {
		host, parseErr := manifest.ParseRef(configured)
		primary, _ := filepath.Abs(host.Path)
		before, beforeErr := stageVersion(primary)
		path, err := ResolveRuntimeBinding(ctx, configured, required)
		if err != nil {
			e.runtimeErr = err
			return
		}
		after, afterErr := stageVersion(path)
		e.runtimeBinding = &candidateRuntimeBinding{configured: configured, required: required, path: path, version: after, cacheable: parseErr == nil && beforeErr == nil && afterErr == nil && path == primary && before == after}
	})
	if e.runtimeErr != nil {
		return "", e.runtimeErr
	}
	if e.runtimeBinding.matches(configured, required) {
		return e.runtimeBinding.path, nil
	}
	return ResolveRuntimeBinding(ctx, configured, required)
}
