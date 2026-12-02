package config

import (
	"errors"
	"reflect"
)

// FrozenPortable owns a validated private copy. Neither the caller's original
// object nor a per-slot result can mutate it. This allows size/scalar checks to
// be performed once, without treating a cached host policy as authorization.
type FrozenPortable struct {
	portable *PortableSandboxConfig
	raw      []byte
}

func FreezePortable(p *PortableSandboxConfig) (*FrozenPortable, error) {
	owned, err := p.Clone()
	if err != nil {
		return nil, err
	}
	raw, err := MarshalPortableSandboxConfig(owned)
	if err != nil {
		return nil, err
	}
	return &FrozenPortable{portable: owned, raw: raw}, nil
}

// ApplyRestoreRules still validates each host's resources, network provider,
// runtime and forbidden overrides. Only the immutable copy's serialization is
// elided. Both returned values are private to this invocation.
func (f *FrozenPortable) ApplyRestoreRules(host *SandboxConfig, presence FieldPresence) (*SandboxConfig, *PortableSandboxConfig, error) {
	if f == nil || f.portable == nil {
		return nil, nil, errors.New("missing frozen portable config")
	}
	return applyRestoreRules(f.portable, host, presence, func() (*PortableSandboxConfig, error) { return f.portable.cloneValidated(), nil })
}

// Matches preserves all values and private layout flags. The existing typed
// clone normalizes empty containers; no caller-supplied bytes bypass parsing.
func (f *FrozenPortable) Matches(p *PortableSandboxConfig) bool {
	if f == nil || f.portable == nil || p == nil {
		return false
	}
	return reflect.DeepEqual(f.portable, p) || reflect.DeepEqual(f.portable, p.cloneValidated())
}

// PublishMatching reuses only canonical bytes validated at preparation. Every
// request still writes its own file with the original no-replace and sync barriers.
func (f *FrozenPortable) PublishMatching(dir string, p *PortableSandboxConfig) (bool, error) {
	if !f.Matches(p) {
		return false, nil
	}
	_, err := writePortableBytes(dir, f.raw)
	return true, err
}

// Checkpointed returns a private descriptor; only previously validated immutable
// cloning is reused. Root reference and final checkpoint schema are still checked.
func (f *FrozenPortable) Checkpointed(ref string) (*PortableSandboxConfig, error) {
	if f == nil || f.portable == nil {
		return nil, errors.New("missing frozen config")
	}
	return f.portable.checkpointed(ref, func() (*PortableSandboxConfig, error) { return f.portable.cloneValidated(), nil })
}
