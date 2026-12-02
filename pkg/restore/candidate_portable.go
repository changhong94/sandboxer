package restore

import "github.com/kuasar-sandbox/sandboxer/pkg/config"

// Authorization and immutable-version checks happened during claim. Host policy
// is still checked on every invocation; changed source configs use the full path.
func (p *PreparedSources) applyCandidateRestoreRules(source *config.PortableSandboxConfig, host *config.SandboxConfig, presence config.FieldPresence) (*config.SandboxConfig, *config.PortableSandboxConfig, error) {
	if p != nil && p.taken && !p.closed && p.sharedAccessOwned && p.shared != nil && p.shared.portable.Matches(source) {
		return p.shared.portable.ApplyRestoreRules(host, presence)
	}
	return config.ApplyRestoreRules(source, host, presence)
}

func (p *PreparedSources) candidateCheckpointed(source *config.PortableSandboxConfig, ref string) (*config.PortableSandboxConfig, error) {
	if p != nil && p.taken && !p.closed && p.sharedAccessOwned && p.shared != nil && p.sandbox != nil && p.sandbox.PortableRef == ref && p.shared.portable.Matches(source) {
		return p.shared.portable.Checkpointed(ref)
	}
	return source.Checkpointed(ref)
}
