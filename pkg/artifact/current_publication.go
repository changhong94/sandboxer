package artifact

import "context"

type currentPublicationKey struct{}

// WithCurrentPublicationValidated signals only after owner, graph, dependency
// access and identity validation. The caller must still join RetainCurrentDisks
// before claiming durability or releasing the owner. It does not skip checks.
func WithCurrentPublicationValidated(ctx context.Context, ready func()) context.Context {
	return context.WithValue(ctx, currentPublicationKey{}, ready)
}
func currentPublicationValidated(ctx context.Context) {
	if ready, ok := ctx.Value(currentPublicationKey{}).(func()); ok && ready != nil {
		ready()
	}
}
