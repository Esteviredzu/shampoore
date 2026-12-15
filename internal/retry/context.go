package retry

import "context"

type ctxKey struct{}

func WithGate(ctx context.Context, g *Gate) context.Context {
	if g == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKey{}, g)
}

func FromContext(ctx context.Context) *Gate {
	if ctx == nil {
		return nil
	}
	g, _ := ctx.Value(ctxKey{}).(*Gate)
	return g
}
