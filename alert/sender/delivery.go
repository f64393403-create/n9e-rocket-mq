package sender

import (
	"context"
	"sync/atomic"

	"github.com/ccfos/nightingale/v6/pkg/ctx"
)

type deliveryKey struct{}

// TrackDelivery collects failures from existing synchronous senders without
// changing the Sender, CallBacker or SendByNotifyRule extension signatures.
// The tracker belongs to exactly one notification route.
func TrackDelivery(c *ctx.Context, send func(*ctx.Context)) bool {
	var failed atomic.Bool
	send(c.WithContext(context.WithValue(c.Ctx, deliveryKey{}, &failed)))
	return !failed.Load()
}

func Tracked(c *ctx.Context) bool {
	return c != nil && c.Ctx != nil && c.Ctx.Value(deliveryKey{}) != nil
}

func FailDelivery(c *ctx.Context) {
	if Tracked(c) {
		c.Ctx.Value(deliveryKey{}).(*atomic.Bool).Store(true)
	}
}
