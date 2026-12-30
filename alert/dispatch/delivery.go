package dispatch

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ccfos/nightingale/v6/alert/sender"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/ccfos/nightingale/v6/pkg/ctx"
	"github.com/google/uuid"
)

// A nil attempt keeps the in-process dispatcher asynchronous. A broker
// attempt runs all routes in its assigned slot and remembers which succeeded.
type deliveryAttempt struct {
	sent      map[string]bool
	err       error
	leaseLost atomic.Bool
}

func (a *deliveryAttempt) run(f func()) {
	if a == nil {
		go f()
	} else {
		f()
	}
}

func (a *deliveryAttempt) fail(err error) {
	if a != nil && a.err == nil {
		a.err = err
	}
}

func (a *deliveryAttempt) send(c *ctx.Context, subID int64, route string, f func(*ctx.Context)) {
	if a == nil {
		f(c)
		return
	}
	if a.leaseLost.Load() {
		// The renewal error is returned to the broker by ConsumeDelivery.
		return
	}
	// A route can contain a callback URL or token. Store only its digest.
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d/%s", subID, route))))
	if a.sent[key] {
		return
	}
	// A broken sender must not prevent other destinations from receiving
	// the alert, even if every attempt on this route panics.
	defer func() {
		if recovered := recover(); recovered != nil {
			a.fail(fmt.Errorf("notification route panic: %v", recovered))
		}
	}()
	if sender.TrackDelivery(c, f) {
		a.sent[key] = true
	} else {
		a.fail(errors.New("notification delivery failed"))
	}
}

// ConsumeDelivery is the synchronous RocketMQ acknowledgment boundary.
// A retry resumes the same history record and skips completed routes.
func (e *Consumer) ConsumeDelivery(id string, event *models.AlertCurEvent) (err error) {
	e.prepare(event)
	owner := uuid.NewString()
	result, err := models.ClaimAlertDelivery(e.persistCtx, models.DeliveryClaim{
		DeliveryID: id, Owner: owner, AlertEventSnapshot: models.SnapshotAlertEvent(event),
	})
	if err != nil {
		e.dispatch.Astats.CounterRuleEvalErrorTotal.WithLabelValues(fmt.Sprint(event.DatasourceId), "persist_event", event.GroupName, fmt.Sprint(event.RuleId)).Inc()
		return err
	}
	switch result.State {
	case "duplicate", "superseded":
		e.dispatch.Astats.RocketMQEvents.WithLabelValues(result.State).Inc()
		return nil
	case "dispatch":
		event.Id = result.EventID
	default:
		return errors.New("unconfirmed alert delivery claim")
	}

	attempt := &deliveryAttempt{sent: make(map[string]bool)}
	for _, key := range result.Sent {
		attempt.sent[key] = true
	}
	update := models.DeliveryUpdate{DeliveryID: id, Owner: owner}
	stop := make(chan struct{})
	renewed := make(chan error, 1)
	go func() {
		err := e.renewLease(update, stop)
		if err != nil {
			attempt.leaseLost.Store(true)
		}
		renewed <- err
	}()
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("dispatch panic delivery=%s: %v", id, recovered)
		}
		close(stop)
		err = errors.Join(err, <-renewed)
		if err != nil {
			update.Action = "retry"
			for key := range attempt.sent {
				update.Sent = append(update.Sent, key)
			}
		} else {
			update.Action = "complete"
		}
		err = errors.Join(err, models.UpdateAlertDelivery(e.persistCtx, update))
	}()
	e.notify(event, attempt)
	return attempt.err
}

func (e *Consumer) renewLease(update models.DeliveryUpdate, stop <-chan struct{}) error {
	update.Action = "renew"
	tick := time.NewTicker(models.DeliveryLease / 3)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return nil
		case <-tick.C:
			if err := models.UpdateAlertDelivery(e.persistCtx, update); err != nil {
				return err
			}
		}
	}
}
