package models

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ccfos/nightingale/v6/pkg/ctx"
	"github.com/ccfos/nightingale/v6/pkg/poster"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

// AlertEventDelivery is the durable receipt for one event occurrence.
// Only the newest occurrence for a hash has LatestHash set. Its unique
// index also serializes competing first writes on different center nodes.
type AlertEventDelivery struct {
	DeliveryID string   `gorm:"type:varchar(36);primaryKey"`
	LatestHash *string  `gorm:"type:varchar(128);unique"`
	EvalTime   int64    `gorm:"not null"`
	EventID    int64    `gorm:"not null"`
	Owner      string   `gorm:"type:varchar(36);not null"`
	LeaseUntil int64    `gorm:"not null"`
	Completed  bool     `gorm:"type:boolean;not null"`
	Sent       []string `gorm:"type:text;serializer:json"`
	UpdatedAt  int64    `gorm:"not null;index:idx_event_delivery_updated"`
}

func (AlertEventDelivery) TableName() string { return "alert_event_delivery" }

const (
	DeliveryLease      = 90 * time.Second
	DeliveryClaimPath  = "/v1/n9e/event-delivery/claim"
	DeliveryUpdatePath = "/v1/n9e/event-delivery/update"
)

type DeliveryClaim struct {
	DeliveryID string `json:"delivery_id"`
	Owner      string `json:"owner"`
	AlertEventSnapshot
}

type DeliveryResult struct {
	EventID int64    `json:"event_id"`
	State   string   `json:"state"`
	Sent    []string `json:"sent"`
}

type DeliveryUpdate struct {
	DeliveryID string   `json:"delivery_id"`
	Owner      string   `json:"owner"`
	Action     string   `json:"action"`
	Sent       []string `json:"sent"`
}

// ValidDeliveryID accepts the canonical UUIDv7 issued by the producer.
// Receipts compare these IDs to break ties within one evaluation second.
func ValidDeliveryID(id string) bool {
	u, err := uuid.Parse(id)
	return err == nil && u.Version() == 7 && u.String() == id
}

func validOwner(owner string) bool {
	u, err := uuid.Parse(owner)
	return err == nil && u != uuid.Nil && u.String() == owner
}

var sqliteDeliveryWriter sync.Mutex

// SQLite can reject a deferred transaction upgrading from reader to writer
// when several dispatchers claim events at once. Serialize just these short
// transactions. Notification I/O always runs outside this section.
func deliveryTransaction(c *ctx.Context, fn func(*gorm.DB) error) error {
	db := DB(c)
	switch db.Dialector.Name() {
	case "sqlite":
		sqliteDeliveryWriter.Lock()
		defer sqliteDeliveryWriter.Unlock()
		// Other writers (e.g. notification records) can still win the
		// lock between a read and a write. SQLite skips its busy timeout
		// on this upgrade. Restart the whole transaction with a fresh
		// snapshot, within a small budget before deferring to the broker.
		const sqliteBusy = 5
		deadline := time.Now().Add(50 * time.Millisecond)
		for delay := 2 * time.Millisecond; ; delay *= 2 {
			err := db.Transaction(fn)
			var sqlErr interface{ Code() int }
			if !errors.As(err, &sqlErr) || sqlErr.Code()&0xff != sqliteBusy || time.Now().Add(delay).After(deadline) {
				return err
			}
			time.Sleep(delay)
		}
	case "mysql", "postgres":
		// Row-level locking and conditional writes allow concurrent claims.
	}
	return db.Transaction(fn)
}

// ClaimAlertDelivery atomically saves history, updates the current alert
// and leases dispatch to one worker. Retrying a lost response with the same
// owner returns the original history ID.
func ClaimAlertDelivery(c *ctx.Context, req DeliveryClaim) (DeliveryResult, error) {
	var result DeliveryResult
	if !ValidDeliveryID(req.DeliveryID) || !validOwner(req.Owner) || req.Event == nil || req.Event.RuleId <= 0 {
		return result, errors.New("invalid alert delivery claim")
	}
	if !c.IsCenter {
		return poster.PostByUrlsWithRespRetry[DeliveryResult](c, DeliveryClaimPath, req, 2, 100*time.Millisecond)
	}
	err := deliveryTransaction(c, func(tx *gorm.DB) error {
		result = DeliveryResult{}
		now := time.Now().Unix()
		until := now + int64(DeliveryLease/time.Second)
		var receipt AlertEventDelivery
		q := tx.Where("delivery_id = ?", req.DeliveryID).Limit(1).Find(&receipt)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 0 {
			result.EventID = receipt.EventID
			if receipt.Completed {
				result.State = "duplicate"
				return nil
			}
			if receipt.Owner != req.Owner || receipt.LeaseUntil <= now {
				claim := tx.Model(&AlertEventDelivery{}).
					Where("delivery_id = ? AND owner = ? AND completed = ? AND lease_until <= ?", req.DeliveryID, receipt.Owner, false, now)
				if receipt.LatestHash != nil {
					// A recovery might have advanced the head since the read.
					claim = claim.Where("latest_hash = ?", *receipt.LatestHash)
				}
				claim = claim.Updates(map[string]any{"owner": req.Owner, "lease_until": until})
				if claim.Error != nil {
					return claim.Error
				}
				if claim.RowsAffected != 1 {
					return errors.New("alert delivery already claimed")
				}
			}
			// A newer repeat must not erase a failed route. Retry while
			// the original incident is still active, even after a repeat.
			if receipt.LatestHash == nil && req.Event.Status == 0 && req.Event.Hash != "" {
				active, err := sameActiveAlert(tx, req.Event)
				if err != nil {
					return err
				}
				if !active {
					result.State = "superseded"
					return updateDelivery(tx, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: req.Owner, Action: "complete"})
				}
			}
			result.State, result.Sent = "dispatch", receipt.Sent
			return nil
		}

		event := *req.Restore()
		receipt = AlertEventDelivery{
			DeliveryID: req.DeliveryID, Owner: req.Owner, LeaseUntil: until,
			EvalTime: event.LastEvalTime, EventID: event.Id,
		}
		if receipt.EvalTime == 0 {
			receipt.EvalTime = max(event.TriggerTime, event.RecoverTime)
		}
		result.State = "dispatch"
		if event.Status == 0 {
			txCtx := *c
			txCtx.DB = tx
			if err := receipt.persist(&txCtx, &event, now); err != nil {
				return err
			}
			if receipt.Completed {
				result.State = "superseded"
			}
		}
		result.EventID = receipt.EventID
		return tx.Create(&receipt).Error
	})
	return result, err
}

// Only consulted for a delayed occurrence that is no longer the latest.
// External events can omit first_trigger_time and retain trigger_time.
func sameActiveAlert(tx *gorm.DB, event *AlertCurEvent) (bool, error) {
	if event.IsRecovered {
		return false, nil
	}
	q := tx.Model(&AlertCurEvent{}).Where("hash = ? AND first_trigger_time = ?", event.Hash, event.FirstTriggerTime)
	if event.FirstTriggerTime == 0 {
		q = q.Where("trigger_time = ?", event.TriggerTime)
	}
	return Exists(q)
}

func (d *AlertEventDelivery) persist(c *ctx.Context, event *AlertCurEvent, now int64) error {
	if event.Hash != "" {
		var current AlertEventDelivery
		q := DB(c).Where("latest_hash = ?", event.Hash).Limit(1).Find(&current)
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 0 {
			// Delayed retries can cross a later recovery. Keep the history
			// without reverting current state or paging for an obsolete alert.
			if d.EvalTime < current.EvalTime || (d.EvalTime == current.EvalTime && d.DeliveryID < current.DeliveryID) {
				history := event.ToHis(c)
				if err := history.Add(c); err != nil {
					return err
				}
				d.EventID = history.Id
				active, err := sameActiveAlert(DB(c), event)
				if err != nil {
					return err
				}
				if !active {
					d.Completed, d.Owner, d.LeaseUntil = true, "", 0
				}
				return nil
			}
			// A concurrent writer must retry with a fresh view of the head.
			res := DB(c).Model(&AlertEventDelivery{}).
				Where("delivery_id = ? AND latest_hash = ? AND lease_until <= ?", current.DeliveryID, event.Hash, now).
				Updates(map[string]any{"latest_hash": nil, "owner": "", "lease_until": 0})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return errors.New("previous alert delivery still active")
			}
		}
		d.LatestHash = &event.Hash
	}
	if err := EventPersist(c, event); err != nil {
		return err
	}
	d.EventID = event.Id
	return nil
}

// UpdateAlertDelivery only allows the lease owner to renew, release a
// failed attempt, or commit a successful dispatch.
func UpdateAlertDelivery(c *ctx.Context, req DeliveryUpdate) error {
	if !ValidDeliveryID(req.DeliveryID) || !validOwner(req.Owner) {
		return errors.New("invalid alert delivery update")
	}
	if !c.IsCenter {
		ok, err := poster.PostByUrlsWithRespRetry[bool](c, DeliveryUpdatePath, req, 2, 100*time.Millisecond)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("unconfirmed alert delivery update")
		}
		return nil
	}
	return deliveryTransaction(c, func(tx *gorm.DB) error {
		return updateDelivery(tx, req)
	})
}

func updateDelivery(db *gorm.DB, req DeliveryUpdate) error {
	update := AlertEventDelivery{Sent: req.Sent}
	fields := []string{"owner", "lease_until", "completed", "sent", "updated_at"}
	switch req.Action {
	case "renew":
		fields = []string{"lease_until", "updated_at"}
		update.LeaseUntil = time.Now().Add(DeliveryLease).Unix()
	case "complete":
		update.Completed, update.Sent = true, nil
	case "retry":
	default:
		return fmt.Errorf("unknown alert delivery action %q", req.Action)
	}
	res := db.Model(&AlertEventDelivery{}).
		Where("delivery_id = ? AND owner = ? AND completed = ?", req.DeliveryID, req.Owner, false).
		Select(fields).Updates(&update)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 && req.Action == "renew" {
		// MySQL counts changed rows. A repeated renewal in the same
		// second can be a no-op even though this owner still holds it.
		held, err := Exists(db.Model(&AlertEventDelivery{}).
			Where("delivery_id = ? AND owner = ? AND completed = ? AND lease_until >= ?", req.DeliveryID, req.Owner, false, update.LeaseUntil))
		if err != nil || held {
			return err
		}
	}
	if res.RowsAffected != 1 {
		return errors.New("alert delivery lease lost")
	}
	return nil
}

// DeleteAlertDeliveriesBefore bounds each cleanup transaction on every DB.
func DeleteAlertDeliveriesBefore(c *ctx.Context, cutoff int64, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	var deleted int64
	err := deliveryTransaction(c, func(tx *gorm.DB) error {
		deleted = 0
		var ids []string
		if err := tx.Model(&AlertEventDelivery{}).Where("updated_at < ?", cutoff).
			Order("updated_at").Limit(limit).Pluck("delivery_id", &ids).Error; err != nil || len(ids) == 0 {
			return err
		}
		res := tx.Where("delivery_id IN ? AND updated_at < ?", ids, cutoff).Delete(&AlertEventDelivery{})
		deleted = res.RowsAffected
		return res.Error
	})
	return deleted, err
}
