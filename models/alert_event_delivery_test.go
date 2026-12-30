package models

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func claimForEvent(t *testing.T, event *AlertCurEvent) DeliveryClaim {
	t.Helper()
	id, err := uuid.NewV7()
	require.NoError(t, err)
	return DeliveryClaim{DeliveryID: id.String(), Owner: uuid.NewString(), AlertEventSnapshot: SnapshotAlertEvent(event)}
}

func TestAlertDeliveryClaimRetryAndComplete(t *testing.T) {
	c := pipelineContext(t, &AlertEventDelivery{}, &AlertCurEvent{}, &AlertHisEvent{})
	req := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "firing", LastEvalTime: 40, Tags: "service=web"})
	first, err := ClaimAlertDelivery(c, req)
	require.NoError(t, err)
	require.Equal(t, "dispatch", first.State)
	require.Positive(t, first.EventID)
	again, err := ClaimAlertDelivery(c, req)
	require.NoError(t, err)
	require.Equal(t, first, again)

	other := req
	other.Owner = uuid.NewString()
	_, err = ClaimAlertDelivery(c, other)
	require.ErrorContains(t, err, "already claimed")
	require.Error(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: other.Owner, Action: "complete"}))
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: req.Owner, Action: "retry", Sent: []string{"sent-1"}}))
	resume, err := ClaimAlertDelivery(c, other)
	require.NoError(t, err)
	require.Equal(t, first.EventID, resume.EventID)
	require.Equal(t, []string{"sent-1"}, resume.Sent)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: other.Owner, Action: "complete"}))
	dupe, err := ClaimAlertDelivery(c, req)
	require.NoError(t, err)
	require.Equal(t, "duplicate", dupe.State)
	require.Equal(t, first.EventID, dupe.EventID)
	var history []AlertHisEvent
	require.NoError(t, c.DB.Find(&history).Error)
	require.Len(t, history, 1)
	require.Equal(t, "service=web", history[0].Tags)
}

func TestAlertDeliveryLeaseAndConcurrentOwners(t *testing.T) {
	c := pipelineContext(t, &AlertEventDelivery{}, &AlertCurEvent{}, &AlertHisEvent{})
	db, err := c.DB.DB()
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	req := claimForEvent(t, &AlertCurEvent{RuleId: 8, Hash: "shared", LastEvalTime: 99})
	var won atomic.Int32
	var wg sync.WaitGroup
	for range 24 {
		wg.Add(1)
		go func(q DeliveryClaim) {
			defer wg.Done()
			q.Owner = uuid.NewString()
			q.Event = q.Event.DeepCopy()
			if _, err := ClaimAlertDelivery(c, q); err == nil {
				won.Add(1)
			}
		}(req)
	}
	wg.Wait()
	require.Equal(t, int32(1), won.Load())
	var first AlertEventDelivery
	require.NoError(t, c.DB.First(&first).Error)
	require.NoError(t, c.DB.Model(&first).Update("lease_until", 1).Error)
	second, err := ClaimAlertDelivery(c, req)
	require.NoError(t, err)
	require.Equal(t, first.EventID, second.EventID)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: req.Owner, Action: "renew"}))
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: req.Owner, Action: "renew"}))
	require.Error(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: first.Owner, Action: "renew"}))
	require.Error(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: first.Owner, Action: "complete"}))
}

func TestAlertDeliveryConcurrentDistinctHashes(t *testing.T) {
	c := pipelineContext(t, &AlertEventDelivery{}, &AlertCurEvent{}, &AlertHisEvent{})
	db, err := c.DB.DB()
	require.NoError(t, err)
	// Exercise the SQLite writer gate, without serializing via the pool.
	db.SetMaxOpenConns(8)
	const total = 64
	var wg sync.WaitGroup
	for i := range total {
		req := claimForEvent(t, &AlertCurEvent{RuleId: 5, Hash: fmt.Sprint("node-", i), LastEvalTime: 80})
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := ClaimAlertDelivery(c, req)
			if err != nil || res.State != "dispatch" {
				t.Errorf("claim %s got %+v, %v", req.Event.Hash, res, err)
				return
			}
			if err := UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: req.Owner, Action: "complete"}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	var count int64
	require.NoError(t, c.DB.Model(&AlertEventDelivery{}).Where("completed = ?", true).Count(&count).Error)
	require.EqualValues(t, total, count)
	require.NoError(t, c.DB.Model(&AlertHisEvent{}).Count(&count).Error)
	require.EqualValues(t, total, count)
}

type deliveryBusyError struct{}

func (deliveryBusyError) Error() string { return "database is locked" }
func (deliveryBusyError) Code() int     { return 517 } // SQLITE_BUSY_SNAPSHOT

func TestAlertDeliveryRestartsBusySQLiteTransaction(t *testing.T) {
	c := pipelineContext(t, &AlertEventDelivery{}, &AlertCurEvent{}, &AlertHisEvent{})
	// Simulate a competing writer after history has already been inserted.
	// Retrying only the failed statement would leave a partial transaction.
	attempts := 0
	require.NoError(t, c.DB.Callback().Create().After("gorm:create").Register("test:busy", func(db *gorm.DB) {
		if db.Statement.Table == "alert_cur_event" {
			attempts++
			if attempts == 1 {
				db.AddError(deliveryBusyError{})
			}
		}
	}))
	req := claimForEvent(t, &AlertCurEvent{RuleId: 5, Hash: "busy", LastEvalTime: 80})
	result, err := ClaimAlertDelivery(c, req)
	require.NoError(t, err)
	require.Equal(t, "dispatch", result.State)
	require.Equal(t, 2, attempts)
	var history []AlertHisEvent
	require.NoError(t, c.DB.Find(&history).Error)
	require.Len(t, history, 1)
	require.Equal(t, result.EventID, history[0].Id)
}

func TestAlertDeliveryRecoveryAndStaleRetry(t *testing.T) {
	c := pipelineContext(t, &AlertEventDelivery{}, &AlertCurEvent{}, &AlertHisEvent{})
	fire := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "shared", LastEvalTime: 40})
	_, err := ClaimAlertDelivery(c, fire)
	require.NoError(t, err)
	recovery := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "shared", LastEvalTime: 90, IsRecovered: true})
	_, err = ClaimAlertDelivery(c, recovery)
	require.Error(t, err)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: fire.DeliveryID, Owner: fire.Owner, Action: "retry"}))
	_, err = ClaimAlertDelivery(c, recovery)
	require.NoError(t, err)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: recovery.DeliveryID, Owner: recovery.Owner, Action: "complete"}))

	fire.Owner = uuid.NewString()
	retry, err := ClaimAlertDelivery(c, fire)
	require.NoError(t, err)
	require.Equal(t, "superseded", retry.State)
	late := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "shared", LastEvalTime: 50})
	res, err := ClaimAlertDelivery(c, late)
	require.NoError(t, err)
	require.Equal(t, "superseded", res.State)
	var count int64
	require.NoError(t, c.DB.Model(&AlertCurEvent{}).Count(&count).Error)
	require.Zero(t, count)
	require.NoError(t, c.DB.Model(&AlertHisEvent{}).Count(&count).Error)
	require.EqualValues(t, 3, count)
}

func TestAlertDeliveryRepeatKeepsPendingRoutesUntilRecovery(t *testing.T) {
	c := pipelineContext(t, &AlertEventDelivery{}, &AlertCurEvent{}, &AlertHisEvent{})
	fire := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "cpu", FirstTriggerTime: 20, LastEvalTime: 40})
	first, err := ClaimAlertDelivery(c, fire)
	require.NoError(t, err)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: fire.DeliveryID, Owner: fire.Owner, Action: "retry", Sent: []string{"email"}}))
	repeat := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "cpu", FirstTriggerTime: 20, LastEvalTime: 100})
	current, err := ClaimAlertDelivery(c, repeat)
	require.NoError(t, err)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: repeat.DeliveryID, Owner: repeat.Owner, Action: "complete"}))

	fire.Owner = uuid.NewString()
	resumed, err := ClaimAlertDelivery(c, fire)
	require.NoError(t, err)
	require.Equal(t, "dispatch", resumed.State)
	require.Equal(t, first.EventID, resumed.EventID)
	require.Equal(t, []string{"email"}, resumed.Sent)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: fire.DeliveryID, Owner: fire.Owner, Action: "retry"}))
	late := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "cpu", FirstTriggerTime: 20, LastEvalTime: 80})
	result, err := ClaimAlertDelivery(c, late)
	require.NoError(t, err)
	require.Equal(t, "dispatch", result.State)
	require.NoError(t, UpdateAlertDelivery(c, DeliveryUpdate{DeliveryID: late.DeliveryID, Owner: late.Owner, Action: "complete"}))
	var active AlertCurEvent
	require.NoError(t, c.DB.First(&active).Error)
	require.Equal(t, current.EventID, active.Id)
	recovery := claimForEvent(t, &AlertCurEvent{RuleId: 6, Hash: "cpu", FirstTriggerTime: 20, IsRecovered: true, LastEvalTime: 140})
	_, err = ClaimAlertDelivery(c, recovery)
	require.NoError(t, err)
	fire.Owner = uuid.NewString()
	obsolete, err := ClaimAlertDelivery(c, fire)
	require.NoError(t, err)
	require.Equal(t, "superseded", obsolete.State)
}

func TestAlertDeliveryRollbackAndCleanup(t *testing.T) {
	c := pipelineContext(t, &AlertEventDelivery{}, &AlertCurEvent{}, &AlertHisEvent{})
	// Reject the final receipt insert after the history and current writes.
	require.NoError(t, c.DB.Callback().Create().Before("gorm:create").Register("reject_receipt", func(tx *gorm.DB) {
		if tx.Statement.Table == "alert_event_delivery" {
			tx.AddError(errors.New("failed"))
		}
	}))
	req := claimForEvent(t, &AlertCurEvent{RuleId: 7, Hash: "rollback"})
	_, err := ClaimAlertDelivery(c, req)
	require.Error(t, err)
	for _, model := range []any{&AlertCurEvent{}, &AlertHisEvent{}, &AlertEventDelivery{}} {
		var n int64
		require.NoError(t, c.DB.Model(model).Count(&n).Error)
		require.Zero(t, n)
	}
	require.NoError(t, c.DB.Callback().Create().Remove("reject_receipt"))
	for i := 0; i < 3; i++ {
		result, err := ClaimAlertDelivery(c, claimForEvent(t, &AlertCurEvent{RuleId: 7, Status: 1, Id: 33}))
		require.NoError(t, err)
		require.EqualValues(t, 33, result.EventID)
	}
	cutoff := time.Now().Unix() - 30
	n, err := DeleteAlertDeliveriesBefore(c, cutoff, 2)
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = DeleteAlertDeliveriesBefore(c, time.Now().Unix()+10, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
}
