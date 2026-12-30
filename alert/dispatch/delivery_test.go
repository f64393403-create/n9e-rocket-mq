package dispatch

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/ccfos/nightingale/v6/alert/aconf"
	"github.com/ccfos/nightingale/v6/alert/sender"
	"github.com/ccfos/nightingale/v6/memsto"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/ccfos/nightingale/v6/pkg/ctx"
	"github.com/glebarez/sqlite"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestConsumeDeliveryStopsNewRoutesAfterLeaseLoss(t *testing.T) {
	d := round2Dispatch(t)
	a := &deliveryAttempt{sent: make(map[string]bool)}
	a.leaseLost.Store(true)
	a.send(d.ctx, 0, "callback", func(*ctx.Context) { t.Fatal("started a new route with a lost lease") })
	require.Empty(t, a.sent)
}

func TestConsumeDeliveryIsolatesRoutePanic(t *testing.T) {
	d := round2Dispatch(t)
	a := &deliveryAttempt{sent: make(map[string]bool)}
	a.send(d.ctx, 0, "broken", func(*ctx.Context) { panic("sender unavailable") })
	calls := 0
	for range 2 {
		a.send(d.ctx, 0, "working", func(*ctx.Context) { calls++ })
	}
	require.ErrorContains(t, a.err, "sender unavailable")
	require.Equal(t, 1, calls)
	require.Len(t, a.sent, 1)
}

func TestConsumeDeliveryRetriesOnlyFailedRoutes(t *testing.T) {
	d, messages := round7LegacyDispatch(t)
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&models.AlertCurEvent{}, &models.AlertHisEvent{}, &models.AlertEventDelivery{}))
	d.ctx.DB = db
	d.Astats = consumerStats()
	d.Astats.RocketMQEvents = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_broker_events"}, []string{"result"})
	d.Astats.AlertNotifyTotal = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_notifications"}, []string{"channel"})
	d.Astats.AlertNotifyErrorTotal = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_notification_errors"}, []string{"channel"})
	d.CallBacks = map[string]sender.CallBacker{models.DefaultDomain: &sender.DefaultCallBacker{}}
	c := NewConsumer(aconf.Alerting{}, d.ctx, d, nil, &memsto.AlertMuteCacheType{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	event := &models.AlertCurEvent{
		RuleId: 10, Hash: "cpu-high", RuleConfig: "{}", NotifyGroupsJSON: []string{"7"},
		NotifyChannelsJSON: []string{"email"}, CallbacksJSON: []string{server.URL},
	}
	id, err := uuid.NewV7()
	require.NoError(t, err)
	require.ErrorContains(t, c.ConsumeDelivery(id.String(), event.DeepCopy()), "notification delivery failed")
	require.Equal(t, int32(1), calls.Load())
	msg := round7RoutedMessage(t, messages)
	require.Positive(t, msg.Events[0].Id)

	var receipt models.AlertEventDelivery
	require.NoError(t, db.First(&receipt).Error)
	require.False(t, receipt.Completed)
	require.Empty(t, receipt.Owner)
	require.NotEmpty(t, receipt.Sent)
	require.Equal(t, msg.Events[0].Id, receipt.EventID)
	require.NoError(t, c.ConsumeDelivery(id.String(), event.DeepCopy()))
	require.NoError(t, c.ConsumeDelivery(id.String(), event.DeepCopy()))
	require.Empty(t, messages, "the successful channel must not run again")
	require.Equal(t, int32(2), calls.Load())
	require.Equal(t, 1.0, testutil.ToFloat64(d.Astats.RocketMQEvents.WithLabelValues("duplicate")))
	var history []models.AlertHisEvent
	require.NoError(t, db.Find(&history).Error)
	require.Len(t, history, 1)
	require.Equal(t, receipt.EventID, history[0].Id)
	require.NoError(t, db.First(&receipt).Error)
	require.True(t, receipt.Completed)
	require.Empty(t, receipt.Sent)
}

func TestConsumeDeliveryRequiresPersistenceAndReleasesOnPanic(t *testing.T) {
	d, messages := round7LegacyDispatch(t)
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	d.ctx.DB = db
	d.Astats = consumerStats()
	c := NewConsumer(aconf.Alerting{}, d.ctx, d, nil, &memsto.AlertMuteCacheType{})
	event := &models.AlertCurEvent{RuleId: 10, Hash: "cpu-high", RuleConfig: "{}", NotifyGroupsJSON: []string{"7"}, NotifyChannelsJSON: []string{"email"}}
	id, err := uuid.NewV7()
	require.NoError(t, err)
	require.Error(t, c.ConsumeDelivery(id.String(), event.DeepCopy()))
	require.Empty(t, messages)
	require.NoError(t, db.AutoMigrate(&models.AlertCurEvent{}, &models.AlertHisEvent{}, &models.AlertEventDelivery{}))
	hook := d.BeforeSenderHook
	d.BeforeSenderHook = func(*models.AlertCurEvent) bool { panic("hook crashed") }
	require.ErrorContains(t, c.ConsumeDelivery(id.String(), event.DeepCopy()), "hook crashed")
	require.Empty(t, messages)
	d.BeforeSenderHook = hook
	require.NoError(t, c.ConsumeDelivery(id.String(), event.DeepCopy()))
	require.Len(t, messages, 1)
	muted := event.DeepCopy()
	muted.Hash = "muted"
	muted.NotifyMuted = 1
	id, err = uuid.NewV7()
	require.NoError(t, err)
	require.NoError(t, c.ConsumeDelivery(id.String(), muted))
	require.Len(t, messages, 1)
	require.Equal(t, 1, sender.NotifyRecordQueue.Len())
	require.Equal(t, models.NotiStatusMuted, sender.NotifyRecordQueue.PopBack().(*models.NotificationRecord).Status)
}
