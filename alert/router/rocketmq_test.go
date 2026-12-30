package router

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ccfos/nightingale/v6/alert/aconf"
	"github.com/ccfos/nightingale/v6/alert/queue"
	"github.com/ccfos/nightingale/v6/conf"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/ccfos/nightingale/v6/pkg/ctx"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestBrokerHTTPIngressUsesPublisherAndReportsFailure(t *testing.T) {
	rt, engine := round5Router(t)
	round5EventQueue(t, 1)
	rt.Alert.RocketMQ = aconf.RocketMQ{Enable: true, Role: "producer"}
	rt.Config(engine)
	event := &models.AlertCurEvent{RuleId: 7, Hash: "abc", TagsJSON: []string{"host=web"}}
	require.NotEmpty(t, round5Request(t, engine, http.MethodPost, "/v1/n9e/event", event)["err"])
	require.Zero(t, queue.EventQueue.Len())
	var published *models.AlertCurEvent
	rt.ExternalProcessors.Publisher = func(e *models.AlertCurEvent) error { published = e; return nil }
	result := round5Request(t, engine, http.MethodPost, "/v1/n9e/event", event)
	require.Equal(t, "", result["err"])
	require.Equal(t, "web", published.TagsMap["host"])
	rt.ExternalProcessors.Publisher = func(e *models.AlertCurEvent) error { return errors.New("private outbox path") }
	result = round5Request(t, engine, http.MethodPost, "/v1/n9e/event", event)
	require.NotEmpty(t, result["err"])
	require.NotContains(t, result["err"], "private")
	require.Zero(t, queue.EventQueue.Len())
}

func TestBrokerHTTPForwardReportsRejections(t *testing.T) {
	for _, tc := range []struct {
		code int
		body string
	}{
		{http.StatusOK, `{"err":"outbox full"}`},
		{http.StatusBadGateway, `{}`},
		{http.StatusOK, `invalid`},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.code)
			_, _ = w.Write([]byte(tc.body))
		}))
		err := forwardEvent(&eventForm{RuleId: 42}, strings.TrimPrefix(server.URL, "http://"))
		server.Close()
		require.Error(t, err)
	}
}

func TestConsumerOnlyExcludesGenerationRoutes(t *testing.T) {
	rt, engine := round5Router(t)
	rt.Alert.RocketMQ = aconf.RocketMQ{Enable: true, Role: "consumer"}
	rt.Config(engine)
	for _, route := range engine.Routes() {
		require.NotContains(t, []string{"/v1/n9e/event", "/v1/n9e/make-event"}, route.Path)
	}
}

func TestRemoteDeliveryUsesCenterReceipt(t *testing.T) {
	rt, engine := round5Router(t)
	db := round5PersistDB(t, rt)
	require.NoError(t, db.AutoMigrate(&models.AlertEventDelivery{}))
	rt.Config(engine)
	server := httptest.NewServer(engine)
	defer server.Close()
	remote := ctx.NewContext(context.Background(), nil, false, conf.CenterApi{Addrs: []string{server.URL}, Timeout: 2000})
	id, err := uuid.NewV7()
	require.NoError(t, err)
	req := models.DeliveryClaim{DeliveryID: id.String(), Owner: uuid.NewString(), AlertEventSnapshot: models.SnapshotAlertEvent(&models.AlertCurEvent{RuleId: 7, Hash: "remote", Tags: "role=node", RuleConfig: `{"key":1}`})}
	result, err := models.ClaimAlertDelivery(remote, req)
	require.NoError(t, err)
	require.Positive(t, result.EventID)
	require.Equal(t, "dispatch", result.State)
	require.NoError(t, models.UpdateAlertDelivery(remote, models.DeliveryUpdate{DeliveryID: req.DeliveryID, Owner: req.Owner, Action: "complete"}))
	req.Owner = uuid.NewString()
	replay, err := models.ClaimAlertDelivery(remote, req)
	require.NoError(t, err)
	require.Equal(t, "duplicate", replay.State)
	require.Equal(t, result.EventID, replay.EventID)
	var events []models.AlertHisEvent
	require.NoError(t, db.Find(&events).Error)
	require.Len(t, events, 1)
	require.Equal(t, "role=node", events[0].Tags)
	require.Equal(t, req.RuleConfig, events[0].RuleConfig)
}
