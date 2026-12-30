package queue

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/consumer"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/ccfos/nightingale/v6/alert/aconf"
	"github.com/ccfos/nightingale/v6/alert/astats"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func transportStats() *astats.Stats {
	return &astats.Stats{
		CounterAlertsTotal:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "alerts"}, []string{"cluster", "type", "group"}),
		RocketMQEvents:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "operations"}, []string{"result"}),
		RocketMQOutboxBytes: prometheus.NewGauge(prometheus.GaugeOpts{Name: "bytes"}),
		RocketMQInFlight:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "inflight"}),
	}
}

func outboxConfig(t *testing.T) aconf.RocketMQ {
	return aconf.RocketMQ{
		Topic: "alerts", ConsumerGroup: "dispatch", ProducerConcurrency: 4,
		OutboxPath: filepath.Join(t.TempDir(), "store", "outbox.db"), OutboxMaxBytes: 8 << 20,
		SendTimeoutMs: 3000, RetryDelayLevels: []int{1, 5},
	}
}

func TestRocketMQNameServerResolution(t *testing.T) {
	addresses := nameServers{"localhost:9876", "192.0.2.1:9877"}.Resolve()
	require.Contains(t, addresses, "127.0.0.1:9876")
	require.Contains(t, addresses, "192.0.2.1:9877")
	require.NoError(t, primitive.NamesrvAddr(addresses).Check())
}

func TestAlertEnvelopePreservesSnapshot(t *testing.T) {
	event := &models.AlertCurEvent{
		RuleId: 4, Severity: 1, Hash: "same", NotifyMuted: 1, MuteId: 33, MutedPersistNumber: 2, LastMutedPersistTime: 123,
		Tags: "host=n1", TagsJSON: []string{"host=n1"}, TagsMap: map[string]string{"host": "n1"},
		RuleConfig: `{"only_in_db":true}`, RuleConfigJson: map[string]any{"public": true},
		OriginalTags: "host=old", OriginalTagsJSON: []string{"host=old"},
		Callbacks: "first second", CallbacksJSON: []string{"first", "second"},
		NotifyGroups: "2 3", NotifyGroupsJSON: []string{"2", "3"}, NotifyChannels: "email",
		NotifyRuleIds: []int64{123}, Annotations: `{"key":"{{$value}}"}`, AnnotationsJSON: map[string]string{"key": "{{$value}}"},
	}
	want := event.DeepCopy()
	id, data, err := encode(event)
	require.NoError(t, err)
	event.IsRecovered = true
	event.TagsMap["host"] = "n2"
	event.NotifyRuleIds[0] = 124
	event.NotifyMuted = 0
	recoveryID, recovery, err := encode(event)
	require.NoError(t, err)
	require.NotEqual(t, id, recoveryID)
	first, err := decode(data)
	require.NoError(t, err)
	require.Equal(t, id, first.ID)
	require.Equal(t, want, first.Event)
	second, err := decode(recovery)
	require.NoError(t, err)
	require.Equal(t, event, second.Event)
}

type producerStub struct {
	rocketmq.Producer
	send func(ctx context.Context, msg *primitive.Message) (*primitive.SendResult, error)
}

func (s producerStub) SendSync(ctx context.Context, msgs ...*primitive.Message) (*primitive.SendResult, error) {
	return s.send(ctx, msgs[0])
}

func TestSendRequiresBrokerConfirmation(t *testing.T) {
	cfg := outboxConfig(t)
	for _, tc := range []struct {
		name   string
		result *primitive.SendResult
		err    error
	}{
		{"missing", nil, nil},
		{"unconfirmed", &primitive.SendResult{Status: primitive.SendFlushDiskTimeout}, nil},
		{"transport", nil, context.DeadlineExceeded},
		{"confirmed", &primitive.SendResult{Status: primitive.SendOK}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bus := &RocketMQ{cfg: cfg, producer: producerStub{send: func(ctx context.Context, m *primitive.Message) (*primitive.SendResult, error) {
				require.Equal(t, cfg.Topic, m.Topic)
				require.Equal(t, "test", m.GetKeys())
				require.Equal(t, []byte("test-data"), m.Body)
				return tc.result, tc.err
			}}}
			err := bus.send(context.Background(), "test", []byte("test-data"))
			if tc.name == "confirmed" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestOutboxSurvivesBrokerOutageAndRestart(t *testing.T) {
	cfg := outboxConfig(t)
	cfg.ProducerConcurrency = 1
	stats := transportStats()
	attempts := make(chan string, 4)
	first, err := openOutbox(cfg, stats, func(ctx context.Context, id string, data []byte) error {
		attempts <- id
		return errors.New("broker unavailable")
	})
	require.NoError(t, err)
	event := &models.AlertCurEvent{RuleId: 42, Hash: "h", NotifyMuted: 1}
	require.NoError(t, first.publish(event))
	event.NotifyMuted = 0
	var id string
	for i := 0; i < 2; i++ {
		select {
		case sent := <-attempts:
			if id == "" {
				id = sent
			}
			require.Equal(t, id, sent)
		case <-time.After(5 * time.Second):
			t.Fatal("missing publish attempt")
		}
	}
	require.Positive(t, testutil.ToFloat64(stats.RocketMQOutboxBytes))
	require.NoError(t, first.close())
	other := cfg
	other.Topic = "different"
	_, err = openOutbox(other, stats, nil)
	require.ErrorContains(t, err, "pending")
	replayed := make(chan *envelope, 1)
	second, err := openOutbox(cfg, stats, func(_ context.Context, sendID string, data []byte) error {
		msg, err := decode(data)
		if err != nil {
			return err
		}
		if msg.ID != sendID {
			return errors.New("replay changed delivery ID")
		}
		replayed <- msg
		return nil
	})
	require.NoError(t, err)
	select {
	case got := <-replayed:
		require.Equal(t, id, got.ID)
		require.Equal(t, 1, got.Event.NotifyMuted)
	case <-time.After(5 * time.Second):
		t.Fatal("outbox did not replay")
	}
	require.Eventually(t, func() bool { return testutil.ToFloat64(stats.RocketMQOutboxBytes) == 0 }, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, second.close())
	third, err := openOutbox(cfg, stats, nil)
	require.NoError(t, err)
	require.Zero(t, testutil.ToFloat64(stats.RocketMQOutboxBytes))
	require.NoError(t, third.close())
	require.Equal(t, 1.0, testutil.ToFloat64(stats.CounterAlertsTotal.WithLabelValues("", "alert", "")))
}

func TestOutboxRejectsUnstorableEvents(t *testing.T) {
	cfg := outboxConfig(t)
	cfg.OutboxMaxBytes = 1
	stats := transportStats()
	o, err := openOutbox(cfg, stats, nil)
	require.NoError(t, err)
	defer o.close()
	require.ErrorIs(t, o.publish(&models.AlertCurEvent{RuleId: 1}), ErrQueueFull)
	require.Error(t, o.publish(&models.AlertCurEvent{RuleId: 1, ExtraConfig: make(chan struct{})}))
	require.Error(t, o.publish(nil))
	require.ErrorContains(t, o.publish(&models.AlertCurEvent{RuleId: 1, RuleNote: strings.Repeat("x", maxMessageBytes)}), "exceeds")
	require.Zero(t, testutil.ToFloat64(stats.RocketMQOutboxBytes))
	require.Equal(t, 4.0, testutil.ToFloat64(stats.RocketMQEvents.WithLabelValues("rejected")))
}

func TestRocketMQCloseDrainsActiveDelivery(t *testing.T) {
	_, body, err := encode(&models.AlertCurEvent{RuleId: 7})
	require.NoError(t, err)
	started, finish := make(chan struct{}), make(chan struct{})
	bus := &RocketMQ{cfg: outboxConfig(t), stats: transportStats(), slots: make(chan struct{}, 1)}
	bus.handler = func(string, *models.AlertCurEvent) error {
		close(started)
		<-finish
		return nil
	}
	msg := &primitive.MessageExt{Message: *primitive.NewMessage("alerts", body)}
	result := make(chan consumer.ConsumeResult, 1)
	go func() {
		state, _ := bus.consume(context.Background(), msg)
		result <- state
	}()
	<-started
	closed := make(chan error, 1)
	go func() { closed <- bus.Close() }()
	select {
	case <-closed:
		close(finish)
		t.Fatal("closed while the handler was still running")
	case <-time.After(25 * time.Millisecond):
		close(finish)
	}
	require.Equal(t, consumer.ConsumeSuccess, <-result)
	require.NoError(t, <-closed)
	require.NoError(t, bus.Close())
	require.Error(t, bus.Publish(&models.AlertCurEvent{RuleId: 7}))
	state, err := bus.consume(context.Background(), msg)
	require.NoError(t, err)
	require.Equal(t, consumer.ConsumeRetryLater, state)
}

func TestOutboxConcurrentPublishAndConsumerLimit(t *testing.T) {
	const total = 300
	cfg := outboxConfig(t)
	stats := transportStats()
	var active, peak atomic.Int32
	var seen sync.Map
	var delivered atomic.Int32
	bus := &RocketMQ{cfg: cfg, stats: stats, slots: make(chan struct{}, 2)}
	bus.handler = func(id string, e *models.AlertCurEvent) error {
		current := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); current > old && !peak.CompareAndSwap(old, current); old = peak.Load() {
		}
		time.Sleep(100 * time.Microsecond)
		if _, exists := seen.LoadOrStore(e.Hash, id); exists {
			t.Errorf("duplicate delivery of %s", e.Hash)
		}
		delivered.Add(1)
		return nil
	}
	o, err := openOutbox(cfg, stats, func(ctx context.Context, id string, data []byte) error {
		res, err := bus.consume(ctx, &primitive.MessageExt{Message: *primitive.NewMessage(cfg.Topic, data)})
		if err != nil || res != consumer.ConsumeSuccess {
			return errors.New("delivery failed")
		}
		return nil
	})
	require.NoError(t, err)
	defer o.close()
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := o.publish(&models.AlertCurEvent{RuleId: 5, Hash: fmt.Sprintf("alert-%d", i)}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	require.Eventually(t, func() bool {
		return delivered.Load() == total && testutil.ToFloat64(stats.RocketMQOutboxBytes) == 0
	}, 15*time.Second, 5*time.Millisecond)
	require.LessOrEqual(t, peak.Load(), int32(2))
	require.Positive(t, peak.Load())
	require.Zero(t, testutil.ToFloat64(stats.RocketMQInFlight))
	require.Equal(t, float64(total), testutil.ToFloat64(stats.RocketMQEvents.WithLabelValues("published")))
}

func TestRocketMQRetryAndDeadLetterDecisions(t *testing.T) {
	_, data, err := encode(&models.AlertCurEvent{RuleId: 7})
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		data    []byte
		retries int32
		level   int
	}{
		{"success", data, 0, 0},
		{"first failure", data, 0, 1},
		{"panic", data, 1, 5},
		{"last failure", data, 2, -1},
		{"corrupt", []byte("{"), 0, -1},
		{"incompatible", []byte(`{"version":20}`), 0, -1},
		{"missing event", []byte(`{"version":1}`), 0, -1},
		{"noncanonical ID", []byte(`{"version":1,"delivery_id":"urn:uuid:00000000-0000-7000-8000-000000000001","event":{"rule_id":1}}`), 0, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bus := &RocketMQ{cfg: outboxConfig(t), stats: transportStats(), slots: make(chan struct{}, 1)}
			var called bool
			bus.handler = func(_ string, _ *models.AlertCurEvent) error {
				called = true
				switch tc.name {
				case "success":
					return nil
				case "panic":
					panic("test")
				}
				return errors.New("retry")
			}
			cc := primitive.NewConsumeConcurrentlyContext()
			result, err := bus.consume(primitive.WithConcurrentlyCtx(context.Background(), cc),
				&primitive.MessageExt{Message: *primitive.NewMessage("alerts", tc.data), ReconsumeTimes: tc.retries})
			require.NoError(t, err)
			require.Equal(t, bytes.Equal(tc.data, data), called)
			require.Equal(t, tc.level, cc.DelayLevelWhenNextConsume)
			if tc.level == 0 {
				require.Equal(t, consumer.ConsumeSuccess, result)
			} else {
				require.Equal(t, consumer.ConsumeRetryLater, result)
			}
			require.Zero(t, testutil.ToFloat64(bus.stats.RocketMQInFlight))
		})
	}
}
