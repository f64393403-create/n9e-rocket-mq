package queue

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ccfos/nightingale/v6/models"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// Run only against a disposable broker with automatic topic creation.
// The publisher and dispatcher use separate client instances and lifetimes.
func TestRocketMQBrokerDelivery(t *testing.T) {
	addr := os.Getenv("N9E_ROCKETMQ_TEST_ADDR")
	if addr == "" {
		t.Skip("set N9E_ROCKETMQ_TEST_ADDR to a disposable NameServer address")
	}
	cfg := outboxConfig(t)
	cfg.Enable = true
	cfg.NameServers = []string{addr}
	cfg.Topic = "n9e_test_" + uuid.NewString()
	cfg.ConsumerGroup = "dispatch_" + cfg.Topic
	cfg.Role = "producer"
	cfg.RetryDelayLevels = []int{1, 1}
	t.Logf("topic=%s group=%s", cfg.Topic, cfg.ConsumerGroup)
	stats := transportStats()
	p, err := OpenRocketMQ(cfg, 4, stats, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, p.Close()) })
	const total = 100
	for i := 0; i < total; i++ {
		require.NoError(t, p.Publish(&models.AlertCurEvent{RuleId: 1, Hash: fmt.Sprint(i), Severity: 1}))
	}
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(stats.RocketMQEvents.WithLabelValues("published")) == total
	}, time.Minute, 100*time.Millisecond)
	require.NoError(t, p.Close())
	cfg.Role = "consumer"
	var mu sync.Mutex
	seen := map[string][]time.Time{}
	ids := map[string]string{}
	c, err := OpenRocketMQ(cfg, 4, stats, func(id string, event *models.AlertCurEvent) error {
		mu.Lock()
		defer mu.Unlock()
		hash := event.Hash
		if old, ok := ids[hash]; ok && old != id {
			t.Errorf("delivery ID changed for %s", hash)
		}
		ids[hash] = id
		seen[hash] = append(seen[hash], time.Now())
		if hash == "0" || (hash == "1" && len(seen[hash]) == 1) {
			return errors.New("injected provider failure")
		}
		return nil
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(stats.RocketMQEvents.WithLabelValues("consumed")) == total-1 &&
			testutil.ToFloat64(stats.RocketMQEvents.WithLabelValues("dlq")) == 1
	}, 90*time.Second, 100*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, seen, total)
	require.Len(t, seen["0"], 3)
	require.Len(t, seen["1"], 2)
	require.GreaterOrEqual(t, seen["1"][1].Sub(seen["1"][0]), 500*time.Millisecond)
	t.Logf("dead-lettered delivery=%s topic=%%DLQ%%%s", ids["0"], cfg.ConsumerGroup)
}
