package process

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ccfos/nightingale/v6/alert/queue"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
)

func TestPublisherConcurrentExternalFires(t *testing.T) {
	p := round6Processor(t)
	var calls atomic.Int32
	p.Publisher = func(*models.AlertCurEvent) error {
		calls.Add(1)
		return nil
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// The scheduler reads the hash while the HTTP path refreshes
			// the cached rule and processes multiple concurrent fires.
			_ = p.Hash()
			point := models.AnomalyPoint{Labels: model.Metric{"host": "node"}, Timestamp: 100, Value: 9, Severity: 1}
			if err := p.HandleExternal([]models.AnomalyPoint{point}, true, false); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), calls.Load())
}

func TestPublisherFailurePreservesFireAndRecoveryEligibility(t *testing.T) {
	p := round6Processor(t)
	point := models.AnomalyPoint{Labels: model.Metric{"host": "node"}, Timestamp: 100, Value: 9, Severity: 1}
	points := []models.AnomalyPoint{point}
	hash := Hash(p.rule.Id, p.datasourceId, point)
	rejected := errors.New("outbox full")
	fail := true
	var sent []*models.AlertCurEvent
	p.Publisher = func(e *models.AlertCurEvent) error {
		if fail {
			return rejected
		}
		sent = append(sent, e.DeepCopy())
		return nil
	}
	require.ErrorIs(t, p.HandleExternal(points, true, false), rejected)
	_, exists := p.fires.Get(hash)
	require.False(t, exists)
	fail = false
	require.NoError(t, p.HandleExternal(points, true, false))
	before, exists := p.fires.Get(hash)
	require.True(t, exists)
	require.Equal(t, 1, before.NotifyCurNumber)
	require.Len(t, sent, 1)

	points[0].Timestamp = 115
	points[0].Value = 0
	fail = true
	require.ErrorIs(t, p.HandleExternal(points, false, false), rejected)
	stillActive, exists := p.fires.Get(hash)
	require.True(t, exists)
	require.False(t, stillActive.IsRecovered)
	require.Equal(t, int64(100), stillActive.LastEvalTime)
	fail = false
	require.NoError(t, p.HandleExternal(points, false, false))
	_, exists = p.fires.Get(hash)
	require.False(t, exists)
	require.Len(t, sent, 2)
	require.False(t, sent[0].IsRecovered)
	require.True(t, sent[1].IsRecovered)
	require.Equal(t, int64(115), sent[1].RecoverTime)
	require.Zero(t, queue.EventQueue.Len())
}
