package queue

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ccfos/nightingale/v6/alert/aconf"
	"github.com/ccfos/nightingale/v6/alert/astats"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/toolkits/pkg/logger"
	bolt "go.etcd.io/bbolt"
)

var pendingBucket = []byte("pending")

// The outbox is private to one producer process. It contains only messages
// still awaiting a positive broker response. The bucket sequence tracks the
// payload size in the same transaction as each insert/delete.
type outbox struct {
	db      *bolt.DB
	limit   uint64
	timeout time.Duration
	stats   *astats.Stats
	send    func(context.Context, string, []byte) error
	wake    chan struct{}
	writes  chan struct{}
	cancel  context.CancelFunc
	workers sync.WaitGroup

	mu       sync.Mutex
	last     string
	inFlight map[string]bool
}

func openOutbox(cfg aconf.RocketMQ, stats *astats.Stats, send func(context.Context, string, []byte) error) (*outbox, error) {
	if err := os.MkdirAll(filepath.Dir(cfg.OutboxPath), 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(cfg.OutboxPath, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	db.MaxBatchDelay = time.Millisecond
	var size uint64
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(pendingBucket)
		if err != nil {
			return err
		}
		size = b.Sequence()
		meta, err := tx.CreateBucketIfNotExists([]byte("meta"))
		if err != nil {
			return err
		}
		if size > 0 && string(meta.Get([]byte("topic"))) != cfg.Topic {
			return errors.New("cannot change RocketMQ topic with pending outbox messages")
		}
		return meta.Put([]byte("topic"), []byte(cfg.Topic))
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	stats.RocketMQOutboxBytes.Set(float64(size))
	ctx, cancel := context.WithCancel(context.Background())
	o := &outbox{
		db: db, limit: uint64(cfg.OutboxMaxBytes), timeout: time.Duration(cfg.SendTimeoutMs) * time.Millisecond,
		stats: stats, send: send, cancel: cancel, wake: make(chan struct{}, cfg.ProducerConcurrency),
		writes:   make(chan struct{}, min(64, max(16, cfg.ProducerConcurrency*2))),
		inFlight: make(map[string]bool),
	}
	for i := 0; i < cfg.ProducerConcurrency; i++ {
		o.workers.Add(1)
		go o.run(ctx)
	}
	return o, nil
}

func (o *outbox) publish(event *models.AlertCurEvent) error {
	// Bound the number of encoded payloads waiting on an fsync. The
	// broker send workers are independent of these short write batches.
	o.writes <- struct{}{}
	defer func() { <-o.writes }()
	id, data, err := encode(event)
	if err == nil {
		err = o.db.Batch(func(tx *bolt.Tx) error {
			b := tx.Bucket(pendingBucket)
			size := b.Sequence() + uint64(len(data))
			if size > o.limit {
				return ErrQueueFull
			}
			if err := b.Put([]byte(id), data); err != nil {
				return err
			}
			return b.SetSequence(size)
		})
	}
	if err != nil {
		o.stats.RocketMQEvents.WithLabelValues("rejected").Inc()
		return err
	}
	o.stats.RocketMQOutboxBytes.Add(float64(len(data)))
	o.stats.RocketMQEvents.WithLabelValues("accepted").Inc()
	o.stats.CountAlert(event.Cluster, event.GroupName, event.IsRecovered)
	select {
	case o.wake <- struct{}{}:
	default:
	}
	return nil
}

// next reserves at most one body per worker. Rotate past failed sends so
// one message rejected by the broker cannot block unrelated alerts.
func (o *outbox) next() (string, []byte, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var id string
	var body []byte
	err := o.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(pendingBucket).Cursor()
		last := []byte(o.last)
		k, v := c.Seek(last)
		if k != nil && bytes.Equal(k, last) {
			k, v = c.Next()
		}
		for n := 0; n <= len(o.inFlight); n++ {
			if k == nil {
				k, v = c.First()
			}
			if k == nil {
				break
			}
			if !o.inFlight[string(k)] {
				id, body = string(k), bytes.Clone(v)
				o.last, o.inFlight[id] = id, true
				break
			}
			k, v = c.Next()
		}
		return nil
	})
	return id, body, err
}

func (o *outbox) deliver(ctx context.Context, id string, data []byte) error {
	defer func() {
		o.mu.Lock()
		delete(o.inFlight, id)
		o.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	if err := o.send(ctx, id, data); err != nil {
		return err
	}
	err := o.db.Batch(func(tx *bolt.Tx) error {
		b := tx.Bucket(pendingBucket)
		if err := b.Delete([]byte(id)); err != nil {
			return err
		}
		return b.SetSequence(b.Sequence() - uint64(len(data)))
	})
	if err != nil {
		return fmt.Errorf("retire outbox message: %w", err)
	}
	o.stats.RocketMQOutboxBytes.Sub(float64(len(data)))
	o.stats.RocketMQEvents.WithLabelValues("published").Inc()
	return nil
}

func (o *outbox) run(ctx context.Context) {
	defer o.workers.Done()
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		id, data, err := o.next()
		if err == nil && id == "" {
			select {
			case <-ctx.Done():
				return
			case <-o.wake:
				continue
			}
		}
		if err == nil {
			err = o.deliver(ctx, id, data)
		}
		if err == nil {
			backoff = 100 * time.Millisecond
			continue
		}
		if ctx.Err() != nil {
			return
		}
		o.stats.RocketMQEvents.WithLabelValues("publish_retry").Inc()
		logger.Warningf("rocketmq: publish delivery=%s failed, retained in outbox: %v", id, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff + rand.N(backoff)):
		}
		backoff = min(backoff*2, 15*time.Second)
	}
}

func (o *outbox) close() error {
	o.cancel()
	o.workers.Wait()
	return o.db.Close()
}
