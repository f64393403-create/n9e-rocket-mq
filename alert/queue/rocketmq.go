package queue

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/consumer"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/apache/rocketmq-client-go/v2/producer"
	"github.com/ccfos/nightingale/v6/alert/aconf"
	"github.com/ccfos/nightingale/v6/alert/astats"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/google/uuid"
	"github.com/toolkits/pkg/logger"
)

type Handler func(deliveryID string, event *models.AlertCurEvent) error

// The Go client requires numeric addresses. Resolve service names on each
// SDK refresh so changing container IPs do not require an engine restart.
type nameServers []string

func (n nameServers) Description() string { return "Alert.RocketMQ.NameServers" }

func (n nameServers) Resolve() []string {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var resolved []string
	for _, addr := range n {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			continue
		}
		if net.ParseIP(host) != nil {
			resolved = append(resolved, addr)
			continue
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			logger.Warningf("rocketmq: resolving NameServer %s: %v", host, err)
			continue
		}
		for _, ip := range ips {
			resolved = append(resolved, net.JoinHostPort(ip.String(), port))
		}
	}
	return resolved
}

// RocketMQ owns only the clients required by the selected process role.
type RocketMQ struct {
	cfg      aconf.RocketMQ
	stats    *astats.Stats
	producer rocketmq.Producer
	consumer rocketmq.PushConsumer
	outbox   *outbox
	handler  Handler
	slots    chan struct{}
	mu       sync.RWMutex
	closed   bool
}

func OpenRocketMQ(cfg aconf.RocketMQ, concurrency int, stats *astats.Stats, handler Handler) (*RocketMQ, error) {
	if !cfg.Enable || (cfg.Consumes() && handler == nil) {
		return nil, errors.New("invalid RocketMQ role or missing dispatch handler")
	}
	if err := cfg.Validate(concurrency); err != nil {
		return nil, err
	}
	r := &RocketMQ{cfg: cfg, stats: stats, handler: handler}
	credentials := primitive.Credentials{AccessKey: cfg.AccessKey, SecretKey: cfg.SecretKey}
	if cfg.Produces() {
		p, err := rocketmq.NewProducer(
			producer.WithNsResolver(nameServers(cfg.NameServers)),
			producer.WithGroupName("n9e-alert-producer"),
			producer.WithInstanceName(uuid.NewString()),
			producer.WithCredentials(credentials),
			producer.WithSendMsgTimeout(time.Duration(cfg.SendTimeoutMs)*time.Millisecond),
			producer.WithRetry(0), // The durable outbox owns retries and backoff.
		)
		if err != nil {
			return nil, err
		}
		if err = p.Start(); err != nil {
			return nil, err
		}
		r.producer = p
		r.outbox, err = openOutbox(cfg, stats, r.send)
		if err != nil {
			r.Close()
			return nil, fmt.Errorf("open RocketMQ outbox: %w", err)
		}
	}
	if cfg.Consumes() {
		r.slots = make(chan struct{}, concurrency)
		if err := r.subscribe(credentials); err != nil {
			r.Close()
			return nil, fmt.Errorf("subscribe to RocketMQ: %w", err)
		}
	}
	return r, nil
}

func (r *RocketMQ) subscribe(credentials primitive.Credentials) error {
	concurrency := cap(r.slots)
	c, err := rocketmq.NewPushConsumer(
		consumer.WithNsResolver(nameServers(r.cfg.NameServers)),
		consumer.WithGroupName(r.cfg.ConsumerGroup),
		consumer.WithInstance(uuid.NewString()),
		consumer.WithCredentials(credentials),
		consumer.WithConsumerModel(consumer.Clustering),
		consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
		consumer.WithConsumeMessageBatchMaxSize(1),
		consumer.WithConsumeGoroutineNums(concurrency),
		consumer.WithPullBatchSize(int32(min(32, concurrency))),
		consumer.WithPullThresholdForQueue(int64(2*concurrency)),
		consumer.WithPullThresholdSizeForQueue(16),
		consumer.WithMaxReconsumeTimes(int32(len(r.cfg.RetryDelayLevels))),
	)
	if err != nil {
		return err
	}
	if err := c.Subscribe(r.cfg.Topic, consumer.MessageSelector{}, r.consume); err != nil {
		return err
	}
	if err := c.Start(); err != nil {
		return err
	}
	r.consumer = c
	return nil
}

func (r *RocketMQ) Publish(event *models.AlertCurEvent) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed || r.outbox == nil {
		return errors.New("RocketMQ publisher is unavailable")
	}
	return r.outbox.publish(event)
}

func (r *RocketMQ) send(ctx context.Context, id string, data []byte) error {
	msg := primitive.NewMessage(r.cfg.Topic, data).WithKeys([]string{id})
	result, err := r.producer.SendSync(ctx, msg)
	if err != nil {
		return err
	}
	if result == nil || result.Status != primitive.SendOK {
		return errors.New("RocketMQ did not confirm durable send")
	}
	return nil
}

func (r *RocketMQ) consume(ctx context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
	// The SDK limits the event and retry topics separately. Bound both
	// together, and keep the slot until the synchronous handler returns.
	r.slots <- struct{}{}
	defer func() { <-r.slots }()
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return consumer.ConsumeRetryLater, nil
	}
	r.stats.RocketMQInFlight.Inc()
	defer r.stats.RocketMQInFlight.Dec()
	for _, msg := range msgs {
		env, err := decode(msg.Body)
		permanent := err != nil
		var deliveryID string
		if err == nil {
			deliveryID = env.ID
			err = r.handle(env)
		}
		if err == nil {
			r.stats.RocketMQEvents.WithLabelValues("consumed").Inc()
			continue
		}

		// A negative level asks the broker to move the original message
		// directly to %DLQ%<group>. Never ack and republish in two steps.
		level := -1
		if n := int(msg.ReconsumeTimes); !permanent && n >= 0 && n < len(r.cfg.RetryDelayLevels) {
			level = r.cfg.RetryDelayLevels[n]
			r.stats.RocketMQEvents.WithLabelValues("retry").Inc()
		} else {
			r.stats.RocketMQEvents.WithLabelValues("dlq").Inc()
		}
		if cc, ok := primitive.GetConcurrentlyCtx(ctx); ok {
			cc.DelayLevelWhenNextConsume = level
		}
		logger.Warningf("rocketmq: group=%s delivery=%s message=%s retries=%d delay_level=%d error=%v",
			r.cfg.ConsumerGroup, deliveryID, msg.MsgId, msg.ReconsumeTimes, level, err)
		return consumer.ConsumeRetryLater, nil
	}
	return consumer.ConsumeSuccess, nil
}

func (r *RocketMQ) handle(msg *envelope) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("dispatch panic delivery=%s: %v", msg.ID, recovered)
		}
	}()
	return r.handler(msg.ID, msg.Event)
}

// Close drains active handlers and stops publishing. Unconfirmed sends
// remain on disk for the next process to pick up.
func (r *RocketMQ) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()

	var err error
	if r.consumer != nil {
		err = r.consumer.Shutdown()
	}
	if r.outbox != nil {
		err = errors.Join(err, r.outbox.close())
	}
	if r.producer != nil {
		err = errors.Join(err, r.producer.Shutdown())
	}
	return err
}
