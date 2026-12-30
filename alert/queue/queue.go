package queue

import (
	"errors"
	"time"

	"github.com/ccfos/nightingale/v6/alert/astats"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/toolkits/pkg/container/list"
)

var EventQueue = list.NewSafeListLimited(10000000)

var ErrQueueFull = errors.New("event queue is full")

// Publisher takes a snapshot before returning. A nil publisher uses the
// original in-process queue. Broker failures never fall back to that queue.
type Publisher func(*models.AlertCurEvent) error

func (p Publisher) Publish(event *models.AlertCurEvent) error {
	if p != nil {
		return p(event)
	}
	if !EventQueue.PushFront(event.DeepCopy()) {
		return ErrQueueFull
	}
	return nil
}

func ReportQueueSize(stats *astats.Stats) {
	for {
		time.Sleep(time.Second)

		stats.GaugeAlertQueueSize.Set(float64(EventQueue.Len()))
	}
}
