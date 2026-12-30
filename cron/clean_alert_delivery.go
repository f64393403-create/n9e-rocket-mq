package cron

import (
	"time"

	"github.com/ccfos/nightingale/v6/models"
	"github.com/ccfos/nightingale/v6/pkg/cronx"
	"github.com/ccfos/nightingale/v6/pkg/ctx"
	"github.com/robfig/cron/v3"
	"github.com/toolkits/pkg/logger"
)

// CleanAlertDeliveries retains deduplication receipts independently of
// history retention, including for consumers running outside the center.
func CleanAlertDeliveries(c *ctx.Context) {
	job := cron.New(cron.WithChain(cronx.Recover("clean alert deliveries")))
	_, err := job.AddFunc("17 * * * *", func() {
		cutoff := time.Now().Add(-7 * 24 * time.Hour).Unix()
		for i := 0; i < 5000; i++ {
			n, err := models.DeleteAlertDeliveriesBefore(c, cutoff, 500)
			if err != nil {
				logger.Errorf("failed to clean alert delivery receipts: %v", err)
				return
			}
			if n < 500 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
	if err != nil {
		logger.Errorf("failed to schedule alert delivery cleanup: %v", err)
		return
	}
	job.Start()
}
