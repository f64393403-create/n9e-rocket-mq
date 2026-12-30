package aconf

import (
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
)

// RocketMQ configures the handoff between evaluation and dispatch.
// RetryDelayLevels contains one broker delay level for each allowed retry.
type RocketMQ struct {
	Enable              bool
	Role                string
	NameServers         []string
	Topic               string
	ConsumerGroup       string
	AccessKey           string
	SecretKey           string
	ProducerConcurrency int
	SendTimeoutMs       int
	OutboxPath          string
	OutboxMaxBytes      int64
	RetryDelayLevels    []int
}

func (r RocketMQ) Produces() bool { return !r.Enable || r.Role != "consumer" }
func (r RocketMQ) Consumes() bool { return !r.Enable || r.Role != "producer" }

func (r *RocketMQ) setDefaults() {
	if !r.Enable {
		return
	}
	if r.Role == "" {
		r.Role = "both"
	}
	if r.Topic == "" {
		r.Topic = "n9e-alert-events"
	}
	if r.ConsumerGroup == "" {
		r.ConsumerGroup = "n9e-alert-dispatch"
	}
	if r.ProducerConcurrency == 0 {
		r.ProducerConcurrency = 8
	}
	if r.SendTimeoutMs == 0 {
		r.SendTimeoutMs = 3000
	}
	if r.OutboxPath == "" {
		r.OutboxPath = "data/alert-rocketmq.db"
	}
	if r.OutboxMaxBytes == 0 {
		r.OutboxMaxBytes = 1 << 30
	}
	if r.RetryDelayLevels == nil {
		r.RetryDelayLevels = []int{3, 4, 5, 6, 7, 8, 9, 10}
	}
}

var rocketMQName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,127}$`)

func (r RocketMQ) Validate(notifyConcurrency int) error {
	if !r.Enable {
		return nil
	}
	switch r.Role {
	case "producer", "consumer", "both":
	default:
		return fmt.Errorf("Alert.RocketMQ.Role must be producer, consumer or both")
	}
	if len(r.NameServers) == 0 {
		return fmt.Errorf("Alert.RocketMQ.NameServers is required")
	}
	for _, addr := range r.NameServers {
		host, port, err := net.SplitHostPort(addr)
		n, parseErr := strconv.Atoi(port)
		if err != nil || host == "" || strings.ContainsAny(host, " /;\t\n") || parseErr != nil || n < 1 || n > 65535 {
			return fmt.Errorf("Alert.RocketMQ.NameServers must contain host:port addresses")
		}
	}
	if !rocketMQName.MatchString(r.Topic) || !rocketMQName.MatchString(r.ConsumerGroup) {
		return fmt.Errorf("Alert.RocketMQ.Topic and ConsumerGroup must use 1–127 letters, numbers, hyphens or underscores")
	}
	if (r.AccessKey == "") != (r.SecretKey == "") {
		return fmt.Errorf("Alert.RocketMQ.AccessKey and SecretKey must be supplied together")
	}
	if r.Produces() {
		if r.ProducerConcurrency < 1 || r.ProducerConcurrency > 1024 || r.SendTimeoutMs < 1 || r.SendTimeoutMs > 60000 {
			return fmt.Errorf("Alert.RocketMQ requires ProducerConcurrency in [1,1024] and SendTimeoutMs in [1,60000]")
		}
		if strings.TrimSpace(r.OutboxPath) == "" || r.OutboxMaxBytes < 1 {
			return fmt.Errorf("Alert.RocketMQ requires OutboxPath and positive OutboxMaxBytes")
		}
	}
	if r.Consumes() {
		if notifyConcurrency < 1 || notifyConcurrency > 1024 {
			return fmt.Errorf("Alert.Alerting.NotifyConcurrency must be in [1,1024] for RocketMQ")
		}
		if len(r.RetryDelayLevels) > 32 {
			return fmt.Errorf("Alert.RocketMQ.RetryDelayLevels supports at most 32 retries")
		}
		for _, level := range r.RetryDelayLevels {
			if level < 1 || level > 18 {
				return fmt.Errorf("Alert.RocketMQ.RetryDelayLevels must contain levels in [1,18]")
			}
		}
	}
	return nil
}
