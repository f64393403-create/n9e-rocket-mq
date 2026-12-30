package router

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ccfos/nightingale/v6/alert/dispatch"
	"github.com/ccfos/nightingale/v6/alert/mute"
	"github.com/ccfos/nightingale/v6/alert/naming"
	"github.com/ccfos/nightingale/v6/alert/process"
	"github.com/ccfos/nightingale/v6/alert/queue"
	"github.com/ccfos/nightingale/v6/models"
	"github.com/ccfos/nightingale/v6/pkg/ginx"
	"github.com/ccfos/nightingale/v6/pkg/i18nx"
	"github.com/ccfos/nightingale/v6/pkg/poster"

	"github.com/gin-gonic/gin"
	"github.com/toolkits/pkg/logger"
)

func (rt *Router) pushEventToQueue(c *gin.Context) {
	var event *models.AlertCurEvent
	ginx.BindJSON(c, &event)
	if event == nil || event.RuleId <= 0 {
		ginx.Bomb(200, "event is illegal")
	}
	event.FE2DB()

	event.TagsMap = make(map[string]string)
	for i := 0; i < len(event.TagsJSON); i++ {
		pair := strings.TrimSpace(event.TagsJSON[i])
		if pair == "" {
			continue
		}

		arr := strings.SplitN(pair, "=", 2)
		if len(arr) != 2 {
			continue
		}

		event.TagsMap[arr[0]] = arr[1]
	}
	// 完全屏蔽：保持原有行为，按事件自身的 TriggerTime 判定，触发与恢复事件命中即丢弃
	hit, muteId, muteType := mute.EventMuteStrategy(event, rt.AlertMuteCache)
	if hit && muteType != models.MuteTypeNotifyOnly {
		logger.Infof("event_muted: rule_id=%d %s", event.RuleId, event.Hash)
		ginx.NewRender(c).Message(nil)
		return
	}

	// 只屏蔽通知的判定：恢复事件按恢复时刻（clock=当前时间）重判，
	// 避免 TriggerTime 早于「只屏蔽通知」窗口而漏判、导致窗口内的恢复通知被误发。
	if event.IsRecovered {
		hit, muteId, muteType = mute.EventMuteStrategy(event, rt.AlertMuteCache, time.Now().Unix())
	}
	if hit && muteType == models.MuteTypeNotifyOnly {
		// 事件照常入队产生/记录，仅打标，通知阶段据此跳过发送并写通知记录（含恢复事件）
		event.NotifyMuted = 1
		event.MuteId = muteId
	}

	if err := event.ParseRule("rule_name"); err != nil {
		event.RuleName = fmt.Sprintf("failed to parse rule name: %v", err)
	}

	if err := event.ParseRule("rule_note"); err != nil {
		event.RuleNote = fmt.Sprintf("failed to parse rule note: %v", err)
	}

	if err := event.ParseRule("annotations"); err != nil {
		event.RuleNote = fmt.Sprintf("failed to parse rule note: %v", err)
	}

	// 如果 rule_note 中有 ; 前缀，则使用 rule_note 替换 tags 中的内容
	if strings.HasPrefix(event.RuleNote, ";") {
		event.RuleNote = strings.TrimPrefix(event.RuleNote, ";")
		event.Tags = strings.ReplaceAll(event.RuleNote, " ", ",,")
		event.TagsJSON = strings.Split(event.Tags, ",,")
	} else {
		event.Tags = strings.Join(event.TagsJSON, ",,")
	}

	event.Callbacks = strings.Join(event.CallbacksJSON, " ")
	event.NotifyChannels = strings.Join(event.NotifyChannelsJSON, " ")
	event.NotifyGroups = strings.Join(event.NotifyGroupsJSON, " ")

	dispatch.LogEvent(event, "http_push_queue")
	var publisher queue.Publisher
	if rt.ExternalProcessors != nil {
		publisher = rt.ExternalProcessors.Publisher
	}
	if rt.Alert.RocketMQ.Enable && publisher == nil {
		eventPublishFailed(c)
		return
	}
	if err := publisher.Publish(event); err != nil {
		logger.Warningf("event:%s push_queue err: %v", event.Hash, err)
		if err == queue.ErrQueueFull && publisher == nil {
			ginx.Bomb(200, "event:%s push_queue err: queue is full", event.Hash)
		}
		eventPublishFailed(c)
		return
	}
	ginx.NewRender(c).Message(nil)
}

func eventPublishFailed(c *gin.Context) {
	ginx.NewRender(c).Message(i18nx.Translate(c.GetHeader("X-Language"), "Could not queue the alert event. Retry later."))
}

func (rt *Router) eventPersist(c *gin.Context) {
	var event *models.AlertCurEvent
	ginx.BindJSON(c, &event)
	event.FE2DB()
	err := models.EventPersist(rt.Ctx, event)
	ginx.NewRender(c).Data(event.Id, err)
}

func (rt *Router) claimDelivery(c *gin.Context) {
	var req models.DeliveryClaim
	ginx.BindJSON(c, &req)
	result, err := models.ClaimAlertDelivery(rt.Ctx, req)
	renderDelivery(c, req.DeliveryID, result, err)
}

func (rt *Router) updateDelivery(c *gin.Context) {
	var req models.DeliveryUpdate
	ginx.BindJSON(c, &req)
	err := models.UpdateAlertDelivery(rt.Ctx, req)
	renderDelivery(c, req.DeliveryID, err == nil, err)
}

func renderDelivery(c *gin.Context, id string, result any, err error) {
	if err != nil {
		logger.Warningf("alert delivery %q failed: %v", id, err)
		ginx.NewRender(c).Message(i18nx.Translate(c.GetHeader("X-Language"), "Could not confirm alert delivery. Retry later."))
		return
	}
	ginx.NewRender(c).Data(result, nil)
}

type eventForm struct {
	Alert         bool                  `json:"alert"`
	AnomalyPoints []models.AnomalyPoint `json:"vectors"`
	RuleId        int64                 `json:"rule_id"`
	DatasourceId  int64                 `json:"datasource_id"`
	Inhibit       bool                  `json:"inhibit"`
}

func (rt *Router) makeEvent(c *gin.Context) {
	var events []*eventForm
	ginx.BindJSON(c, &events)
	//now := time.Now().Unix()
	for i := 0; i < len(events); i++ {
		if events[i] == nil {
			ginx.Bomb(200, "event is illegal")
		}
		node, err := naming.DatasourceHashRing.GetNode(strconv.FormatInt(events[i].DatasourceId, 10), fmt.Sprintf("%d", events[i].RuleId))
		if err != nil {
			logger.Warningf("event(rule_id=%d ds_id=%d) get node err:%v", events[i].RuleId, events[i].DatasourceId, err)
			ginx.Bomb(200, "event node not exists")
		}

		if node != rt.Alert.Heartbeat.Endpoint {
			err := forwardEvent(events[i], node)
			if err != nil {
				logger.Warningf("event(rule_id=%d ds_id=%d) forward err:%v", events[i].RuleId, events[i].DatasourceId, err)
				ginx.Bomb(200, "event forward error")
			}
			continue
		}

		ruleWorker, exists := rt.ExternalProcessors.GetExternalAlertRule(events[i].DatasourceId, events[i].RuleId)
		logger.Debugf("handle event(rule_id=%d ds_id=%d) exists:%v", events[i].RuleId, events[i].DatasourceId, exists)
		if !exists {
			ginx.Bomb(200, "rule not exists")
		}

		if rt.Alert.RocketMQ.Enable {
			if ruleWorker.Publisher == nil {
				eventPublishFailed(c)
				return
			}
			if err := ruleWorker.HandleExternal(events[i].AnomalyPoints, events[i].Alert, events[i].Inhibit); err != nil {
				eventPublishFailed(c)
				return
			}
		} else if events[i].Alert {
			go ruleWorker.Handle(events[i].AnomalyPoints, "http", events[i].Inhibit)
		} else {
			for _, vector := range events[i].AnomalyPoints {
				readableString := vector.ReadableValue()
				go ruleWorker.RecoverSingle(false, process.Hash(events[i].RuleId, events[i].DatasourceId, vector), vector.Timestamp, &readableString)
			}
		}
	}
	ginx.NewRender(c).Message(nil)
}

// event 不归本实例处理，转发给对应的实例
func forwardEvent(event *eventForm, instance string) error {
	ur := fmt.Sprintf("http://%s/v1/n9e/make-event", instance)
	res, code, err := poster.PostJSON(ur, time.Second*5, []*eventForm{event}, 3)
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("forward event: HTTP status %d", code)
	}
	var response struct {
		Err string `json:"err"`
	}
	if len(res) != 0 {
		if err := json.Unmarshal(res, &response); err != nil {
			return fmt.Errorf("invalid forward response: %w", err)
		}
	}
	if response.Err != "" {
		return fmt.Errorf("forward event: %s", response.Err)
	}
	logger.Infof("forward event: result=succ url=%s code=%d rule_id=%d response=%s", ur, code, event.RuleId, string(res))
	return nil
}
