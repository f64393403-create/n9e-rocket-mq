package models

// AlertEventSnapshot preserves the exact pre-dispatch state across the broker
// and center API. Many fields used by templates, muting and persistence are
// intentionally absent from the public AlertCurEvent JSON representation.
type AlertEventSnapshot struct {
	Event                *AlertCurEvent `json:"event"`
	RuleConfig           string         `json:"raw_rule_config"`
	Callbacks            string         `json:"raw_callbacks"`
	NotifyChannels       string         `json:"raw_notify_channels"`
	NotifyGroups         string         `json:"raw_notify_groups"`
	Tags                 string         `json:"raw_tags"`
	OriginalTags         string         `json:"raw_original_tags"`
	Annotations          string         `json:"raw_annotations"`
	NotifyMuted          int            `json:"notify_muted"`
	MuteId               int64          `json:"mute_id"`
	LastMutedPersistTime int64          `json:"last_muted_persist_time"`
	MutedPersistNumber   int            `json:"muted_persist_number"`
}

// SnapshotAlertEvent is for immediate serialization. It borrows the event
// until marshalling completes.
func SnapshotAlertEvent(e *AlertCurEvent) AlertEventSnapshot {
	return AlertEventSnapshot{
		Event: e, RuleConfig: e.RuleConfig, Callbacks: e.Callbacks,
		NotifyChannels: e.NotifyChannels, NotifyGroups: e.NotifyGroups,
		Tags: e.Tags, OriginalTags: e.OriginalTags, Annotations: e.Annotations,
		NotifyMuted: e.NotifyMuted, MuteId: e.MuteId,
		LastMutedPersistTime: e.LastMutedPersistTime, MutedPersistNumber: e.MutedPersistNumber,
	}
}

func (s AlertEventSnapshot) Restore() *AlertCurEvent {
	e := s.Event
	if e != nil {
		e.RuleConfig, e.Callbacks = s.RuleConfig, s.Callbacks
		e.NotifyChannels, e.NotifyGroups = s.NotifyChannels, s.NotifyGroups
		e.Tags, e.OriginalTags, e.Annotations = s.Tags, s.OriginalTags, s.Annotations
		e.NotifyMuted, e.MuteId = s.NotifyMuted, s.MuteId
		e.LastMutedPersistTime, e.MutedPersistNumber = s.LastMutedPersistTime, s.MutedPersistNumber
	}
	return e
}
