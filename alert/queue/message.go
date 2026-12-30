package queue

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ccfos/nightingale/v6/models"
	"github.com/google/uuid"
)

const (
	envelopeVersion = 1
	maxMessageBytes = 4 << 20
)

type envelope struct {
	Version int    `json:"version"`
	ID      string `json:"delivery_id"`
	models.AlertEventSnapshot
}

func encode(event *models.AlertCurEvent) (string, []byte, error) {
	if event == nil || event.RuleId <= 0 {
		return "", nil, errors.New("missing alert rule ID")
	}
	// A new occurrence gets a new ID, even for repeats and recoveries with
	// the same event hash. Every publish attempt reuses the stored bytes.
	id, err := uuid.NewV7()
	if err != nil {
		return "", nil, err
	}
	msg := envelope{Version: envelopeVersion, ID: id.String(), AlertEventSnapshot: models.SnapshotAlertEvent(event)}
	data, err := json.Marshal(msg)
	if err != nil {
		return "", nil, err
	}
	if len(data) > maxMessageBytes {
		return "", nil, fmt.Errorf("alert message exceeds %d bytes", maxMessageBytes)
	}
	return msg.ID, data, nil
}

func decode(data []byte) (*envelope, error) {
	var msg envelope
	if len(data) > maxMessageBytes {
		return nil, errors.New("oversized alert message")
	}
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("invalid alert message: %w", err)
	}
	if msg.Version != envelopeVersion {
		return nil, fmt.Errorf("unsupported alert message version %d", msg.Version)
	}
	if !models.ValidDeliveryID(msg.ID) || msg.Event == nil || msg.Event.RuleId <= 0 {
		return nil, errors.New("invalid alert delivery ID or event")
	}
	msg.Restore()
	return &msg, nil
}
