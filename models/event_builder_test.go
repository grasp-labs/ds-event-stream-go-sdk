package models

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEventBuilder_ValidEvent(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	require.NoError(t, err)
	assert.NotNil(t, event)
}

func TestEventBuilder_EmptyEventType(t *testing.T) {
	event, err := NewEventBuilder(
		"",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	assert.Error(t, err)
	assert.Nil(t, event)
	assert.Contains(t, err.Error(), "event_type cannot be empty")
}

func TestEventBuilder_EmptyEventSource(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	assert.Error(t, err)
	assert.Nil(t, event)
	assert.Contains(t, err.Error(), "event_source cannot be empty")
}

func TestEventBuilder_EmptyCreatedBy(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	assert.Error(t, err)
	assert.Nil(t, event)
	assert.Contains(t, err.Error(), "created_by cannot be empty")
}

func TestEventBuilder_NilMetadata(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		nil,
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	assert.Error(t, err)
	assert.Nil(t, event)
	assert.Contains(t, err.Error(), "metadata cannot be nil")
}

func TestEventBuilder_ZeroValueTenantId(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.Nil, // zero-value UUID
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	assert.Error(t, err)
	assert.Nil(t, event)
	assert.Contains(t, err.Error(), "tenant_id cannot be zero-value UUID")
}

func TestEventBuilder_ZeroValueSessionId(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.Nil, // zero-value UUID
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	assert.Error(t, err)
	assert.Nil(t, event)
	assert.Contains(t, err.Error(), "session_id cannot be zero-value UUID")
}

func TestEventBuilder_ZeroValueRequestId(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.Nil, // zero-value UUID
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	assert.Error(t, err)
	assert.Nil(t, event)
	assert.Contains(t, err.Error(), "request_id cannot be zero-value UUID")
}

func builder() *EventBuilder {
	return NewEventBuilder("test.event", "test-service", "test-user",
		uuid.New(), uuid.New(), uuid.New(), map[string]string{}, "")
}

func TestEventBuilder_IdAndTimestamp(t *testing.T) {
	id := uuid.New()
	at := time.Date(2027, 1, 1, 13, 0, 0, 0, time.FixedZone("CET", 3600))
	build := func(b *EventBuilder) string {
		event, err := b.WithId(id).WithTimestamp(at).WithPayload("p").Build()
		require.NoError(t, err)
		assert.Equal(t, id, event.Id())
		assert.Equal(t, at.UTC(), event.Timestamp())
		raw, err := event.AsJSON()
		require.NoError(t, err)
		return string(raw)
	}
	b := builder()
	assert.Equal(t, build(b), build(b), "an event sent again is the same event")

	_, err := builder().WithId(uuid.Nil).Build()
	assert.ErrorContains(t, err, "id cannot be zero-value UUID")
	_, err = builder().WithTimestamp(time.Time{}).Build()
	assert.ErrorContains(t, err, "timestamp cannot be zero")
}

func TestEventBuilder_WithoutTenant(t *testing.T) {
	event, err := builder().WithoutTenant().Build()
	require.NoError(t, err)
	raw, err := event.AsJSON()
	require.NoError(t, err)

	var read EventJson
	require.NoError(t, json.Unmarshal(raw, &read))
	assert.Equal(t, uuid.Nil, read.TenantId)
}

func TestEventBuilder_Parent(t *testing.T) {
	const parent = `{"run_id":"r","root_run_id":"r","posture":"plan","spawn_depth":0}`
	event, err := builder().WithParent(json.RawMessage(parent)).Build()
	require.NoError(t, err)
	raw, err := event.AsJSON()
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"parent":`+parent)

	var read EventJson
	require.NoError(t, json.Unmarshal(raw, &read))
	got, err := json.Marshal(read.Parent)
	require.NoError(t, err)
	assert.JSONEq(t, parent, string(got))

	event, err = builder().Build()
	require.NoError(t, err)
	raw, err = event.AsJSON()
	require.NoError(t, err)
	assert.NotContains(t, string(raw), `"parent"`)
}

func TestEventBuilder_HashFollowsTheEvent(t *testing.T) {
	b := builder()
	first, err := b.WithPayload("one").Build()
	require.NoError(t, err)
	second, err := b.WithPayload("two").Build()
	require.NoError(t, err)
	assert.NotEqual(t, first.Md5Hash(), second.Md5Hash())
}

func TestEventBuilder_EmptyMd5Hash(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"",
	).WithPayload(map[string]interface{}{"data": "test"}).Build()

	require.NoError(t, err)
	require.NotNil(t, event)
	assert.Regexp(t, "^[A-Fa-f0-9]{32}$", event.Md5Hash())
}

func TestEventBuilder_EmptyMd5HashWithoutPayload(t *testing.T) {
	// v1 consumers refuse an event without a hash, whether or not it has a payload.
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"",
	).Build()

	require.NoError(t, err)
	assert.Regexp(t, "^[A-Fa-f0-9]{32}$", event.Md5Hash())
}

func TestEventBuilder_InvalidMd5HashFormat(t *testing.T) {
	tests := []struct {
		name    string
		md5Hash string
	}{
		{"too short", "d41d8cd98f00b204"},
		{"too long", "d41d8cd98f00b204e9800998ecf8427e123"},
		{"invalid characters", "g41d8cd98f00b204e9800998ecf8427e"},
		{"spaces", "d41d8cd9 8f00b204e9800998ecf8427e"},
		{"special chars", "d41d8cd9-8f00-b204-e980-0998ecf8427e"},
		{"lowercase and uppercase mixed but wrong length", "D41D8CD"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event, err := NewEventBuilder(
				"test.event",
				"test-service",
				"test-user",
				uuid.New(),
				uuid.New(),
				uuid.New(),
				map[string]string{"key": "value"},
				tt.md5Hash,
			).WithPayload(map[string]interface{}{"data": "test"}).Build()

			assert.Error(t, err)
			assert.Nil(t, event)
			assert.Contains(t, err.Error(), "md5_hash must be a valid 32-character hex string")
		})
	}
}

func TestEventBuilder_ValidMd5HashFormats(t *testing.T) {
	tests := []struct {
		name    string
		md5Hash string
	}{
		{"lowercase", "d41d8cd98f00b204e9800998ecf8427e"},
		{"uppercase", "D41D8CD98F00B204E9800998ECF8427E"},
		{"mixed case", "D41d8Cd98F00b204E9800998eCf8427e"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event, err := NewEventBuilder(
				"test.event",
				"test-service",
				"test-user",
				uuid.New(),
				uuid.New(),
				uuid.New(),
				map[string]string{"key": "value"},
				tt.md5Hash,
			).Build()

			assert.NoError(t, err)
			assert.NotNil(t, event)
		})
	}
}

func TestEventBuilder_ValidMd5HashWithPayload(t *testing.T) {
	// Test that a valid MD5 hash with a payload passes validation
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"5d41402abc4b2a76b9719d911017c592", // MD5 hash of "hello"
	).WithPayload(map[string]interface{}{"data": "test"}).Build()

	require.NoError(t, err)
	assert.NotNil(t, event)

	// Verify the event can be marshaled to JSON
	jsonBytes, err := event.AsJSON()
	require.NoError(t, err)
	assert.NotEmpty(t, jsonBytes)
}

func TestEventBuilder_WithMethods(t *testing.T) {
	msg := "Test message"
	ownerId := "owner-123"

	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).WithMessage(msg).
		WithOwnerId(ownerId).
		WithPayload(map[string]interface{}{"data": "test"}).
		WithTags(map[string]string{"env": "test"}).
		Build()

	require.NoError(t, err)
	assert.NotNil(t, event)
}

func TestEvent_AsJSON_Marshaling(t *testing.T) {
	event, err := NewEventBuilder(
		"test.event",
		"test-service",
		"test-user",
		uuid.New(),
		uuid.New(),
		uuid.New(),
		map[string]string{"key": "value"},
		"d41d8cd98f00b204e9800998ecf8427e",
	).Build()

	require.NoError(t, err)

	// Get the JSON bytes
	jsonBytes, err := event.AsJSON()
	require.NoError(t, err)
	assert.NotEmpty(t, jsonBytes)

	// Unmarshal back
	var unmarshaled EventJson
	err = json.Unmarshal(jsonBytes, &unmarshaled)
	require.NoError(t, err)
	assert.Equal(t, "test.event", unmarshaled.EventType)
	assert.Equal(t, "test-service", unmarshaled.EventSource)
}

func TestEvent_AsJSON_RejectsNilEvent(t *testing.T) {
	var nilEvent *SealedEvent

	jsonBytes, err := nilEvent.AsJSON()
	assert.Error(t, err)
	assert.Nil(t, jsonBytes)
	assert.Contains(t, err.Error(), "event pointer is nil")
}
