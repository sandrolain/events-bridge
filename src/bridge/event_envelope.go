package bridge

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/fxamacker/cbor/v2"
	"github.com/sandrolain/events-bridge/src/common/limits"
	"github.com/sandrolain/events-bridge/src/connectors"
	"github.com/sandrolain/events-bridge/src/message"
)

const (
	eventMetadataPrefix = "eb.event."
	eventExpiresKey     = eventMetadataPrefix + "expires"
	// internalSourceType is the core source that consumes derived events.
	internalSourceType = "internal"
	passRunnerType     = "pass"
	emitRunnerType     = "emit"
)

type eventEnvelope struct {
	Metadata map[string]string `cbor:"metadata"`
	Data     []byte            `cbor:"data"`
	Trace    map[string]string `cbor:"trace,omitempty"`
}

func encodeEventEnvelope(envelope eventEnvelope) ([]byte, error) {
	return cbor.Marshal(envelope)
}

func decodeEventEnvelope(data []byte) (eventEnvelope, error) {
	// Metadata values are not required to be UTF-8, and the encoder stores them unchanged.
	mode, err := cbor.DecOptions{UTF8: cbor.UTF8DecodeInvalid}.DecMode()
	if err != nil {
		return eventEnvelope{}, err
	}
	var envelope eventEnvelope
	if err := mode.Unmarshal(data, &envelope); err != nil {
		return eventEnvelope{}, err
	}
	return envelope, nil
}

func buildEventEnvelope(msg *message.RunnerInput, source connectors.Source, sourceType, pipeline, stage string, index int, topic, eventType string, selected []string, trace map[string]string, expires time.Time) (eventEnvelope, string, error) {
	metadata, err := msg.GetAllMetadata()
	if err != nil {
		return eventEnvelope{}, "", fmt.Errorf("read event metadata: %w", err)
	}
	data, err := msg.GetData()
	if err != nil {
		return eventEnvelope{}, "", fmt.Errorf("read event data: %w", err)
	}
	if err := limits.ValidateDataSize(len(data)); err != nil {
		return eventEnvelope{}, "", err
	}

	credentials := make(map[string]struct{})
	for _, key := range msg.CredentialMetadataKeys() {
		credentials[strings.ToLower(key)] = struct{}{}
	}
	allowed := make(map[string]struct{}, len(selected))
	for _, key := range selected {
		allowed[key] = struct{}{}
	}
	filtered := make(map[string]string, len(metadata)+8)
	for key, value := range metadata {
		lower := strings.ToLower(key)
		if selected != nil {
			if _, ok := allowed[key]; !ok {
				continue
			}
		}
		if _, ok := credentials[lower]; ok || strings.HasPrefix(lower, "http.") || strings.HasPrefix(lower, "reply.") || strings.HasPrefix(lower, eventMetadataPrefix) {
			continue
		}
		filtered[key] = value
	}

	parentBytes := msg.GetID()
	parentID := string(parentBytes)
	if !utf8.Valid(parentBytes) {
		parentID = hex.EncodeToString(parentBytes)
	}
	stable := sourceType == internalSourceType
	if _, ok := source.(connectors.StableEventIDSource); ok {
		stable = true
	}
	if len(parentBytes) == 0 || sourceType == "mongodb" && bytes.Equal(parentBytes, []byte(mongoFallbackID)) {
		stable = false
	}
	eventID, err := deriveEventID(parentID, pipeline, stage, index, topic, stable)
	if err != nil {
		return eventEnvelope{}, "", err
	}

	rootID, depth, err := eventLineage(msg, sourceType, parentID)
	if err != nil {
		return eventEnvelope{}, "", err
	}
	// A source without message IDs leaves no root to correlate on, so the first derived
	// event starts the chain.
	if rootID == "" {
		rootID = eventID
	}
	filtered[eventMetadataPrefix+"id"] = eventID
	filtered[eventMetadataPrefix+"type"] = eventType
	filtered[eventMetadataPrefix+"topic"] = topic
	filtered[eventMetadataPrefix+"time"] = time.Now().UTC().Format(time.RFC3339Nano)
	filtered[eventMetadataPrefix+"source"] = pipeline
	filtered[eventMetadataPrefix+"parentId"] = parentID
	filtered[eventMetadataPrefix+"rootId"] = rootID
	filtered[eventMetadataPrefix+"depth"] = strconv.Itoa(depth)
	if !expires.IsZero() {
		filtered[eventExpiresKey] = expires.UTC().Format(time.RFC3339Nano)
	}
	if err := limits.ValidateMetadata(filtered); err != nil {
		return eventEnvelope{}, "", fmt.Errorf("event metadata: %w", err)
	}
	return eventEnvelope{Metadata: filtered, Data: data, Trace: trace}, eventID, nil
}

// eventLineage returns the root ID and depth of an event derived from msg. Inherited values
// are read from the source metadata, and only when the source is internal, so that an external
// client or a runner cannot set them.
func eventLineage(msg *message.RunnerInput, sourceType, parentID string) (string, int, error) {
	if sourceType != internalSourceType {
		return parentID, 1, nil
	}
	metadata, err := msg.GetSourceMetadata()
	if err != nil {
		return "", 0, fmt.Errorf("read source metadata for event lineage: %w", err)
	}
	rootID, depth := parentID, 1
	if inherited := metadata[eventMetadataPrefix+"rootId"]; inherited != "" {
		rootID = inherited
	}
	if parsed, parseErr := strconv.Atoi(metadata[eventMetadataPrefix+"depth"]); parseErr == nil && parsed > 0 {
		depth = parsed + 1
	}
	return rootID, depth, nil
}

func deriveEventID(parentID, pipeline, stage string, index int, topic string, stable bool) (string, error) {
	if !stable {
		id := make([]byte, sha256.Size)
		if _, err := rand.Read(id); err != nil {
			return "", fmt.Errorf("generate event ID: %w", err)
		}
		return hex.EncodeToString(id), nil
	}
	fields := []string{parentID, pipeline, stage, strconv.Itoa(index), topic}
	hash := sha256.New()
	var size [binary.MaxVarintLen64]byte
	for _, field := range fields {
		n := binary.PutUvarint(size[:], uint64(len(field)))
		_, _ = hash.Write(size[:n])
		_, _ = hash.Write([]byte(field))
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
