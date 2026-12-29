package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode/utf16"

	"github.com/sandrolain/events-bridge/src/message"
)

// maxMetadataHeaderBytes keeps Eb-Metadata below the header limits of common HTTP servers.
const maxMetadataHeaderBytes = 8 << 10

// selectMetadata returns the metadata sent to the function. Credentials are never sent, even when
// allowed names them. A nil allowed selects every other key.
func selectMetadata(metadata map[string]string, credentials, allowed []string) map[string]string {
	excluded := append(slices.Clone(credentials), "set-cookie", "x-api-key")
	selected := make(map[string]string, len(metadata))
	for key, value := range metadata {
		same := func(name string) bool { return strings.EqualFold(name, key) }
		if message.IsTraceHeader(key) || slices.ContainsFunc(excluded, same) {
			continue
		}
		if allowed != nil && !slices.ContainsFunc(allowed, same) {
			continue
		}
		selected[key] = value
	}
	return selected
}

// encodeMetadata returns metadata as an ASCII JSON object, or an empty string without metadata.
// Non-ASCII characters are escaped because Node reads raw UTF-8 headers incorrectly.
func encodeMetadata(metadata map[string]string) (string, error) {
	if len(metadata) == 0 {
		return "", nil
	}
	data, err := json.Marshal(metadata)
	if err != nil {
		return "", fmt.Errorf("encode metadata: %w", err)
	}
	var header strings.Builder
	for _, char := range string(data) {
		if char < 0x7f {
			header.WriteRune(char)
			continue
		}
		for _, unit := range utf16.Encode([]rune{char}) {
			fmt.Fprintf(&header, "\\u%04x", unit)
		}
	}
	if header.Len() > maxMetadataHeaderBytes {
		return "", fmt.Errorf("event metadata exceeds %d bytes; select fewer keys with forwardMetadata", maxMetadataHeaderBytes)
	}
	return header.String(), nil
}

func decodeMetadata(header string) (map[string]string, error) {
	if header == "" {
		return nil, nil
	}
	var values map[string]*string
	if err := json.Unmarshal([]byte(header), &values); err != nil || values == nil {
		return nil, errors.New("Eb-Metadata is not a JSON object of strings") //nolint:staticcheck // starts with a header name
	}
	metadata := make(map[string]string, len(values))
	for key, value := range values {
		if value == nil {
			return nil, errors.New("Eb-Metadata is not a JSON object of strings") //nolint:staticcheck // starts with a header name
		}
		metadata[key] = *value
	}
	return metadata, nil
}

// statusError maps the status of a response without an explicit reply to a runner error.
func statusError(name string, status int) error {
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests, status >= 500 && status <= 599:
		return fmt.Errorf("function %q returned temporary status %d", name, status)
	default:
		return message.Permanent(fmt.Errorf("function %q returned status %d", name, status))
	}
}

// eventID returns the event identifier as a header value. Some sources use binary identifiers.
func eventID(id []byte) string {
	if len(id) > 0 && len(id) <= 256 {
		valid := true
		for _, b := range id {
			if b < 0x21 || b > 0x7e {
				valid = false
				break
			}
		}
		if valid {
			return string(id)
		}
	}
	if len(id) > 128 {
		digest := sha256.Sum256(id)
		return hex.EncodeToString(digest[:])
	}
	return hex.EncodeToString(id)
}

// replyHeaders returns the headers of an explicit reply without those of the function contract and
// those that describe the connection to the function.
func replyHeaders(header http.Header) map[string][]string {
	hopByHop := map[string]struct{}{
		"connection": {}, "keep-alive": {}, "proxy-authenticate": {}, "proxy-authorization": {},
		"te": {}, "trailer": {}, "transfer-encoding": {}, "upgrade": {}, "content-length": {}, "date": {},
	}
	for _, value := range header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			hopByHop[strings.ToLower(strings.TrimSpace(token))] = struct{}{}
		}
	}
	result := make(map[string][]string)
	for key, values := range header {
		lower := strings.ToLower(key)
		if strings.HasPrefix(lower, "eb-") {
			continue
		}
		if _, drop := hopByHop[lower]; drop {
			continue
		}
		result[key] = append([]string(nil), values...)
	}
	return result
}
