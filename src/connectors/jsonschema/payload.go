package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxDepth        = 100
	maxNumberLength = 100
	maxExponent     = 1000
)

var (
	errInvalidJSON  = errors.New("invalid JSON")
	errDuplicateKey = errors.New("duplicate object key")
	errTooDeep      = errors.New("payload nesting too deep")
	errNumberRange  = errors.New("number out of range")
)

// decodePayload decodes exactly one JSON value. It refuses input that the validator and a
// later consumer could read differently, and numbers the validator cannot compare: the
// library skips numeric keywords for huge exponents. The errors carry no payload data.
func decodePayload(data []byte) (any, error) {
	if !utf8.Valid(data) {
		return nil, errInvalidJSON
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	value, err := decodeValue(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errInvalidJSON
	}
	return value, nil
}

func decodeValue(dec *json.Decoder, depth int) (any, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, errInvalidJSON
	}
	switch t := token.(type) {
	case json.Number:
		return t, checkNumber(string(t))
	case json.Delim:
		if depth >= maxDepth {
			return nil, errTooDeep
		}
		switch t {
		case '{':
			return decodeObject(dec, depth+1)
		case '[':
			return decodeArray(dec, depth+1)
		}
		return nil, errInvalidJSON
	}
	return token, nil
}

func decodeObject(dec *json.Decoder, depth int) (any, error) {
	object := map[string]any{}
	for dec.More() {
		token, err := dec.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, errInvalidJSON
		}
		if _, exists := object[key]; exists {
			return nil, errDuplicateKey
		}
		if object[key], err = decodeValue(dec, depth); err != nil {
			return nil, err
		}
	}
	if _, err := dec.Token(); err != nil {
		return nil, errInvalidJSON
	}
	return object, nil
}

func decodeArray(dec *json.Decoder, depth int) (any, error) {
	array := []any{}
	for dec.More() {
		value, err := decodeValue(dec, depth)
		if err != nil {
			return nil, err
		}
		array = append(array, value)
	}
	if _, err := dec.Token(); err != nil {
		return nil, errInvalidJSON
	}
	return array, nil
}

func checkNumber(number string) error {
	if len(number) > maxNumberLength {
		return errNumberRange
	}
	if i := strings.IndexAny(number, "eE"); i >= 0 {
		exponent, err := strconv.Atoi(number[i+1:])
		if err != nil || exponent > maxExponent || exponent < -maxExponent {
			return errNumberRange
		}
	}
	return nil
}
