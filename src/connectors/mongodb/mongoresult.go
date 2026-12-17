package main

import (
	"encoding/base64"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func convertMongoValue(value any) (any, error) {
	switch v := value.(type) {
	case bson.M:
		out := make(map[string]any, len(v))
		for key, item := range v {
			converted, err := convertMongoValue(item)
			if err != nil {
				return nil, err
			}
			out[key] = converted
		}
		return out, nil
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			converted, err := convertMongoValue(item)
			if err != nil {
				return nil, err
			}
			out[key] = converted
		}
		return out, nil
	case bson.A:
		out := make([]any, 0, len(v))
		for _, item := range v {
			converted, err := convertMongoValue(item)
			if err != nil {
				return nil, err
			}
			out = append(out, converted)
		}
		return out, nil
	case []any:
		out := make([]any, 0, len(v))
		for _, item := range v {
			converted, err := convertMongoValue(item)
			if err != nil {
				return nil, err
			}
			out = append(out, converted)
		}
		return out, nil
	case bson.ObjectID:
		return v.Hex(), nil
	case bson.DateTime:
		return time.UnixMilli(int64(v)).UTC().Format(time.RFC3339Nano), nil
	case bson.Decimal128:
		return v.String(), nil
	case bson.Binary:
		return base64.StdEncoding.EncodeToString(v.Data), nil
	default:
		if v == nil {
			return nil, nil
		}
		return value, nil
	}
}

var _ = fmt.Sprintf
