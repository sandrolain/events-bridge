package main

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type compiledMongoQuery struct {
	config                               ServiceQueryConfig
	params                               map[string]bool
	filter, document, update, projection any
	sort                                 bson.D
}

var mongoParamPattern = regexp.MustCompile(`^\$\{([a-zA-Z][a-zA-Z0-9_]*)\}$`)

const (
	mongoKindRead           = "read"
	mongoKindWrite          = "write"
	mongoOperationFind      = "find"
	mongoOperationInsertOne = "insertOne"
	mongoOperationUpdateOne = "updateOne"
	mongoOperationDeleteOne = "deleteOne"
)

func compileMongoQueries(queries map[string]ServiceQueryConfig, maxRows int) (map[string]compiledMongoQuery, error) {
	out := make(map[string]compiledMongoQuery, len(queries))
	for name, cfg := range queries {
		q, err := compileMongoQuery(name, cfg, maxRows)
		if err != nil {
			return nil, err
		}
		out[name] = q
	}
	return out, nil
}

func compileMongoQuery(name string, cfg ServiceQueryConfig, maxRows int) (compiledMongoQuery, error) {
	if err := validateQueryIdentity(name, cfg, maxRows); err != nil {
		return compiledMongoQuery{}, err
	}
	params, err := declareQueryParams(name, cfg)
	if err != nil {
		return compiledMongoQuery{}, err
	}
	q := compiledMongoQuery{config: cfg, params: params}
	if err := compileQueryTemplates(name, cfg, &q); err != nil {
		return compiledMongoQuery{}, err
	}
	if err := checkRequiredTemplates(name, q); err != nil {
		return compiledMongoQuery{}, err
	}
	if err := checkUnusedParams(name, q); err != nil {
		return compiledMongoQuery{}, err
	}
	if err := checkFindOnlyOptions(name, cfg, q); err != nil {
		return compiledMongoQuery{}, err
	}
	return q, nil
}

func validateQueryIdentity(name string, cfg ServiceQueryConfig, maxRows int) error {
	if !mongoQueryNamePattern.MatchString(name) {
		return fmt.Errorf("invalid query name %q", name)
	}
	if cfg.Kind != mongoKindRead && cfg.Kind != mongoKindWrite {
		return fmt.Errorf("query %q has invalid kind", name)
	}
	if cfg.Collection == "" || strings.ContainsAny(cfg.Collection, "$\x00") || strings.HasPrefix(cfg.Collection, "system.") {
		return fmt.Errorf("query %q has invalid collection", name)
	}
	switch cfg.Kind {
	case mongoKindRead:
		if cfg.Operation != mongoOperationFind {
			return fmt.Errorf("query %q has unsupported operation", name)
		}
	case mongoKindWrite:
		switch cfg.Operation {
		case mongoOperationInsertOne, mongoOperationUpdateOne, mongoOperationDeleteOne:
		default:
			return fmt.Errorf("query %q has unsupported operation", name)
		}
	}
	if cfg.Limit < 0 || cfg.Limit > 0 && cfg.Limit > maxRows {
		return fmt.Errorf("query %q has invalid limit", name)
	}
	return nil
}

func declareQueryParams(name string, cfg ServiceQueryConfig) (map[string]bool, error) {
	params := make(map[string]bool, len(cfg.Params))
	for _, p := range cfg.Params {
		if !mongoQueryNamePattern.MatchString(p) || params[p] {
			return nil, fmt.Errorf("query %q has invalid or duplicate parameter %q", name, p)
		}
		params[p] = false
	}
	return params, nil
}

func compileQueryTemplates(name string, cfg ServiceQueryConfig, q *compiledMongoQuery) error {
	templates := []struct {
		target *any
		value  any
		label  string
	}{
		{&q.filter, cfg.Filter, "filter"}, {&q.document, cfg.Document, "document"}, {&q.update, cfg.Update, "update"}, {&q.projection, cfg.Projection, "projection"},
	}
	for _, template := range templates {
		value, err := normalizeMongoTemplate(template.value)
		if err != nil {
			if template.label == "projection" {
				return err
			}
			return fmt.Errorf("query %q %s: %w", name, template.label, err)
		}
		*template.target = value
	}
	sortValue, err := normalizeMongoTemplate(cfg.Sort)
	if err != nil {
		return err
	}
	if err := scanMongoTemplate(sortValue, q.params); err != nil {
		return fmt.Errorf("query %q sort: %w", name, err)
	}
	if sortValue != nil {
		q.sort, err = compileMongoSort(name, sortValue)
		if err != nil {
			return err
		}
	}
	for _, template := range []any{q.filter, q.document, q.update, q.projection} {
		if err := scanMongoTemplate(template, q.params); err != nil {
			return fmt.Errorf("query %q: %w", name, err)
		}
	}
	return nil
}

func checkRequiredTemplates(name string, q compiledMongoQuery) error {
	switch q.config.Operation {
	case mongoOperationFind:
		if q.filter == nil {
			return fmt.Errorf("query %q requires filter", name)
		}
	case mongoOperationInsertOne:
		if !nonEmptyDoc(q.document) {
			return fmt.Errorf("query %q requires non-empty document", name)
		}
	case mongoOperationUpdateOne:
		if !nonEmptyDoc(q.filter) || !nonEmptyDoc(q.update) {
			return fmt.Errorf("query %q requires non-empty filter and update", name)
		}
	case mongoOperationDeleteOne:
		if !nonEmptyDoc(q.filter) {
			return fmt.Errorf("query %q requires non-empty filter", name)
		}
	}
	return nil
}

func checkUnusedParams(name string, q compiledMongoQuery) error {
	for param, used := range q.params {
		if !used {
			return fmt.Errorf("query %q declares unused parameter %q", name, param)
		}
	}
	return nil
}

func checkFindOnlyOptions(name string, cfg ServiceQueryConfig, q compiledMongoQuery) error {
	if cfg.Operation != mongoOperationFind && (q.projection != nil || q.sort != nil || cfg.Limit != 0) {
		return fmt.Errorf("query %q find options require find", name)
	}
	return nil
}

func compileMongoSort(name string, value any) (bson.D, error) {
	fields := []any{value}
	if list, ok := value.(bson.A); ok {
		fields = list
	}
	var result bson.D
	for _, field := range fields {
		doc, ok := field.(bson.M)
		if !ok {
			return nil, fmt.Errorf("query %q sort must be a document or list of documents", name)
		}
		if len(doc) != 1 {
			return nil, fmt.Errorf("query %q sort must have one field; use a list of single-field documents to sort by several fields", name)
		}
		for key, direction := range doc {
			rv := reflect.ValueOf(direction)
			if !rv.IsValid() || (rv.Kind() < reflect.Int || rv.Kind() > reflect.Int64) && (rv.Kind() < reflect.Float32 || rv.Kind() > reflect.Float64) {
				return nil, fmt.Errorf("query %q sort field %q must be 1 or -1", name, key)
			}
			var n float64
			if rv.Kind() >= reflect.Int && rv.Kind() <= reflect.Int64 {
				n = float64(rv.Int())
			} else {
				n = rv.Float()
			}
			if n != 1 && n != -1 {
				return nil, fmt.Errorf("query %q sort field %q must be 1 or -1", name, key)
			}
			result = append(result, bson.E{Key: key, Value: int(n)})
		}
	}
	return result, nil
}

func nonEmptyDoc(v any) bool {
	switch m := v.(type) {
	case map[string]any:
		return len(m) > 0
	case bson.M:
		return len(m) > 0
	default:
		return false
	}
}

func normalizeMongoTemplate(v any) (any, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case map[string]any:
		m := bson.M{}
		for k, v := range x {
			n, e := normalizeMongoTemplate(v)
			if e != nil {
				return nil, e
			}
			m[k] = n
		}
		return m, nil
	case map[any]any:
		m := bson.M{}
		for k, v := range x {
			key, ok := k.(string)
			if !ok {
				return nil, fmt.Errorf("document key must be a string")
			}
			n, e := normalizeMongoTemplate(v)
			if e != nil {
				return nil, e
			}
			m[key] = n
		}
		return m, nil
	case []any:
		a := bson.A{}
		for _, v := range x {
			n, e := normalizeMongoTemplate(v)
			if e != nil {
				return nil, e
			}
			a = append(a, n)
		}
		return a, nil
	default:
		return v, nil
	}
}

func scanMongoTemplate(v any, params map[string]bool) error {
	return scanMongoTemplateAt(v, params, false)
}

func scanMongoTemplateAt(v any, params map[string]bool, insideExpr bool) error {
	switch x := v.(type) {
	case map[string]any:
		return scanMongoMap(x, params, insideExpr)
	case bson.M:
		return scanMongoMap(map[string]any(x), params, insideExpr)
	case []any:
		return scanMongoArray(x, params, insideExpr)
	case bson.A:
		return scanMongoArray([]any(x), params, insideExpr)
	case string:
		if strings.Contains(x, "${") {
			if insideExpr {
				return fmt.Errorf("placeholders inside $expr are not allowed")
			}
			m := mongoParamPattern.FindStringSubmatch(x)
			if m == nil {
				return fmt.Errorf("partial interpolation is not allowed")
			}
			_, ok := params[m[1]]
			if !ok {
				return fmt.Errorf("undeclared parameter %q", m[1])
			}
			params[m[1]] = true
		}
	}
	return nil
}

func scanMongoMap(values map[string]any, params map[string]bool, insideExpr bool) error {
	for key, value := range values {
		if key == "$where" || key == "$function" || key == "$accumulator" {
			return fmt.Errorf("server-side JavaScript operator %q is not allowed", key)
		}
		if strings.Contains(key, "${") {
			return fmt.Errorf("placeholder in map key")
		}
		if err := scanMongoTemplateAt(value, params, insideExpr || key == "$expr"); err != nil {
			return err
		}
	}
	return nil
}

func scanMongoArray(values []any, params map[string]bool, insideExpr bool) error {
	for _, value := range values {
		if err := scanMongoTemplateAt(value, params, insideExpr); err != nil {
			return err
		}
	}
	return nil
}

func bindMongoTemplate(v any, q compiledMongoQuery, args map[string]any) (any, error) {
	for p := range args {
		if _, ok := q.params[p]; !ok {
			return nil, fmt.Errorf("unexpected parameter %q", p)
		}
	}
	for p := range q.params {
		if _, ok := args[p]; !ok {
			return nil, fmt.Errorf("missing parameter %q", p)
		}
	}
	return bindMongoValue(v, args, 0)
}

func bindMongoValue(v any, args map[string]any, depth int) (any, error) {
	if depth > 8 {
		return nil, fmt.Errorf("parameter nesting exceeds depth 8")
	}
	switch x := v.(type) {
	case map[string]any:
		m := bson.M{}
		for k, val := range x {
			n, e := bindMongoValue(val, args, depth+1)
			if e != nil {
				return nil, e
			}
			m[k] = n
		}
		return m, nil
	case bson.M:
		return bindMongoValue(map[string]any(x), args, depth)
	case []any:
		a := bson.A{}
		for _, val := range x {
			n, e := bindMongoValue(val, args, depth+1)
			if e != nil {
				return nil, e
			}
			a = append(a, n)
		}
		return a, nil
	case bson.A:
		return bindMongoValue([]any(x), args, depth)
	case string:
		if m := mongoParamPattern.FindStringSubmatch(x); m != nil {
			val, ok := args[m[1]]
			if !ok {
				return nil, fmt.Errorf("missing parameter %q", m[1])
			}
			return validateMongoParam(val, m[1], 0)
		}
		return x, nil
	default:
		return v, nil
	}
}

func validateMongoParam(v any, name string, depth int) (any, error) {
	if depth > 8 {
		return nil, fmt.Errorf("parameter %q nesting exceeds depth 8", name)
	}
	switch x := v.(type) {
	case nil, string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return v, nil
	case map[string]any:
		return validateMongoParamMap(x, name, depth)
	case []any:
		return validateMongoParamList(x, name, depth)
	case bson.A:
		return validateMongoParam([]any(x), name, depth)
	default:
		return validateMongoParamReflect(reflect.ValueOf(v), name, depth)
	}
}

func validateMongoParamMap(values map[string]any, name string, depth int) (any, error) {
	result := bson.M{}
	for key, value := range values {
		if err := validateMongoParamKey(name, key); err != nil {
			return nil, err
		}
		validated, err := validateMongoParam(value, name, depth+1)
		if err != nil {
			return nil, err
		}
		result[key] = validated
	}
	return result, nil
}

func validateMongoParamList(values []any, name string, depth int) (any, error) {
	result := bson.A{}
	for _, value := range values {
		validated, err := validateMongoParam(value, name, depth+1)
		if err != nil {
			return nil, err
		}
		result = append(result, validated)
	}
	return result, nil
}

func validateMongoParamKey(name, key string) error {
	if key == "" || strings.HasPrefix(key, "$") || strings.Contains(key, ".") {
		return fmt.Errorf("parameter %q contains an invalid document key", name)
	}
	return nil
}

func validateMongoParamReflect(value reflect.Value, name string, depth int) (any, error) {
	if value.IsValid() && (value.Kind() == reflect.Slice || value.Kind() == reflect.Array) {
		items := make([]any, value.Len())
		for i := range items {
			items[i] = value.Index(i).Interface()
		}
		return validateMongoParamList(items, name, depth)
	}
	if value.IsValid() && value.Kind() == reflect.Map && value.Type().Key().Kind() == reflect.String {
		result := bson.M{}
		iterator := value.MapRange()
		for iterator.Next() {
			key := iterator.Key().String()
			if err := validateMongoParamKey(name, key); err != nil {
				return nil, err
			}
			validated, err := validateMongoParam(iterator.Value().Interface(), name, depth+1)
			if err != nil {
				return nil, err
			}
			result[key] = validated
		}
		return result, nil
	}
	return nil, fmt.Errorf("parameter %q has unsupported type", name)
}
