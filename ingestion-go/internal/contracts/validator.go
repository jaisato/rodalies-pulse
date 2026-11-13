package contracts

import (
	"fmt"
	"os"
	"regexp"
	"slices"
	"time"

	"gopkg.in/yaml.v3"
)

type FieldRule struct {
	Name          string   `yaml:"name"`
	Type          string   `yaml:"type"`
	Required      bool     `yaml:"required"`
	MinLength     *int     `yaml:"min_length"`
	Pattern       string   `yaml:"pattern"`
	Min           *float64 `yaml:"min"`
	Max           *float64 `yaml:"max"`
	AllowedValues []string `yaml:"allowed_values"`
	compiledRe    *regexp.Regexp
}

type ContractSpec struct {
	ContractID string      `yaml:"contract_id"`
	Version    string      `yaml:"version"`
	KafkaTopic string      `yaml:"kafka_topic"`
	DLQTopic   string      `yaml:"dlq_topic"`
	AvroSchema string      `yaml:"avro_schema"`
	Fields     []FieldRule `yaml:"fields"`
}

func LoadContract(path string) (*ContractSpec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read contract %s: %w", path, err)
	}
	var spec ContractSpec
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		return nil, fmt.Errorf("parse contract %s: %w", path, err)
	}
	for i := range spec.Fields {
		if spec.Fields[i].Pattern != "" {
			re, err := regexp.Compile(spec.Fields[i].Pattern)
			if err != nil {
				return nil, fmt.Errorf("invalid regex on %s.%s: %w", spec.ContractID, spec.Fields[i].Name, err)
			}
			spec.Fields[i].compiledRe = re
		}
	}
	return &spec, nil
}

// Validate checks a record against the executable YAML data contract and returns any violations.
func (c *ContractSpec) Validate(record map[string]any) []string {
	var violations []string

	for _, f := range c.Fields {
		val, exists := record[f.Name]
		if !exists || val == nil {
			if f.Required {
				violations = append(violations, fmt.Sprintf("missing required field %q", f.Name))
			}
			continue
		}

		switch f.Type {
		case "string":
			str, ok := val.(string)
			if !ok {
				violations = append(violations, fmt.Sprintf("field %q expected string, got %T", f.Name, val))
				continue
			}
			if f.Required && str == "" {
				violations = append(violations, fmt.Sprintf("field %q cannot be empty", f.Name))
				continue
			}
			if f.MinLength != nil && len(str) < *f.MinLength {
				violations = append(violations, fmt.Sprintf("field %q length %d < min_length %d", f.Name, len(str), *f.MinLength))
			}
			if f.compiledRe != nil && !f.compiledRe.MatchString(str) {
				violations = append(violations, fmt.Sprintf("field %q value %q violates pattern %s", f.Name, str, f.Pattern))
			}
			if len(f.AllowedValues) > 0 && !slices.Contains(f.AllowedValues, str) {
				violations = append(violations, fmt.Sprintf("field %q value %q not in allowed_values", f.Name, str))
			}

		case "integer":
			num, ok := toFloat(val)
			if !ok {
				violations = append(violations, fmt.Sprintf("field %q expected integer, got %T", f.Name, val))
				continue
			}
			if f.Min != nil && num < *f.Min {
				violations = append(violations, fmt.Sprintf("field %q value %.0f < min %.0f", f.Name, num, *f.Min))
			}
			if f.Max != nil && num > *f.Max {
				violations = append(violations, fmt.Sprintf("field %q value %.0f > max %.0f", f.Name, num, *f.Max))
			}

		case "float":
			num, ok := toFloat(val)
			if !ok {
				violations = append(violations, fmt.Sprintf("field %q expected float, got %T", f.Name, val))
				continue
			}
			if f.Min != nil && num < *f.Min {
				violations = append(violations, fmt.Sprintf("field %q value %v < min %v", f.Name, num, *f.Min))
			}
			if f.Max != nil && num > *f.Max {
				violations = append(violations, fmt.Sprintf("field %q value %v > max %v", f.Name, num, *f.Max))
			}

		case "timestamp_utc":
			str, ok := val.(string)
			if !ok {
				violations = append(violations, fmt.Sprintf("field %q expected RFC3339 string, got %T", f.Name, val))
				continue
			}
			if _, err := time.Parse(time.RFC3339, str); err != nil {
				violations = append(violations, fmt.Sprintf("field %q invalid RFC3339 timestamp %q", f.Name, str))
			}
		}
	}
	return violations
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case float32:
		return float64(n), true
	default:
		return 0, false
	}
}
