package datatypes

import (
	"database/sql/driver"
	"fmt"
	"github.com/oarkflow/squealx/json"
)

// Any is a raw JSON value. NULL handling: a nil or empty Any is SQL NULL
// (Value returns nil) and scanning NULL sets it to nil.
type Any json.RawMessage

// Scan implements sql.Scanner. The source must be JSON text ([]byte or
// string) or nil (NULL); the JSON is validated and copied, so the result
// never aliases the driver's buffer. On error Any is reset to nil.
func (j *Any) Scan(value any) error {
	*j = nil
	if value == nil {
		return nil
	}
	var data []byte
	switch v := value.(type) {
	case []byte:
		data = v
	case string:
		data = []byte(v)
	default:
		return fmt.Errorf("datatypes: cannot scan %T into Any: expected JSON []byte/string or nil", value)
	}
	if !json.Valid(data) {
		return fmt.Errorf("datatypes: cannot scan invalid JSON into Any: %q", data)
	}
	*j = append(Any(nil), data...)
	return nil
}

// Value implements driver.Valuer, returning a copy of the JSON, or nil
// (SQL NULL) when empty.
func (j Any) Value() (driver.Value, error) {
	if len(j) == 0 {
		return nil, nil
	}
	if !json.Valid(j) {
		return nil, fmt.Errorf("datatypes: Any holds invalid JSON: %q", []byte(j))
	}
	return append([]byte(nil), j...), nil
}
