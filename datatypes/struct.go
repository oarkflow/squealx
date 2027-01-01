package datatypes

import (
	"database/sql/driver"
	"github.com/oarkflow/squealx/json"
)

// Struct[T] represents a value of type T stored as JSON. NULL handling:
// scanning NULL zeroes Data; Struct itself cannot distinguish NULL from a
// zero value on the way out (Value always marshals Data) — use
// NullStruct[T] when NULL must round-trip.
type Struct[T any] struct {
	Data T
}

// Scan implements sql.Scanner, unmarshaling JSON data ([]byte or string, or
// an already-decoded value that JSON-marshals to T) into Data. A nil source
// (NULL) zeroes Data. On error Data is zero.
func (s *Struct[T]) Scan(val any) error {
	var zero T
	s.Data = zero
	if val == nil {
		return nil
	}
	if err := decodeJSONScan(val, &s.Data); err != nil {
		s.Data = zero
		return err
	}
	return nil
}

// Value implements driver.Valuer, marshaling Data to JSON.
func (s Struct[T]) Value() (driver.Value, error) {
	return json.Marshal(s.Data)
}

// NullStruct[T] represents a Struct that may be null. Valid is true only
// after a successful scan of a non-NULL value; scanning NULL or a failed
// scan zeroes Data and clears Valid.
type NullStruct[T any] struct {
	Data  T
	Valid bool // Valid is true if Struct is not NULL
}

// Scan implements sql.Scanner, unmarshaling JSON data into Data and
// handling NULL as Valid=false with zero Data.
func (s *NullStruct[T]) Scan(val any) error {
	var zero T
	s.Data, s.Valid = zero, false
	if val == nil {
		return nil
	}
	if err := decodeJSONScan(val, &s.Data); err != nil {
		s.Data = zero
		return err
	}
	s.Valid = true
	return nil
}

// Value implements driver.Valuer, marshaling Data to JSON, or returning
// nil (SQL NULL) if not Valid.
func (s NullStruct[T]) Value() (driver.Value, error) {
	if !s.Valid {
		return nil, nil
	}
	return json.Marshal(s.Data)
}
