package json

import (
	"bytes"
	stdjson "encoding/json"
	"reflect"
	"testing"
)

func TestMigrationNilDestinations(t *testing.T) {
	for _, dst := range []any{(*any)(nil), (*map[string]any)(nil)} {
		if err := Unmarshal([]byte(`{}`), dst); err == nil {
			t.Fatalf("nil destination %T accepted", dst)
		}
	}
}

func TestMigrationUnknownFieldsValidateJSON(t *testing.T) {
	for _, input := range []string{`{"ignored":[1,]}`, `{"ignored":{"x":}}`, `{"ignored":"\q"}`} {
		var dst struct{ ID int }
		if err := Unmarshal([]byte(input), &dst); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
}

func TestMigrationNumberAndBytes(t *testing.T) {
	got, err := Marshal(Number(""))
	if err != nil || string(got) != "0" {
		t.Errorf("empty number: %s %v", got, err)
	}
	for _, input := range []string{`"a"`, `"aGVsbG8=garbage"`, `"!!!!"`} {
		var dst []byte
		if err := Unmarshal([]byte(input), &dst); err == nil {
			t.Errorf("invalid base64 accepted: %s", input)
		}
	}
	for _, v := range []any{[2]byte{1, 2}, float32(1e-6), struct{ F float32 }{0.1}} {
		got, err := Marshal(v)
		want, wantErr := stdjson.Marshal(v)
		if err != nil || wantErr != nil || !bytes.Equal(got, want) {
			t.Errorf("%T: got %s (%v), want %s (%v)", v, got, err, want, wantErr)
		}
	}
}

func TestMigrationCompactRejectsInvalidJSON(t *testing.T) {
	var b bytes.Buffer
	b.WriteString("prefix")
	if err := Compact(&b, []byte(`{"x":}`)); err == nil || b.String() != "prefix" {
		t.Fatalf("invalid compact: %q %v", b.String(), err)
	}
}

func FuzzJSONMigration(f *testing.F) {
	for _, s := range []string{`null`, `{"x":[1,true,"x"]}`, `{"x":}`, `"\ud800"`, `1e10`, `{"ignored":[1,]}`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 8192 {
			t.Skip()
		}
		data := []byte(input)
		if Valid(data) != stdjson.Valid(data) {
			t.Fatalf("Valid differs for %q", input)
		}
		var got, want any
		e1, e2 := Unmarshal(data, &got), stdjson.Unmarshal(data, &want)
		if (e1 == nil) != (e2 == nil) {
			t.Fatalf("Unmarshal errors differ: %q %v %v", input, e1, e2)
		}
		if e1 == nil && !reflect.DeepEqual(got, want) {
			t.Fatalf("values differ: %q %#v %#v", input, got, want)
		}
	})
}

func TestMigrationConcurrentEncoderCache(t *testing.T) {
	type child struct{ N int }
	type record struct {
		Items []child
		Ptr   *child
	}
	// Populate the struct metadata, leaving lazy element encoders unused.
	if _, err := Marshal(record{}); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	done := make(chan error, 32)
	for i := 0; i < 32; i++ {
		go func() { <-start; _, err := Marshal(record{Items: []child{{1}}, Ptr: &child{2}}); done <- err }()
	}
	close(start)
	for i := 0; i < 32; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
