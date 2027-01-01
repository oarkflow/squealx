package json

import (
	"bytes"
	stdjson "encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

type benchAddr struct {
	Street string  `json:"street"`
	City   string  `json:"city"`
	Zip    string  `json:"zip"`
	Lat    float64 `json:"lat"`
	Lng    float64 `json:"lng"`
}
type benchUser struct {
	ID       int64             `json:"id"`
	Name     string            `json:"name"`
	Email    string            `json:"email,omitempty"`
	Active   bool              `json:"active"`
	Score    float64           `json:"score"`
	Tags     []string          `json:"tags"`
	Addr     benchAddr         `json:"addr"`
	Prev     []benchAddr       `json:"prev,omitempty"`
	Meta     map[string]string `json:"meta"`
	Created  time.Time         `json:"created"`
	Bio      string            `json:"bio"`
	Friends  []int64           `json:"friends"`
	Nickname *string           `json:"nickname"`
}

func benchUsers(n int) []benchUser {
	nick := "nicky"
	out := make([]benchUser, n)
	for i := range out {
		out[i] = benchUser{
			ID: int64(i) * 7919, Name: fmt.Sprintf("User Number %d", i), Email: fmt.Sprintf("user%d@example.com", i),
			Active: i%3 != 0, Score: float64(i) * 1.37, Tags: []string{"alpha", "beta", "gamma-" + fmt.Sprint(i%10)},
			Addr:    benchAddr{"12 Main St", "Springfield", "12345", 40.7128 + float64(i)*0.001, -74.006},
			Prev:    []benchAddr{{"1 Old Rd", "Shelbyville", "54321", 1.5, 2.5}},
			Meta:    map[string]string{"k1": "v1", "k2": "value two", "k3": "quote\"and\\slash"},
			Created: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC), Bio: strings.Repeat("Lorem ipsum dolor sit amet, ", 4) + "\u00e9\u4e16\u754c <b>&</b>",
			Friends: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, Nickname: &nick,
		}
	}
	return out
}

var (
	realUsers  = benchUsers(200)
	realJSON   = func() []byte { b, _ := stdjson.Marshal(realUsers); return b }()
	realIndent = func() []byte { b, _ := stdjson.MarshalIndent(realUsers, "", "  "); return b }()
)

func deepJSON(n int) []byte {
	return []byte(strings.Repeat(`{"a":[`, n/2) + "1" + strings.Repeat(`]}`, n/2))
}

func BenchmarkRealMarshal(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Marshal(realUsers); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealMarshalStd(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := stdjson.Marshal(realUsers); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealUnmarshalTyped(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var v []benchUser
		if err := Unmarshal(realJSON, &v); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealUnmarshalTypedStd(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var v []benchUser
		if err := stdjson.Unmarshal(realJSON, &v); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealUnmarshalAny(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var v any
		if err := Unmarshal(realJSON, &v); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealUnmarshalAnyStd(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var v any
		if err := stdjson.Unmarshal(realJSON, &v); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealValid(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	for i := 0; i < b.N; i++ {
		if !Valid(realJSON) {
			b.Fatal("invalid")
		}
	}
}
func BenchmarkRealValidStd(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	for i := 0; i < b.N; i++ {
		if !stdjson.Valid(realJSON) {
			b.Fatal("invalid")
		}
	}
}
func BenchmarkRealCompact(b *testing.B) {
	b.SetBytes(int64(len(realIndent)))
	var buf bytes.Buffer
	for i := 0; i < b.N; i++ {
		buf.Reset()
		if err := Compact(&buf, realIndent); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealCompactStd(b *testing.B) {
	b.SetBytes(int64(len(realIndent)))
	var buf bytes.Buffer
	for i := 0; i < b.N; i++ {
		buf.Reset()
		if err := stdjson.Compact(&buf, realIndent); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealIndent(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	var buf bytes.Buffer
	for i := 0; i < b.N; i++ {
		buf.Reset()
		if err := Indent(&buf, realJSON, "", "  "); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealIndentStd(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	var buf bytes.Buffer
	for i := 0; i < b.N; i++ {
		buf.Reset()
		if err := stdjson.Indent(&buf, realJSON, "", "  "); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealStreamDecode(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var v []benchUser
		if err := NewDecoder(bytes.NewReader(realJSON)).Decode(&v); err != nil && err != io.EOF {
			b.Fatal(err)
		}
	}
}
func BenchmarkRealStreamDecodeStd(b *testing.B) {
	b.SetBytes(int64(len(realJSON)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var v []benchUser
		if err := stdjson.NewDecoder(bytes.NewReader(realJSON)).Decode(&v); err != nil && err != io.EOF {
			b.Fatal(err)
		}
	}
}

func benchDeep(b *testing.B, n int, std bool) {
	in := deepJSON(n)
	b.SetBytes(int64(len(in)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var v any
		var err error
		if std {
			err = stdjson.Unmarshal(in, &v)
		} else {
			err = Unmarshal(in, &v)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkDeep1000Decode(b *testing.B)    { benchDeep(b, 1000, false) }
func BenchmarkDeep1000DecodeStd(b *testing.B) { benchDeep(b, 1000, true) }
func BenchmarkDeep9998Decode(b *testing.B)    { benchDeep(b, 9998, false) }
func BenchmarkDeep9998DecodeStd(b *testing.B) { benchDeep(b, 9998, true) }

func benchDeepEnc(b *testing.B, n int, std bool) {
	var v any = 1
	for i := 0; i < n/2; i++ {
		v = map[string]any{"a": []any{v}}
	}
	out, _ := Marshal(v)
	b.SetBytes(int64(len(out)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var err error
		if std {
			_, err = stdjson.Marshal(v)
		} else {
			_, err = Marshal(v)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkDeep1000Encode(b *testing.B)    { benchDeepEnc(b, 1000, false) }
func BenchmarkDeep1000EncodeStd(b *testing.B) { benchDeepEnc(b, 1000, true) }
func BenchmarkDeep9998Encode(b *testing.B)    { benchDeepEnc(b, 9998, false) }
func BenchmarkDeep9998EncodeStd(b *testing.B) { benchDeepEnc(b, 9998, true) }
