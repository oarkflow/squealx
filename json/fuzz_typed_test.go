package json

import (
	"bytes"
	stdjson "encoding/json"
	"testing"
)

type fuzzRec struct {
	A int               `json:"a"`
	B string            `json:"b,omitempty"`
	C *fuzzRec          `json:"c"`
	D []uint8           `json:"d"`
	E map[string]any    `json:"e"`
	F float32           `json:"f"`
	G map[int]string    `json:"g"`
	H []fuzzRec         `json:"h"`
	I any               `json:"i"`
	J uint8             `json:"j"`
	K [2]int16          `json:"k"`
	L map[string][]bool `json:"l"`
	M *string           `json:"m"`
	N bool              `json:"n,string"`
}

func FuzzTypedDecodeEncode(f *testing.F) {
	for _, s := range []string{`{}`, `{"a":1,"b":"x","c":{"a":2},"d":"AQI=","e":{"x":[1]},"f":"1.5","g":{"1":"a"},"h":[{}],"i":3,"j":255,"k":[1,2],"l":{"z":[true]},"m":"s","n":"true"}`,
		`{"j":256}`, `{"g":{"x":"y"}}`, `{"f":1}`, `{"c":{"c":{"c":null}}}`, `{"b":"\ud800\u00e9"}`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		requireStdV1(t)
		if len(in) > 4096 {
			t.Skip()
		}
		var a, b fuzzRec
		e1, e2 := Unmarshal([]byte(in), &a), stdjson.Unmarshal([]byte(in), &b)
		if (e1 == nil) != (e2 == nil) {
			t.Fatalf("%q: error mismatch: %v vs %v", in, e1, e2)
		}
		if e1 != nil && e1.Error() != e2.Error() {
			t.Fatalf("%q: error text mismatch:\n got  %v\n want %v", in, e1, e2)
		}
		ga, err1 := Marshal(a)
		gb, err2 := stdjson.Marshal(b)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("%q: marshal error mismatch: %v vs %v", in, err1, err2)
		}
		if err1 == nil && !bytes.Equal(ga, gb) {
			t.Fatalf("%q:\n got  %s\n want %s", in, ga, gb)
		}
	})
}
