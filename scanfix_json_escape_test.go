package squealx

import (
	"bytes"
	"github.com/oarkflow/squealx/json"
	"testing"
)

// Every single-byte string, plus invalid/truncated UTF-8 sequences, must
// encode byte-for-byte like encoding/json (HTML escaping on, replacement
// escape for each invalid byte, unicode escapes rather than backspace or
// form-feed escapes).
func TestScanfixJSONStringMatchesEncodingJSONExhaustive(t *testing.T) {
	var inputs []string
	for b := 0; b < 256; b++ {
		inputs = append(inputs, string([]byte{byte(b)}))
		inputs = append(inputs, "a"+string([]byte{byte(b)})+"z")
	}
	inputs = append(inputs,
		"\xff\xfe", "\xc3\x28", "\xe2\x82", "\xf0\x9f\x92", "\xed\xa0\x80",
		"\xc0\xaf", "valid \ufffd replacement", "\u2028\u2029", "\x08\x0c",
		"<a href=\"x\">&amp;</a>", "tab\tnewline\nreturn\r",
	)
	for _, input := range inputs {
		want, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		got, err := appendJSONString(nil, input)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("appendJSONString(%q) = %s err=%v, want %s", input, got, err, want)
		}
		gotBytes := appendJSONBytes(nil, []byte(input))
		if !bytes.Equal(gotBytes, want) {
			t.Errorf("appendJSONBytes(%q) = %s, want %s", input, gotBytes, want)
		}
		if size := keysetJSONStringSize(input); size != len(want) {
			t.Errorf("keysetJSONStringSize(%q) = %d, want %d (%s)", input, size, len(want), want)
		}
	}
}
