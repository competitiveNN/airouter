package main

import (
	"encoding/json"
	"testing"
)

func TestCCAppendJSONStringHTMLParity(t *testing.T) {
	for c := byte(0); c < 0x20; c++ {
		s := string([]byte{c})
		want, _ := json.Marshal(s)
		got := ccAppendJSONStringHTML(nil, s)
		if string(got) != string(want) {
			t.Fatalf("byte %#x: got %s want %s", c, got, want)
		}
	}
	cases := []string{"", "plain", "<a>&\"b\"\\c", "tab\tnl\ncr\r", "del\x7f", "héllo→", "  ", "a/b"}
	for _, s := range cases {
		want, _ := json.Marshal(s)
		got := ccAppendJSONStringHTML(nil, s)
		if string(got) != string(want) {
			t.Fatalf("%q: got %s want %s", s, got, want)
		}
	}
}
