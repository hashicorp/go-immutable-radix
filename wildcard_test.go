// SPDX-License-Identifier: MPL-2.0

package iradix

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func wildcardTree(keys ...string) *Tree[struct{}] {
	t := New[struct{}]()
	for _, k := range keys {
		t, _, _ = t.Insert([]byte(k), struct{}{})
	}
	return t
}

// The three v2.2.0 defects, each with and without a sibling key that splits the node.
func TestMatchWithWildcards_Defects(t *testing.T) {
	cases := []struct {
		name  string
		keys  []string
		key   string
		match bool
	}{
		// D1: an edge whose prefix merely starts with '*' (a mid-segment wildcard) matched
		// every key below the node once a sibling split it.
		{"D1 mid-segment, split", []string{"tenant.X.*.list", "tenant.X.read"}, "tenant.X.member.remove", false},
		{"D1 mid-segment, split", []string{"tenant.X.*.list", "tenant.X.read"}, "tenant.X.vc.list", false},
		{"D1 mid-segment, alone", []string{"tenant.X.*.list"}, "tenant.X.vc.list", false},
		{"D1 '*x' edge", []string{"a.*x", "a.b"}, "a.y", false},
		{"D1 sibling exact", []string{"tenant.X.*.list", "tenant.X.read"}, "tenant.X.read", true},
		// D2: "a.*" matched "a" only while ".*" shared a compressed node with "a".
		{"D2 compressed", []string{"tenant.*"}, "tenant", false},
		{"D2 split", []string{"tenant.*", "tenant.abc.read"}, "tenant", false},
		{"D2 trailing dot", []string{"tenant.*"}, "tenant.", false},
		{"D2 trailing dot, split", []string{"tenant.*", "tenant.abc.read"}, "tenant.", false},
		{"wildcard compressed", []string{"tenant.*"}, "tenant.x", true},
		{"wildcard split", []string{"tenant.*", "tenant.abc.read"}, "tenant.x", true},
		// D3: an in-segment '*' acted as a byte-prefix glob.
		{"D3 split", []string{"tenant.a*", "tenant.ab.read"}, "tenant.axyz.delete", false},
		{"D3 root", []string{"a*", "ac"}, "ab", false},
		{"D3 exact key still matches", []string{"tenant.a*", "tenant.ab.read"}, "tenant.a*", true},
		// Universal.
		{"universal", []string{"*"}, "anything.at.all", true},
		{"universal empty key", []string{"*"}, "", false},
	}
	for _, c := range cases {
		got := wildcardTree(c.keys...).Root().MatchWithWildcards([]byte(c.key))
		if got != c.match {
			t.Errorf("%s: keys=%q key=%q got=%v want=%v", c.name, c.keys, c.key, got, c.match)
		}
	}
}

// testdata/perm-vectors.json is a copy of gravhl-auth testdata/perm/perm-vectors.json,
// pinned by its sha256. The fork answers the "match" section (grammar-valid keys) and
// the "match_raw" section (any keys, inserted without validation).
func TestMatchWithWildcards_SharedVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/perm-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	pin, err := os.ReadFile("testdata/perm-vectors.json.sha256")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if got, want := hex.EncodeToString(sum[:]), strings.Fields(string(pin))[0]; got != want {
		t.Fatalf("perm-vectors.json sha256 %s does not match the pin %s", got, want)
	}
	var v struct {
		Match []struct {
			Grants []string `json:"grants"`
			Req    string   `json:"req"`
			Allow  bool     `json:"allow"`
			Note   string   `json:"note"`
		} `json:"match"`
		MatchRaw []struct {
			Keys  []string `json:"keys"`
			Req   string   `json:"req"`
			Allow bool     `json:"allow"`
			Note  string   `json:"note"`
		} `json:"match_raw"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Match) == 0 || len(v.MatchRaw) == 0 {
		t.Fatal("no vectors")
	}
	for _, c := range v.Match {
		if got := wildcardTree(c.Grants...).Root().MatchWithWildcards([]byte(c.Req)); got != c.Allow {
			t.Errorf("match: keys=%q key=%q got=%v want=%v (%s)", c.Grants, c.Req, got, c.Allow, c.Note)
		}
	}
	for _, c := range v.MatchRaw {
		if got := wildcardTree(c.Keys...).Root().MatchWithWildcards([]byte(c.Req)); got != c.Allow {
			t.Errorf("match_raw: keys=%q key=%q got=%v want=%v (%s)", c.Keys, c.Req, got, c.Allow, c.Note)
		}
	}
}

func BenchmarkMatchWithWildcards(b *testing.B) {
	keys := []string{"org.0b6c2a8e-4f1d-4c3b-9a7e-5d2f1c0e8b69.*", "org.5f2ae0c4-7b3d-4e8f-a1c6-9d0b2e4f6ac0.read",
		"org.5f2ae0c4-7b3d-4e8f-a1c6-9d0b2e4f6ac0.members.read", "persona.bo", "user.7c1e9b2d-3a4f-4e6b-8c0d-1f2e3a4b5ca4.*"}
	root := wildcardTree(keys...).Root()
	key := []byte("org.5f2ae0c4-7b3d-4e8f-a1c6-9d0b2e4f6ac0.members.read")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if !root.MatchWithWildcards(key) {
			b.Fatal("no match")
		}
	}
}
