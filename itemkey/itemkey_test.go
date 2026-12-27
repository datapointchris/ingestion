package itemkey_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/schemas"
)

// Each form an artifact arrives in reaches its one key, and two forms of one
// artifact reach the same key.
func TestEveryFormOfAnArtifactResolvesToItsOneKey(t *testing.T) {
	sum := sha256.Sum256([]byte("https://example.com/post?id=7"))
	page := "url/" + hex.EncodeToString(sum[:])[:16]
	cases := []struct{ in, want string }{
		{"reddit/t3_aq7ggd", "reddit/t3_aq7ggd"},
		{"https://www.reddit.com/r/ClaudeAI/comments/aq7ggd/stop_writing/", "reddit/t3_aq7ggd"},
		{"https://old.reddit.com/r/ClaudeAI/comments/aq7ggd/stop_writing/?utm_source=share#top", "reddit/t3_aq7ggd"},
		{"https://redd.it/aq7ggd", "reddit/t3_aq7ggd"},
		{"https://www.reddit.com/r/golang/comments/aq7ggd/a_post/eh5x2kq/", "reddit/t1_eh5x2kq"},
		{"https://www.youtube.com/watch?v=dQw4w9WgXcQ&si=share", "youtube/dQw4w9WgXcQ"},
		{"https://youtu.be/dQw4w9WgXcQ?t=42", "youtube/dQw4w9WgXcQ"},
		{"https://m.youtube.com/shorts/dQw4w9WgXcQ", "youtube/dQw4w9WgXcQ"},
		{"https://example.com/post?id=7", page},
		{"HTTPS://Example.COM:443/post?utm_campaign=x&id=7&fbclid=y#comments", page},
		{"url/0123456789abcdef#2", "url/0123456789abcdef#2"},
		{"note/0123456789abcdef", "note/0123456789abcdef"},
		{"note/0123456789abcdef#1", "note/0123456789abcdef#1"},
		{"week/claude-code-releases-2026-W48", "week/claude-code-releases-2026-W48"},
	}
	for _, c := range cases {
		got, err := itemkey.Resolve(c.in)
		if err != nil || got != c.want {
			t.Errorf("Resolve(%q) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	for _, refused := range []string{
		"reddit/aq7ggd", "url/0123", "url/0123456789abcdef#0", "ftp://example.com/x", "t3_aq7ggd", "file/../etc",
		"https://www.reddit.com/r/golang/s/AbCdEf1234", "week/releases-2026-W54", "week/2026-W48",
	} {
		if got, err := itemkey.Resolve(refused); err == nil {
			t.Errorf("Resolve(%q) = %q, want it refused", refused, got)
		}
	}
	one, _ := itemkey.FromMemo("ingestion-svc-phone", "a1")
	again, _ := itemkey.FromMemo("ingestion-svc-phone", "a1")
	other, _ := itemkey.FromMemo("ingestion-svc-phon", "ea1")
	if one != again || one == other || itemkey.Check(one) != nil {
		t.Errorf("memo keys %q, %q and %q: a retry must reach the first and another caller must not", one, again, other)
	}
	note, _ := itemkey.FromNote("ingestion-cli-desk", "a1")
	noteAgain, _ := itemkey.FromNote("ingestion-cli-desk", "a1")
	if note != noteAgain || itemkey.Check(note) != nil || itemkey.Check(note+"#1") != nil {
		t.Errorf("note keys %q and %q: a retry must reach the first, and the key and its first child must check", note, noteAgain)
	}
}

// Each published schema's item_key pattern names exactly the kinds that Check
// takes, so a record that ships an item's key reads under its schema.
func TestEachSchemasKeyPatternNamesEveryKind(t *testing.T) {
	alternation := regexp.MustCompile(`^\^\(([a-z|]+)\)/`)
	for _, c := range []struct{ file, holder string }{
		{"ingestion-record.schema.json", "$defs"},
		{"suggestion.schema.json", "properties"},
	} {
		raw, err := schemas.Files.ReadFile(c.file)
		if err != nil {
			t.Fatal(err)
		}
		var schema map[string]json.RawMessage
		var held map[string]struct {
			Pattern string `json:"pattern"`
		}
		if err := json.Unmarshal(raw, &schema); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(schema[c.holder], &held); err != nil {
			t.Fatal(err)
		}
		pattern := held["item_key"].Pattern
		named := alternation.FindStringSubmatch(pattern)
		if named == nil {
			t.Fatalf("%s's item_key pattern %q opens on no alternation of kinds", c.file, pattern)
		}
		kinds := strings.Split(named[1], "|")
		slices.Sort(kinds)
		want := slices.Sorted(slices.Values(itemkey.Kinds))
		if !slices.Equal(kinds, want) {
			t.Errorf("%s's item_key pattern names %v, and itemkey takes %v", c.file, kinds, want)
		}
	}
}
