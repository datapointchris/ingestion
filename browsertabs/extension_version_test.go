package browsertabs

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"regexp"
	"testing"
)

// versionField is manifest.json's version, which the derivation reads as
// empty, because the version is what it derives.
var versionField = regexp.MustCompile(`"version":\s*"[^"]*"`)

// derivedVersion is the version that the extension's files derive: 1, then
// three 16-bit numbers from the SHA-256 of every file's path and bytes.
func derivedVersion(t *testing.T) string {
	t.Helper()
	files, err := ExtensionFiles()
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.New()
	for _, name := range files {
		raw, err := Extension.ReadFile("extension/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if name == "manifest.json" {
			raw = versionField.ReplaceAll(raw, []byte(`"version": ""`))
		}
		_, _ = fmt.Fprintf(digest, "%s\x00%d\x00", name, len(raw))
		_, _ = digest.Write(raw)
	}
	sum := digest.Sum(nil)
	return fmt.Sprintf("1.%d.%d.%d", binary.BigEndian.Uint16(sum[0:]), binary.BigEndian.Uint16(sum[2:]), binary.BigEndian.Uint16(sum[4:]))
}

// The extension's version derives from its files, so a change to any file
// changes it. A browser running a copy of older files then sees that the host
// holds another version, and reloads at it.
func TestTheExtensionsVersionChangesWithItsFiles(t *testing.T) {
	want := derivedVersion(t)
	if got, err := ExtensionVersion(); err != nil || got != want {
		t.Errorf("manifest.json's version reads %q (%v), and the extension's files derive %s. "+
			"Set the version to %s, so a browser running the older files reloads at these", got, err, want, want)
	}
}
