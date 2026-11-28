package browsertabs

import (
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Extension is the extension's files, as a browser loads them unpacked.
//
//go:embed extension
var Extension embed.FS

// Browser is one Chromium-family browser, by the directory below the base
// that holds its profiles: $XDG_CONFIG_HOME on Linux, and
// ~/Library/Application Support on macOS.
type Browser struct {
	Name  string
	Linux string
	MacOS string
}

// Browsers is each Chromium-family browser that install looks for.
var Browsers = []Browser{
	{Name: "Vivaldi", Linux: "vivaldi", MacOS: "Vivaldi"},
	{Name: "Google Chrome", Linux: "google-chrome", MacOS: "Google/Chrome"},
	{Name: "Chromium", Linux: "chromium", MacOS: "Chromium"},
	{Name: "Brave", Linux: "BraveSoftware/Brave-Browser", MacOS: "BraveSoftware/Brave-Browser"},
	{Name: "Microsoft Edge", Linux: "microsoft-edge", MacOS: "Microsoft Edge"},
}

// ProfileDir is the directory of b's profiles below base on goos, and "" on an
// OS that install does not write for.
func (b Browser) ProfileDir(base, goos string) string {
	switch goos {
	case "linux":
		return filepath.Join(base, filepath.FromSlash(b.Linux))
	case "darwin":
		return filepath.Join(base, filepath.FromSlash(b.MacOS))
	}
	return ""
}

// ManifestPath is where a browser whose profiles are in profileDir reads the
// host's manifest. A browser started with --user-data-dir reads it below that
// directory alike.
func ManifestPath(profileDir string) string {
	return filepath.Join(profileDir, "NativeMessagingHosts", HostName+".json")
}

// ExtensionID is the id that a browser gives the extension, derived from the
// public key in its manifest.json as Chromium derives it: the first 16 bytes
// of the key's SHA-256, each hex digit written as a letter from a to p.
func ExtensionID() (string, error) {
	raw, err := Extension.ReadFile("extension/manifest.json")
	if err != nil {
		return "", err
	}
	var manifest struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return "", fmt.Errorf("read the extension's manifest.json: %w", err)
	}
	der, err := base64.StdEncoding.DecodeString(manifest.Key)
	if err != nil || len(der) == 0 {
		return "", fmt.Errorf("the extension's manifest.json holds no base64 key: %v", err)
	}
	sum := sha256.Sum256(der)
	id := []byte(hex.EncodeToString(sum[:16]))
	for i, c := range id {
		if c >= 'a' {
			id[i] = c - 'a' + 'k'
		} else {
			id[i] = c - '0' + 'a'
		}
	}
	return string(id), nil
}

// HostManifest is the native messaging host's manifest, which names binary as
// the program that the browser starts, and admits only the extension.
func HostManifest(binary string) ([]byte, error) {
	if !filepath.IsAbs(binary) {
		return nil, fmt.Errorf("a host manifest names its program by an absolute path, not %s", binary)
	}
	id, err := ExtensionID()
	if err != nil {
		return nil, err
	}
	raw, err := json.MarshalIndent(map[string]any{
		"name":            HostName,
		"description":     "ingestion pushes the link of each tab that the browser tab button sends",
		"path":            binary,
		"type":            "stdio",
		"allowed_origins": []string{"chrome-extension://" + id + "/"},
	}, "", "  ")
	return append(raw, '\n'), err
}

// WriteHostManifest writes manifest where a browser whose profiles are in
// profileDir reads it, and answers the path it wrote.
func WriteHostManifest(profileDir string, manifest []byte) (string, error) {
	at := ManifestPath(profileDir)
	if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
		return "", err
	}
	return at, os.WriteFile(at, manifest, 0o644)
}

// WriteExtension writes the extension's files into dir, replacing any that an
// earlier install wrote there, so a browser loads them unpacked from dir.
func WriteExtension(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return fs.WalkDir(Extension, "extension", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		at := filepath.Join(dir, filepath.FromSlash(strings.TrimPrefix(strings.TrimPrefix(name, "extension"), "/")))
		if entry.IsDir() {
			return os.MkdirAll(at, 0o755)
		}
		raw, err := Extension.ReadFile(name)
		if err != nil {
			return err
		}
		return os.WriteFile(at, raw, 0o644)
	})
}

// RemoveHostManifest removes the host's manifest from profileDir, and says
// whether there was one.
func RemoveHostManifest(profileDir string) (bool, error) {
	err := os.Remove(ManifestPath(profileDir))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}
