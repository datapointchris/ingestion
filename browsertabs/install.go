package browsertabs

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Extension is the extension's files, as a browser loads them unpacked.
//
//go:embed extension
var Extension embed.FS

// Browser is one Chromium-family browser, by the directory that holds its
// profiles: Linux below $XDG_CONFIG_HOME, and MacOS below
// ~/Library/Application Support.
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

// ProfileDir is the directory of b's profiles on goos, for a person whose home
// is home and whose environment getenv reads: below $XDG_CONFIG_HOME, or
// ~/.config, on Linux, and below ~/Library/Application Support on macOS.
func (b Browser) ProfileDir(goos, home string, getenv func(string) string) (string, error) {
	switch goos {
	case "linux":
		base := getenv("XDG_CONFIG_HOME")
		if base == "" {
			base = filepath.Join(home, ".config")
		}
		return filepath.Join(base, filepath.FromSlash(b.Linux)), nil
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", filepath.FromSlash(b.MacOS)), nil
	}
	return "", fmt.Errorf("the browser tab button installs on linux and darwin, not %s", goos)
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
	key, err := extensionKey()
	if err != nil {
		return "", err
	}
	der, err := base64.StdEncoding.DecodeString(key)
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

// extensionKey is the public key in the extension's own manifest.json.
func extensionKey() (string, error) {
	manifest, err := ownManifest()
	return manifest.Key, err
}

// ExtensionVersion is this binary's version of the extension: 1, then three
// 16-bit numbers from the SHA-256 of each embedded file's path and bytes. A
// change to any file changes it. Each manifest.json that install or the host
// writes carries it, so a running copy of older files reloads at it.
func ExtensionVersion() (string, error) {
	files, err := ExtensionFiles()
	if err != nil {
		return "", err
	}
	digest := sha256.New()
	for _, name := range files {
		raw, err := Extension.ReadFile("extension/" + name)
		if err != nil {
			return "", err
		}
		_, _ = fmt.Fprintf(digest, "%s\x00%d\x00", name, len(raw))
		_, _ = digest.Write(raw)
	}
	sum := digest.Sum(nil)
	return fmt.Sprintf("1.%d.%d.%d", binary.BigEndian.Uint16(sum[0:]), binary.BigEndian.Uint16(sum[2:]), binary.BigEndian.Uint16(sum[4:])), nil
}

// unstampedVersion is the version field of the embedded manifest.json, which
// ExtensionFile replaces with ExtensionVersion.
const unstampedVersion = `"version": "0.1"`

// ExtensionFile is the bytes that install and the host write for the
// extension's file name: the embedded file, with ExtensionVersion stamped into
// manifest.json.
func ExtensionFile(name string) ([]byte, error) {
	raw, err := Extension.ReadFile("extension/" + name)
	if err != nil || name != "manifest.json" {
		return raw, err
	}
	if bytes.Count(raw, []byte(unstampedVersion)) != 1 {
		return nil, fmt.Errorf("the extension's manifest.json names no %s to stamp", unstampedVersion)
	}
	version, err := ExtensionVersion()
	if err != nil {
		return nil, err
	}
	return bytes.Replace(raw, []byte(unstampedVersion), []byte(`"version": "`+version+`"`), 1), nil
}

// extensionManifest is what install and the host read of an extension's
// manifest.json.
type extensionManifest struct {
	Key     string `json:"key"`
	Version string `json:"version"`
}

// ownManifest is the extension's own manifest.json.
func ownManifest() (extensionManifest, error) {
	raw, err := Extension.ReadFile("extension/manifest.json")
	if err != nil {
		return extensionManifest{}, err
	}
	return readManifest(raw)
}

// readManifest reads the extension manifest raw.
func readManifest(raw []byte) (extensionManifest, error) {
	var manifest extensionManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return manifest, fmt.Errorf("read an extension's manifest.json: %w", err)
	}
	return manifest, nil
}

// HostManifest builds the native messaging host's manifest, which names binary
// as the program that the browser starts, and admits only the extension.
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

// ExtensionFiles is the path of each of the extension's files below the
// directory that a browser loads it from, with manifest.json first. Uninstall
// removes them in reverse, so a run that stops partway leaves a directory that
// the next run knows as its own.
func ExtensionFiles() ([]string, error) {
	files := []string{"manifest.json"}
	err := fs.WalkDir(Extension, "extension", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || name == "extension/manifest.json" {
			return err
		}
		files = append(files, strings.TrimPrefix(name, "extension/"))
		return nil
	})
	return files, err
}

// ExtensionDirContents is what a directory that install or uninstall is named
// holds.
type ExtensionDirContents int

const (
	// HoldsNothing is a directory that is absent or empty.
	HoldsNothing ExtensionDirContents = iota
	// HoldsExtension is a directory whose manifest.json carries this
	// extension's key.
	HoldsExtension
	// HoldsOtherFiles is a directory that holds files and no copy of this
	// extension.
	HoldsOtherFiles
)

// ReadExtensionDir says what dir holds.
func ReadExtensionDir(dir string) (ExtensionDirContents, error) {
	entries, err := os.ReadDir(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return HoldsNothing, nil
	case err != nil:
		return HoldsOtherFiles, err
	case len(entries) == 0:
		return HoldsNothing, nil
	}
	want, err := extensionKey()
	if err != nil {
		return HoldsOtherFiles, err
	}
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return HoldsOtherFiles, nil
	}
	if err != nil {
		return HoldsOtherFiles, err
	}
	if manifest, err := readManifest(raw); err != nil || manifest.Key != want {
		return HoldsOtherFiles, nil
	}
	return HoldsExtension, nil
}

// WrittenFilesName is the file in the extension's directory that lists each
// file that install or the host last wrote there. A later binary removes each
// listed file that its own copy dropped, and uninstall removes every listed
// file.
const WrittenFilesName = ".written-by-ingestion.json"

// writtenFiles is the list in WrittenFilesName.
type writtenFiles struct {
	Files []string `json:"files"`
}

// readWrittenFiles is each file that dir's list names. A list that is absent or
// unreadable names none, and the next write replaces it. A name that leads out
// of dir is left out, so a list never removes a file outside it.
func readWrittenFiles(dir string) []string {
	raw, err := os.ReadFile(filepath.Join(dir, WrittenFilesName))
	if err != nil {
		return nil
	}
	var list writtenFiles
	if json.Unmarshal(raw, &list) != nil {
		return nil
	}
	return slices.DeleteFunc(list.Files, func(name string) bool {
		return !filepath.IsLocal(filepath.FromSlash(name)) || name == WrittenFilesName
	})
}

// WriteExtension writes each of the extension's files whose bytes dir does not
// already hold, so a browser loads them unpacked from there. It removes each
// file that an earlier binary wrote and this one's copy dropped. It answers the
// path of each file that it wrote and each that it removed. It refuses a dir
// that holds files and no copy of this extension, and touches no file in dir
// but the extension's own. Each file holds its old bytes or its new ones,
// never a part. With dryRun it answers the same and changes nothing.
func WriteExtension(dir string, dryRun bool) (written, removed []string, err error) {
	contents, err := ReadExtensionDir(dir)
	if err != nil {
		return nil, nil, err
	}
	if contents == HoldsOtherFiles {
		return nil, nil, fmt.Errorf("%s holds files and no copy of this extension, so nothing is written there. "+
			"Name a new or empty directory, or one that install wrote", dir)
	}
	return writeExtensionFiles(dir, contents, dryRun)
}

// RefreshExtension brings the copy of the extension in dir to this binary's,
// as WriteExtension does. It writes only where dir already holds a copy, so it
// never makes a directory that no browser loads from.
func RefreshExtension(dir string) (written, removed []string, err error) {
	contents, err := ReadExtensionDir(dir)
	if err != nil {
		return nil, nil, err
	}
	if contents != HoldsExtension {
		return nil, nil, fmt.Errorf("%s holds no copy of this extension, so nothing is written there. "+
			"Run `ingestion browser-tabs install --extension-dir` with the directory that the browser loads the extension from", dir)
	}
	return writeExtensionFiles(dir, contents, false)
}

// writeExtensionFiles writes each of the extension's files into dir whose
// bytes differ from what dir holds, removes each listed file that this
// binary's copy dropped, and writes the list. Where dir holds nothing,
// manifest.json goes first, so a run that stops partway leaves a directory
// that the next run knows as its own. Where dir holds a copy, manifest.json
// goes last, so the version that a reload reads changes only once every other
// file is in place.
func writeExtensionFiles(dir string, contents ExtensionDirContents, dryRun bool) (written, removed []string, err error) {
	files, err := ExtensionFiles()
	if err != nil {
		return nil, nil, err
	}
	write := func(name string, raw []byte) error {
		at := filepath.Join(dir, filepath.FromSlash(name))
		if held, err := os.ReadFile(at); err == nil && bytes.Equal(held, raw) {
			return nil
		}
		if !dryRun {
			if err := writeWhole(at, raw); err != nil {
				return err
			}
		}
		written = append(written, at)
		return nil
	}
	writeFile := func(name string) error {
		raw, err := ExtensionFile(name)
		if err != nil {
			return err
		}
		return write(name, raw)
	}
	manifest, rest := files[0], files[1:]
	if contents != HoldsExtension {
		if err := writeFile(manifest); err != nil {
			return written, removed, err
		}
	}
	for _, name := range rest {
		if err := writeFile(name); err != nil {
			return written, removed, err
		}
	}
	for _, name := range readWrittenFiles(dir) {
		at := filepath.Join(dir, filepath.FromSlash(name))
		if slices.Contains(files, name) {
			continue
		}
		if _, err := os.Lstat(at); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if !dryRun {
			if err := os.Remove(at); err != nil {
				return written, removed, err
			}
		}
		removed = append(removed, at)
	}
	list, err := json.MarshalIndent(writtenFiles{Files: files}, "", "  ")
	if err != nil {
		return written, removed, err
	}
	if err := write(WrittenFilesName, append(list, '\n')); err != nil {
		return written, removed, err
	}
	if contents == HoldsExtension {
		if err := writeFile(manifest); err != nil {
			return written, removed, err
		}
	}
	return written, removed, nil
}

// ReadInstallRecord reads the extension's directory from the record that
// install writes at path, and says whether there is one.
func ReadInstallRecord(path string) (extensionDir string, ok bool, err error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var record installRecord
	if err := json.Unmarshal(raw, &record); err != nil || !filepath.IsAbs(record.ExtensionDir) {
		return "", false, fmt.Errorf("%s names no absolute extension_dir: %v", path, err)
	}
	return record.ExtensionDir, true, nil
}

// WriteInstallRecord records at path that install wrote the extension's
// files into extensionDir, so the host finds them there.
func WriteInstallRecord(path, extensionDir string) error {
	if !filepath.IsAbs(extensionDir) {
		return fmt.Errorf("the install record names the extension's directory by an absolute path, not %s", extensionDir)
	}
	raw, err := json.MarshalIndent(installRecord{ExtensionDir: extensionDir}, "", "  ")
	if err != nil {
		return err
	}
	return writeWhole(path, append(raw, '\n'))
}

// installRecord is the file that install writes for the host.
type installRecord struct {
	ExtensionDir string `json:"extension_dir"`
}

// RemoveExtension removes the extension's files from dir, each file that its
// list names, and dir itself where it holds nothing else, and answers each
// path it removed. It removes nothing from a dir that holds no copy of this
// extension. kept says that dir is left, holding files that install did not
// write. With dryRun it answers the same and removes nothing.
func RemoveExtension(dir string, dryRun bool) (removed []string, kept bool, err error) {
	contents, err := ReadExtensionDir(dir)
	if err != nil || contents == HoldsNothing {
		return nil, false, err
	}
	if contents == HoldsOtherFiles {
		return nil, true, nil
	}
	files, err := ExtensionFiles()
	if err != nil {
		return nil, false, err
	}
	// Removed in reverse: each file that an earlier binary listed, the list,
	// then this binary's files, with manifest.json last.
	files = append(files, WrittenFilesName)
	for _, name := range readWrittenFiles(dir) {
		if !slices.Contains(files, name) {
			files = append(files, name)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, false, err
	}
	for _, entry := range entries {
		if !slices.ContainsFunc(files, func(name string) bool { return strings.SplitN(name, "/", 2)[0] == entry.Name() }) {
			kept = true
		}
	}
	for i := len(files) - 1; i >= 0; i-- {
		at := filepath.Join(dir, filepath.FromSlash(files[i]))
		if _, err := os.Lstat(at); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if !dryRun {
			if err := os.Remove(at); err != nil {
				return removed, false, err
			}
		}
		removed = append(removed, at)
	}
	if kept {
		return removed, true, nil
	}
	if !dryRun {
		if err := os.Remove(dir); err != nil {
			return removed, false, err
		}
	}
	return append(removed, dir), false, nil
}

// writeWhole writes raw to at through a temporary file beside it, so at holds
// its old bytes or raw, never a part of raw.
func writeWhole(at string, raw []byte) error {
	if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(at), "."+filepath.Base(at)+".*")
	if err != nil {
		return err
	}
	_, err = tmp.Write(raw)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Chmod(tmp.Name(), 0o644)
	}
	if err == nil {
		err = os.Rename(tmp.Name(), at)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
	}
	return err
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
