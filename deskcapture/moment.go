package deskcapture

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// The files that a launcher writes into a moment's directory before the
// capture window opens: what `fleet inbox capture --print-context` printed,
// and the screenshot it took.
const (
	MomentContextFile = "context.json"
	MomentScreenFile  = "screen.png"
)

// Moment is the moment that a capture was made in, as its launcher wrote it
// before the window opened: its context, and its screenshot where it took
// one.
type Moment struct {
	// Dir is the moment's directory, and "" where the capture names none.
	Dir string
	// Context is the context's JSON object, and nil where the directory holds
	// none.
	Context map[string]json.RawMessage
	// Screen is the screenshot's path, and "" where the directory holds none
	// or the capture drops it.
	Screen string
}

// ReadMoment reads the moment in dir. An empty dir is a capture with no
// moment. A context file that is not a JSON object is named in the context's
// unread list, as fleet names a source that answered nothing.
func ReadMoment(dir string) (Moment, error) {
	m := Moment{Dir: dir}
	if dir == "" {
		return m, nil
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return m, fmt.Errorf("--moment %s is no directory: %w", dir, cmpErr(err, errors.New("it is a file")))
	}
	raw, err := os.ReadFile(filepath.Join(dir, MomentContextFile))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		m.unread(fmt.Sprintf("moment: %s holds no %s", dir, MomentContextFile))
	case err != nil:
		m.unread(fmt.Sprintf("moment: %v", err))
	default:
		if err := json.Unmarshal(bytes.TrimSpace(raw), &m.Context); err != nil || m.Context == nil {
			m.Context = nil
			m.unread(fmt.Sprintf("moment: %s is no JSON object", MomentContextFile))
		}
	}
	screen := filepath.Join(dir, MomentScreenFile)
	if info, err := os.Stat(screen); err == nil && info.Mode().IsRegular() {
		m.Screen = screen
	}
	return m, nil
}

// cmpErr is err, or other where err is nil.
func cmpErr(err, other error) error {
	if err != nil {
		return err
	}
	return other
}

// DropScreen drops the screenshot, because only a fleet capture sends one.
func (m *Moment) DropScreen() { m.Screen = "" }

// Set sets the context's field to v.
func (m *Moment) Set(field string, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		return
	}
	if m.Context == nil {
		m.Context = map[string]json.RawMessage{}
	}
	m.Context[field] = raw
}

// unread adds line to the context's unread list.
func (m *Moment) unread(line string) {
	m.Context = withUnread(m.Context, line)
}

// ContextJSON is the context as one JSON object, and nil where it holds
// nothing.
func (m Moment) ContextJSON() json.RawMessage {
	if len(m.Context) == 0 {
		return nil
	}
	raw, err := json.Marshal(m.Context)
	if err != nil {
		return nil
	}
	return raw
}

// Spend removes the moment's files once its capture is held or abandoned, so
// a screenshot that a launcher left in a temporary directory leaves the desk
// with its capture. The directory goes too where nothing else is in it.
func (m Moment) Spend() {
	if m.Dir == "" {
		return
	}
	for _, name := range []string{MomentContextFile, MomentScreenFile} {
		_ = os.Remove(filepath.Join(m.Dir, name))
	}
	_ = os.Remove(m.Dir)
}

// withUnread is context with line added to its unread list.
func withUnread(context map[string]json.RawMessage, line string) map[string]json.RawMessage {
	if context == nil {
		context = map[string]json.RawMessage{}
	}
	var lines []string
	_ = json.Unmarshal(context["unread"], &lines)
	raw, err := json.Marshal(append(lines, line))
	if err == nil {
		context["unread"] = raw
	}
	return context
}
