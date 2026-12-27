package deskcapture

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/datapointchris/ingestion/localprogram"
)

// DeviceInput is ffmpeg's input for this desk's microphone: AVFoundation's
// default device on macOS, and PulseAudio's, which PipeWire serves, on Linux.
// A test swaps in a generated tone.
var DeviceInput = deviceInputFor(runtime.GOOS)

func deviceInputFor(goos string) []string {
	if goos == "darwin" {
		return []string{"-f", "avfoundation", "-i", ":default"}
	}
	return []string{"-f", "pulse", "-i", "default"}
}

// PartSeconds is how long each part of a take runs. A take that dies keeps
// every part written before it, so a part bounds what a recorder that dies
// loses. Each part's packets are flushed as they are encoded, so the part
// being written keeps what it held too.
var PartSeconds = 300

// The states that a desk's recorder answers.
const (
	// StateIdle is a desk where no take records.
	StateIdle = "idle"
	// StateRecording is a take whose ffmpeg holds the recording lock.
	StateRecording = "recording"
	// StateStopping is a take whose ffmpeg a stop is ending.
	StateStopping = "stopping"
	// StateStopped is a take whose ffmpeg or stop ended with no stop to
	// finish it, so its parts wait in the held store for `held send`.
	StateStopped = "stopped"
)

// silenceFloor and silenceSeconds are what silencedetect counts as silence,
// so a muted or dead microphone shows on the recording pill.
const (
	silenceFloor   = "-50dB"
	silenceSeconds = 10
)

// startWatch is how long record watches ffmpeg after it starts, so a device
// that refuses fails the record rather than a later status.
const startWatch = 1500 * time.Millisecond

// Recorder records one take at a time on this desk.
type Recorder struct {
	// RuntimeDir holds the state file and the lock that the take's ffmpeg
	// holds while it runs.
	RuntimeDir string
	Store      Store
	// FFmpeg is the ffmpeg that records and joins, by name on PATH or by
	// path.
	FFmpeg string
	// Device is ffmpeg's input arguments for the microphone.
	Device      []string
	PartSeconds int
}

// DefaultRecorder is the desk's recorder, holding its takes in store.
func DefaultRecorder(store Store) Recorder {
	return Recorder{RuntimeDir: RuntimeDir(), Store: store, FFmpeg: "ffmpeg", Device: DeviceInput, PartSeconds: PartSeconds}
}

// RuntimeDir is where the state file lives: $XDG_RUNTIME_DIR/ingestion, or
// $TMPDIR/ingestion where XDG_RUNTIME_DIR is unset, as on macOS.
func RuntimeDir() string {
	if dir := os.Getenv("XDG_RUNTIME_DIR"); dir != "" {
		return filepath.Join(dir, "ingestion")
	}
	return filepath.Join(os.TempDir(), "ingestion")
}

// StatePath is the state file's path.
func (r Recorder) StatePath() string { return filepath.Join(r.RuntimeDir, "recording.json") }

func (r Recorder) lockPath() string { return filepath.Join(r.RuntimeDir, "recording.lock") }

// state is the state file: the take that records or was last stopped.
type state struct {
	SchemaVersion int        `json:"schema_version"`
	State         string     `json:"state"`
	Take          string     `json:"take,omitempty"`
	Label         string     `json:"label,omitempty"`
	Marks         []string   `json:"marks,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
	// PID is the take's ffmpeg, which stop interrupts while the lock is held.
	PID int `json:"pid,omitempty"`
	// Dir is the take's held directory.
	Dir string `json:"dir,omitempty"`
	// Outcome is how the last take's send ended: sent, held or refused.
	Outcome string `json:"outcome,omitempty"`
	Error   string `json:"error,omitempty"`
}

// StatusVersion is the schema_version that Status prints under.
const StatusVersion = 1

// Status is what `ingestion captures status --json` prints for the recording
// pill: schemas/captures-status.schema.json.
type Status struct {
	SchemaVersion int `json:"schema_version"`
	// State is idle, recording, stopping or stopped.
	State string `json:"state"`
	// Take is the take that records, or the last one where the desk is idle
	// after a stop, and null where none ran.
	Take      *string    `json:"take"`
	Label     *string    `json:"label"`
	Marks     []string   `json:"marks"`
	StartedAt *time.Time `json:"started_at"`
	EndedAt   *time.Time `json:"ended_at"`
	// ElapsedSeconds is how long the take has recorded, or recorded in all
	// once it ended.
	ElapsedSeconds *int64 `json:"elapsed_seconds"`
	// Parts counts the take's parts on disk.
	Parts int `json:"parts"`
	// SilentSince is when the take's sound last fell below the silence floor
	// and stayed there, and null while it carries sound.
	SilentSince *time.Time `json:"silent_since"`
	// Error is why a stopped take ended, or why the last take's send failed.
	Error *string `json:"error"`
	// Outcome is how the last take's send ended, on an idle desk.
	Outcome *string `json:"outcome"`
}

// Started is a take that record started, or the one that already records.
type Started struct {
	Status
	// Running is true where a take already recorded, so record started none.
	Running bool
}

// Start holds c as a take and starts its ffmpeg detached from this process,
// in a session of its own, so the take outlives the window that started it.
// The take's ffmpeg holds the recording lock for as long as it runs. Where a
// take records, Start starts nothing and answers that take. Where a stop is
// ending one, Start waits for that ffmpeg to end, then starts. A take whose
// ffmpeg ends within its first moments, as one whose device refuses does, is
// removed, and Start answers the reason.
func (r Recorder) Start(ctx context.Context, c Capture, screen string) (Started, error) {
	if err := os.MkdirAll(r.RuntimeDir, 0o700); err != nil {
		return Started{}, err
	}
	lock, ok, err := r.lock(syscall.LOCK_EX)
	if err != nil {
		return Started{}, err
	}
	if !ok {
		st, err := r.Status()
		if err != nil || st.State != StateStopping {
			return Started{Status: st, Running: true}, err
		}
		if lock, err = r.afterStop(ctx); err != nil {
			return Started{}, err
		}
	}
	defer func() { _ = lock.Close() }()
	ffmpeg, err := exec.LookPath(cmp.Or(r.FFmpeg, "ffmpeg"))
	if err != nil {
		return Started{}, fmt.Errorf("a take records through ffmpeg, and %w", err)
	}
	c.Kind, c.RecordedAt = KindTake, time.Now().UTC()
	h, err := r.Store.Hold(c, screen)
	if err != nil {
		return Started{}, err
	}
	logFile, err := os.Create(h.path(ffmpegLog))
	if err != nil {
		return Started{}, errors.Join(err, os.RemoveAll(h.Dir))
	}
	defer func() { _ = logFile.Close() }()
	run := localprogram.Detached(ctx, ffmpeg, r.recordArgs()...)
	run.Dir, run.Stderr, run.ExtraFiles = h.Dir, logFile, []*os.File{lock}
	if err := run.Start(); err != nil {
		return Started{}, errors.Join(fmt.Errorf("start ffmpeg: %w", err), os.RemoveAll(h.Dir))
	}
	started := c.RecordedAt
	if err := r.writeState(state{
		State: StateRecording, Take: h.ID, Label: c.Label, Marks: c.Marks, StartedAt: &started, PID: run.Process.Pid, Dir: h.Dir,
	}); err != nil {
		_ = run.Process.Kill()
		return Started{}, errors.Join(err, os.RemoveAll(h.Dir))
	}
	exited := make(chan error, 1)
	go func() { exited <- run.Wait() }()
	select {
	case err := <-exited:
		why := cmp.Or(lastError(h.path(ffmpegLog)), fmt.Sprint(err))
		ended := time.Now().UTC()
		_ = r.writeState(state{State: StateIdle, Take: h.ID, Label: c.Label, StartedAt: &started, EndedAt: &ended, Error: why})
		_ = os.RemoveAll(h.Dir)
		return Started{}, fmt.Errorf("ffmpeg read the device %s and ended as the take started, so nothing was recorded: %s", strings.Join(r.device(), " "), why)
	case <-time.After(startWatch):
	}
	st, err := r.Status()
	return Started{Status: st}, err
}

// afterStop waits for the stop that is ending a take to release the
// recording lock with the take ended, and answers the lock held.
func (r Recorder) afterStop(ctx context.Context) (*os.File, error) {
	deadline := time.Now().Add(stopWait)
	for time.Now().Before(deadline) {
		lock, ok, err := r.lock(syscall.LOCK_EX)
		if err != nil {
			return nil, err
		}
		if ok {
			st, err := r.readState()
			if err == nil && st.State != StateStopping {
				return lock, nil
			}
			_ = lock.Close()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("the last take was still stopping after %s, so nothing new started", stopWait)
}

// stopWait bounds a record's wait for a stop, which gives ffmpeg interruptWait
// after each of its three signals.
const stopWait = 3*interruptWait + 5*time.Second

// recordArgs records the device into ADTS AAC parts under partsDir, each
// flushed packet by packet, and logs where the sound falls silent. The
// timestamps count samples from zero, so silencedetect's times are seconds
// into the take and the parts join with no gap.
func (r Recorder) recordArgs() []string {
	args := []string{"-hide_banner", "-nostdin", "-nostats", "-loglevel", "level+info"}
	args = append(args, r.device()...)
	return append(args,
		"-af", fmt.Sprintf("asetpts=N/SR/TB,silencedetect=noise=%s:d=%d", silenceFloor, silenceSeconds),
		"-ac", "1", "-c:a", "aac", "-b:a", "64k",
		"-f", "segment", "-segment_time", strconv.Itoa(cmp.Or(r.PartSeconds, PartSeconds)), "-segment_format", "adts",
		"-segment_format_options", "flush_packets=1", "-flush_packets", "1",
		filepath.Join(partsDir, "part-%03d.aac"))
}

// device is the recorder's input arguments, DeviceInput where it names none.
func (r Recorder) device() []string {
	if len(r.Device) == 0 {
		return DeviceInput
	}
	return r.Device
}

// Status reads the state file and the lock: a take records while its ffmpeg
// holds the lock, and one whose state names it with the lock free has
// stopped with nothing to finish it.
func (r Recorder) Status() (Status, error) {
	st, err := r.readState()
	if err != nil {
		return Status{}, err
	}
	out := Status{SchemaVersion: StatusVersion, State: StateIdle, Marks: []string{}}
	if st.Take != "" {
		out.Take, out.StartedAt, out.EndedAt = &st.Take, st.StartedAt, st.EndedAt
		if st.Label != "" {
			out.Label = &st.Label
		}
		if st.Marks != nil {
			out.Marks = st.Marks
		}
	}
	if st.Error != "" {
		out.Error = &st.Error
	}
	held := r.lockHeld()
	switch {
	case st.State == "" || st.State == StateIdle:
		if st.Outcome != "" {
			out.Outcome = &st.Outcome
		}
	case held:
		out.State = st.State
	default:
		out.State = StateStopped
	}
	if st.Dir != "" && out.State != StateIdle {
		parts, newest := partsOf(st.Dir)
		out.Parts = len(parts)
		log := filepath.Join(st.Dir, ffmpegLog)
		switch out.State {
		case StateRecording:
			out.SilentSince = silentSince(log, st.StartedAt)
		case StateStopped:
			if out.EndedAt == nil && !newest.IsZero() {
				out.EndedAt = &newest
			}
			if why := lastError(log); why != "" && out.Error == nil {
				out.Error = &why
			}
		}
	}
	if out.StartedAt != nil {
		end := time.Now()
		if out.EndedAt != nil {
			end = *out.EndedAt
		}
		elapsed := int64(end.Sub(*out.StartedAt).Seconds())
		out.ElapsedSeconds = &elapsed
	}
	return out, nil
}

// Stop ends the take that records, and answers it held for its send. It
// interrupts the take's ffmpeg, which closes its last part, and terminates,
// then kills, one that does not end. A take whose ffmpeg already died is ended
// as it stands. Stop holds the recording lock only while it marks the take
// ended and the desk idle, so a record started during the take's send starts
// the next take. It answers ErrNoTake where no take records or stopped.
func (r Recorder) Stop(ctx context.Context) (Held, error) {
	st, err := r.readState()
	if err != nil {
		return Held{}, err
	}
	if st.Take == "" || st.State == StateIdle {
		return Held{}, ErrNoTake
	}
	if r.lockHeld() && st.PID > 0 {
		st.State = StateStopping
		if err := r.writeState(st); err != nil {
			return Held{}, err
		}
		if err := r.interrupt(ctx, st.PID); err != nil {
			return Held{}, err
		}
	}
	lock, ok, err := r.lock(syscall.LOCK_EX)
	if err != nil {
		return Held{}, err
	}
	if !ok {
		return Held{}, fmt.Errorf("take %s is still stopping in another stop, so this one did nothing", st.Take)
	}
	defer func() { _ = lock.Close() }()
	idle := state{State: StateIdle, Take: st.Take, Label: st.Label, Marks: st.Marks, StartedAt: st.StartedAt, EndedAt: st.EndedAt, Dir: st.Dir}
	h, err := r.Store.Get(st.Take)
	if errors.Is(err, fs.ErrNotExist) {
		_ = r.writeState(idle)
		return Held{}, fmt.Errorf("%w: take %s is held no more, because a send landed it or a drop removed it", ErrNoTake, st.Take)
	}
	if err != nil {
		return Held{}, fmt.Errorf("take %s is not held on this desk: %w", st.Take, err)
	}
	if err := h.end(); err != nil {
		return Held{}, err
	}
	idle.EndedAt = h.EndedAt
	if err := r.writeState(idle); err != nil {
		return Held{}, err
	}
	return h, nil
}

// settle writes how sent's take ended into the state file, where the file
// still names the take and no ffmpeg records, so status reads the take's end
// from that one record. A take that a send landed after its ffmpeg died thus
// reads idle and sent. An empty outcome is a take that a drop removed.
func (r Recorder) settle(sent Sent) {
	if r.RuntimeDir == "" {
		return
	}
	lock, ok, err := r.lock(syscall.LOCK_EX)
	if err != nil || !ok {
		return
	}
	defer func() { _ = lock.Close() }()
	st, err := r.readState()
	if err != nil || st.Take != sent.ID {
		return
	}
	next := state{State: StateIdle, Take: st.Take, Label: st.Label, Marks: st.Marks, StartedAt: st.StartedAt, EndedAt: cmp.Or(st.EndedAt, sent.EndedAt), Outcome: sent.Outcome}
	if sent.Err != nil {
		next.Error = sent.Err.Error()
	}
	_ = r.writeState(next)
}

// ErrNoTake is a stop where no take records on this desk.
var ErrNoTake = errors.New("no take records on this desk")

// interrupt sends ffmpeg at pid a SIGINT, which ends its take cleanly, and
// waits for the lock to come free. An ffmpeg that has not ended after
// interruptWait is terminated, then killed.
func (r Recorder) interrupt(ctx context.Context, pid int) error {
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM, syscall.SIGKILL} {
		if err := syscall.Kill(pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf("signal the take's ffmpeg %d: %w", pid, err)
		}
		deadline := time.Now().Add(interruptWait)
		for time.Now().Before(deadline) {
			if !r.lockHeld() {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return fmt.Errorf("the take's ffmpeg %d did not end, even killed", pid)
}

// interruptWait is how long ffmpeg is given to end after each signal.
const interruptWait = 10 * time.Second

// Ended says whether h is a take whose recording has ended, so a send may
// join it: one that no live ffmpeg records, and that no stop is finishing.
func (r Recorder) Ended(h Held) bool {
	if h.Kind != KindTake {
		return true
	}
	st, err := r.readState()
	if err != nil || st.Take != h.ID || st.State == StateIdle {
		return true
	}
	return !r.lockHeld()
}

// end marks h ended, at the newest part's time where its recorder died
// before saying.
func (h *Held) end() error {
	if h.EndedAt != nil {
		return nil
	}
	ended := time.Now().UTC()
	if _, newest := partsOf(h.Dir); !newest.IsZero() {
		ended = newest.UTC()
	}
	h.EndedAt = &ended
	return h.save()
}

// ErrNoAudio is a take whose parts hold no audio.
var ErrNoAudio = errors.New("the take's parts hold no audio")

// join concatenates h's ADTS parts byte for byte through ffmpeg's concat:
// protocol, then remuxes them into an M4A with no re-encode. The concat
// demuxer would read each part's timestamps again, and it stretched a 17:34
// take to 20:02. The push route refuses ADTS AAC, and ffmpeg's ipod muxer
// names the M4A brand that it reads. A take already joined is left as it is.
func (r Recorder) join(ctx context.Context, h *Held) error {
	if _, err := os.Stat(h.path(takeFile)); err == nil {
		return nil
	}
	parts, _ := partsOf(h.Dir)
	if len(parts) == 0 {
		return ErrNoAudio
	}
	ffmpeg, err := exec.LookPath(cmp.Or(r.FFmpeg, "ffmpeg"))
	if err != nil {
		return fmt.Errorf("a take joins through ffmpeg, and %w", err)
	}
	partial := h.path(takeFile + ".partial")
	join := localprogram.Command(ctx, ffmpeg, "-hide_banner", "-nostdin", "-loglevel", "error", "-y",
		"-i", "concat:"+strings.Join(parts, "|"), "-c", "copy", "-bsf:a", "aac_adtstoasc", "-f", "ipod", partial)
	join.Dir = filepath.Join(h.Dir, partsDir)
	if out, err := join.CombinedOutput(); err != nil {
		_ = os.Remove(partial)
		return fmt.Errorf("join the take's %d parts: %w: %s", len(parts), err, strings.TrimSpace(string(out)))
	}
	return os.Rename(partial, h.path(takeFile))
}

// partsOf is each part of the take in dir that holds bytes, in order, and
// when the newest was last written.
func partsOf(dir string) ([]string, time.Time) {
	entries, err := os.ReadDir(filepath.Join(dir, partsDir))
	if err != nil {
		return nil, time.Time{}
	}
	var parts []string
	var newest time.Time
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || !strings.HasSuffix(e.Name(), ".aac") {
			continue
		}
		parts = append(parts, e.Name())
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
	}
	slices.Sort(parts)
	return parts, newest
}

var (
	silenceStart = regexp.MustCompile(`silence_start: (-?[0-9.]+)`)
	silenceEnd   = regexp.MustCompile(`silence_end: `)
	errorLine    = regexp.MustCompile(`\[(error|fatal)\] (.*)`)
)

// silentSince reads ffmpeg's log at path for a silence that started and has
// not ended, as seconds into the take that started at started.
func silentSince(path string, started *time.Time) *time.Time {
	if started == nil {
		return nil
	}
	var since *time.Time
	eachLine(path, func(line string) {
		switch {
		case silenceEnd.MatchString(line):
			since = nil
		case silenceStart.MatchString(line):
			seconds, err := strconv.ParseFloat(silenceStart.FindStringSubmatch(line)[1], 64)
			if err == nil {
				at := started.Add(time.Duration(max(seconds, 0) * float64(time.Second))).UTC()
				since = &at
			}
		}
	})
	return since
}

// lastError is the last error line in ffmpeg's log at path, and "" where it
// holds none.
func lastError(path string) string {
	var last string
	eachLine(path, func(line string) {
		if m := errorLine.FindStringSubmatch(line); m != nil {
			last = strings.TrimSpace(m[2])
		}
	})
	return last
}

// eachLine calls f with each line of the file at path.
func eachLine(path string, f func(string)) {
	file, err := os.Open(path)
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		f(scanner.Text())
	}
}

// lock opens the recording lock and takes it as how asks, without waiting.
// It answers the open file that holds it, and false where another holds it.
// A probe can meet the instant that another probe holds it, so a take is
// counted as holding it only after three tries a little apart.
func (r Recorder) lock(how int) (*os.File, bool, error) {
	if err := os.MkdirAll(r.RuntimeDir, 0o700); err != nil {
		return nil, false, err
	}
	f, err := os.OpenFile(r.lockPath(), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, false, err
	}
	for try := range 3 {
		if try > 0 {
			time.Sleep(50 * time.Millisecond)
		}
		err = syscall.Flock(int(f.Fd()), how|syscall.LOCK_NB)
		if err == nil {
			return f, true, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = f.Close()
			return nil, false, fmt.Errorf("take the recording lock %s: %w", r.lockPath(), err)
		}
	}
	_ = f.Close()
	return nil, false, nil
}

// lockHeld says whether a take's ffmpeg, or a stop, holds the recording lock.
func (r Recorder) lockHeld() bool {
	if _, err := os.Stat(r.lockPath()); errors.Is(err, fs.ErrNotExist) {
		return false
	}
	f, ok, err := r.lock(syscall.LOCK_SH)
	if err != nil {
		return false
	}
	if ok {
		_ = f.Close()
	}
	return !ok
}

func (r Recorder) readState() (state, error) {
	var st state
	err := readJSON(r.StatePath(), &st)
	if errors.Is(err, fs.ErrNotExist) {
		return state{}, nil
	}
	return st, err
}

func (r Recorder) writeState(st state) error {
	st.SchemaVersion = StatusVersion
	if err := os.MkdirAll(r.RuntimeDir, 0o700); err != nil {
		return err
	}
	return writeJSON(r.StatePath(), st)
}
