// Package connectors runs each source's connector by its mode: poll, push,
// folder or drop. A person keeps each connector's declaration in git beside
// the routing rules and the destinations, and applies the set to the service
// whole, as kubectl apply sends a manifest. The service keeps the set with its commit
// and reconciles each connector's cursor toward it. Its scheduler owns when
// each connector is next due.
package connectors

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/datapointchris/ingestion/schemas"
	"github.com/datapointchris/ingestion/store"
)

// Modes, one per way a connector receives its source's items.
const (
	ModePoll   = "poll"
	ModePush   = "push"
	ModeFolder = "folder"
	ModeDrop   = "drop"
)

// ScheduleOnce is the schedule of a poll that runs until one poll ends done,
// having landed every item its source holds, and never runs after it.
const ScheduleOnce = "once"

// AfterLandingDelete is the after_landing of a poll whose source removes each
// item once it has landed, such as a save from a capture playlist.
const AfterLandingDelete = "delete"

// Read rules, which choose how an item is read when no tag's rule does.
const (
	ReadAsIs  = "as-is"
	ReadModel = "model"
)

// Sides that a destination takes.
const (
	SidePersonal = "personal"
	SideFleet    = "fleet"
)

// The files of a declaration set, below the directory applied.
const (
	ConnectorsDir    = "connectors"
	RoutingRulesFile = "routing-rules.yml"
	DestinationsFile = "destinations.yml"
)

// Connector is one connector's declaration, as connectors/<name>.yml holds
// it: schemas/connector.schema.json.
type Connector struct {
	Name string `json:"name" yaml:"name"`
	Mode string `json:"mode" yaml:"mode"`
	// Source names the external feed the connector reads, as the data
	// catalog names it.
	Source string `json:"source" yaml:"source"`
	// Contract names the contract the source's payloads hold to.
	Contract string `json:"contract,omitempty" yaml:"contract"`
	// Schedule is a poll's or a folder's cron expression, or a poll's
	// ScheduleOnce.
	Schedule string `json:"schedule,omitempty" yaml:"schedule"`
	// DueInterval is how long after its last delivery a drop or a push is
	// due again, such as 30d.
	DueInterval string `json:"due_interval,omitempty" yaml:"due_interval"`
	// Freshness is how long a poll or a folder may go without a delivery
	// before it reads overdue.
	Freshness string   `json:"freshness,omitempty" yaml:"freshness"`
	Tags      []string `json:"tags" yaml:"tags"`
	// Zone is who writes what the connector carries, as its items' default.
	// A push connector names none, because the route sets each item's zone by
	// what the push carries: a link lands outside, and a memo as the owner's.
	Zone     store.Zone `json:"zone,omitempty" yaml:"zone"`
	ReadRule string     `json:"read_rule,omitempty" yaml:"read_rule"`
	// ReadNote is the note that a model read of each item the connector
	// landed answers, where no person wrote one. The owner writes it, so no
	// model drafts one.
	ReadNote string `json:"read_note,omitempty" yaml:"read_note"`
	// Root names the [serve.homes] root a folder connector reads, and Path
	// the directory below it.
	Root string `json:"root,omitempty" yaml:"root"`
	Path string `json:"path,omitempty" yaml:"path"`
	// Format names the drop handler that splits a drop connector's file into
	// items, as RegisterDropHandler registered it. Left out, a dropped file
	// lands as one item.
	Format string `json:"format,omitempty" yaml:"format"`
	// AfterLanding is a poll's AfterLandingDelete, which removes each item
	// from its source once it has landed. Left out, the source keeps it.
	AfterLanding string `json:"after_landing,omitempty" yaml:"after_landing"`
	// PersonSorts keeps the quality gate's side guess from placing an item
	// the connector sighted, which then waits in review with the guess beside
	// it. A tag or a rule still places it first.
	PersonSorts bool `json:"person_sorts,omitempty" yaml:"person_sorts"`
	// TrustedPublisher says that the connector's publisher is trusted not to
	// plant instructions for a machine reader. An item that only such
	// connectors sighted skips the scan judge.
	TrustedPublisher bool `json:"trusted_publisher,omitempty" yaml:"trusted_publisher"`
	// SourceParameters are the source's own settings for this connector, such
	// as the playlist that a video source reads. The source names the keys it
	// takes and checks their values through its Source's Rules.
	SourceParameters map[string]string `json:"source_parameters,omitempty" yaml:"source_parameters"`
}

// Scheduled says whether c runs on its schedule, as a poll or a folder does.
// A drop or a push runs as its items arrive, and is due its due_interval
// after its last delivery.
func (c Connector) Scheduled() bool { return c.Mode == ModePoll || c.Mode == ModeFolder }

// Once says whether c polls only until one poll ends done.
func (c Connector) Once() bool { return c.Mode == ModePoll && c.Schedule == ScheduleOnce }

// RoutingRule names one destination for the items that match it.
type RoutingRule struct {
	Name        string `json:"name" yaml:"name"`
	Match       Match  `json:"match" yaml:"match"`
	Destination string `json:"destination" yaml:"destination"`
}

// Match is what a routing rule holds for. Each condition it names must hold.
type Match struct {
	// Connector holds for an item that connector sighted.
	Connector string `json:"connector,omitempty" yaml:"connector"`
	// Tag holds for an item a sighting tagged with it.
	Tag string `json:"tag,omitempty" yaml:"tag"`
	// Field names a field of the source's payload, such as a Reddit save's
	// subreddit, and Values the values it holds for.
	Field  string   `json:"field,omitempty" yaml:"field"`
	Values []string `json:"values,omitempty" yaml:"values"`
}

// Destination names a place that delivery writes items to, the side it
// takes, and the tags that place an item there.
type Destination struct {
	Name string `json:"name" yaml:"name"`
	// Side is personal or fleet, and empty for a destination on neither,
	// such as one that drops what it takes.
	Side string   `json:"side,omitempty" yaml:"side"`
	Tags []string `json:"tags" yaml:"tags"`
	// Deliverer names the deliverer that writes each item placed here, as
	// deliver.Register registered it. Left out, nothing is delivered, as for
	// a destination whose reader pulls its items itself.
	Deliverer string `json:"deliverer,omitempty" yaml:"deliverer"`
	// DefaultForSide makes this the destination of an item placed on its side
	// with no destination named, as the quality gate's guess places one.
	DefaultForSide bool `json:"default_for_side,omitempty" yaml:"default_for_side"`
	// PushOnly makes this a destination that only a push places an item at,
	// such as one whose program a person's push hands the item to. Review
	// offers it nowhere, and no tag, rule or side default names it.
	PushOnly bool `json:"push_only,omitempty" yaml:"push_only"`
	// CaptureLabel offers this destination as a capture's label. A push lands
	// the label as a tag, which places the capture here as one of Tags would.
	CaptureLabel *CaptureLabel `json:"capture_label,omitempty" yaml:"capture_label"`
}

// CaptureLabel is a destination as a capture client offers it, and
// GET /api/v1/captures/labels answers each one.
type CaptureLabel struct {
	Name string `json:"name" yaml:"name"`
	// Key is the one letter that picks the label in a client's menu.
	Key  string `json:"key" yaml:"key"`
	Help string `json:"help" yaml:"help"`
	// List names the content library list that an item placed here goes on,
	// as route.ListOf reads it, and is empty for the list that the
	// destination's name gives.
	List string `json:"list,omitempty" yaml:"list"`
	// Glyph is the Nerd Font glyph a client's menu draws beside the label,
	// and empty for none.
	Glyph string `json:"glyph,omitempty" yaml:"glyph"`
	// Color names one of the terminal's sixteen colors, which the label's
	// glyph, key and name draw in, and is empty for the terminal's own.
	Color string `json:"color,omitempty" yaml:"color"`
}

// CaptureMark is a word that a person adds to a capture beside its label, such as
// psyche. It lands as one more tag, and places nothing.
type CaptureMark struct {
	Name string `json:"name" yaml:"name"`
	Key  string `json:"key" yaml:"key"`
	// Help is a client menu's one line on what the mark adds.
	Help string `json:"help,omitempty" yaml:"help"`
	// List names the content library list that a placed item carrying the
	// mark goes on, beside its destination's own, and is empty for none.
	List  string `json:"list,omitempty" yaml:"list"`
	Glyph string `json:"glyph,omitempty" yaml:"glyph"`
	Color string `json:"color,omitempty" yaml:"color"`
}

// Set is every declaration applied together. destinations.yml declares the
// marks beside its destinations.
type Set struct {
	Connectors   []Connector   `json:"connectors"`
	RoutingRules []RoutingRule `json:"routing_rules"`
	Destinations []Destination `json:"destinations"`
	Marks        []CaptureMark `json:"marks,omitempty"`
}

// Connector is the connector named name in s, and false where s holds none.
func (s Set) Connector(name string) (Connector, bool) {
	for _, c := range s.Connectors {
		if c.Name == name {
			return c, true
		}
	}
	return Connector{}, false
}

// Destination is the destination named name in s, and false where s holds
// none.
func (s Set) Destination(name string) (Destination, bool) {
	for _, d := range s.Destinations {
		if d.Name == name {
			return d, true
		}
	}
	return Destination{}, false
}

// SideDefault is the destination that takes side's items placed with no
// destination named, and false where none is. Validate refuses two on a side.
func (s Set) SideDefault(side string) (Destination, bool) {
	for _, d := range s.Destinations {
		if d.DefaultForSide && d.Side == side {
			return d, true
		}
	}
	return Destination{}, false
}

// MarkNames is the name of each mark that s declares, in its order.
func (s Set) MarkNames() []string {
	names := make([]string, len(s.Marks))
	for i, m := range s.Marks {
		names[i] = m.Name
	}
	return names
}

// Tagged is the destination that tag places an item on, as one of its tags or
// its capture label's name, and false where no destination names it. Validate
// refuses a tag on two destinations.
func (s Set) Tagged(tag string) (Destination, bool) {
	for _, d := range s.Destinations {
		if slices.Contains(d.Tags, tag) || d.CaptureLabel != nil && d.CaptureLabel.Name == tag {
			return d, true
		}
	}
	return Destination{}, false
}

// AppliedSource is what reads the set in force: a write, as a gate sees it, or
// the store, as a read of an item sees it.
type AppliedSource interface {
	AppliedDeclarations(ctx context.Context) (store.Declarations, bool, error)
}

// AppliedSet reads the set in force from src, and an empty set where none has
// been applied.
func AppliedSet(ctx context.Context, src AppliedSource) (Set, error) {
	applied, ok, err := src.AppliedDeclarations(ctx)
	if err != nil {
		return Set{}, err
	}
	if !ok {
		return Set{Connectors: []Connector{}, RoutingRules: []RoutingRule{}, Destinations: []Destination{}, Marks: []CaptureMark{}}, nil
	}
	return Decode(applied)
}

// Invalid is one declaration that does not hold, and each reason it does not.
type Invalid struct {
	// Declaration names it, such as connector reddit-exports, or the file
	// that did not parse.
	Declaration string   `json:"declaration"`
	Problems    []string `json:"problems"`
}

// ErrInvalid is a set holding an invalid declaration, which applies none.
var ErrInvalid = errors.New("the set holds invalid declarations, so none of it is applied")

// InvalidError is the set's every invalid declaration.
type InvalidError struct{ Invalid []Invalid }

func (e *InvalidError) Error() string {
	var b strings.Builder
	b.WriteString(ErrInvalid.Error())
	for _, inv := range e.Invalid {
		b.WriteString("\n  " + inv.Declaration)
		for _, p := range inv.Problems {
			b.WriteString("\n    " + p)
		}
	}
	return b.String()
}

func (e *InvalidError) Unwrap() error { return ErrInvalid }

// ErrNoDeclarations is a directory holding none of a set's files, which
// Read refuses rather than reading as a set that declares nothing.
var ErrNoDeclarations = errors.New("the directory holds no connectors/ directory, " + RoutingRulesFile + " or " + DestinationsFile)

// ErrNoDirectory is a path that names no directory: nothing is there, or a
// file is.
var ErrNoDirectory = errors.New("no such directory")

// Read reads the set below dir: each connectors/*.yml, routing-rules.yml and
// destinations.yml, where they exist. A dir that is missing or is a file is
// ErrNoDirectory. A directory holding none of the three is ErrNoDeclarations,
// so a set that retires every connector is written on purpose, as an empty
// connectors/ directory. A file that does not parse, or that names a field
// its schema does not, is an InvalidError, and so is any declaration that
// Validate refuses. roots names the [serve.homes] roots a folder may read, and
// nil skips that check.
func Read(dir string, roots []string) (Set, error) {
	info, err := os.Stat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist), err == nil && !info.IsDir():
		return Set{}, fmt.Errorf("%s: %w", dir, ErrNoDirectory)
	case err != nil:
		var pathErr *fs.PathError
		if errors.As(err, &pathErr) {
			return Set{}, fmt.Errorf("cannot read %s: %w", dir, pathErr.Err)
		}
		return Set{}, err
	}
	found := false
	for _, name := range []string{ConnectorsDir, RoutingRulesFile, DestinationsFile} {
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			found = true
		}
	}
	if !found {
		return Set{}, fmt.Errorf("%s: %w", dir, ErrNoDeclarations)
	}
	set := Set{Connectors: []Connector{}, RoutingRules: []RoutingRule{}, Destinations: []Destination{}, Marks: []CaptureMark{}}
	var invalid []Invalid
	files, err := filepath.Glob(filepath.Join(dir, ConnectorsDir, "*.y*ml"))
	if err != nil {
		return set, err
	}
	sort.Strings(files)
	for _, file := range files {
		name := path.Join(ConnectorsDir, filepath.Base(file))
		var c Connector
		if err := decodeFile(file, &c); err != nil {
			invalid = append(invalid, Invalid{Declaration: name, Problems: []string{err.Error()}})
			continue
		}
		if stem := strings.TrimSuffix(strings.TrimSuffix(filepath.Base(file), ".yml"), ".yaml"); c.Name != stem {
			invalid = append(invalid, Invalid{Declaration: name, Problems: []string{
				fmt.Sprintf("declares connector %q, and a connector's file is named for it, as %s.yml", c.Name, c.Name),
			}})
			continue
		}
		set.Connectors = append(set.Connectors, c)
	}
	var rules struct {
		Rules []RoutingRule `yaml:"rules"`
	}
	if err := decodeFile(filepath.Join(dir, RoutingRulesFile), &rules); err != nil && !errors.Is(err, fs.ErrNotExist) {
		invalid = append(invalid, Invalid{Declaration: RoutingRulesFile, Problems: []string{err.Error()}})
	} else if rules.Rules != nil {
		set.RoutingRules = rules.Rules
	}
	var destinations struct {
		Destinations []Destination `yaml:"destinations"`
		Marks        []CaptureMark `yaml:"marks"`
	}
	if err := decodeFile(filepath.Join(dir, DestinationsFile), &destinations); err != nil && !errors.Is(err, fs.ErrNotExist) {
		invalid = append(invalid, Invalid{Declaration: DestinationsFile, Problems: []string{err.Error()}})
	} else {
		if destinations.Destinations != nil {
			set.Destinations = destinations.Destinations
		}
		if destinations.Marks != nil {
			set.Marks = destinations.Marks
		}
	}
	invalid = append(invalid, Validate(set, roots)...)
	if len(invalid) > 0 {
		return set, &InvalidError{Invalid: invalid}
	}
	return set, nil
}

// decodeFile reads the YAML file at file into into, refusing a field into
// does not declare.
func decodeFile(file string, into any) error {
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	if err := decoder.Decode(into); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// Validate names each declaration in s that does not hold, with every reason.
// Each declaration is checked against its schema in schemas/, the one copy of
// the rules a single declaration holds to. Validate adds only what a schema
// cannot say: that no two declarations of a kind share a name, that a rule's
// connector and destination are declared, that no rule, tag or side default
// names a push-only destination, that a tag or a capture label's name places
// an item on one destination, that no push-only or playlist destination
// offers a label, that no two labels or marks share a key, that no mark's
// name places an item, that one destination at most is a side's default,
// that a schedule parses, that a drop's format, a destination's deliverer and
// the deleter of a poll that deletes after landing are registered, that each
// connector holds to the rules its source registers, and that a folder's root
// is one of roots. nil roots skips that check.
func Validate(s Set, roots []string) []Invalid {
	compiled, err := compiledSchemas()
	if err != nil {
		return []Invalid{{Declaration: "the declaration schemas", Problems: []string{err.Error()}}}
	}
	var out []Invalid
	add := func(declaration string, problems []string) {
		if len(problems) > 0 {
			out = append(out, Invalid{Declaration: declaration, Problems: problems})
		}
	}
	connectors := map[string]bool{}
	for _, c := range s.Connectors {
		problems := c.problems(compiled, roots)
		if connectors[c.Name] {
			problems = append(problems, "another connector has this name")
		}
		connectors[c.Name] = true
		add("connector "+c.Name, problems)
	}
	destinations := map[string]bool{}
	tagged := map[string]string{}
	sideDefaults := map[string]string{}
	// keys holds what each menu key already picks, as label <name> or mark
	// <name>.
	keys := map[string]string{}
	for _, d := range s.Destinations {
		problems := schemas.Problems(compiled.destination, d.normalized())
		if destinations[d.Name] {
			problems = append(problems, "another destination has this name")
		}
		destinations[d.Name] = true
		if _, ok := deliverers[d.Deliverer]; d.Deliverer != "" && !ok {
			problems = append(problems, fmt.Sprintf("deliverer %s names no deliverer this build registers", d.Deliverer))
		}
		if d.PushOnly && (d.DefaultForSide || len(d.Tags) > 0) {
			problems = append(problems, "a push-only destination takes no tag and is no side's default, since only a push places an item there")
		}
		if TakesPlaylist(d.Deliverer) && (d.DefaultForSide || len(d.Tags) > 0) {
			problems = append(problems, fmt.Sprintf("deliverer %s adds to the playlist that the watch choice picks, so its destination takes no tag and is no side's default", d.Deliverer))
		}
		if d.DefaultForSide && d.Side != "" {
			if other, taken := sideDefaults[d.Side]; taken {
				problems = append(problems, fmt.Sprintf("%s is already the default for side %s", other, d.Side))
			}
			sideDefaults[d.Side] = d.Name
		}
		placing := d.Tags
		if label := d.CaptureLabel; label != nil {
			switch {
			case d.PushOnly:
				problems = append(problems, "capture_label: a label places a capture as a tag does, and a push-only destination takes no tag")
			case TakesPlaylist(d.Deliverer):
				problems = append(problems, fmt.Sprintf("capture_label: a label places a capture as a tag does, and deliverer %s adds to the playlist that the watch choice picks", d.Deliverer))
			}
			if other, taken := keys[label.Key]; taken {
				problems = append(problems, fmt.Sprintf("capture_label: key %s already picks %s", label.Key, other))
			}
			keys[label.Key] = "label " + label.Name
			placing = append(slices.Clone(placing), label.Name)
		}
		for _, tag := range placing {
			if other, taken := tagged[tag]; taken && other != d.Name {
				problems = append(problems, fmt.Sprintf("tag %s already places an item on %s", tag, other))
			}
			tagged[tag] = d.Name
		}
		add("destination "+d.Name, problems)
	}
	marks := map[string]bool{}
	for _, m := range s.Marks {
		problems := schemas.Problems(compiled.mark, m)
		if marks[m.Name] {
			problems = append(problems, "another mark has this name")
		}
		marks[m.Name] = true
		if destination, places := tagged[m.Name]; places {
			problems = append(problems, fmt.Sprintf("%s is a tag or a label that places an item on %s, and a mark places nothing", m.Name, destination))
		}
		for _, c := range s.Connectors {
			if slices.Contains(c.Tags, m.Name) {
				problems = append(problems, fmt.Sprintf("connector %s tags each item it sights %s, which would give every one the mark", c.Name, m.Name))
			}
		}
		if other, taken := keys[m.Key]; taken {
			problems = append(problems, fmt.Sprintf("key %s already picks %s", m.Key, other))
		}
		keys[m.Key] = "mark " + m.Name
		add("mark "+m.Name, problems)
	}
	rules := map[string]bool{}
	for _, r := range s.RoutingRules {
		problems := schemas.Problems(compiled.rule, r)
		if rules[r.Name] {
			problems = append(problems, "another routing rule has this name")
		}
		rules[r.Name] = true
		problems = append(problems, s.ruleTargetProblems(r.Match, r.Destination)...)
		add("routing rule "+r.Name, problems)
	}
	return out
}

// problems is every reason c does not hold.
func (c Connector) problems(compiled declarationSchemas, roots []string) []string {
	var out []string
	for _, problem := range schemas.Problems(compiled.connector, c.normalized()) {
		field, ok := strings.CutSuffix(problem, ": false schema")
		switch {
		case ok && field == "zone" && c.Mode == ModePush:
			problem = "zone: a push connector names none, because the route sets each item's zone by what the push carries, so delete the line"
		case ok:
			problem = fmt.Sprintf("%s: a %s connector does not take it", field, c.Mode)
		}
		if problem == "schedule: 'not' failed" {
			problem = "schedule: only a poll runs once, and a folder scans on a cron schedule"
		}
		out = append(out, problem)
	}
	if c.Scheduled() && c.Schedule != "" && c.Schedule != ScheduleOnce {
		if _, err := ParseSchedule(c.Schedule); err != nil {
			out = append(out, fmt.Sprintf("schedule %q is not a cron expression or once: %v", c.Schedule, err))
		}
	}
	out = append(out, c.sourceProblems()...)
	if c.Format != "" {
		f, ok := dropFormats[c.Format]
		switch {
		case !ok:
			out = append(out, fmt.Sprintf("format %s names no drop handler this build registers", c.Format))
		case c.Zone != "" && c.Zone != f.zone:
			out = append(out, fmt.Sprintf("zone: format %s lands every item %s, not %s", c.Format, f.zone, c.Zone))
		}
	}
	if c.Mode == ModeFolder {
		if c.Root != "" && roots != nil && !slices.Contains(roots, c.Root) {
			out = append(out, fmt.Sprintf("root %s is not one this service's [serve.homes] names", c.Root))
		}
		if c.Path != "" && (!filepath.IsLocal(filepath.FromSlash(c.Path)) || path.Clean(c.Path) != c.Path) {
			out = append(out, fmt.Sprintf("path is a clean directory below the root, not %q", c.Path))
		}
	}
	return out
}

// Decode reads the set back from an applied declarations row.
func Decode(d store.Declarations) (Set, error) {
	set := Set{Connectors: []Connector{}, RoutingRules: []RoutingRule{}, Destinations: []Destination{}, Marks: []CaptureMark{}}
	for _, raw := range d.Connectors {
		var c Connector
		if err := json.Unmarshal(raw, &c); err != nil {
			return set, fmt.Errorf("read applied connector: %w", err)
		}
		set.Connectors = append(set.Connectors, c)
	}
	for _, raw := range d.RoutingRules {
		var r RoutingRule
		if err := json.Unmarshal(raw, &r); err != nil {
			return set, fmt.Errorf("read applied routing rule: %w", err)
		}
		set.RoutingRules = append(set.RoutingRules, r)
	}
	for _, raw := range d.Destinations {
		var dst Destination
		if err := json.Unmarshal(raw, &dst); err != nil {
			return set, fmt.Errorf("read applied destination: %w", err)
		}
		set.Destinations = append(set.Destinations, dst)
	}
	for _, raw := range d.Marks {
		var m CaptureMark
		if err := json.Unmarshal(raw, &m); err != nil {
			return set, fmt.Errorf("read applied mark: %w", err)
		}
		set.Marks = append(set.Marks, m)
	}
	return set, nil
}

// encodedSet is a set as the declarations row holds it, one JSON value per
// declaration.
type encodedSet struct {
	connectors, rules, destinations, marks []json.RawMessage
}

// encode is s as the declarations row holds it.
func (s Set) encode() (encodedSet, error) {
	each := func(n int, at func(int) any) ([]json.RawMessage, error) {
		out := make([]json.RawMessage, 0, n)
		for i := range n {
			raw, err := json.Marshal(at(i))
			if err != nil {
				return nil, err
			}
			out = append(out, raw)
		}
		return out, nil
	}
	var out encodedSet
	var err error
	if out.connectors, err = each(len(s.Connectors), func(i int) any { return s.Connectors[i].normalized() }); err != nil {
		return encodedSet{}, err
	}
	if out.rules, err = each(len(s.RoutingRules), func(i int) any { return s.RoutingRules[i] }); err != nil {
		return encodedSet{}, err
	}
	if out.destinations, err = each(len(s.Destinations), func(i int) any { return s.Destinations[i].normalized() }); err != nil {
		return encodedSet{}, err
	}
	if out.marks, err = each(len(s.Marks), func(i int) any { return s.Marks[i] }); err != nil {
		return encodedSet{}, err
	}
	return out, nil
}

func (c Connector) normalized() Connector {
	if c.Tags == nil {
		c.Tags = []string{}
	}
	return c
}

func (d Destination) normalized() Destination {
	if d.Tags == nil {
		d.Tags = []string{}
	}
	return d
}
