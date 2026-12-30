// Package handover is the hand-over stage: it sends each finished item whole
// to the content library, a dropped or archived one too, and sends it again
// at its next revision whenever what it sends changes. An item is finished
// once its outcome is placed, archived or dropped. A book's chapter is never
// sent, because its book's text goes whole.
//
// Its hook runs in each write that touches an item, so a new placement, note,
// parse or critique queues the item again. serve builds each body from one
// read of the store, streaming the reading parse's units, and the worker
// sends it: the item's original first, then the item. The stage sits on no
// item's line, so no placement withdraws it.
package handover

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/redditexport"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/ypl"
)

// The content library's limits on what one hand-over carries, as its
// item-handover schema declares them.
const (
	// MaxTextBytes is the most bytes of a parse's text that a hand-over
	// carries. A longer text is cut on a character's boundary, and the body
	// says it was cut.
	MaxTextBytes = 16 << 20
	// MaxOriginalBytes is the largest original that the library keeps bytes
	// of. A larger one with no home is left out of the body.
	MaxOriginalBytes = 256 << 20
	// MaxBodyBytes is the largest body that the library reads.
	MaxBodyBytes = 32 << 20
)

// Head is a hand-over's body less its parse: what the content library's
// item-handover schema holds of the item, its outcome, its scan and its
// original.
type Head struct {
	Key          string       `json:"key"`
	Revision     int          `json:"revision"`
	Type         string       `json:"type"`
	Title        *string      `json:"title,omitempty"`
	URL          *string      `json:"url,omitempty"`
	Creator      *string      `json:"creator,omitempty"`
	PublishedAt  *string      `json:"published_at,omitempty"`
	ArrivedAt    string       `json:"arrived_at"`
	Flow         string       `json:"flow,omitempty"`
	Outcome      string       `json:"outcome"`
	OutcomeCause string       `json:"outcome_cause,omitempty"`
	Liked        *bool        `json:"liked,omitempty"`
	Zone         store.Zone   `json:"zone"`
	ScanCleared  bool         `json:"scan_cleared"`
	RulesVersion string       `json:"rules_version,omitempty"`
	Findings     []Finding    `json:"findings,omitempty"`
	Original     *Original    `json:"original,omitempty"`
	Annotations  []Annotation `json:"annotations,omitempty"`
	Note         *string      `json:"note,omitempty"`
	Tags         []string     `json:"tags,omitempty"`
	Lists        []string     `json:"lists,omitempty"`
}

// Finding is one of the reading parse's scan findings, with the span that
// the scan kept for it. Suggests is the kind that its rule lists, as
// scan.Suggests reads it, and empty for a rule whose match flags an attack.
type Finding struct {
	Rule     string `json:"rule"`
	Severity string `json:"severity"`
	Unit     *int   `json:"unit,omitempty"`
	Offset   int    `json:"offset"`
	Length   int    `json:"length"`
	Span     string `json:"span,omitempty"`
	Suggests string `json:"suggests,omitempty"`
}

// Original is the file that the item came from. Home is where it lives in a
// synced folder. SendsBytes says whether the hand-over puts its bytes before
// the item, as originalOf alone decides, and the body never carries it.
type Original struct {
	SHA256     string `json:"sha256"`
	MediaType  string `json:"media_type"`
	SizeBytes  int64  `json:"size_bytes"`
	Home       *Home  `json:"home,omitempty"`
	SendsBytes bool   `json:"-"`
}

// Home is a file's place under one of serve's homes.
type Home struct {
	Root string `json:"root"`
	Path string `json:"path"`
}

// WholeHomes is each root of serve's homes whose files the hand-over may put
// whole, as serve's homes_handed_over_whole lists them. originalOf decides
// which of those files go. The body still names each such original's home.
type WholeHomes []string

// Annotation is one critique of the item, by the version of the prompt that
// it answered.
type Annotation struct {
	Kind          string          `json:"kind"`
	PromptVersion string          `json:"prompt_version"`
	Model         string          `json:"model,omitempty"`
	Body          string          `json:"body"`
	Answer        json.RawMessage `json:"answer,omitempty"`
	MadeAt        string          `json:"made_at"`
}

// ParseHead is a hand-over's parse less its text and units.
type ParseHead struct {
	Extractor        string `json:"extractor"`
	ExtractorVersion string `json:"extractor_version"`
}

// The kinds of annotation that a hand-over sends: a critique, and why the
// item holds no text where its parse failed.
const (
	AnnotationCritique    = "critique"
	AnnotationTextNotRead = "text-not-read"
)

// The content library's item types.
const (
	TypeArticle      = "article"
	TypeDocument     = "document"
	TypeMemo         = "memo"
	TypeNote         = "note"
	TypeRecording    = "recording"
	TypeRedditPost   = "reddit-post"
	TypeVideo        = "video"
	TypeWeeklyUpdate = "weekly-update"
)

// Finished says whether r's item is due a hand-over: its outcome is placed,
// archived or dropped, and it is no book's chapter.
func Finished(r store.ItemRecords) bool {
	if r.Item.PlacedThroughParent() {
		return false
	}
	switch outcome, _ := r.Outcome(); outcome {
	case store.OutcomePlaced, store.OutcomeArchived, store.OutcomeDropped:
		return true
	}
	return false
}

// typeOf is the content library's type of item. A typed note and each of its
// parts are notes by their key, whatever media type a part takes.
func typeOf(item store.Item) string {
	switch {
	case strings.HasPrefix(item.Key, itemkey.Week+"/"):
		return TypeWeeklyUpdate
	case strings.HasPrefix(item.Key, itemkey.Note+"/"):
		return TypeNote
	case item.MediaType == ypl.MediaTypeVideo:
		return TypeVideo
	case item.MediaType == redditexport.MediaTypeSave:
		return TypeRedditPost
	case item.MediaType == store.MediaTypeMemoTopic:
		return TypeMemo
	case slices.Contains(store.MemoMediaTypes, item.MediaType):
		return TypeRecording
	case item.MediaType == "text/html":
		return TypeArticle
	}
	return TypeDocument
}

// SetInForce reads the declaration set in force, and false where none reads.
type SetInForce func() (connectors.Set, bool)

// HeadOf is r's head at revision 0, with the reading parse that its body
// carries, and nil where r holds no done parse. declared gives the
// destinations and marks that its lists come from, and whole the homes whose
// files may go whole.
func HeadOf(r store.ItemRecords, declared SetInForce, whole WholeHomes) (Head, *store.Output) {
	outcome, decided := r.Outcome()
	h := Head{
		Key: r.Item.Key, Type: typeOf(r.Item), Title: r.Item.Title, URL: r.Item.URL,
		Creator: landing.ReadRoles(r.Sightings).Channel, PublishedAt: r.Item.SourceTS, ArrivedAt: r.Item.CreatedTS,
		Flow: r.Item.FlowID, Outcome: outcome, Liked: likedOf(r, outcome, decided), Zone: r.Item.Zone,
		ScanCleared: store.ScanCleared(r.Item, r.Outputs), Original: originalOf(r, whole),
		Annotations: append(critiquesOf(r.Outputs), textNotReadOf(r)...),
		Note:        noteOf(r.Decisions), Tags: tagsOf(r.Sightings), Lists: listsOf(r, outcome, decided, declared),
	}
	if decided != nil {
		h.OutcomeCause = causeWords(decided.Cause)
	}
	parse := store.ReadingParse(r.Outputs)
	if parse != nil {
		if read := store.ReadingScan(r.Outputs); read != nil {
			h.RulesVersion, h.Findings = store.ScanRules(read.ProducerVersion), findingsOf(read)
		}
	}
	return h, parse
}

// Digest names what a hand-over of r sends: its head, the parse whose text it
// carries, and whether the bytes of an original with a home go too. Two reads
// that digest alike send the same body and the same bytes.
func Digest(r store.ItemRecords, declared SetInForce, whole WholeHomes) (string, error) {
	h, parse := HeadOf(r, declared, whole)
	var ref struct {
		Head  Head    `json:"head"`
		Parse *string `json:"parse"`
		// HomeSentWhole is left out where false. An original with no home
		// always sends its bytes, so only an item whose home's file goes
		// whole moves its digest.
		HomeSentWhole bool `json:"home_sent_whole,omitempty"`
	}
	ref.Head = h
	ref.HomeSentWhole = h.Original != nil && h.Original.Home != nil && h.Original.SendsBytes
	if parse != nil {
		named := parse.Producer + "@" + parse.ProducerVersion + "@" + parse.UpdatedTS
		ref.Parse = &named
	}
	raw, err := json.Marshal(ref)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// likedOf is whether the person liked the item: the band of their newest
// rating where it is low or kept, else true where their archive named what
// they liked, and nil otherwise.
func likedOf(r store.ItemRecords, outcome string, decided *store.Decision) *bool {
	yes, no := true, false
	if rating, ok := r.NewestRating(); ok {
		switch route.BandOf(rating.Score) {
		case route.BandKept:
			return &yes
		case route.BandLow:
			return &no
		}
	}
	if outcome == store.OutcomeArchived && decided != nil && slices.Contains(route.Likes, decided.Cause) {
		return &yes
	}
	return nil
}

var notCauseWord = regexp.MustCompile(`[^a-z0-9]+`)

// causeWords is cause as the library spells one, lower-case words joined by
// hyphens, such as rule-keep-golang for rule:keep-golang.
func causeWords(cause string) string {
	return strings.Trim(notCauseWord.ReplaceAllString(strings.ToLower(cause), "-"), "-")
}

// originalOf is the item's file, with its first live home, and nil where the
// item holds no bytes, or holds more than the library keeps and no home. It
// alone decides whether the hand-over puts the file's bytes: up to
// MaxOriginalBytes, a file with no home goes whole, and so does one whose
// home's root is one of whole. Every other file goes by its place.
func originalOf(r store.ItemRecords, whole WholeHomes) *Original {
	if r.Blob == nil {
		return nil
	}
	o := &Original{SHA256: r.Blob.SHA256, MediaType: r.Blob.MediaType, SizeBytes: r.Blob.SizeBytes}
	if o.MediaType == "" {
		o.MediaType = "application/octet-stream"
	}
	for _, home := range r.Homes {
		if home.GoneTS == nil && home.BlobSHA256 == r.Blob.SHA256 {
			o.Home = &Home{Root: home.Root, Path: home.Path}
			break
		}
	}
	fits := o.SizeBytes <= MaxOriginalBytes
	if o.Home == nil && !fits {
		return nil
	}
	o.SendsBytes = fits && (o.Home == nil || slices.Contains(whole, o.Home.Root))
	return o
}

// findingsOf is each finding of read, a scan, with the span it kept and the
// kind that its rule suggests.
func findingsOf(read *store.Output) []Finding {
	findings := make([]Finding, len(read.Findings))
	for i, f := range read.Findings {
		findings[i] = Finding{Rule: f.Rule, Severity: f.Severity, Unit: f.Unit, Offset: f.Offset, Length: f.Length}
		findings[i].Suggests, _ = scan.Suggests(f.Rule)
		if i < len(read.Spans) {
			findings[i].Span = read.Spans[i].Span
		}
	}
	return findings
}

// textNotReadOf is the annotation that says why the item holds no text, where
// its parse failed and none is done, such as a dead link's, and nil
// otherwise. Its prompt version is the stage, so a later failure takes its
// place, and a done parse removes it.
func textNotReadOf(r store.ItemRecords) []Annotation {
	progress := r.Progress()
	i := slices.IndexFunc(progress, func(p store.StageProgress) bool { return p.Stage == store.StageParse })
	if i < 0 || progress[i].State != store.ProgressFailed {
		return nil
	}
	reason := "its parse failed and gave no reason"
	if failure := progress[i].Error; failure != nil {
		reason = *failure
	}
	var madeAt string
	for _, t := range r.Tasks {
		if t.Stage == store.StageParse && t.UpdatedTS > madeAt {
			madeAt = t.UpdatedTS
		}
	}
	for _, o := range r.Outputs {
		if o.Stage == store.StageParse && o.UpdatedTS > madeAt {
			madeAt = o.UpdatedTS
		}
	}
	return []Annotation{{Kind: AnnotationTextNotRead, PromptVersion: store.StageParse, Body: "ingestion read no text out of the item: " + reason, MadeAt: madeAt}}
}

// critiquesOf is each done critique, the newest of each prompt version, in
// the order they were made.
func critiquesOf(outputs []store.Output) []Annotation {
	newest := map[string]store.Output{}
	for _, o := range outputs {
		if o.Stage != store.StageCritique || o.State != store.OutputDone || len(o.Answer) == 0 {
			continue
		}
		if held, ok := newest[o.ProducerVersion]; !ok || o.UpdatedTS > held.UpdatedTS {
			newest[o.ProducerVersion] = o
		}
	}
	critiques := make([]store.Output, 0, len(newest))
	for _, o := range newest {
		critiques = append(critiques, o)
	}
	slices.SortFunc(critiques, func(a, b store.Output) int { return strings.Compare(a.UpdatedTS, b.UpdatedTS) })
	var annotations []Annotation
	for _, o := range critiques {
		answer, err := critique.DecodeAnswer(o.Answer)
		if err != nil {
			continue
		}
		a := Annotation{Kind: AnnotationCritique, PromptVersion: o.ProducerVersion, Body: critiqueBody(answer), MadeAt: o.UpdatedTS}
		if model := o.AnsweredModel; model != nil {
			a.Model = *model
		} else if o.Model != nil {
			a.Model = *o.Model
		}
		if strings.HasPrefix(strings.TrimSpace(string(o.Answer)), "{") {
			a.Answer = o.Answer
		}
		annotations = append(annotations, a)
	}
	return annotations
}

// critiqueBody is a critique's answer as markdown: its recommendation and
// score, its reason, each section under its heading, and its tags.
func critiqueBody(a critique.Answer) string {
	var b strings.Builder
	b.WriteString("**Recommendation:** " + a.Recommendation + " · **Score:** " + strconv.Itoa(a.Score) + "\n\n")
	if a.Reason != "" {
		b.WriteString(a.Reason + "\n\n")
	}
	for _, s := range a.Sections {
		b.WriteString("## " + s.Heading + "\n\n" + s.Text + "\n\n")
	}
	if len(a.Tags) > 0 {
		b.WriteString("**Tags:** " + strings.Join(a.Tags, ", ") + "\n")
	}
	return strings.TrimRight(b.String(), "\n")
}

// noteOf is the newest note that a person wrote on a decision, and nil where
// none did.
func noteOf(decisions []store.Decision) *string {
	var newest *store.Decision
	for i := range decisions {
		d := &decisions[i]
		if !d.ByPerson() || d.Note == nil || strings.TrimSpace(*d.Note) == "" {
			continue
		}
		if newest == nil || d.DecidedTS > newest.DecidedTS || (d.DecidedTS == newest.DecidedTS && d.Sequence > newest.Sequence) {
			newest = d
		}
	}
	if newest == nil {
		return nil
	}
	return newest.Note
}

// tagsOf is every tag that a sighting carries, once each, in order.
func tagsOf(sightings []store.Sighting) []string {
	var tags []string
	for _, s := range sightings {
		for _, tag := range s.Tags {
			if tag = strings.TrimSpace(tag); tag != "" && !slices.Contains(tags, tag) {
				tags = append(tags, tag)
			}
		}
	}
	slices.Sort(tags)
	return tags
}

// listsOf is each list that a placed item goes on: its destination's, as
// route.ListOf reads it, then the list of each declared mark that the item
// carries, in the order the set declares them. Any other outcome goes on none.
func listsOf(r store.ItemRecords, outcome string, decided *store.Decision, declared SetInForce) []string {
	if outcome != store.OutcomePlaced || decided == nil || declared == nil {
		return nil
	}
	set, ok := declared()
	if !ok {
		return nil
	}
	var lists []string
	if destination, ok := placedOn(set, *decided); ok {
		if list, ok := route.ListOf(destination); ok {
			lists = append(lists, list)
		}
	}
	carried := r.Marks(set.MarkNames())
	for _, mark := range set.Marks {
		if mark.List != "" && slices.Contains(carried, mark.Name) && !slices.Contains(lists, mark.List) {
			lists = append(lists, mark.List)
		}
	}
	return lists
}

// placedOn is the destination in set that a side decision places its item on:
// the one it names, else its side's default, and false where set declares
// neither.
func placedOn(set connectors.Set, side store.Decision) (connectors.Destination, bool) {
	if side.Destination != nil {
		return set.Destination(*side.Destination)
	}
	return set.SideDefault(side.Verdict)
}
