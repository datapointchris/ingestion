package route

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/gatetrust"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/store"
)

// The choices that review offers a person for an item that waits on them. A choice with a Side
// places it on a destination. Archive keeps its record with no destination, and drop drops it.
const (
	ChoiceArticles   = "articles"
	ChoiceLearning   = "learning"
	ChoiceSuggestion = "suggestion"
	ChoiceWatch      = "watch"
	ChoicePsyche     = "psyche"
	ChoiceArchive    = "archive"
	ChoiceDrop       = "drop"
)

// LensFleet is the lens that a suggestion's model read takes.
const LensFleet = connectors.SideFleet

// The deliverers whose destination a choice places an item on, as each registers its name.
const (
	LearningDeliverer = "learning-resources"
	WatchDeliverer    = "ypl-watch"
)

// The destinations that a choice and a push place an item on by name. ArticlesDestination is the
// content library's reading list. It keeps the name it had while life's articles took its items,
// because stored decisions name it.
const (
	ArticlesDestination = "life-articles"
	PsycheDestination   = "psyche"
)

// The content library's lists that a hand-over puts an item on.
const (
	ListArticles = "articles"
	ListPsyche   = "psyche"
)

// ListOf is the content library's list that an item placed on d goes on, and false where it goes
// on none. It is the list that d's capture label names. Where d names none, it reads d by its name,
// as the articles and psyche choices name their destinations. A dropped or archived item goes on
// none whatever its destination.
func ListOf(d connectors.Destination) (string, bool) {
	if label := d.CaptureLabel; label != nil && label.List != "" {
		return label.List, true
	}
	switch d.Name {
	case ArticlesDestination:
		return ListArticles, true
	case PsycheDestination:
		return ListPsyche, true
	}
	return "", false
}

// Choice is what one of review's choices does with an item. A placing choice puts it on Side, on the
// destination whose deliverer is Deliverer, or the one named DestinationName, or the side's default
// where it names neither, and reads it as Read says, under Lens where a model reads it. Archive and
// drop name no side.
type Choice struct {
	Name            string
	Side            string
	Deliverer       string
	DestinationName string
	Read            string
	Lens            string
	// Help is the choice's line in the CLI's help and the review tab's keys.
	Help string
}

// Choices is every choice that review offers, in the order the review tab binds them.
var Choices = []Choice{
	{
		Name: ChoiceArticles, Side: connectors.SidePersonal, DestinationName: ArticlesDestination, Read: connectors.ReadAsIs,
		Help: "put on the content library's reading list to read as is, with no summary",
	},
	{
		Name: ChoiceLearning, Side: connectors.SidePersonal, Deliverer: LearningDeliverer, Read: connectors.ReadAsIs,
		Help: "delivered to your learning resources, whatever the gate answered",
	},
	{
		Name: ChoiceSuggestion, Side: connectors.SideFleet, Read: connectors.ReadModel, Lens: LensFleet,
		Help: "a model reads it under the fleet lens and suggests fleet work",
	},
	{
		Name: ChoiceWatch, Side: connectors.SidePersonal, Deliverer: WatchDeliverer, Read: connectors.ReadAsIs,
		Help: "added to the playlist you pick at its source, or the default",
	},
	{
		Name: ChoicePsyche, Side: connectors.SidePersonal, DestinationName: PsycheDestination, Read: connectors.ReadAsIs,
		Help: "placed at psyche, and nothing opens or runs",
	},
	{
		Name: ChoiceArchive,
		Help: "done: kept with no destination, marked as rated or read, asks what you liked",
	},
	{
		Name: ChoiceDrop,
		Help: "dropped with its row kept, after asking what decided it",
	},
}

// ChoiceNames is each choice's name, in order.
func ChoiceNames() []string {
	names := make([]string, len(Choices))
	for i, c := range Choices {
		names[i] = c.Name
	}
	return names
}

// PlacingChoiceNames is the name of each choice that places an item on a destination, in order.
func PlacingChoiceNames() []string {
	var names []string
	for _, c := range Choices {
		if c.Places() {
			names = append(names, c.Name)
		}
	}
	return names
}

// ChoiceOf is the choice named name, and false where none is.
func ChoiceOf(name string) (Choice, bool) {
	i := slices.IndexFunc(Choices, func(c Choice) bool { return c.Name == name })
	if i < 0 {
		return Choice{}, false
	}
	return Choices[i], true
}

// Places says whether the choice places an item on a destination.
func (c Choice) Places() bool { return c.Side != "" }

// TakesPlaylist says whether the choice's deliverer adds the item to a playlist that the person
// picks.
func (c Choice) TakesPlaylist() bool {
	return c.Deliverer != "" && connectors.TakesPlaylist(c.Deliverer)
}

// Destination is where the choice places an item under set: the destination it names, the first
// destination whose deliverer is its own, or for a choice naming neither, its side's default, else
// the side's first. Only a named destination may be push-only. Archive and drop place on none, so
// they answer nil. missing says why the choice places nothing, where set declares no destination it
// takes.
func (c Choice) Destination(set connectors.Set) (destination *connectors.Destination, missing string) {
	takes := func(d connectors.Destination) bool { return !d.PushOnly && d.Deliverer == c.Deliverer && d.Side != "" }
	switch {
	case !c.Places():
		return nil, ""
	case c.DestinationName != "":
		if d, ok := set.Destination(c.DestinationName); ok && d.Side != "" {
			return &d, ""
		}
		return nil, fmt.Sprintf("the set in force declares no destination %s on a side, so %s places nothing", c.DestinationName, c.Name)
	case c.Deliverer == "":
		if d, ok := set.SideDefault(c.Side); ok && !d.PushOnly {
			return &d, ""
		}
		takes = func(d connectors.Destination) bool { return !d.PushOnly && d.Side == c.Side }
	}
	if i := slices.IndexFunc(set.Destinations, takes); i >= 0 {
		return &set.Destinations[i], ""
	}
	if c.Deliverer == "" {
		return nil, fmt.Sprintf("the set in force declares no destination on the %s side, so %s places nothing", c.Side, c.Name)
	}
	return nil, fmt.Sprintf("no destination of the set in force names the deliverer %s, so %s places nothing", c.Deliverer, c.Name)
}

// Pick is a person's pick of an item by one placing choice.
type Pick struct {
	Choice string
	// Playlist is the playlist that a watch adds the video to, and DefaultPlaylist the one it takes
	// where Playlist is empty.
	Playlist, DefaultPlaylist string
	// Cause and Note are a Placement's.
	Cause           string
	Note            *string
	Login, ClientID string
	Presented       *store.Presented
	DecidedAfterMS  *int64
	// Rating, Unmarked and Marks are a Placement's.
	Rating   *Rating
	Unmarked bool
	Marks    []string
}

// ChoiceRefusedError is a pick that its choice cannot carry out on the item: no destination of the
// set in force takes the choice, the destination's deliverer cannot take the item, a watch names no
// playlist, or the item's delivery already holds another playlist.
type ChoiceRefusedError struct {
	Choice string
	Why    string
}

func (e *ChoiceRefusedError) Error() string { return e.Choice + " places nothing: " + e.Why }

// ErrUnknownChoice is a pick naming no placing choice of Choices.
var ErrUnknownChoice = errors.New("the choice is none that places an item")

// Choose appends a person's pick of the item under key by p's choice: its side decision on the
// choice's destination, under the cause the person named or unstated, and its read decision, decided
// by the person under the choice's name. A choice whose Read is as-is reads it as is, so no model
// reads it, whatever the quality gate answered. A suggestion reads it by a model under the
// fleet lens, after a note's draft, and takes a draft already done. Watch keeps the playlist on its
// side decision for the delivery, and a watch whose item's delivery already holds another playlist
// is refused, since a delivery adds the video to one. A pick that repeats the newest side decision,
// playlist included, appends only its rating, with no mark. A pick of an item whose drop the gate showed or hid disagrees
// with the gate, as a placement does. It answers what Place answers, a ChoiceRefusedError, and
// ErrUnknownChoice.
func Choose(ctx context.Context, tx *store.Tx, key string, p Pick) ([]store.Decision, error) {
	c, ok := ChoiceOf(p.Choice)
	if !ok || !c.Places() {
		return nil, fmt.Errorf("%q: %w, which are %s", p.Choice, ErrUnknownChoice, strings.Join(PlacingChoiceNames(), ", "))
	}
	item, err := placeable(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	set, err := connectors.AppliedSet(ctx, tx)
	if err != nil {
		return nil, err
	}
	destination, missing := c.Destination(set)
	if missing != "" {
		return nil, &ChoiceRefusedError{Choice: c.Name, Why: missing}
	}
	marks, err := declaredMarks(set, p.Marks)
	if err != nil {
		return nil, err
	}
	side := personsSide(destination.Side, p.Cause, p.Note, p.Login, p.ClientID, p.Presented, p.DecidedAfterMS, marks)
	side.Destination = &destination.Name
	var homes []store.Home
	if item.BlobSHA256 != nil {
		if homes, err = tx.LiveHomes(ctx, *item.BlobSHA256); err != nil {
			return nil, err
		}
	}
	if !destination.PushOnly {
		if _, undelivered := set.DeliveryTo(side, item, homes); undelivered != nil && undelivered.Reason == connectors.UndeliveredNotTaken {
			return nil, &ChoiceRefusedError{Choice: c.Name, Why: undelivered.Error()}
		}
	}
	if c.TakesPlaylist() {
		playlist := strings.TrimSpace(p.Playlist)
		if playlist == "" {
			playlist = strings.TrimSpace(p.DefaultPlaylist)
		}
		if playlist == "" {
			return nil, &ChoiceRefusedError{Choice: c.Name, Why: "the pick names no playlist, and serve's [watch] default_playlist names none"}
		}
		held, found, err := tx.Delivery(ctx, key, destination.Name)
		if err != nil {
			return nil, err
		}
		if found && text(held.Playlist) != playlist {
			return nil, &ChoiceRefusedError{Choice: c.Name, Why: fmt.Sprintf(
				"its delivery to %s holds the playlist %s, as %s, and a delivery adds the video to one playlist", destination.Name, text(held.Playlist), held.Outcome)}
		}
		side.Playlist = &playlist
	}
	if made, ok, err := repeated(ctx, tx, key, side); err != nil || ok {
		if err == nil {
			err = rateRepeat(ctx, tx, key, p.Rating, c.Name, side.DecidedBy, p.ClientID)
		}
		return made, err
	}
	read := store.Decision{Gate: store.GateRead, Verdict: c.Read, DecidedBy: side.DecidedBy, Cause: c.Name, ClientID: side.ClientID}
	if c.Lens != "" {
		lens := c.Lens
		read.Lens, read.Note = &lens, p.Note
	}
	if store.NoteDigest(p.Note) == nil {
		drafted, err := takeDraft(ctx, tx, key, read, side)
		if err != nil {
			return nil, err
		}
		if drafted != nil {
			read = *drafted
		}
	}
	made, err := decideByPerson(ctx, tx, key, side, set, p.Note, &read, p.Rating == nil || p.Unmarked)
	if err == nil && p.Rating != nil {
		err = rate(ctx, tx, key, *p.Rating, c.Name, side.DecidedBy, p.ClientID, p.Unmarked)
	}
	return made, err
}

// LabelPick is a person's sort of an item of the owner's own words under one capture label of the
// set in force, such as a part that the topics stage split off a memo. Cause, Login, ClientID,
// Presented, DecidedAfterMS and Marks are a Placement's.
type LabelPick struct {
	Label           string
	Cause           string
	Login, ClientID string
	Presented       *store.Presented
	DecidedAfterMS  *int64
	Marks           []string
}

// ChooseLabel appends a person's sort of the item under key by p's label: its side decision on the
// destination whose capture label it is, naming the label as its SortedLabel, and its read
// decision, as is, decided by the person under CauseLabel. So the destination's deliverer delivers the item as it stands, as the fleet
// label's delivers a part to fleet's captures, and no model reads it. A label sorts only the
// owner's own words, so it refuses an outsider's item, a label that the set in force does not
// declare, and a destination whose deliverer does not take the item. A sort that repeats the
// newest side decision, marks included, appends nothing. A sort of a capture's part writes the part
// under its label into the examples that the next capture's guess reads, as decide does on any
// person's decision on a part. It answers store.ErrNoItem, a ChapterError, a ChoiceRefusedError and
// a MarkNotDeclaredError.
func ChooseLabel(ctx context.Context, tx *store.Tx, key string, p LabelPick) ([]store.Decision, error) {
	item, err := placeable(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	if item.Zone != store.Owner {
		return nil, &ChoiceRefusedError{Choice: p.Label, Why: fmt.Sprintf("a capture label sorts the owner's own words, and %s is an outsider's item", key)}
	}
	set, err := connectors.AppliedSet(ctx, tx)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(set.Destinations, func(d connectors.Destination) bool { return d.CaptureLabel != nil && d.CaptureLabel.Name == p.Label })
	if i < 0 {
		return nil, &ChoiceRefusedError{Choice: p.Label, Why: "the set in force declares no capture label " + p.Label + ", " + labelsIn(set)}
	}
	destination := set.Destinations[i]
	marks, err := declaredMarks(set, p.Marks)
	if err != nil {
		return nil, err
	}
	side := personsSide(verdictOf(destination), p.Cause, nil, p.Login, p.ClientID, p.Presented, p.DecidedAfterMS, marks)
	side.Destination, side.SortedLabel = &destination.Name, &destination.CaptureLabel.Name
	var homes []store.Home
	if item.BlobSHA256 != nil {
		if homes, err = tx.LiveHomes(ctx, *item.BlobSHA256); err != nil {
			return nil, err
		}
	}
	if _, undelivered := set.DeliveryTo(side, item, homes); undelivered != nil && undelivered.Reason == connectors.UndeliveredNotTaken {
		return nil, &ChoiceRefusedError{Choice: p.Label, Why: undelivered.Error()}
	}
	if made, ok, err := repeated(ctx, tx, key, side); err != nil || ok {
		return made, err
	}
	read := store.Decision{Gate: store.GateRead, Verdict: connectors.ReadAsIs, DecidedBy: side.DecidedBy, Cause: CauseLabel, ClientID: side.ClientID}
	return decide(ctx, tx, key, side, set, nil, nil, &read)
}

// labelsIn names each capture label that set declares, for a refusal.
func labelsIn(set connectors.Set) string {
	var names []string
	for _, d := range set.Destinations {
		if d.CaptureLabel != nil {
			names = append(names, d.CaptureLabel.Name)
		}
	}
	if len(names) == 0 {
		return "and it declares none"
	}
	return "which are " + strings.Join(names, ", ")
}

// The likes that an archive may name: what the person liked about the item, which a keep-rule
// proposal reads as the archive's cause. LikedThisItem says only the item itself was liked.
const (
	LikedChannel  = CauseChannel
	LikedTheme    = CauseTheme
	LikedThisItem = "this-item"
)

// Likes is every like an archive may name, in the order review asks them.
var Likes = []string{LikedChannel, LikedTheme, LikedThisItem}

// Archival is a person's archive of an item: done, such as a video watched elsewhere. Liked is what
// they liked, one of Likes, or empty where they named none. Login, ClientID, Presented,
// DecidedAfterMS, Unmarked and Rating are a Placement's, and Unmarked keeps the read mark unwritten.
// A rating's mark takes the place of the read mark.
type Archival struct {
	Liked           string
	Login, ClientID string
	Presented       *store.Presented
	DecidedAfterMS  *int64
	Unmarked        bool
	Rating          *Rating
}

// ErrUnknownLike is an archive naming a like that is none of Likes.
var ErrUnknownLike = errors.New("the like is none that an archive names")

// Archive appends a person's archive of the item under key: its side decision on the personal side
// with no destination, under the like as its cause, or unstated, and its read decision, verdict
// archive, so nothing reads or delivers it. A channel like keeps on the side decision the match that
// it implies, where a sighting holds the channel's id. It then writes the person's read mark, which
// teaches the quality gate as the mark does, unless the archival is Unmarked. An archive that
// repeats the newest side decision appends only its rating, with no mark. It answers store.ErrNoItem, a ChapterError and
// ErrUnknownLike.
func Archive(ctx context.Context, tx *store.Tx, key string, a Archival) ([]store.Decision, error) {
	if a.Liked != "" && !slices.Contains(Likes, a.Liked) {
		return nil, fmt.Errorf("%q: %w, which are %s", a.Liked, ErrUnknownLike, strings.Join(Likes, ", "))
	}
	if _, err := placeable(ctx, tx, key); err != nil {
		return nil, err
	}
	set, err := connectors.AppliedSet(ctx, tx)
	if err != nil {
		return nil, err
	}
	side := personsSide(connectors.SidePersonal, a.Liked, nil, a.Login, a.ClientID, a.Presented, a.DecidedAfterMS, nil)
	if a.Liked == LikedChannel {
		if side.LikedMatch, err = channelMatch(ctx, tx, key); err != nil {
			return nil, err
		}
	}
	if made, ok, err := repeated(ctx, tx, key, side); err != nil || ok {
		if err == nil {
			err = rateRepeat(ctx, tx, key, a.Rating, ChoiceArchive, side.DecidedBy, a.ClientID)
		}
		return made, err
	}
	read := store.Decision{Gate: store.GateRead, Verdict: store.VerdictArchive, DecidedBy: side.DecidedBy, Cause: ChoiceArchive, ClientID: side.ClientID}
	made, err := decide(ctx, tx, key, side, set, nil, nil, &read)
	if err == nil && a.Rating != nil {
		return made, rate(ctx, tx, key, *a.Rating, ChoiceArchive, side.DecidedBy, a.ClientID, a.Unmarked)
	}
	if err != nil || a.Unmarked {
		return made, err
	}
	_, _, err = gatetrust.Mark(ctx, tx, key, gatetrust.Marking{Mark: gatetrust.MarkRead, DecidedBy: side.DecidedBy, ClientID: a.ClientID})
	return made, err
}

// channelMatch is the match on the channel's id of the item under key, as the first sighting that
// holds the id names it, and nil where none does, as on a Reddit save.
func channelMatch(ctx context.Context, tx *store.Tx, key string) (*store.RuleMatch, error) {
	sightings, err := tx.Sightings(ctx, key)
	if err != nil {
		return nil, err
	}
	id := landing.ReadRoles(sightings).ChannelID
	if id == nil {
		return nil, nil
	}
	return &store.RuleMatch{Connector: id.Connector, Field: id.Field, Values: []string{id.ID}}, nil
}

// placeable reads the item under key, and answers store.ErrNoItem where the store holds none and a
// ChapterError for a book's chapter, which takes its book's decisions.
func placeable(ctx context.Context, tx *store.Tx, key string) (store.Item, error) {
	item, ok, err := tx.Item(ctx, key)
	switch {
	case err != nil:
		return store.Item{}, err
	case !ok:
		return store.Item{}, fmt.Errorf("%s: %w", key, store.ErrNoItem)
	case item.PlacedThroughParent():
		return store.Item{}, &ChapterError{Chapter: key, Book: *item.ParentKey}
	}
	return item, nil
}

// personsSide is a person's side decision on verdict, under cause, or unstated where it is empty,
// naming marks, which nil leaves as the item carries them.
func personsSide(verdict, cause string, note *string, login, clientID string, presented *store.Presented, after *int64, marks []string) store.Decision {
	side := store.Decision{
		Gate: store.GateSide, Verdict: verdict, DecidedBy: ByPerson(login), Cause: cause, Note: note,
		Presented: presented, DecidedAfterMS: after, Marks: marks,
	}
	if side.Cause == "" {
		side.Cause = CauseUnstated
	}
	if clientID != "" {
		side.ClientID = &clientID
	}
	return side
}

// decideByPerson appends a person's side decision and read. Where disagree is set and the gate
// showed or hid the item's drop, it disagrees with the drop, as a placement on a destination does.
// A choice sent with a rating that writes its mark leaves disagree unset.
func decideByPerson(ctx context.Context, tx *store.Tx, key string, side store.Decision, set connectors.Set, note *string, read *store.Decision, disagree bool) ([]store.Decision, error) {
	sightings, err := tx.Sightings(ctx, key)
	if err != nil {
		return nil, err
	}
	held, sided, err := tx.NewestDecision(ctx, key, store.GateSide)
	if err != nil {
		return nil, err
	}
	made, err := decide(ctx, tx, key, side, set, sightings, note, read)
	if err != nil || !disagree || !sided || !gateDropped(held) {
		return made, err
	}
	_, err = gatetrust.Disagree(ctx, tx, key, side.DecidedBy, text(side.ClientID))
	return made, err
}
