package server

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/itemkey"
	"github.com/datapointchris/ingestion/landing"
	"github.com/datapointchris/ingestion/redditexport"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/schemas"
	"github.com/datapointchris/ingestion/store"
)

// ScopeItemsPush admits a caller to push a link or a memo, such as a phone's
// client, which holds no other scope.
const ScopeItemsPush = "ingestion.items.push"

// Refusal codes of the push route.
const (
	// CodeInvalidLink is a url that is not an http or https URL naming a
	// host, or one that names its artifact only through a redirect, such as a
	// Reddit share link.
	CodeInvalidLink = "invalid_link"
	// CodeLinkNotRead is a link of a kind that no extractor of this build
	// reads at its source, or a page that no extractor fetches, so the push
	// stores nothing.
	CodeLinkNotRead = "link_not_read"
	// CodeMediaNotRead is a body that is neither a JSON link nor the audio of
	// a memo in a container that store.MemoMediaTypes names.
	CodeMediaNotRead = "media_not_read"
	// CodeMemoTooLarge is a memo past MaxMemoBytes.
	CodeMemoTooLarge = "memo_too_large"
	// CodeInvalidRedditExport is a reddit_export that is not a whole
	// bookmarklet export, or that carries no save, more than one, or a save
	// whose thread it lacks, so the push stores nothing.
	CodeInvalidRedditExport = "invalid_reddit_export"
	// CodeSaveHeldWithoutThread is a thread whose save the store holds from an
	// earlier export that carried no thread. A save keeps the bytes that it
	// first landed with, so the push stores nothing rather than drop the
	// thread.
	CodeSaveHeldWithoutThread = "save_held_without_thread"
)

// MaxMemoBytes bounds one pushed memo's body, and a body past it answers 413.
// It holds about 3.5 hours of audio at 64 kbps. The route streams the body to
// the blob volume, so serve's memory stays flat in the memo's size.
const MaxMemoBytes = 100 << 20

// sniffBytes bounds the opening that the route reads to tell a link from a
// memo.
const sniffBytes = 512

// mp4AudioBrands are the brands of an ISO base media file that hold audio
// alone, such as the M4A of a shared voice memo. A video's brands are none of
// them, so a pushed video is refused.
var mp4AudioBrands = []string{"M4A ", "M4B ", "M4P ", "F4A ", "F4B "}

// SniffMemo is the media type of a memo whose body opens with head, and false
// where head opens none of store.MemoMediaTypes: an MP4 whose ftyp box names an
// audio brand, an MP3 that opens with its ID3 tag or a frame, or a RIFF WAVE.
// The route reads the bytes rather than the Content-Type, because a phone's
// share may name no type or the wrong one.
func SniffMemo(head []byte) (string, bool) {
	switch {
	case mp4Audio(head):
		return store.MediaTypeAudioMP4, true
	case bytes.HasPrefix(head, []byte("ID3")) || mpegFrame(head):
		return store.MediaTypeAudioMPEG, true
	case len(head) >= 12 && string(head[:4]) == "RIFF" && string(head[8:12]) == "WAVE":
		return store.MediaTypeAudioWAV, true
	}
	return "", false
}

// mp4Audio says whether head opens an ftyp box whose major brand, or one of
// its compatible brands, is an audio brand.
func mp4Audio(head []byte) bool {
	if len(head) < 16 || string(head[4:8]) != "ftyp" {
		return false
	}
	end := min(int(binary.BigEndian.Uint32(head[:4])), len(head))
	brands := []string{string(head[8:12])}
	for at := 16; at+4 <= end; at += 4 {
		brands = append(brands, string(head[at:at+4]))
	}
	return slices.ContainsFunc(brands, func(b string) bool { return slices.Contains(mp4AudioBrands, b) })
}

// mpegFrame says whether head opens an MPEG audio frame: its sync bits, a
// version and a layer that are not reserved, and a bitrate and a sample rate
// that are not invalid. An AAC stream's ADTS header names layer 0, which is
// reserved here, so it is no MP3.
func mpegFrame(head []byte) bool {
	if len(head) < 3 || head[0] != 0xFF || head[1]&0xE0 != 0xE0 {
		return false
	}
	version, layer := (head[1]>>3)&0x3, (head[1]>>1)&0x3
	bitrate, rate := head[2]>>4, (head[2]>>2)&0x3
	return version != 1 && layer != 0 && bitrate != 0xF && rate != 3
}

// LinkLanding is how a link lands as an item, as the extractors of a build
// read it. The push route and a feed's poll both ask it, so a link lands
// alike whichever connector meets it first.
type LinkLanding struct {
	// Lands is LinkReadAtSource or LinkPage, and "" where the link does not
	// land.
	Lands string
	// MediaType and URL are what the item lands as, where the link lands.
	MediaType, URL string
	// Site is the kind of key whose site hosts a link that does not land,
	// such as youtube for a channel's page, and "" otherwise.
	Site string
}

// How a link lands.
const (
	// LinkReadAtSource is a link that an extractor reads at its source, such
	// as a video's, so its item holds no bytes.
	LinkReadAtSource = "read-at-source"
	// LinkPage is a link to a web page, whose item's bytes are the page that a
	// GET of it answers.
	LinkPage = "page"
)

// LinkExtractors answers whether an extractor reads a pushed link at its
// source, or fetches the web page that it names, and as what media type and
// URL it lands.
type LinkExtractors interface {
	// LinkLanding is how the link keyed key lands, where link is its
	// canonical URL.
	LinkLanding(key, link string) LinkLanding
	// LinkKinds names, in order, each kind of key whose link an extractor
	// reads.
	LinkKinds() []string
	// PageMediaType is the media type that a link to a web page lands as,
	// with no bytes, so that its parse fetches the page. It is false where no
	// extractor fetches pages.
	PageMediaType() (string, bool)
}

// PushRequest is what POST /api/v1/items reads as JSON: a link, a note that
// the person typed, or a Reddit thread that a client read under its own
// Reddit sign-in.
type PushRequest struct {
	// Connector names the push connector that the item arrives through, one
	// that the set in force declares.
	Connector string `json:"connector"`
	// URL is the link, an http or https URL naming a host. A push names one
	// of a url, a text and a reddit_export.
	URL string `json:"url,omitempty"`
	// Text is a note that the person typed, as markdown, which lands as the
	// owner's under note/<hash>, one parse unit per heading.
	Text string `json:"text,omitempty"`
	// RedditExport is one Reddit thread, as the Reddit export bookmarklet
	// writes it: a reddit-thread export, or another kind that carries one save
	// and its thread. The save lands outside under reddit/<fullname>, as a
	// dropped export lands it, and the label and marks land on its sighting
	// alone. The export lands as its parent, which routes nothing of its own.
	// A thread names no destination, recorded_at or title, because its label
	// places it, its post dates it and Reddit titles it.
	RedditExport *redditexport.Sent `json:"reddit_export,omitempty"`
	// Label is the capture label that the person picked, as GET
	// /api/v1/captures/labels names each. It lands as a tag on the item's
	// sighting. A label that the set in force declares places a link. A memo
	// or a note splits into topics first, and the label places each topic. An
	// undeclared label lands too, and the link or each topic waits in review.
	Label string `json:"label,omitempty"`
	// Marks are the marks that the person added, each of which lands as a
	// tag on the sighting.
	Marks []string `json:"marks,omitempty"`
	// Context is the moment that the capture was made in, a JSON object that
	// the sighting keeps whole, such as the window and the directory that had
	// focus.
	Context json.RawMessage `json:"context,omitempty" jsonschema:"type=object"`
	// RecordedAt is when a note was written, as an RFC 3339 time, and becomes
	// its item's source time. A link names none, because its page's time is
	// its source time.
	RecordedAt string `json:"recorded_at,omitempty"`
	// Destination is where the person places a link, one that the set in
	// force declares. Empty leaves the item to the gates. A note names none,
	// because its label places each of its topics.
	Destination string `json:"destination,omitempty"`
	// Login is the person that a service's push acts for, which a push that
	// names its destination needs, because the placement is that person's. A
	// person's own token names none, or its own.
	Login string `json:"login,omitempty"`
	// Title is the item's title as the person holds it, such as the one their
	// reading list read when they saved the link. It fills an item that holds
	// no title, and an item that holds one keeps its own.
	Title string `json:"title,omitempty"`
}

// push lands what the body carries, which it tells apart by the body's
// leading bytes rather than its Content-Type: a JSON object is a link or a
// Reddit thread, which lands outside, or a typed note, and a memo's audio
// lands as the owner's.
// Any other body answers 415 and stores nothing. Each may carry a label,
// marks and the capture's context. It answers schemas/push.schema.json, and
// is keyed as a drop is.
func (h connectorHandlers) push(w http.ResponseWriter, r *http.Request) {
	body := bufio.NewReaderSize(http.MaxBytesReader(w, r.Body, MaxMemoBytes), sniffBytes)
	head, err := body.Peek(sniffBytes)
	if err != nil && !errors.Is(err, io.EOF) {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "the body could not be read: %v", err)
		return
	}
	opening := bytes.TrimLeft(head, " \t\r\n")
	if len(opening) == 0 {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a push carries a JSON link or a memo's audio, and this body carries nothing")
		return
	}
	if opening[0] == '{' {
		h.pushLink(w, r, body)
		return
	}
	mediaType, ok := SniffMemo(head)
	if !ok {
		Refuse(w, http.StatusUnsupportedMediaType, CodeMediaNotRead,
			"the body is neither a JSON link, which opens with {, nor a memo's audio as %s, so nothing was stored", strings.Join(store.MemoMediaTypes, ", "))
		return
	}
	h.pushMemo(w, r, body, mediaType)
}

// pushLink lands the link that body names as an outside item under its
// itemkey, through the push connector that it names. A link lands only where
// an extractor of this build reads it at its source, or fetches the web page
// that it names, because the service stores nothing that it did not fetch
// itself. A page lands with no bytes, under the link that keys it, and its
// parse GETs it on a worker. So the page that the same link names from a feed
// is the same item. Any other link answers 422 and stores nothing, as does a
// page of a site whose items an extractor reads, such as a channel's. A push
// that names its destination is the person's placement, written in the
// landing's write, so no gate and no model stage reads the item. A push's
// title fills an item that holds no title, whether the push lands it or the
// service held it. A held item's push queues no parse. A body that names a
// text instead is a note, which pushNote lands, and one that names a
// reddit_export is a thread, which pushThread lands.
func (h connectorHandlers) pushLink(w http.ResponseWriter, r *http.Request, raw io.Reader) {
	key := RequestKey(r)
	var body PushRequest
	if !decodeFrom(w, raw, &body) {
		return
	}
	named := 0
	for _, given := range []bool{body.URL != "", strings.TrimSpace(body.Text) != "", body.RedditExport != nil} {
		if given {
			named++
		}
	}
	if body.Connector == "" || named != 1 {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a push names its connector, and one of its url, its text and its reddit_export")
		return
	}
	captured, err := captureOf(body.Label, body.Marks)
	if err == nil {
		captured.context, err = contextObject(body.Context)
	}
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "%v, so nothing was stored", err)
		return
	}
	if body.RedditExport != nil {
		h.pushThread(w, r, body, captured)
		return
	}
	if body.URL == "" {
		h.pushNote(w, r, body, captured)
		return
	}
	if body.RecordedAt != "" {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "recorded_at dates a note, and a link's source time is its page's, so nothing was stored")
		return
	}
	link, err := itemkey.CanonicalURL(body.URL)
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidLink, "%v, so nothing was stored", err)
		return
	}
	itemKey, err := itemkey.FromURL(link)
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidLink, "%v, so nothing was stored", err)
		return
	}
	var linked LinkLanding
	if h.cfg.Links != nil {
		linked = h.cfg.Links.LinkLanding(itemKey, link)
	}
	switch kind, _, _ := strings.Cut(itemKey, "/"); {
	case linked.Lands != "":
	case linked.Site != "":
		Refuse(w, http.StatusUnprocessableEntity, CodeLinkNotRead,
			"the link is on a %s site but names no single %s item, as a channel's or a playlist's page names none, so nothing was stored. %s",
			linked.Site, linked.Site, kindsRead(h.cfg.Links))
		return
	default:
		Refuse(w, http.StatusUnprocessableEntity, CodeLinkNotRead,
			"the link keys as %s, and no extractor of this build reads a %s link at its source, so nothing was stored. %s",
			itemKey, kind, kindsRead(h.cfg.Links))
		return
	}
	mediaType, landAt := linked.MediaType, linked.URL
	c, ok := h.pushConnector(w, r, body.Connector)
	if !ok {
		return
	}
	var placement route.Placement
	if body.Destination != "" {
		placement = route.Placement{Destination: body.Destination, Pushed: true}
		if placement.Login, placement.ClientID, err = decider(r, body.Login); err != nil {
			Refuse(w, http.StatusBadRequest, CodeInvalidBody, "%v", err)
			return
		}
	}
	caller := CallerOf(r)
	title := strings.TrimSpace(body.Title)
	// A push with no label, marks or title keeps the fingerprint that its key
	// stored before a push carried them.
	parts := append([]string{store.KeyedRoutePushes, c.Name, link, body.Destination}, captured.fingerprintParts()...)
	if title != "" {
		parts = append(parts, title)
	}
	fingerprint := fingerprintOf(parts...)
	var (
		answer PushAnswer
		replay *store.KeyedRequest
	)
	err = h.cfg.Store.Update(r.Context(), func(tx *store.Tx) error {
		prior, found, err := tx.KeyedRequest(r.Context(), caller, key)
		if err != nil || found {
			replay = &prior
			return err
		}
		landed, err := h.cfg.Lander.LandIn(r.Context(), tx, landing.Arrival{
			Connector: c.Name, Zone: store.Outside, Key: itemKey, MediaType: mediaType, URL: landAt, Tags: captured.tags(c.Tags), Title: title,
			Context: captured.context,
		})
		if err != nil {
			return err
		}
		if body.Destination != "" {
			if _, err := route.Place(r.Context(), tx, itemKey, placement); err != nil {
				return err
			}
		}
		item, _, err := tx.Item(r.Context(), itemKey)
		if err != nil {
			return err
		}
		answer = PushAnswer{SchemaVersion: 1, Items: []PushedItem{{Key: itemKey, Zone: item.Zone, Created: landed.ItemAdded}}}
		if err := h.keep(r, tx, caller, key, store.KeyedRoutePushes, c.Name, fingerprint, http.StatusCreated, answer); err != nil {
			return err
		}
		return connectors.Delivered(r.Context(), tx, c)
	})
	var undeclared *route.NotDeclaredError
	var playlist *route.PlaylistDestinationError
	switch {
	case errors.As(err, &undeclared):
		Refuse(w, http.StatusUnprocessableEntity, CodeDestinationNotDeclared, "%v, so nothing was stored", undeclared)
		return
	case errors.As(err, &playlist):
		Refuse(w, http.StatusUnprocessableEntity, CodeDestinationTakesPlaylist, "%v, so nothing was stored", playlist)
		return
	case err != nil:
		h.internal(w, r, "land the push", err)
		return
	case replay != nil:
		h.answerReplay(w, *replay, fingerprint)
		return
	}
	h.cfg.Log.Info("landed a push", "connector", c.Name, "item", itemKey, "created", answer.Items[0].Created, "destination", body.Destination)
	JSON(w, http.StatusCreated, answer)
}

// pushMemo lands body, a memo's audio of mediaType, as the owner's item
// through the push connector that the query's connector names. Its key is
// itemkey.FromMemo of the caller and the Idempotency-Key, so a share of the
// same file sent again under that key answers what the first one landed. The
// fingerprint names the connector and the recording, and leaves recorded_at
// out, so a re-share that spells the time another way still replays. Landing
// streams the audio to the blob volume under its SHA-256, and queues its
// transcript. The query's recorded_at, an RFC 3339 time, is the item's source
// time, and without it the landing time stands. The query's label and each
// mark land as tags, and the fingerprint names them, so a retry that changes
// them answers 409. The CaptureContextHeader carries the capture's context.
// A memo past MaxMemoBytes answers 413.
func (h connectorHandlers) pushMemo(w http.ResponseWriter, r *http.Request, body io.Reader, mediaType string) {
	query, ok := readQuery[MemoQuery](w, r)
	if !ok {
		return
	}
	name := query.Connector
	if name == "" {
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "a memo names its push connector in the query, as ?connector=phone, so nothing was stored")
		return
	}
	recorded, err := recordedTime(query.RecordedAt)
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "%v, so nothing was stored", err)
		return
	}
	captured, err := captureOf(query.Label, query.Mark)
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidQuery, "%v, so nothing was stored", err)
		return
	}
	if captured.context, err = headerContext(r.Header.Get(CaptureContextHeader)); err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "%v, so nothing was stored", err)
		return
	}
	c, ok := h.pushConnector(w, r, name)
	if !ok {
		return
	}
	itemKey, err := itemkey.FromMemo(CallerOf(r), RequestKey(r))
	if err != nil {
		h.internal(w, r, "key the memo", err)
		return
	}
	read := &memoBody{r: body}
	hashed := sha256.New()
	audio := io.TeeReader(read, hashed)
	// fingerprint reads what of the recording Land left unread, then names
	// the whole recording.
	fingerprint := func() (string, bool) {
		if _, err := io.Copy(io.Discard, audio); err != nil {
			read.refuse(w)
			return "", false
		}
		parts := append([]string{store.KeyedRoutePushes, c.Name, mediaType, hex.EncodeToString(hashed.Sum(nil))}, captured.fingerprintParts()...)
		return fingerprintOf(parts...), true
	}
	answer, ok := h.landKeyed(w, r, keyedLanding{
		route: store.KeyedRoutePushes, connector: c, fingerprint: fingerprint,
		land: func() ([]landing.Landed, string, bool) {
			landed, err := h.cfg.Lander.Land(r.Context(), landing.Arrival{
				Connector: c.Name, Zone: store.Owner, Key: itemKey, MediaType: mediaType, Body: audio, SourceTime: recorded,
				Tags: captured.tags(c.Tags), Context: captured.context,
			})
			switch {
			case read.err != nil:
				read.refuse(w)
				return nil, "", false
			case err != nil:
				h.internal(w, r, "land the memo", err)
				return nil, "", false
			}
			sum, ok := fingerprint()
			return []landing.Landed{landed}, sum, ok
		},
	})
	if !ok {
		return
	}
	h.cfg.Log.Info("landed a memo", "connector", c.Name, "item", itemKey, "created", answer.Items[0].Created, "media_type", mediaType,
		"bytes", read.n, "sha256", hex.EncodeToString(hashed.Sum(nil)), "label", captured.label, "marks", captured.marks)
}

// pushNote lands body's text, a note that the person typed, as the owner's
// markdown under itemkey.FromNote of the caller and the Idempotency-Key, so a
// retry lands on the first attempt's item. markdown-sections parses it, one
// unit per heading. The body's label and marks land as tags. The topics stage
// then splits the note, and a declared label places each topic at the tag
// rung. The fingerprint names the text, the label and the marks, and leaves
// recorded_at out, as a memo's does. A note that names a destination answers
// 400, because its label places each of its topics.
func (h connectorHandlers) pushNote(w http.ResponseWriter, r *http.Request, body PushRequest, captured capture) {
	if body.Destination != "" {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "a note's label places each of its topics, so a note names no destination, and nothing was stored")
		return
	}
	recorded, err := recordedTime(body.RecordedAt)
	if err != nil {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody, "%v, so nothing was stored", err)
		return
	}
	c, ok := h.pushConnector(w, r, body.Connector)
	if !ok {
		return
	}
	itemKey, err := itemkey.FromNote(CallerOf(r), RequestKey(r))
	if err != nil {
		h.internal(w, r, "key the note", err)
		return
	}
	text := sha256.Sum256([]byte(body.Text))
	title := strings.TrimSpace(body.Title)
	parts := append([]string{store.KeyedRoutePushes, c.Name, store.MediaTypeMarkdown, hex.EncodeToString(text[:])}, captured.fingerprintParts()...)
	if title != "" {
		parts = append(parts, title)
	}
	fingerprint := fingerprintOf(parts...)
	answer, ok := h.landKeyed(w, r, keyedLanding{
		route: store.KeyedRoutePushes, connector: c, fingerprint: func() (string, bool) { return fingerprint, true },
		land: func() ([]landing.Landed, string, bool) {
			landed, err := h.cfg.Lander.Land(r.Context(), landing.Arrival{
				Connector: c.Name, Zone: store.Owner, Key: itemKey, MediaType: store.MediaTypeMarkdown, Body: strings.NewReader(body.Text),
				SourceTime: recorded, Tags: captured.tags(c.Tags), Context: captured.context, Title: title,
			})
			if err != nil {
				h.internal(w, r, "land the note", err)
				return nil, "", false
			}
			return []landing.Landed{landed}, fingerprint, true
		},
	})
	if !ok {
		return
	}
	h.cfg.Log.Info("landed a note", "connector", c.Name, "item", itemKey, "created", answer.Items[0].Created,
		"bytes", len(body.Text), "label", captured.label, "marks", captured.marks)
}

// pushThread lands body's reddit_export, one Reddit thread, as redditexport
// lands a dropped export: the export as an item keyed by its bytes, and its
// save under reddit/<fullname> as the export's child, both outside. The label
// and marks land as tags on the save's sighting, so the tag rung places the
// thread, and the export takes the connector's tags alone. The save's
// sighting keeps the capture's context. The bytes reach the volume first.
// Then one write lands both items and keeps the answer under the request's
// key, so a retry after a stop finds no item or the whole answer. A second
// share of a thread that the store holds keeps the first share's bytes. A
// share whose held save carries no thread answers 409, because the save would
// keep those bytes and drop the thread. An export that redditexport refuses
// answers 422.
func (h connectorHandlers) pushThread(w http.ResponseWriter, r *http.Request, body PushRequest, captured capture) {
	if body.Destination != "" || body.RecordedAt != "" || strings.TrimSpace(body.Title) != "" {
		Refuse(w, http.StatusBadRequest, CodeInvalidBody,
			"a Reddit thread's label places it, its post dates it and Reddit titles it, so it names no destination, recorded_at or title, and nothing was stored")
		return
	}
	raw := body.RedditExport.Bytes()
	save, err := redditexport.OneThread(raw)
	if err != nil {
		Refuse(w, http.StatusUnprocessableEntity, CodeInvalidRedditExport, "%v, so nothing was stored", err)
		return
	}
	c, ok := h.pushConnector(w, r, body.Connector)
	if !ok {
		return
	}
	caller, key := CallerOf(r), RequestKey(r)
	sum := sha256.Sum256(raw)
	fingerprint := fingerprintOf(append([]string{store.KeyedRoutePushes, c.Name, redditexport.MediaTypeExport, hex.EncodeToString(sum[:])},
		captured.fingerprintParts()...)...)
	if prior, found, err := h.cfg.Store.KeyedRequest(r.Context(), caller, key); err != nil || found {
		if err != nil {
			h.internal(w, r, "read the request's key", err)
			return
		}
		h.answerReplay(w, prior, fingerprint)
		return
	}
	saveKey, _ := save.Key()
	switch held, err := h.heldSaveCarriesThread(r, saveKey); {
	case err != nil:
		h.internal(w, r, "read the held save", err)
		return
	case !held:
		Refuse(w, http.StatusConflict, CodeSaveHeldWithoutThread,
			"the store holds %s from an earlier export that carried no thread, and a save keeps the bytes it first landed with, so nothing was stored", saveKey)
		return
	}
	prepared, err := redditexport.Prepare(r.Context(), h.cfg.Lander, redditexport.Drop{
		Connector: c.Name, Name: save.Fullname, Tags: c.Tags, SaveTags: captured.tags(nil), SaveContext: captured.context, Raw: raw,
	})
	if err != nil {
		h.internal(w, r, "keep the thread's bytes", err)
		return
	}
	var (
		answer PushAnswer
		replay *store.KeyedRequest
	)
	err = h.cfg.Store.Update(r.Context(), func(tx *store.Tx) error {
		prior, found, err := tx.KeyedRequest(r.Context(), caller, key)
		if err != nil || found {
			replay = &prior
			return err
		}
		landed, err := prepared.LandIn(r.Context(), h.cfg.Lander, tx)
		if err != nil {
			return err
		}
		answer = PushAnswer{SchemaVersion: 1}
		for _, l := range append(landed.Saves, landed.Export) {
			item, _, err := tx.Item(r.Context(), l.Key)
			if err != nil {
				return err
			}
			answer.Items = append(answer.Items, PushedItem{Key: l.Key, Zone: item.Zone, Created: l.ItemAdded})
		}
		if err := h.keep(r, tx, caller, key, store.KeyedRoutePushes, c.Name, fingerprint, http.StatusCreated, answer); err != nil {
			return err
		}
		return connectors.Delivered(r.Context(), tx, c)
	})
	switch {
	case err != nil:
		h.internal(w, r, "land the thread", err)
		return
	case replay != nil:
		h.answerReplay(w, *replay, fingerprint)
		return
	}
	h.cfg.Log.Info("landed a Reddit thread", "connector", c.Name, "item", answer.Items[0].Key, "created", answer.Items[0].Created,
		"export", answer.Items[1].Key, "label", captured.label, "marks", captured.marks)
	JSON(w, http.StatusCreated, answer)
}

// heldSaveCarriesThread says whether the save that the store holds under key
// carries its thread, and true where the store holds no bytes under key.
func (h connectorHandlers) heldSaveCarriesThread(r *http.Request, key string) (bool, error) {
	item, found, err := h.cfg.Store.ItemRow(r.Context(), key)
	if err != nil || !found || item.BlobSHA256 == nil {
		return true, err
	}
	held, err := h.cfg.Lander.Open(r.Context(), *item.BlobSHA256)
	if err != nil {
		return false, err
	}
	defer func() { _ = held.Close() }()
	saved, err := io.ReadAll(held)
	if err != nil {
		return false, err
	}
	return redditexport.CarriesThread(saved)
}

// CaptureContextHeader carries a memo's capture context, as base64 of its
// JSON object, because a memo's body is its recording.
const CaptureContextHeader = "Capture-Context"

// capture is what a push carries about the moment it was captured in: the
// label that the person picked, the marks they added, and the context.
type capture struct {
	label   string
	marks   []string
	context json.RawMessage
}

// captureOf is the capture that label and marks name, and an error where the
// label or a mark is no tag.
func captureOf(label string, marks []string) (capture, error) {
	tag, err := schemas.Compiled("connector.schema.json#/$defs/tag")
	if err != nil {
		return capture{}, err
	}
	if label != "" && len(schemas.Problems(tag, label)) > 0 {
		return capture{}, fmt.Errorf("label %q is no tag: a tag is lowercase letters, digits, and . _ : -", label)
	}
	for _, mark := range marks {
		if len(schemas.Problems(tag, mark)) > 0 {
			return capture{}, fmt.Errorf("mark %q is no tag: a tag is lowercase letters, digits, and . _ : -", mark)
		}
	}
	return capture{label: label, marks: slices.Compact(slices.Sorted(slices.Values(marks)))}, nil
}

// contextObject is raw compacted, and nil where raw is empty or null. It is
// an error where raw is no JSON object.
func contextObject(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &object); err != nil || object == nil {
		return nil, errors.New("a capture's context is a JSON object")
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, trimmed); err != nil {
		return nil, err
	}
	return compact.Bytes(), nil
}

// tags is the connector's tags, with the label and each mark beside them.
func (c capture) tags(connector []string) []string {
	out := slices.Clone(connector)
	if c.label != "" {
		out = append(out, c.label)
	}
	return append(out, c.marks...)
}

// fingerprintParts names the label and the marks in a keyed push's
// fingerprint, and nothing where the push carries neither, so a push that
// carries none keeps the fingerprint that its key stored before a push could.
func (c capture) fingerprintParts() []string {
	if c.label == "" && len(c.marks) == 0 {
		return nil
	}
	return []string{"label=" + c.label, "marks=" + strings.Join(c.marks, ",")}
}

// headerContext is the capture context that a CaptureContextHeader's value
// names, as base64 of a JSON object, and nil where the value is empty.
func headerContext(value string) (json.RawMessage, error) {
	if value = strings.TrimSpace(value); value == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(value)
	if err == nil {
		var context json.RawMessage
		if context, err = contextObject(raw); err == nil {
			return context, nil
		}
	}
	return nil, fmt.Errorf("%s is base64 of a JSON object: %w", CaptureContextHeader, err)
}

// recordedTime is the RFC 3339 time that recordedAt names, and the zero time
// where it names none.
func recordedTime(recordedAt string) (time.Time, error) {
	if recordedAt == "" {
		return time.Time{}, nil
	}
	recorded, err := time.Parse(time.RFC3339, recordedAt)
	if err != nil {
		return time.Time{}, fmt.Errorf("recorded_at is an RFC 3339 time, such as 2026-11-27T14:02:11-05:00, not %q", recordedAt)
	}
	return recorded, nil
}

// memoBody reads a memo's body, and counts what it read. It keeps the first
// error that a read met other than io.EOF, so the route tells a body that
// failed from a landing that failed.
type memoBody struct {
	r   io.Reader
	n   int64
	err error
}

func (b *memoBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.n += int64(n)
	if err != nil && !errors.Is(err, io.EOF) && b.err == nil {
		b.err = err
	}
	return n, err
}

// refuse answers a body that could not be read: 413 where it ran past
// MaxMemoBytes, and 400 otherwise.
func (b *memoBody) refuse(w http.ResponseWriter) {
	var tooLarge *http.MaxBytesError
	if errors.As(b.err, &tooLarge) {
		Refuse(w, http.StatusRequestEntityTooLarge, CodeMemoTooLarge, "a memo holds at most %d bytes, so nothing was stored", MaxMemoBytes)
		return
	}
	Refuse(w, http.StatusBadRequest, CodeInvalidBody, "the memo could not be read: %v", b.err)
}

// pushConnector is the push connector called name in the set in force, and
// false once it has refused the request: where no set holds one of that name,
// or the connector is of another mode.
func (h connectorHandlers) pushConnector(w http.ResponseWriter, r *http.Request, name string) (connectors.Connector, bool) {
	set, _, ok := h.applied(w, r)
	if !ok {
		return connectors.Connector{}, false
	}
	c, found := set.Connector(name)
	if !found {
		Refuse(w, http.StatusNotFound, CodeConnectorNotFound, "the declarations in force declare no connector %s, so nothing was stored", name)
		return connectors.Connector{}, false
	}
	if c.Mode != connectors.ModePush {
		Refuse(w, http.StatusConflict, CodeConnectorMode, "%s is a %s connector, so it takes no push", c.Name, c.Mode)
		return connectors.Connector{}, false
	}
	return c, true
}

// kindsOf names each kind of link that an extractor reads, and none where
// links is nil.
func kindsOf(links LinkExtractors) []string {
	if links == nil {
		return nil
	}
	return links.LinkKinds()
}

// kindsRead names each kind of link that an extractor reads, and a web page
// where an extractor fetches pages, in a sentence.
func kindsRead(links LinkExtractors) string {
	var named []string
	if kinds := kindsOf(links); len(kinds) > 0 {
		named = append(named, "one "+strings.Join(kinds, " or ")+" item")
	}
	if links != nil {
		if _, ok := links.PageMediaType(); ok {
			named = append(named, "a web page")
		}
	}
	if len(named) == 0 {
		return "This build lands no pushed link."
	}
	return "This build lands a pushed link only where it names " + strings.Join(named, " or ") + "."
}
