package deliver

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/store"
)

// LearningResources is the deliverer that creates each book as a resource in
// learning, through learning's POST /api/v1/resources with the item's key as
// the resource's source_key and its file's path as the resource's file_path.
// It creates each book's chapter there too, as a chapter resource part of its
// book's resource, with its pages, each video as a video resource by its
// link, and every other item with a web link as an article by its link.
const LearningResources = route.LearningDeliverer

// LearningResourcesScopes is what the learning client asks its token for: the
// create that the deliverer writes through, and the read and update of one
// resource that a chapter's description is written through.
var LearningResourcesScopes = []string{"learning.resources.write"}

func init() {
	Register(Registration{
		Name: LearningResources, Scopes: LearningResourcesScopes, Takes: learningTakes, FilePath: isPDF, Chapters: true,
		Describes: true, Open: NewLearningResources,
	})
}

// pdfMediaType is the one media type that learning-resources writes as a
// book, whose copy is a PDF.
const pdfMediaType = "application/pdf"

var errNotTaken = errors.New("learning holds a PDF as a book, and any other item by its web link, and the item is no PDF and has no web link")

// learningTakes takes a PDF, which it writes as a book by its file, and any
// other item with a web link, which it writes by that link: a video as a
// video resource and anything else as an article.
func learningTakes(item store.Item) error {
	if isPDF(item) || webLink(item.URL) != "" {
		return nil
	}
	return errNotTaken
}

// isPDF says learning writes item by its file, as a book.
func isPDF(item store.Item) bool { return item.MediaType == pdfMediaType }

func isVideo(mediaType string) bool {
	kind, subtype, _ := strings.Cut(mediaType, "/")
	return kind == "video" || strings.HasSuffix(subtype, "-video")
}

// webLink is url where it is an http or https address, and "" otherwise.
func webLink(url *string) string {
	if url == nil || (!strings.HasPrefix(*url, "https://") && !strings.HasPrefix(*url, "http://")) {
		return ""
	}
	return *url
}

// learningTimeout bounds one create, so a learning that hangs frees its worker
// slot and the task tries again.
const learningTimeout = 30 * time.Second

// NewLearningResources is the learning-resources deliverer for the learning
// API at api. It calls learning through client, which carries the token of a
// service client holding LearningResourcesScopes.
func NewLearningResources(api string, client *http.Client) Deliverer {
	return learningResources{create: strings.TrimRight(api, "/") + "/api/v1/resources", client: client}
}

type learningResources struct {
	create string
	client *http.Client
}

// learningResource is the create's body, following learning's ResourceCreate.
// It names the type by name, so it needs no type id. It sends no zone, so the
// item's zone does not reach learning. A book sends its copy and path, and a
// chapter sends its book's id and its pages instead.
type learningResource struct {
	Title            string  `json:"title"`
	ResourceType     string  `json:"resource_type"`
	URL              string  `json:"url,omitempty"`
	BookCopy         string  `json:"book_copy,omitempty"`
	FilePath         string  `json:"file_path,omitempty"`
	SourceKey        string  `json:"source_key"`
	PartOf           int64   `json:"part_of,omitempty"`
	PDFPageStart     int     `json:"pdf_page_start,omitempty"`
	PDFPageEnd       int     `json:"pdf_page_end,omitempty"`
	PrintedPageStart *string `json:"printed_page_start,omitempty"`
	PrintedPageEnd   *string `json:"printed_page_end,omitempty"`
}

// bookResource is the create of the book whose pdf copy is the file at path.
// Its title is the item's, else the file's name.
func bookResource(item Item) (learningResource, error) {
	if item.Path == nil || *item.Path == "" {
		return learningResource{}, errors.New("the delivery holds no file path, which a learning book needs")
	}
	title := strings.TrimSuffix(path.Base(*item.Path), path.Ext(*item.Path))
	if t := learningTitle(item.Title); t != "" {
		title = t
	}
	return learningResource{Title: title, ResourceType: "book", BookCopy: "pdf", FilePath: *item.Path, SourceKey: item.Key}, nil
}

// linkResource is the create of the resource of type kind at the item's link,
// titled as the item is, else by its link. A video is a media type under
// video/, or one whose subtype names a video, as a YouTube video's does, and
// every other item is an article.
func linkResource(item Item) (learningResource, error) {
	kind := "article"
	if isVideo(item.MediaType) {
		kind = "video"
	}
	link := webLink(item.URL)
	if link == "" {
		return learningResource{}, fmt.Errorf("the delivery holds no web link, which a learning %s needs", kind)
	}
	return learningResource{Title: cmp.Or(learningTitle(item.Title), link), ResourceType: kind, URL: link, SourceKey: item.Key}, nil
}

// learningTitle is title as the destination stores it: entities decoded, no
// NUL, every run of whitespace one space, and "" where nothing else is left.
// A PDF outline's titles carry line breaks and padding a list cannot show.
func learningTitle(title *string) string {
	if title == nil {
		return ""
	}
	return strings.Join(strings.Fields(strings.ReplaceAll(html.UnescapeString(*title), "\x00", "")), " ")
}

// chapterResource is the create of the chapter part of its book's resource.
// learning takes a chapter's printed pages only as a pair, so where the book
// prints one end and not the other, it sends neither. Its title is the
// item's, else its pages, as an outline entry with no title leaves it.
func chapterResource(item Item) (learningResource, error) {
	c := item.Chapter
	book, err := strconv.ParseInt(c.BookDestinationID, 10, 64)
	if err != nil || book <= 0 {
		return learningResource{}, fmt.Errorf("the chapter's book is %q in learning, which names no resource", c.BookDestinationID)
	}
	r := learningResource{
		Title: learningTitle(item.Title), ResourceType: "chapter", SourceKey: item.Key, PartOf: book,
		PDFPageStart: c.PDFPageStart, PDFPageEnd: c.PDFPageEnd,
	}
	if c.PrintedPageStart != nil && *c.PrintedPageStart != "" && c.PrintedPageEnd != nil && *c.PrintedPageEnd != "" {
		r.PrintedPageStart, r.PrintedPageEnd = c.PrintedPageStart, c.PrintedPageEnd
	}
	switch {
	case r.Title != "":
	case r.PrintedPageStart != nil:
		r.Title = fmt.Sprintf("Pages %s–%s", *r.PrintedPageStart, *r.PrintedPageEnd)
	default:
		r.Title = fmt.Sprintf("PDF pages %d–%d", r.PDFPageStart, r.PDFPageEnd)
	}
	return r, nil
}

// learningCreated is learning's 200 and 201 answer, its ResourceCreated.
type learningCreated struct {
	ID      int64 `json:"id"`
	Adopted bool  `json:"adopted"`
}

// learningConflict is learning's 409 answer, its CreateConflictResponse:
// source_key where the key holds another body or a deleted resource, and
// file_path where the path is held by resources that cannot take the key.
// ResourceID is the lowest holder's id.
type learningConflict struct {
	Conflict   string           `json:"conflict"`
	ResourceID int64            `json:"resource_id"`
	Deleted    bool             `json:"deleted"`
	Holders    []learningHolder `json:"holders"`
}

type learningHolder struct {
	ResourceID int64   `json:"resource_id"`
	FilePath   string  `json:"file_path"`
	SourceKey  *string `json:"source_key"`
}

// Deliver creates item as a book whose pdf copy is the file at its path,
// where it is a book's chapter as a chapter part of its book's resource, and
// where it holds no path as a video or an article by its link.
// learning answers 201 for a new resource. It answers 200 for a resource it
// already held: one under no key that held exactly the path and took the key,
// adopted, or one that the key already names. Either is delivered-to-existing.
// Where learning answers 409 naming a resource, the delivery is refused with
// that resource. A 5xx, 408 or 429 leaves it pending to try again, and any
// other answer fails the task, since sending the same request cannot mend it.
// The title, path, book and pages are the delivery's as first queued, so a
// repeat sends the same body, and learning answers it as the key's own.
func (l learningResources) Deliver(ctx context.Context, item Item) Outcome {
	create := bookResource
	switch {
	case item.Chapter != nil:
		create = chapterResource
	case item.Path == nil:
		create = linkResource
	}
	resource, err := create(item)
	if err != nil {
		return permanent(err.Error())
	}
	body, err := json.Marshal(resource)
	if err != nil {
		return permanent(err.Error())
	}
	ctx, cancel := context.WithTimeout(ctx, learningTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.create, bytes.NewReader(body))
	if err != nil {
		return permanent(err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := l.client.Do(req)
	if err != nil {
		return pending(fmt.Sprintf("the create could not reach learning: %v", err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return pending(fmt.Sprintf("learning's %d answer broke off: %v", resp.StatusCode, err))
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated:
		var created learningCreated
		if json.Unmarshal(raw, &created) != nil || created.ID <= 0 {
			return pending(fmt.Sprintf("learning answered %d naming no resource: %s", resp.StatusCode, quoted(raw)))
		}
		id := strconv.FormatInt(created.ID, 10)
		if resp.StatusCode == http.StatusOK {
			return Outcome{Outcome: store.DeliveryDeliveredToExisting, DestinationID: &id}
		}
		return Outcome{Outcome: store.DeliveryDelivered, DestinationID: &id}
	case http.StatusConflict:
		var c learningConflict
		if json.Unmarshal(raw, &c) != nil || c.ResourceID <= 0 || (c.Conflict != "source_key" && c.Conflict != "file_path") {
			return pending("learning answered 409 naming no resource: " + quoted(raw))
		}
		id := strconv.FormatInt(c.ResourceID, 10)
		why := learningRefusal(c, resource.FilePath)
		return Outcome{Outcome: store.DeliveryRefused, DestinationID: &id, Error: &why}
	}
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests {
		return pending(fmt.Sprintf("learning answered %d: %s", resp.StatusCode, quoted(raw)))
	}
	return permanent(fmt.Sprintf("learning answered %d, which the same request cannot mend: %s", resp.StatusCode, quoted(raw)))
}

// learningDescribed is the part of learning's resource that a description's
// write reads.
type learningDescribed struct {
	Description *string `json:"description"`
}

// Describe sets the description on learning's resource that d names, where
// that resource holds none or still holds d.Written. It reads the resource
// first, so a description that a person wrote stays, and answers refused for
// it. A 404 is permanent, because the same request cannot mend it. A 5xx, 408
// or 429 leaves the write pending to try again.
func (l learningResources) Describe(ctx context.Context, d Description) Outcome {
	if _, err := strconv.ParseInt(d.DestinationID, 10, 64); err != nil {
		return permanent(fmt.Sprintf("learning names its resources by number, not %q", d.DestinationID))
	}
	ctx, cancel := context.WithTimeout(ctx, learningTimeout)
	defer cancel()
	resource := l.create + "/" + d.DestinationID
	raw, o, ok := l.send(ctx, http.MethodGet, resource, nil)
	if !ok {
		return o
	}
	var held learningDescribed
	if err := json.Unmarshal(raw, &held); err != nil {
		return pending(fmt.Sprintf("learning's resource %s did not read as one: %s", d.DestinationID, quoted(raw)))
	}
	holds := ""
	if held.Description != nil {
		holds = strings.TrimSpace(*held.Description)
	}
	switch {
	case holds == strings.TrimSpace(d.Text):
	case holds == "" || d.Written != nil && holds == strings.TrimSpace(*d.Written):
		body, err := json.Marshal(map[string]string{"description": d.Text})
		if err != nil {
			return permanent(err.Error())
		}
		if _, o, ok := l.send(ctx, http.MethodPut, resource, body); !ok {
			return o
		}
	default:
		kept := fmt.Sprintf("learning's resource %s holds a description that ingestion did not write, so it stays", d.DestinationID)
		return Outcome{Outcome: store.DeliveryRefused, DestinationID: &d.DestinationID, Error: &kept}
	}
	return Outcome{Outcome: store.DeliveryDelivered, DestinationID: &d.DestinationID}
}

// send sends one request with body to url, and answers learning's 200 body
// and true, or how a write of a description stands and false on any other
// answer.
func (l learningResources) send(ctx context.Context, method, url string, body []byte) ([]byte, Outcome, bool) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, permanent(err.Error()), false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := l.client.Do(req)
	if err != nil {
		return nil, pending(fmt.Sprintf("the %s could not reach learning: %v", method, err)), false
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	switch {
	case err != nil:
		return nil, pending(fmt.Sprintf("learning's %d answer to the %s broke off: %v", resp.StatusCode, method, err)), false
	case resp.StatusCode == http.StatusOK:
		return raw, Outcome{}, true
	case resp.StatusCode == http.StatusNotFound:
		return nil, permanent(fmt.Sprintf("learning holds no resource at %s: %s", url, quoted(raw))), false
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests:
		return nil, pending(fmt.Sprintf("learning answered the %s %d: %s", method, resp.StatusCode, quoted(raw))), false
	}
	return nil, permanent(fmt.Sprintf("learning answered the %s %d, which the same request cannot mend: %s", method, resp.StatusCode, quoted(raw))), false
}

// learningRefusal says which of learning's resources refused a create of the
// file at sent, and why.
func learningRefusal(c learningConflict, sent string) string {
	if c.Conflict == "source_key" {
		if c.Deleted {
			return fmt.Sprintf("learning's resource %d holds this key and is deleted", c.ResourceID)
		}
		return fmt.Sprintf("learning's resource %d holds this key from another body", c.ResourceID)
	}
	ids := make([]string, len(c.Holders))
	for i, h := range c.Holders {
		ids[i] = strconv.FormatInt(h.ResourceID, 10)
	}
	switch {
	case c.Deleted:
		return fmt.Sprintf("learning's deleted resource %s holds this file_path", strings.Join(ids, ", "))
	case len(c.Holders) > 1:
		return fmt.Sprintf("learning's resources %s each hold this file_path", strings.Join(ids, ", "))
	case len(c.Holders) == 1 && c.Holders[0].FilePath != sent:
		return fmt.Sprintf("learning's resource %d holds the directory %s, which holds this file", c.ResourceID, c.Holders[0].FilePath)
	case len(c.Holders) == 1:
		return fmt.Sprintf("learning's resource %d holds this file_path under source_key %s", c.ResourceID, orNone(c.Holders[0].SourceKey))
	}
	return fmt.Sprintf("learning's resource %d holds this file_path", c.ResourceID)
}
