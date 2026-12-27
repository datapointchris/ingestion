package server

import "reflect"

// RouteTypes is what one route reads and answers, by its Go types. A test reflects them into
// openapi.json, which the client module is generated from, and checks each typed route's real
// answer against that document.
type RouteTypes struct {
	// operation is the route's operationId. The generated client names its request function for
	// it, so MarkItemWithResponse calls markItem.
	operation string
	// summary is one line on what the route answers.
	summary string
	// query is a struct holding one field for each query parameter the route reads, named by
	// its json tag. The handler reads its query through readQuery of the same type.
	query reflect.Type
	// request is the type of the JSON body that the route reads.
	request reflect.Type
	// bytes describes a body of bytes that the route reads beside its JSON one, as
	// application/octet-stream.
	bytes string
	// answer is the body each status in statuses carries as application/json.
	answer reflect.Type
	// statuses are the 2xx statuses that carry answer, and 200 alone where it names none. A keyed
	// route answers 200 too, with the stored answer to a retry, so its row leaves 200 out.
	statuses []int
	// resource is the body a 200 carries where Accept names gofleetresources.MediaType.
	resource reflect.Type
	// headers are the optional request headers that the route reads beside its query and body.
	headers []routeHeader
}

// routeHeader is one optional request header that a route reads.
type routeHeader struct {
	Name, Description string
}

// readingHeader names an optional request header that the route reads, and what it carries.
func (t *RouteTypes) readingHeader(name, description string) *RouteTypes {
	t.headers = append(t.headers, routeHeader{Name: name, Description: description})
	return t
}

// typesOf is a route's types where it answers A as application/json.
func typesOf[A any](operation, summary string) *RouteTypes {
	return &RouteTypes{operation: operation, summary: summary, answer: reflect.TypeFor[A]()}
}

// reading names the struct type that the route reads its query into.
func (t *RouteTypes) reading(query reflect.Type) *RouteTypes {
	t.query = query
	return t
}

// taking names the type of the JSON body that the route reads.
func (t *RouteTypes) taking(request reflect.Type) *RouteTypes {
	t.request = request
	return t
}

// takingBytes describes the body of bytes that the route reads beside its JSON one.
func (t *RouteTypes) takingBytes(description string) *RouteTypes {
	t.bytes = description
	return t
}

// answering names the 2xx statuses whose body carries the route's answer.
func (t *RouteTypes) answering(statuses ...int) *RouteTypes {
	t.statuses = statuses
	return t
}

// servingResource names the type of the resource the route answers where Accept names
// gofleetresources.MediaType.
func (t *RouteTypes) servingResource(resource reflect.Type) *RouteTypes {
	t.resource = resource
	return t
}

// ItemsQuery is what GET /api/v1/items reads from its query.
type ItemsQuery struct {
	// After is the next cursor that an earlier page answered, and the page after it answers.
	After string `json:"after,omitempty"`
	// Outcome keeps the items at one outcome, as store.Outcomes names them.
	Outcome string `json:"outcome,omitempty"`
	// Chapters keeps each chapter of a book, which the list leaves out without it.
	Chapters bool `json:"chapters,omitempty"`
	// Limit caps the page at 1 or more. DefaultItemsListed caps it where it names none, and
	// MaxItemsListed caps every page.
	Limit *int `json:"limit,omitempty"`
}

// MemoQuery is what POST /api/v1/items reads from its query where its body is a memo's recording.
type MemoQuery struct {
	// Connector names the push connector that the memo lands through, such as phone. A memo names
	// one, and a link names its connector in its body instead.
	Connector string `json:"connector,omitempty"`
	// RecordedAt is when the memo was recorded, as an RFC 3339 time, and becomes the item's source
	// time.
	RecordedAt string `json:"recorded_at,omitempty"`
	// Label is the capture label that the person picked, which lands as a tag on the memo's
	// sighting, as a link's or a note's does.
	Label string `json:"label,omitempty"`
	// Mark is each mark that the person added, given once per mark, each of which lands as a tag.
	Mark []string `json:"mark,omitempty"`
}

// ParsePickQuery is what a parse route reads from its query to pick one parse of the item.
type ParsePickQuery struct {
	// Extractor keeps the parses that one extractor wrote, such as pdf-text.
	Extractor string `json:"extractor,omitempty"`
	// Version keeps the parses at one extractor version.
	Version string `json:"version,omitempty"`
}

// TaskParseQuery is what GET /api/v1/tasks/{id}/parse reads from its query.
type TaskParseQuery struct {
	// Token is the lease token of the task, which the claim that leased it answered.
	Token int64 `json:"token"`
	ParsePickQuery
	// Rules picks the parse's scan that those rules made, whose findings the
	// answer carries, in place of the newest scan of the parse.
	Rules string `json:"rules,omitempty"`
}

// TasksQuery is what GET /api/v1/tasks reads from its query.
type TasksQuery struct {
	// State keeps the tasks in each state named, repeated, such as queued or failed.
	State []string `json:"state,omitempty"`
	// Limit caps the list at 1 to MaxListed tasks.
	Limit *int `json:"limit,omitempty"`
	// Workers is all to answer every worker, and absent to answer those heard from within
	// WorkersHeardWithin.
	Workers string `json:"workers,omitempty"`
}

// VersionAnswer is what GET /api/v1/version answers: the version of the serve that answered.
type VersionAnswer struct {
	Version string `json:"version"`
}
