package server

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
)

// Repeat says what a second copy of a route's request does, so a client's
// retry and a handler's dedupe read one answer.
type Repeat string

// The schema versions of the answers whose shape more than one writer prints:
// schemas/items-list.schema.json, item.schema.json, review-list.schema.json
// and review-placement.schema.json.
const (
	ItemsListVersion  = 3
	ItemVersion       = 2
	ReviewListVersion = 4
	PlacementVersion  = 2
)

// ItemsOutcomeVersion is the first version of the items list that gives each
// item its outcome and reads ?outcome= and ?chapters=. A serve of an earlier
// version ignores both and answers every item, so a client that filters
// refuses its answer.
const ItemsOutcomeVersion = 3

const (
	// RepeatRead reads, so a second copy changes nothing.
	RepeatRead Repeat = "read"
	// RepeatKeyed writes once per Idempotency-Key. The client sets one key
	// per call and sends it on every retry of that call, and the router
	// refuses a request that carries none.
	RepeatKeyed Repeat = "keyed"
	// RepeatByContent writes what its body names, so a second copy of one
	// body leaves the state as the first copy left it.
	RepeatByContent Repeat = "byContent"
	// RepeatOnce may do its work twice when sent twice, so a client sends it
	// again only where the first copy never reached the server.
	RepeatOnce Repeat = "once"
)

// Route is one row of the API's route table: its pattern as ServeMux reads it
// ("POST /api/v1/x"), the scope a service's token needs, what a repeat does,
// and the types it reads and answers. An empty scope admits a person's token
// alone. NarrowScope, where set, also admits a service to the route, and the
// handler answers it only the part that the scope names. A row names its
// Types, or says in Untyped why openapi.json leaves it out, and never both.
type Route struct {
	Pattern     string
	Scope       string
	NarrowScope string
	Repeat      Repeat
	Types       *RouteTypes
	Untyped     string
}

// Method is the route's HTTP method.
func (r Route) Method() string {
	method, _, _ := strings.Cut(r.Pattern, " ")
	return method
}

// Path is the route's path as ServeMux reads it, with its {wildcards}.
func (r Route) Path() string {
	_, path, _ := strings.Cut(r.Pattern, " ")
	return path
}

// Target is the path of one request to the route: its Path with each {wildcard} filled by the
// value at its place in values, escaped as one segment. It panics unless values holds one for each
// wildcard, because only a caller's code can get that wrong.
func (r Route) Target(values ...string) string {
	segments := strings.Split(r.Path(), "/")
	wildcards := 0
	for i, segment := range segments {
		if !strings.HasPrefix(segment, "{") {
			continue
		}
		if wildcards < len(values) {
			segments[i] = url.PathEscape(values[wildcards])
		}
		wildcards++
	}
	if wildcards != len(values) {
		panic(fmt.Sprintf("server: %s takes %d values, and was given %d", r.Pattern, wildcards, len(values)))
	}
	return strings.Join(segments, "/")
}

// HandOverOriginal is the header on RouteTaskHandOver's answer that says how
// the item's original goes to the content library. Its value
// HandOverOriginalBytes asks the worker to put the original's bytes before the
// item. serve sends it for an original with no home, and for one under a home
// whose files travel whole. Without it, an original with a home goes by its
// place alone.
const (
	HandOverOriginal      = "Hand-Over-Original"
	HandOverOriginalBytes = "bytes"
)

// The route table. Each package registers its rows with Router.Handle, and a
// client sends through the row of the route it calls.
var (
	RouteVersion = Route{
		Pattern: "GET /api/v1/version", Scope: ScopeTasksClaim, Repeat: RepeatRead,
		Types: typesOf[VersionAnswer]("showVersion", "The version of the serve that answers"),
	}
	RouteTaskClaims = Route{
		Pattern: "POST /api/v1/tasks/claims", Scope: ScopeTasksClaim, Repeat: RepeatOnce,
		Types: typesOf[ClaimAnswer]("claimTasks", "Lease the tasks that a worker's capabilities take").taking(reflect.TypeFor[ClaimRequest]()),
	}
	RouteTaskHeartbeats = Route{
		Pattern: "POST /api/v1/tasks/{id}/heartbeats", Scope: ScopeTasksClaim, Repeat: RepeatByContent,
		Types: typesOf[TaskView]("heartbeatTask", "Extend the lease that a worker holds on a task").taking(reflect.TypeFor[HeartbeatRequest]()),
	}
	RouteTaskReports = Route{
		Pattern: "POST /api/v1/tasks/{id}/reports", Scope: ScopeTasksClaim, Repeat: RepeatByContent,
		Types: typesOf[TaskView]("reportTask", "End a leased task with what its worker found").taking(reflect.TypeFor[ReportRequest]()),
	}
	RouteTaskParse = Route{
		Pattern: "GET /api/v1/tasks/{id}/parse", Scope: ScopeTasksClaim, Repeat: RepeatRead,
		Types: typesOf[TaskParseAnswer]("showTaskParse", "The newest done parse of the item whose task the caller leases").reading(reflect.TypeFor[TaskParseQuery]()),
	}
	RouteTaskHandOver = Route{
		Pattern: "GET /api/v1/tasks/{id}/hand-over", Scope: ScopeTasksClaim, Repeat: RepeatRead,
		Untyped: "it answers the content library's item hand-over, which that library's own schema describes",
	}
	RouteTaskRetries = Route{
		Pattern: "POST /api/v1/tasks/{id}/retries", Scope: "", Repeat: RepeatByContent,
		Types: typesOf[TaskRetryAnswer]("retryTask", "Queue a failed task again"),
	}
	RouteTasks = Route{
		Pattern: "GET /api/v1/tasks", Scope: "", Repeat: RepeatRead,
		Types: typesOf[TasksAnswer]("listTasks", "The tasks in the states asked for, and the workers heard from").reading(reflect.TypeFor[TasksQuery]()),
	}
	RouteBlob = Route{
		Pattern: "GET /api/v1/blobs/{sha256}", Scope: ScopeTasksClaim, NarrowScope: ScopeCapturesRead, Repeat: RepeatRead,
		Untyped: "it answers an artifact's bytes rather than JSON",
	}
	RouteBlobWrite = Route{
		Pattern: "PUT /api/v1/blobs/{sha256}", Scope: ScopeTasksClaim, Repeat: RepeatByContent,
		Untyped: "it takes an artifact's bytes rather than JSON",
	}
	RouteBlobsUnpaired = Route{
		Pattern: "GET /api/v1/blobs/unpaired", Scope: "", Repeat: RepeatRead,
		Types: typesOf[UnpairedAnswer]("listUnpairedBlobs", "Each blob that no row names, and each row whose bytes are gone"),
	}
	RouteItems = Route{
		Pattern: "GET /api/v1/items", Scope: ScopeItemsRead, Repeat: RepeatRead,
		Types: typesOf[ItemsAnswer]("listItems", "A page of items, newest first").reading(reflect.TypeFor[ItemsQuery]()),
	}
	RouteItemsPush = Route{
		Pattern: "POST /api/v1/items", Scope: ScopeItemsPush, Repeat: RepeatKeyed,
		Types: typesOf[PushAnswer]("pushItem", "Land a link, a typed note or a Reddit thread through a push connector. A memo's audio lands here too, as its body rather than JSON").
			taking(reflect.TypeFor[PushRequest]()).takingBytes("A memo's recording, M4A, MP3 or WAV, which the route tells by its opening bytes whatever the Content-Type").
			reading(reflect.TypeFor[MemoQuery]()).
			readingHeader(CaptureContextHeader, "A memo's capture context, as base64 of its JSON object, because a memo's body is its recording. A JSON body carries its context in its context field").
			answering(http.StatusCreated),
	}
	RouteCaptureLabels = Route{
		Pattern: "GET /api/v1/captures/labels", Scope: ScopeItemsPush, Repeat: RepeatRead,
		Types: typesOf[CaptureLabelsAnswer]("listCaptureLabels", "Each capture label and mark that the set in force declares, which a push may carry"),
	}
	RouteItem = Route{
		Pattern: "GET /api/v1/items/{key}", Scope: ScopeItemsRead, Repeat: RepeatRead,
		Types: typesOf[ItemAnswer]("showItem", "One item with every record of it, or the item as a resource").servingResource(reflect.TypeFor[ItemResource]()),
	}
	RouteItemParse = Route{
		Pattern: "GET /api/v1/items/{key}/parse", Scope: ScopeItemsRead, Repeat: RepeatRead,
		Types: typesOf[ParseAnswer]("showItemParse", "The item's newest done parse, or the one that the query picks").reading(reflect.TypeFor[ParsePickQuery]()),
	}
	RouteReplays = Route{
		Pattern: "POST /api/v1/replays", Scope: ScopeItemsReplay, Repeat: RepeatKeyed,
		Types: typesOf[ReplayAnswer]("replayStage", "Run a stage again over the items a replay selects, or estimate a model stage's replay").
			taking(reflect.TypeFor[ReplayRequest]()).answering(http.StatusCreated),
	}
	RouteHandOvers = Route{
		Pattern: "POST /api/v1/hand-overs", Scope: ScopeItemsReplay, Repeat: RepeatKeyed,
		Untyped: "package handover owns its request and answer",
	}
	RouteDeclarations = Route{
		Pattern: "PUT /api/v1/declarations", Scope: ScopeDeclarationsApply, Repeat: RepeatByContent,
		Types: typesOf[DeclarationsAnswer]("applyDeclarations", "Put a declaration set in force").taking(reflect.TypeFor[DeclarationsRequest]()),
	}
	RouteConnectors = Route{
		Pattern: "GET /api/v1/connectors", Scope: ScopeConnectorsRead, Repeat: RepeatRead,
		Types: typesOf[ConnectorsAnswer]("listConnectors", "Each connector in the set in force"),
	}
	RouteConnector = Route{
		Pattern: "GET /api/v1/connectors/{name}", Scope: ScopeConnectorsRead, Repeat: RepeatRead,
		Types: typesOf[ConnectorView]("showConnector", "One connector in the set in force"),
	}
	RouteConnectorRuns = Route{
		Pattern: "POST /api/v1/connectors/{name}/runs", Scope: ScopeConnectorsRun, Repeat: RepeatKeyed,
		Types: typesOf[RunAnswer]("runConnector", "Run a scheduled connector now").answering(http.StatusCreated, http.StatusAccepted),
	}
	RouteConnectorHold = Route{
		Pattern: "POST /api/v1/connectors/{name}/hold", Scope: ScopeConnectorsHold, Repeat: RepeatByContent,
		Types: typesOf[HoldAnswer]("holdConnector", "Hold a connector's model stages for a person"),
	}
	RouteConnectorRelease = Route{
		Pattern: "POST /api/v1/connectors/{name}/release", Scope: ScopeConnectorsRelease, Repeat: RepeatByContent,
		Types: typesOf[ReleaseAnswer]("releaseConnector", "Lift a connector's hold and release its first fill"),
	}
	RouteConnectorDrops = Route{
		Pattern: "POST /api/v1/connectors/{name}/drops", Scope: ScopeItemsDrop, Repeat: RepeatKeyed,
		Untyped: "it takes a drop's file in the format its connector declares rather than JSON",
	}
	RouteReview = Route{
		Pattern: "GET /api/v1/review", Scope: ScopeReviewRead, Repeat: RepeatRead,
		Types: typesOf[ReviewAnswer]("listReview", "Each item that waits on a person, the longest waiting first"),
	}
	RouteReviewPlace = Route{
		Pattern: "POST /api/v1/review/{key}/place", Scope: ScopeReviewPlace, Repeat: RepeatByContent,
		Types: typesOf[PlacementAnswer]("placeItem", "Place an item by a review choice or on a destination").taking(reflect.TypeFor[PlaceRequest]()),
	}
	RouteReviewArchive = Route{
		Pattern: "POST /api/v1/review/{key}/archive", Scope: ScopeReviewPlace, Repeat: RepeatByContent,
		Types: typesOf[PlacementAnswer]("archiveItem", "Keep an item on the personal side with no destination").taking(reflect.TypeFor[ArchiveRequest]()),
	}
	RouteReviewDrop = Route{
		Pattern: "POST /api/v1/review/{key}/drop", Scope: ScopeReviewPlace, Repeat: RepeatByContent,
		Types: typesOf[PlacementAnswer]("dropItem", "Drop an item from review").taking(reflect.TypeFor[DropRequest]()),
	}
	RouteGateAgreement = Route{
		Pattern: "GET /api/v1/gates/agreement", Scope: ScopeItemsRead, Repeat: RepeatRead,
		Untyped: "package accuracy owns its answer",
	}
	RouteItemMarks = Route{
		Pattern: "POST /api/v1/items/{key}/marks", Scope: ScopeMarksWrite, Repeat: RepeatByContent,
		Types: typesOf[MarkAnswer]("markItem", "Mark an item low-quality or read").taking(reflect.TypeFor[MarkRequest]()),
	}
	RouteItemComments = Route{
		Pattern: "POST /api/v1/items/{key}/comments", Scope: ScopeCommentsRequest, Repeat: RepeatByContent,
		Types: typesOf[ItemCommentsAnswer]("readItemComments", "Ask for the read of an item's top comments, and how it stands"),
	}
	RouteItemCritique = Route{
		Pattern: "POST /api/v1/items/{key}/critique", Scope: ScopeCritiquesRequest, Repeat: RepeatByContent,
		Types: typesOf[ItemCritiqueAnswer]("requestItemCritique", "Ask for the critique of an item in review, and how it stands"),
	}
	RouteGateTrust = Route{
		Pattern: "GET /api/v1/gates/trust", Scope: ScopeItemsRead, Repeat: RepeatRead,
		Types: typesOf[GateTrustAnswer]("listGateTrust", "The trust ladder, and each quality gate family's standing on it"),
	}
	// RouteGateTrustPromote's family is <connector>@<prompt version>@<model>@<effort>.
	RouteGateTrustPromote = Route{
		Pattern: "POST /api/v1/gates/trust/{family}/promote", Scope: ScopeTrustPromote, Repeat: RepeatByContent,
		Types: typesOf[PromotionAnswer]("promoteGateFamily", "Promote a quality gate family a rung").taking(reflect.TypeFor[PromoteRequest]()),
	}
	RouteGateProposals = Route{
		Pattern: "GET /api/v1/gates/proposals", Scope: ScopeItemsRead, Repeat: RepeatRead,
		Untyped: "package promptproposal owns its answer",
	}
	RouteRoutingRules = Route{
		Pattern: "GET /api/v1/routing-rules", Scope: ScopeItemsRead, Repeat: RepeatRead,
		Types: typesOf[RoutingRulesAnswer]("listRoutingRules", "The newest version of each routing rule that a person accepted"),
	}
	RouteRoutingRule = Route{
		Pattern: "PUT /api/v1/routing-rules/{name}", Scope: ScopeRoutingRulesWrite, Repeat: RepeatByContent,
		Types: typesOf[RoutingRuleAnswer]("putRoutingRule", "Write a version of an accepted routing rule").taking(reflect.TypeFor[RoutingRuleRequest]()),
	}
	RouteRoutingRuleRetire = Route{
		Pattern: "POST /api/v1/routing-rules/{name}/retire", Scope: ScopeRoutingRulesWrite, Repeat: RepeatByContent,
		Types: typesOf[RoutingRuleAnswer]("retireRoutingRule", "Retire an accepted routing rule").taking(reflect.TypeFor[RetireRuleRequest]()),
	}
)

// routeTable is every row of the route table. Router.Handle serves only a row it holds, so
// openapi.json, which a test writes from it, names every route that serve answers.
var routeTable = []Route{
	RouteVersion, RouteTaskClaims, RouteTaskHeartbeats, RouteTaskReports, RouteTaskParse, RouteTaskHandOver, RouteTaskRetries, RouteTasks,
	RouteBlob, RouteBlobWrite, RouteBlobsUnpaired, RouteItems, RouteItemsPush, RouteCaptureLabels, RouteItem, RouteItemParse, RouteReplays,
	RouteHandOvers,
	RouteDeclarations, RouteConnectors, RouteConnector, RouteConnectorRuns, RouteConnectorHold, RouteConnectorRelease,
	RouteConnectorDrops, RouteReview, RouteReviewPlace, RouteReviewArchive, RouteReviewDrop, RouteGateAgreement,
	RouteItemMarks, RouteItemComments, RouteItemCritique, RouteGateTrust, RouteGateTrustPromote, RouteGateProposals, RouteRoutingRules,
	RouteRoutingRule, RouteRoutingRuleRetire,
}

// Handle serves route with h. A service reaches it only while its token
// carries the route's scope or its narrow one. A keyed route refuses a request with no
// Idempotency-Key before h runs, and h reads the key with RequestKey. h reads
// its query and body through readQuery and decode, which hold it to the types
// that its row names.
func (r *Router) Handle(route Route, h http.HandlerFunc) {
	if !slices.ContainsFunc(routeTable, func(row Route) bool { return row.Pattern == route.Pattern }) {
		panic("server: " + route.Pattern + " is no row of routeTable, so openapi.json would not name it")
	}
	if (route.Types == nil) == (route.Untyped == "") {
		panic("server: " + route.Pattern + " names its Types or says why it has none, and not both")
	}
	if route.Repeat == RepeatKeyed {
		h = keyed(h)
	}
	served := h
	h = func(w http.ResponseWriter, req *http.Request) {
		served(w, req.WithContext(context.WithValue(req.Context(), routeContext{}, route)))
	}
	r.mux.HandleFunc(route.Pattern, h)
	for _, scope := range []string{route.Scope, route.NarrowScope} {
		if scope != "" {
			r.scopes[scope] = append(r.scopes[scope], route.Pattern)
		}
	}
}

type routeContext struct{}

// routeOf is the row that r's route was served under, and the zero Route
// where a handler runs without the Router.
func routeOf(r *http.Request) Route {
	route, _ := r.Context().Value(routeContext{}).(Route)
	return route
}

type requestKeyContext struct{}

// MaxIdempotencyKeyLength is the most characters an Idempotency-Key holds.
const MaxIdempotencyKeyLength = 200

// keyed reads a keyed route's Idempotency-Key into the request, and refuses
// a request that carries none.
func keyed(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimSpace(r.Header.Get(IdempotencyKey))
		if key == "" || len(key) > MaxIdempotencyKeyLength {
			Refuse(w, http.StatusBadRequest, CodeIdempotencyKeyMissing,
				"this route carries an %s header of at most %d characters, which names the request across a retry, so nothing was done",
				IdempotencyKey, MaxIdempotencyKeyLength)
			return
		}
		h(w, r.WithContext(context.WithValue(r.Context(), requestKeyContext{}, key)))
	}
}

// RequestKey is the Idempotency-Key that a keyed route's request carries.
func RequestKey(r *http.Request) string {
	key, _ := r.Context().Value(requestKeyContext{}).(string)
	return key
}
