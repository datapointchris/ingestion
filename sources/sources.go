// Package sources holds each source that this build carries, as the source
// registers it once from its own init. A registration names the rules for
// the source's connectors, how a worker reaches the source, and an opener
// for each stage that a worker runs for it: its poll, its delete, its
// refresh of metrics, its extractors and its reader of comments, which the
// comments stage asks a model about. A set checks its connectors
// against the same registration, through connectors.RegisterSource, and the
// builtin extractors take its extractors, through extract.Register. A worker
// opens one client per source as its Reach says, and asks the registration
// for the handler of each of the source's stages. So a new stage of a source
// changes this package and the source, and nothing in cmd.
package sources

import (
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"

	"github.com/datapointchris/ingestion/comments"
	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/deletion"
	"github.com/datapointchris/ingestion/deliver"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/metricsrefresh"
	"github.com/datapointchris/ingestion/polling"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/worker"
)

// Reach is how a worker reaches a source, and so what its [source.<name>]
// table names.
type Reach int

const (
	// ReachServiceClient signs in as a service client with the source's
	// Scopes. Its table names api, client_id or token_command, and an issuer
	// where the file's is not its own.
	ReachServiceClient Reach = iota
	// ReachPersonLogin signs in as a person through the source's Login, as a
	// Google Reader API does. Its table names api and login, and the password
	// reaches the worker in the environment alone.
	ReachPersonLogin
	// ReachPublicWeb reads only pages on the public internet, as anyone may
	// GET them, through publicweb.Client with no api. It holds no credential,
	// so it takes no table, and a worker refuses a table that names a way to
	// reach it.
	ReachPublicWeb
)

// Registration is one source as this build carries it.
type Registration struct {
	// Name is what a connector's source names, the suffix of its tasks'
	// capabilities, and its table's name under [source] in a worker's config.
	Name string
	// Reach is how a worker reaches the source.
	Reach Reach
	// Scopes is every scope that the source's service client asks its token
	// for, one client serving each of the source's stages. Only a source that
	// a service client reaches sets it.
	Scopes []string
	// Login opens the client of a source that signs in as a person, with a
	// login and a password. Only a source that a person's login reaches sets
	// it, and that source must.
	Login func(api, login, password string) *http.Client
	// Rules answers why a connector of the source cannot run, one problem
	// each. A source with none takes no source_parameters.
	Rules func(connectors.Connector) []string
	// Poller opens the source's poller, which reaches it at api through
	// client. client carries the service client's token. A source that no
	// worker polls leaves it nil.
	Poller func(api string, client *http.Client) polling.Poller
	// Deleter opens the source's deleter as Poller opens its poller. A source
	// that nothing deletes from leaves it nil.
	Deleter func(api string, client *http.Client) deletion.Deleter
	// Refresher opens the source's refresher as Poller opens its poller,
	// which reads again the metrics of each item that the source's
	// connectors sighted and that waits in review. A source whose items carry
	// no metrics to read again leaves it nil.
	Refresher func(api string, client *http.Client) metricsrefresh.Refresher
	// Extractors are the source's extractors, each of which ReadsURL: it reads
	// an item that holds no bytes at the source, through the reader that its
	// Open opens on the source's client.
	Extractors []extract.Extractor
	// Comments reads the top comments of the source's items of one media
	// type, which the comments stage asks a model about. A source whose
	// items carry no comments leaves it nil.
	Comments *comments.Source
	// Deliverers are the deliverers that write through the source, each
	// opened on the source's client rather than on a [deliver.<name>] table
	// of its own, as a watch adds a video to a playlist at its source.
	Deliverers []deliver.Registration
}

var registered = map[string]Registration{}

// Register records r, records with connectors what a set checks of it, and
// adds its extractors to the builtin ones, so landing queues their parses.
// Registering a source twice panics, as a duplicate is a build error, and so
// does a Reach that no worker opens or that disagrees with Login and Scopes.
func Register(r Registration) {
	switch {
	case r.Reach < ReachServiceClient || r.Reach > ReachPublicWeb:
		panic(fmt.Sprintf("sources: %s names Reach %d, which no worker opens", r.Name, r.Reach))
	case (r.Reach == ReachPersonLogin) != (r.Login != nil), r.Reach != ReachServiceClient && len(r.Scopes) > 0:
		panic("sources: " + r.Name + " sets Login or Scopes that its Reach does not take, or lacks the Login that it does")
	}
	connectors.RegisterSource(connectors.Source{
		Name: r.Name, Polls: r.Poller != nil, Deletes: r.Deleter != nil, RefreshesMetrics: r.Refresher != nil, Rules: r.Rules,
	})
	extract.Register(r.Extractors...)
	if r.Comments != nil {
		comments.Register(r.Comments.MediaType)
	}
	for _, d := range r.Deliverers {
		connectors.RegisterDeliverer(d.Name, d.Writes())
	}
	registered[r.Name] = r
}

// Lookup is the source registered as name, and false where none is.
func Lookup(name string) (Registration, bool) {
	r, ok := registered[name]
	return r, ok
}

// Names names, in order, each source that this build registers.
func Names() []string { return slices.Sorted(maps.Keys(registered)) }

// Capabilities are the capabilities of the tasks that r's stages claim.
func (r Registration) Capabilities() []string {
	var out []string
	if r.Poller != nil {
		out = append(out, store.PollCapability(r.Name))
	}
	if r.Deleter != nil {
		out = append(out, store.DeleteCapability(r.Name))
	}
	if r.Refresher != nil {
		out = append(out, store.RefreshMetricsCapability(r.Name))
	}
	for _, e := range r.Extractors {
		out = append(out, extract.Capability(e))
	}
	for _, d := range r.Deliverers {
		out = append(out, store.DeliverCapability(d.Name))
	}
	return out
}

// Handlers are the worker handlers of each stage that r serves, which reach
// the source at api through client. A poll keeps the bytes that its arrivals
// carry through blobs.
func (r Registration) Handlers(api string, client *http.Client, blobs worker.BlobWriter, log *slog.Logger) []worker.Handler {
	var out []worker.Handler
	if r.Poller != nil {
		out = append(out, polling.Handler(r.Name, r.Poller(api, client), blobs, log))
	}
	if r.Deleter != nil {
		out = append(out, deletion.Handler(r.Name, r.Deleter(api, client)))
	}
	if r.Refresher != nil {
		out = append(out, metricsrefresh.Handler(r.Name, r.Refresher(api, client), log))
	}
	for _, e := range r.Extractors {
		if h, ok := extract.SourceHandler(e, api, client, log); ok {
			out = append(out, h)
		}
	}
	for _, d := range r.Deliverers {
		out = append(out, deliver.Handler(d.Name, d.Open(api, client)))
	}
	return out
}
