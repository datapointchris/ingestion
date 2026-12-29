package lens

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/datapointchris/gofleetresources"
	slateclient "github.com/datapointchris/slate/client"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
)

// Slate is the context reader of a slate tracker: its focus in force and its
// active initiatives, read under SlateScopes. Each initiative in the list
// carries its title, summary and pursuits, which is what a prompt quotes, so
// the reader asks no initiative's own route.
const Slate = "slate"

// SlateScopes is what the slate reader's service client asks for.
var SlateScopes = []string{"slate.records.read"}

// slateCaller names the reader on slate's spans. slate's API copies each baggage member onto its
// spans, and fleet's spawners name their slate reads under the same member.
const (
	slateCallerMember = "fleet.caller.name"
	slateCaller       = "ingestion/lens/slate"
)

// initiativeFields are the paths of an initiative that Read quotes, and all the list asks slate
// for. slate names the paths it cut in its Slate-Fields header.
var initiativeFields = []string{"spec.title", "spec.summary", "spec.pursuits"}

const slateFieldsHeader = "Slate-Fields"

func init() {
	Register(Slate, Registration{Scopes: SlateScopes, Open: func(api string, client *http.Client) Reader {
		c, err := slateclient.NewClientWithResponses(api, slateclient.WithHTTPClient(client))
		return Cached(slateReader{client: c, opened: err})
	}})
}

// slateReader reads slate through its generated client. opened is why the
// client could not be built, which each read answers.
type slateReader struct {
	client *slateclient.ClientWithResponses
	opened error
}

func (r slateReader) Read(ctx context.Context) (Context, error) {
	if r.opened != nil {
		return Context{}, r.opened
	}
	ctx, err := namedCaller(ctx)
	if err != nil {
		return Context{}, err
	}
	focus, err := r.client.FocusReadStandingWithResponse(ctx, nil, sendBaggage)
	if err != nil {
		return Context{}, fmt.Errorf("GET /api/v1/focus: %w", err)
	}
	if focus.JSON200 == nil {
		return Context{}, unread("GET /api/v1/focus", focus.HTTPResponse, focus.Body)
	}
	initiatives, err := r.activeInitiatives(ctx)
	if err != nil {
		return Context{}, err
	}
	var c Context
	if f := focus.JSON200.Focus; f != nil {
		c.Focus = &Focus{Statement: f.Statement, Until: f.UntilDate}
		for _, s := range f.Shares {
			c.Focus.Shares = append(c.Focus.Shares, Share{Pursuit: s.Pursuit.Name, Share: s.Share})
		}
	}
	for _, i := range initiatives {
		number := i.Metadata.Identifiers.SlateRecord
		if number == nil {
			return Context{}, fmt.Errorf("slate's resource %s carries no slate-record identifier", i.Name)
		}
		in := Initiative{Number: *number, Name: i.Spec.Title, Summary: i.Spec.Summary}
		for _, p := range i.Spec.Pursuits {
			in.Pursuits = append(in.Pursuits, p.Name)
		}
		c.Initiatives = append(c.Initiatives, in)
	}
	return c, nil
}

const activeInitiativesRoute = "GET /api/v1/initiatives?status=active"

// slateWalks is how many times a read of every page starts again after slate answers 410.
const slateWalks = 3

var (
	errPageMoved = errors.New("the rows before a page moved since its token was written")
	nextLink     = regexp.MustCompile(`<([^>]*)>\s*;\s*rel="?next"?`)
)

// activeInitiatives reads every page of slate's active initiatives. slate answers 410 where the
// rows before a page moved, and the read then starts again from the first page.
func (r slateReader) activeInitiatives(ctx context.Context) ([]slateclient.InitiativeListedResource, error) {
	var err error
	for range slateWalks {
		var items []slateclient.InitiativeListedResource
		if items, err = r.walkActiveInitiatives(ctx); !errors.Is(err, errPageMoved) {
			return items, err
		}
	}
	return nil, err
}

func (r slateReader) walkActiveInitiatives(ctx context.Context) ([]slateclient.InitiativeListedResource, error) {
	active := "active"
	params := slateclient.InitiativesReadManyParams{Status: &active}
	var items []slateclient.InitiativeListedResource
	for {
		page, err := r.client.InitiativesReadManyWithResponse(ctx, &params, askForResources, selectInitiativeFields, sendBaggage)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", activeInitiativesRoute, err)
		}
		if page.StatusCode() == http.StatusGone {
			return nil, fmt.Errorf("%w: %w", errPageMoved, unread(activeInitiativesRoute, page.HTTPResponse, page.Body))
		}
		if page.ApplicationVndFleetResourceJSON200 == nil {
			return nil, unread(activeInitiativesRoute, page.HTTPResponse, page.Body)
		}
		if err := cutToInitiativeFields(page.HTTPResponse); err != nil {
			return nil, err
		}
		items = append(items, page.ApplicationVndFleetResourceJSON200.Items...)
		token, err := nextPageToken(page.HTTPResponse.Header.Get("Link"))
		if err != nil || token == "" {
			return items, err
		}
		params.PageToken = &token
	}
}

// nextPageToken is the page_token in a Link header's rel="next", and empty where it names none.
func nextPageToken(link string) (string, error) {
	match := nextLink.FindStringSubmatch(link)
	if match == nil {
		return "", nil
	}
	next, err := url.Parse(match[1])
	if err != nil {
		return "", fmt.Errorf("%s linked a next page that is no URL, %q: %w", activeInitiativesRoute, match[1], err)
	}
	return next.Query().Get("page_token"), nil
}

func askForResources(_ context.Context, req *http.Request) error {
	req.Header.Set("Accept", gofleetresources.MediaType)
	return nil
}

func selectInitiativeFields(_ context.Context, req *http.Request) error {
	query := req.URL.Query()
	query.Set("fields", strings.Join(initiativeFields, ","))
	req.URL.RawQuery = query.Encode()
	return nil
}

// cutToInitiativeFields refuses a list that slate did not cut to initiativeFields. An API older
// than field selection answers whole with no Slate-Fields header, as slate's CLI refuses it.
func cutToInitiativeFields(resp *http.Response) error {
	named := resp.Header.Get(slateFieldsHeader)
	for _, field := range initiativeFields {
		if !slices.Contains(strings.Split(named, ","), field) {
			return fmt.Errorf("%s answered %s %q, which leaves out %s, so slate's API is older than field selection",
				activeInitiativesRoute, slateFieldsHeader, named, field)
		}
	}
	return nil
}

// namedCaller is ctx whose baggage names the reader. The worker's transport writes a request's
// baggage header from its context, so the member rides in the context rather than a header alone.
func namedCaller(ctx context.Context) (context.Context, error) {
	member, err := baggage.NewMemberRaw(slateCallerMember, slateCaller)
	if err != nil {
		return ctx, err
	}
	named, err := baggage.FromContext(ctx).SetMember(member)
	if err != nil {
		return ctx, err
	}
	return baggage.ContextWithBaggage(ctx, named), nil
}

// sendBaggage writes ctx's baggage as the request's header, for a client with no transport that
// forwards it.
func sendBaggage(ctx context.Context, req *http.Request) error {
	propagation.Baggage{}.Inject(ctx, propagation.HeaderCarrier(req.Header))
	return nil
}

// unread says why slate's answer to asked could not be decoded: a status
// other than 200, or a 200 in another media type than the one asked for.
func unread(asked string, resp *http.Response, body []byte) error {
	if resp.StatusCode == http.StatusOK {
		return fmt.Errorf("%s answered %q rather than the media type that was asked for", asked, resp.Header.Get("Content-Type"))
	}
	return fmt.Errorf("%s answered %s: %s", asked, resp.Status, strings.TrimSpace(string(body[:min(len(body), 512)])))
}
