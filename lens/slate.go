package lens

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	slateclient "github.com/datapointchris/slate/client"
)

// Slate is the context reader of a slate tracker: its focus in force and its
// active initiatives, read under SlateScopes. Each initiative in the list
// carries its title, summary and pursuits, which is what a prompt quotes, so
// the reader asks no initiative's own route.
const Slate = "slate"

// SlateScopes is what the slate reader's service client asks for.
var SlateScopes = []string{"slate.records.read"}

// ResourceMediaType asks slate for a record in the fleet's one resource shape.
// slate answers its own default shape to a request without it.
const ResourceMediaType = "application/vnd.fleet.resource+json"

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
	focus, err := r.client.FocusReadStandingWithResponse(ctx, nil)
	if err != nil {
		return Context{}, fmt.Errorf("GET /api/v1/focus: %w", err)
	}
	if focus.JSON200 == nil {
		return Context{}, unread("GET /api/v1/focus", focus.HTTPResponse, focus.Body)
	}
	active := "active"
	initiatives, err := r.client.InitiativesReadManyWithResponse(ctx, &slateclient.InitiativesReadManyParams{Status: &active}, askForResources)
	if err != nil {
		return Context{}, fmt.Errorf("GET /api/v1/initiatives?status=active: %w", err)
	}
	if initiatives.ApplicationVndFleetResourceJSON200 == nil {
		return Context{}, unread("GET /api/v1/initiatives?status=active", initiatives.HTTPResponse, initiatives.Body)
	}
	var c Context
	if f := focus.JSON200.Focus; f != nil {
		c.Focus = &Focus{Statement: f.Statement, Until: f.UntilDate}
		for _, s := range f.Shares {
			c.Focus.Shares = append(c.Focus.Shares, Share{Pursuit: s.Pursuit.Name, Share: s.Share})
		}
	}
	for _, i := range initiatives.ApplicationVndFleetResourceJSON200.Items {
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

func askForResources(_ context.Context, req *http.Request) error {
	req.Header.Set("Accept", ResourceMediaType)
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
