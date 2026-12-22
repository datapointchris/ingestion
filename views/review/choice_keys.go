package review

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/datapointchris/gotermboard"

	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/route"
	"github.com/datapointchris/ingestion/server"
)

// ChoiceService is the part of a tab's service that ChoiceKeys calls.
type ChoiceService interface {
	// Playlists lists the playlists that a watch can add a video to, as this machine reads them.
	Playlists(ctx context.Context) ([]Playlist, error)
}

// ChoiceKeys is what a choice's key does on each tab that places items, the review tab and the
// history tab alike: the playlist that a watch asks for, what an archive liked, and the URL that o
// opens. Each tab sends the write itself, so it keeps its own row once the write starts.
type ChoiceKeys struct {
	ctx     context.Context
	service ChoiceService
	outside Outside
	// playlists holds the playlists that a watch picks from, read once the first watch asks for
	// them, so a run that watches nothing reads none. playlistsErr is why the newest read failed.
	playlists     *gotermboard.Source[[]Playlist]
	wantPlaylists atomic.Bool
	playlistsErr  atomic.Pointer[error]
	// fleetNotes holds each fleet note that esc closed or whose placement failed.
	fleetNotes noteDrafts
}

// NewChoiceKeys declares the playlists' read, reading nothing yet.
func NewChoiceKeys(ctx context.Context, service ChoiceService, outside Outside) *ChoiceKeys {
	k := &ChoiceKeys{ctx: ctx, service: service, outside: outside}
	k.playlists = gotermboard.NewSource(sourcePlaylists, time.Hour, k.readPlaylists)
	return k
}

// readPlaylists reads the playlists once a watch asked for them, and holds none before.
func (k *ChoiceKeys) readPlaylists(ctx context.Context) ([]Playlist, string, error) {
	if !k.wantPlaylists.Load() {
		return k.playlists.Value(), "", nil
	}
	lists, err := k.service.Playlists(ctx)
	if err != nil {
		k.playlistsErr.Store(&err)
		return k.playlists.Value(), "", fmt.Errorf("the playlists were not read: %w", err)
	}
	k.playlistsErr.Store(nil)
	return lists, "", nil
}

// Playlists is the playlists' read, which a tab lists among its sources.
func (k *ChoiceKeys) Playlists() gotermboard.Refresher { return k.playlists }

// PlaylistsStatus is how the playlists' read stands, for the strip, and false before a watch asked
// for them.
func (k *ChoiceKeys) PlaylistsStatus() (gotermboard.Status, bool) {
	return k.playlists.Status(), k.wantPlaylists.Load()
}

// ChoiceIn is the choice named name among choices, as the service answered them for the set in
// force, and why it places nothing, or empty where it places.
func ChoiceIn(choices []server.ReviewChoice, name string) (server.ReviewChoice, string) {
	if choices == nil {
		return server.ReviewChoice{}, "the service's choices were not read, so no choice's key places: the service could not read its set in force, or predates the choices"
	}
	i := slices.IndexFunc(choices, func(c server.ReviewChoice) bool { return c.Choice == name })
	switch {
	case i < 0:
		return server.ReviewChoice{}, "the service names no choice " + name + ", so " + ChoiceBindings[name].Key + " places nothing"
	case choices[i].Missing != nil:
		return choices[i], *choices[i].Missing
	}
	return choices[i], ""
}

// Pick places the item under key by choice through place, which sends body with the choice named,
// the rating that AskRating asks first, and a watch's playlist. A watch then asks which playlist,
// offering watchDefault. A choice on the fleet side then asks for a note for the fleet, which the
// model read answers and the item's fleet inbox row carries.
func (k *ChoiceKeys) Pick(m *gotermboard.Model, key string, choice server.ReviewChoice, watchDefault *string, body server.PlaceRequest,
	place func(body server.PlaceRequest) tea.Cmd,
) tea.Cmd {
	return AskRating(m, key, shownName(choice.Choice), func(rating *server.Rating) tea.Cmd {
		body.Rating = rating
		if !onFleetSide(choice.Side) || body.Note != nil {
			return k.pick(m, key, choice, watchDefault, body, place)
		}
		askNote(m, &k.fleetNotes, key, "note for the fleet on "+Outsider(key)+": the ideas and questions to follow up, or enter for none:",
			ChoiceBindings[choice.Choice].Key, func(note string) tea.Cmd {
				if note != "" {
					body.Note = &note
				}
				return k.pick(m, key, choice, watchDefault, body, place)
			})
		return nil
	})
}

// Placed drops the fleet note's draft on key once its placement lands, and says on a failure that
// the fleet's key opens on the note typed.
func (k *ChoiceKeys) Placed(key string, err error) error {
	if err == nil {
		k.fleetNotes.keep(key, "")
		return nil
	}
	if k.fleetNotes.draft(key) != "" {
		return fmt.Errorf("%w; %s opens on the fleet note you typed", err, ChoiceBindings[route.ChoiceSuggestion].Key)
	}
	return err
}

// onFleetSide says whether side names the fleet side, where a placement's note goes to the fleet.
func onFleetSide(side *string) bool { return side != nil && *side == connectors.SideFleet }

// pick places the rated item, asking first which playlist a watch adds it to.
func (k *ChoiceKeys) pick(m *gotermboard.Model, key string, choice server.ReviewChoice, watchDefault *string, body server.PlaceRequest,
	place func(body server.PlaceRequest) tea.Cmd,
) tea.Cmd {
	body.Choice = choice.Choice
	if choice.Playlist {
		return k.watch(m, key, choice.Choice, watchDefault, func(playlist string) tea.Cmd {
			body.Playlist = playlist
			return place(body)
		})
	}
	return place(body)
}

// watch asks which playlist a pick by choice adds the video to. It lists the service's default
// first, then each playlist read on this machine, numbered. Enter takes the default, a number its
// playlist, and any other text names a playlist by its title or YouTube id. Enter with no default
// places nothing. The first watch begins the read, so its list shows on the next.
func (k *ChoiceKeys) watch(m *gotermboard.Model, key, choice string, fallback *string, place func(playlist string) tea.Cmd) tea.Cmd {
	if k.wantPlaylists.CompareAndSwap(false, true) {
		k.playlists.Force()
	}
	lists := playlistOrder(k.playlists.Value(), fallback)
	var listing []gotermboard.Line
	for i, p := range lists {
		label := fmt.Sprintf("%d  %s", i+1, Outsider(p.Title))
		if fallback != nil && (p.Title == *fallback || p.ID == *fallback) {
			label += "  (the default)"
		}
		listing = append(listing, gotermboard.Line{gotermboard.C(label, "")})
	}
	switch failed := k.playlistsErr.Load(); {
	case failed != nil:
		listing = append(listing, gotermboard.Line{gotermboard.C("the playlists were not read: "+(*failed).Error(), gotermboard.Yellow)})
	case len(lists) == 0 || (fallback != nil && len(lists) == 1):
		listing = append(listing, gotermboard.Line{gotermboard.C("reading the playlists; "+ChoiceBindings[choice].Key+" again lists them once read", "")})
	}
	text := choice + " " + Outsider(key) + " in which playlist? Type its number, title or id"
	if fallback != nil {
		text += ", or enter for " + Outsider(*fallback)
	}
	m.Ask(gotermboard.Question{
		Listing: listing, Text: text, Typed: true, Cancel: NothingWritten(m),
		Answer: func(typed string) tea.Cmd {
			playlist := typed
			if n, err := strconv.Atoi(typed); err == nil && n >= 1 && n <= len(lists) {
				playlist = lists[n-1].ID
			}
			if playlist == "" && fallback == nil {
				m.Say("no playlist named, and the service names no default, so nothing was placed")
				return nil
			}
			return place(playlist)
		},
	})
	return nil
}

// playlistOrder is the default first, then every other playlist by title. A default that no
// listed playlist names is listed by itself, so its number still picks it.
func playlistOrder(lists []Playlist, fallback *string) []Playlist {
	out := slices.Clone(lists)
	slices.SortStableFunc(out, func(a, b Playlist) int { return strings.Compare(strings.ToLower(a.Title), strings.ToLower(b.Title)) })
	if fallback == nil {
		return out
	}
	i := slices.IndexFunc(out, func(p Playlist) bool { return p.Title == *fallback || p.ID == *fallback })
	if i < 0 {
		return slices.Insert(out, 0, Playlist{ID: *fallback, Title: *fallback})
	}
	first := out[i]
	return slices.Insert(slices.Delete(out, i, i+1), 0, first)
}

// AskRating asks how the item under key rates, from 1 to 5, then why, and hands then the rating.
// Enter skips the rating, which hands then nil, or the reason alone. doing names the choice that
// the rating goes with.
func AskRating(m *gotermboard.Model, key, doing string, then func(rating *server.Rating) tea.Cmd) tea.Cmd {
	choices := make([]gotermboard.Choice, 0, len(route.ScoreWords)+1)
	for i, word := range route.ScoreWords {
		choices = append(choices, gotermboard.Choice{Key: strconv.Itoa(i + 1), Label: word})
	}
	choices = append(choices, gotermboard.Choice{Key: "enter", Label: "no rating"})
	m.Ask(gotermboard.Question{
		Text:    doing + " " + Outsider(key) + ": how good was it? 1 or 2 marks it low quality, 3 marks nothing, and 4 or 5 marks it read:",
		Choices: choices, Cancel: NothingWritten(m),
		Answer: func(picked string) tea.Cmd {
			score, err := strconv.Atoi(picked)
			if err != nil {
				return then(nil)
			}
			m.Ask(gotermboard.Question{
				Text:  fmt.Sprintf("why %d, %s? Enter gives no reason:", score, route.ScoreWords[score-1]),
				Typed: true, Cancel: NothingWritten(m),
				Answer: func(typed string) tea.Cmd { return then(&server.Rating{Score: score, Reason: typed}) },
			})
			return nil
		},
	})
	return nil
}

// AskLike asks the rating of an archive of the item under key, then what it liked, from a menu,
// and archives it through archive with the like picked, empty for none. The menu offers channel
// where it is not empty.
func AskLike(m *gotermboard.Model, key, channel string, archive func(liked string, rating *server.Rating) tea.Cmd) tea.Cmd {
	likes := likesOf(channel)
	choices := make([]gotermboard.Choice, len(likes))
	for i, l := range likes {
		choices[i] = gotermboard.Choice{Key: l.key, Label: l.label}
	}
	return AskRating(m, key, shownName(route.ChoiceArchive), func(rating *server.Rating) tea.Cmd {
		m.Ask(gotermboard.Question{
			Text:    "archive " + Outsider(key) + ": done, and its record kept. What did you like? The answer can propose a keep rule:",
			Choices: choices, Cancel: NothingWritten(m),
			Answer: func(picked string) tea.Cmd {
				i := slices.IndexFunc(likes, func(l cause) bool { return l.key == picked })
				return archive(likes[i].cause, rating)
			},
		})
		return nil
	})
}

// likesOf is what an archive may say was liked: the item's channel where its source names one, its
// theme, this item alone, and none.
func likesOf(channel string) []cause {
	var likes []cause
	if channel != "" {
		likes = append(likes, cause{"c", Outsider(route.LikedChannel + ", " + channel), route.LikedChannel})
	}
	return append(likes,
		cause{"h", route.LikedTheme, route.LikedTheme},
		cause{"i", "this item alone", route.LikedThisItem},
		cause{"n", "none, so it is kept as " + route.CauseUnstated, ""},
	)
}

// OpenURL hands the URL of the item under key to the browser. Only a web address opens, because
// the URL is the source's, and a stranger may have written it.
func (k *ChoiceKeys) OpenURL(m *gotermboard.Model, key string, rawURL *string) tea.Cmd {
	if rawURL == nil || *rawURL == "" {
		m.Say(Outsider(key) + " has no URL")
		return nil
	}
	u, err := url.Parse(*rawURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		m.Say("only an http or https address opens, and " + Outsider(key) + "'s is not one")
		return nil
	}
	if err := k.outside.Open(u.String()); err != nil {
		m.Say("the browser did not open: " + err.Error())
		return nil
	}
	m.Say("opened " + Outsider(u.String()))
	return nil
}

// NothingWritten is every question's esc.
func NothingWritten(m *gotermboard.Model) func() tea.Cmd {
	return func() tea.Cmd {
		m.Say("nothing written")
		return nil
	}
}
