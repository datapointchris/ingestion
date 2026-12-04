package server

import (
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/datapointchris/gofleetresources"

	"github.com/datapointchris/ingestion/store"
)

// ItemsCollection is the key of the collection of ingestion's items, as
// service-resource-collections-schema.json declares it.
const ItemsCollection = "ingestion-items"

// itemCollection is the collection that gofleetresources declares under
// ItemsCollection. A build whose gofleetresources declares none, or one of
// several kinds, fails every server test.
var itemCollection = func() gofleetresources.Collection {
	collection, declared := gofleetresources.DeclaredCollections().Lookup(ItemsCollection)
	if !declared || len(collection.Kinds) != 1 {
		panic(fmt.Sprintf("gofleetresources declares no %s collection of one kind", ItemsCollection))
	}
	return collection
}()

// ItemResource is an item as resource-shape-schema.json holds it. GET
// /api/v1/items/{key} answers it where Accept names gofleetresources.MediaType.
type ItemResource struct {
	SchemaVersion int                  `json:"schema_version"`
	Kind          string               `json:"kind"`
	Name          string               `json:"name"`
	Metadata      ItemResourceMetadata `json:"metadata"`
	Spec          ItemResourceSpec     `json:"spec"`
	Status        ItemResourceStatus   `json:"status"`
}

// ItemResourceMetadata is what an item carries as every resource does, in
// UTC.
type ItemResourceMetadata struct {
	// Created is when the item landed.
	Created time.Time `json:"created"`
	// Updated is the newest of when the item's row, a sighting, an output and a
	// decision changed.
	Updated time.Time `json:"updated"`
	// Owners names the item's parent: a chapter's book, or a topic's memo.
	Owners      []string                `json:"owners,omitempty"`
	Identifiers ItemResourceIdentifiers `json:"identifiers"`
}

// ItemResourceIdentifiers is each identity of an item that another store
// joins on, under its name in identifiers-shared-across-stores-schema.json.
type ItemResourceIdentifiers struct {
	IngestionItem string `json:"ingestion-item"`
	Flow          string `json:"flow,omitempty"`
}

// ItemResourceSpec is what the item's source gave it as it landed.
type ItemResourceSpec struct {
	Key       string     `json:"key"`
	MediaType string     `json:"media_type"`
	Zone      store.Zone `json:"zone"`
	Title     string     `json:"title,omitempty"`
	URL       string     `json:"url,omitempty"`
	// SourceTS is when the artifact was made at its source, where the source
	// gives a time.
	SourceTS time.Time `json:"source_ts,omitzero"`
	// Connectors names each connector that sighted the item, first first.
	Connectors []string `json:"connectors"`
}

// ItemResourceStatus is where the item stands: its phase as its state, the
// conditions derived from its records on this read, and where its decisions
// leave it.
type ItemResourceStatus struct {
	State      string                       `json:"state"`
	Conditions []gofleetresources.Condition `json:"conditions"`
	// Children names each item the item produced: a book's chapters and a
	// memo's topics.
	Children []string `json:"children,omitempty"`
	// Outcome is where the item's decisions leave it, as store.Outcomes names
	// it.
	Outcome string `json:"outcome"`
	// Side is the side that the item's newest side decision placed it on.
	Side string `json:"side,omitempty"`
	// WaitingAt names the model stage where the item waits.
	WaitingAt string `json:"waiting_at,omitempty"`
	// ReviewReason is why the item waits in review, as route.ReviewReasons
	// names it.
	ReviewReason string `json:"review_reason,omitempty"`
}

// itemResource is rec as the resource GET /api/v1/items/{key} answers, with
// children as the items it produced.
func itemResource(rec store.ItemRecords, children []store.Item) (ItemResource, error) {
	it := rec.Item
	name, err := itemName(it.Key)
	if err != nil {
		return ItemResource{}, err
	}
	created, err := stampTime(it.CreatedTS)
	if err != nil {
		return ItemResource{}, err
	}
	updated := created
	stamps := []string{it.UpdatedTS}
	for _, s := range rec.Sightings {
		stamps = append(stamps, s.LastSeenTS)
	}
	for _, o := range rec.Outputs {
		stamps = append(stamps, o.UpdatedTS)
	}
	for _, d := range rec.Decisions {
		stamps = append(stamps, d.DecidedTS)
	}
	for _, stamp := range stamps {
		at, err := stampTime(stamp)
		if err != nil {
			return ItemResource{}, err
		}
		if at.After(updated) {
			updated = at
		}
	}
	resource := ItemResource{
		SchemaVersion: gofleetresources.SchemaVersion, Kind: itemCollection.Kinds[0], Name: name,
		Metadata: ItemResourceMetadata{
			Created: created, Updated: updated, Identifiers: ItemResourceIdentifiers{IngestionItem: it.Key, Flow: it.FlowID},
		},
		Spec: ItemResourceSpec{
			Key: it.Key, MediaType: it.MediaType, Zone: it.Zone, Title: text(it.Title), URL: text(it.URL), Connectors: []string{},
		},
		Status: ItemResourceStatus{State: rec.Phase(), Conditions: []gofleetresources.Condition{itemNeedsPerson(rec)}, WaitingAt: rec.WaitingAt()},
	}
	if it.SourceTS != nil {
		if resource.Spec.SourceTS, err = stampTime(*it.SourceTS); err != nil {
			return ItemResource{}, err
		}
	}
	if it.ParentKey != nil {
		parent, err := itemName(*it.ParentKey)
		if err != nil {
			return ItemResource{}, err
		}
		resource.Metadata.Owners = []string{parent}
	}
	for _, s := range rec.Sightings {
		resource.Spec.Connectors = append(resource.Spec.Connectors, s.Connector)
	}
	for _, child := range children {
		childName, err := itemName(child.Key)
		if err != nil {
			return ItemResource{}, err
		}
		resource.Status.Children = append(resource.Status.Children, childName)
	}
	resource.Status.Outcome, _ = rec.Outcome()
	resource.Status.Side, _ = rec.Side()
	if reason, _, waits := rec.WaitsOnPerson(); waits {
		resource.Status.ReviewReason = reason
	}
	return resource, nil
}

// itemNeedsPerson is whether the item waits in review for a person to place
// it, with why as the message.
func itemNeedsPerson(rec store.ItemRecords) gofleetresources.Condition {
	if reason, since, waits := rec.WaitsOnPerson(); waits {
		return gofleetresources.Condition{
			Type: gofleetresources.ConditionTypeNeedsPerson, Status: gofleetresources.ConditionTrue,
			Reason: gofleetresources.NeedsPersonReasonItemWaitsInReview, Message: fmt.Sprintf("waits in review as %s since %s", reason, since),
		}
	}
	return gofleetresources.Condition{
		Type: gofleetresources.ConditionTypeNeedsPerson, Status: gofleetresources.ConditionFalse, Reason: gofleetresources.NeedsPersonReasonNothingAsked,
	}
}

// itemName is the name of the item under key, with the key as one encoded
// segment.
func itemName(key string) (string, error) {
	name, err := itemCollection.Name(map[string]string{"id": key})
	if err != nil {
		return "", err
	}
	return name.String(), nil
}

// stampTime reads a store stamp as a time in UTC.
func stampTime(stamp string) (time.Time, error) {
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return time.Time{}, fmt.Errorf("the stamp %q is not an RFC 3339 time: %w", stamp, err)
	}
	return at.UTC(), nil
}

// asksForResource reports whether r's Accept names gofleetresources.MediaType,
// so the route answers the resource rather than its own shape. A request naming
// no Accept, or another media type, gets the route's own shape, which every
// older client reads.
func asksForResource(r *http.Request) bool {
	for _, line := range r.Header.Values("Accept") {
		for accepted := range strings.SplitSeq(line, ",") {
			mediaType, params, err := mime.ParseMediaType(strings.TrimSpace(accepted))
			if err == nil && mediaType == gofleetresources.MediaType && params["q"] != "0" {
				return true
			}
		}
	}
	return false
}

// writeResource answers 200 with a resource, under gofleetresources.MediaType
// as its exact Content-Type, which a generated client matches to decode it.
func writeResource(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", gofleetresources.MediaType)
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(body)
}
