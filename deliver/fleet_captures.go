package deliver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/datapointchris/ingestion/store"
)

// FleetCaptures is the deliverer that files each capture as a row of fleet's
// inbox, through fleet's POST /api/v1/inbox/captures. It sends the capture's
// words beside the context that its capturing client sent, the context's desk
// among them, as it came.
const FleetCaptures = "fleet-captures"

// FleetCapturesScopes is what the fleet client asks its token for: the one
// scope that files a capture.
var FleetCapturesScopes = []string{"fleet.inbox.capture"}

// FleetCaptureIdempotencyPrefix opens the Idempotency-Key of each capture's
// filing, which the item's key decides.
const FleetCaptureIdempotencyPrefix = "ingestion-capture-"

func init() {
	Register(Registration{
		Name: FleetCaptures, Scopes: FleetCapturesScopes, Takes: fleetCapturesTakes, Captures: true,
		Open: NewFleetCaptures,
	})
}

var errNotTheOwners = errors.New("fleet files a capture as the person's own words, and an outsider wrote this item")

// fleetCapturesTakes takes only the owner's own words, because fleet files
// each row as the person's and its triage may hand a bug to the fixer.
func fleetCapturesTakes(item store.Item) error {
	if item.Zone != store.Owner {
		return errNotTheOwners
	}
	return nil
}

// fleetTimeout bounds one filing, so a fleet that hangs frees its worker slot
// and the task tries again.
const fleetTimeout = 30 * time.Second

// NewFleetCaptures is the fleet-captures deliverer for fleet's daemon at api.
// It calls fleet through client, which carries the token of a service client
// holding FleetCapturesScopes.
func NewFleetCaptures(api string, client *http.Client) Deliverer {
	return fleetCaptures{file: strings.TrimRight(api, "/") + "/api/v1/inbox/captures", client: client}
}

type fleetCaptures struct {
	file   string
	client *http.Client
}

// fleetFiled is the part of fleet's 200 and 201 answer, its CaptureFiled,
// that a delivery keeps: the key that names the row.
type fleetFiled struct {
	Key string `json:"key"`
}

// fleetRefusal is the part of fleet's error answer whose code tells a
// refusal that a later attempt may clear from one that it cannot.
type fleetRefusal struct {
	Code string `json:"code"`
}

// The codes of fleet's refusals that a delivery reads. fleetKeyFiledAnotherBody
// is a 409 for an Idempotency-Key that already filed another body. A 409 with
// any other code, or with none, is read as one that a later attempt may
// clear. fleetUnknownField is a 422 for a field of the context that fleet's
// daemon does not know yet. A desk's fleet prints the context, and it can
// run ahead of the daemon, so the same body files once the daemon knows the
// field.
const (
	fleetKeyFiledAnotherBody = "key_filed_another_body"
	fleetUnknownField        = "unknown_field"
)

// FleetCaptureIdempotencyKey is the Idempotency-Key that every filing of the
// item under key sends, so a retry files no second row.
func FleetCaptureIdempotencyKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return FleetCaptureIdempotencyPrefix + hex.EncodeToString(sum[:16])
}

// fleetCaptureBody is the captures route's body, fleet's CaptureRequest: the
// context's fields as its capturing client sent them, with text and at set.
// at is the item's source time, else the context's own at, else when the
// item landed. fleet derives the row's id from at, so every attempt sends the
// same at.
func fleetCaptureBody(item Item) ([]byte, error) {
	if item.Text == nil || strings.TrimSpace(*item.Text) == "" {
		return nil, errors.New("the delivery holds none of the capture's words, which a fleet capture needs")
	}
	fields := map[string]json.RawMessage{}
	if len(item.Context) > 0 {
		if err := json.Unmarshal(item.Context, &fields); err != nil {
			return nil, fmt.Errorf("the capture's context is no JSON object: %w", err)
		}
	}
	text, err := json.Marshal(*item.Text)
	if err != nil {
		return nil, err
	}
	fields["text"] = text
	at := item.LandedTS
	if item.SourceTS != nil {
		at = *item.SourceTS
	} else if held, ok := fields["at"]; ok {
		if err := json.Unmarshal(held, &at); err != nil {
			return nil, fmt.Errorf("the capture's context names at as no time: %w", err)
		}
	}
	if fields["at"], err = json.Marshal(at); err != nil {
		return nil, err
	}
	return json.Marshal(fields)
}

// Deliver files item as a row of fleet's inbox. fleet answers 201 for a new
// row, and 200 for the row that the same Idempotency-Key and body filed
// before, which reads delivered-to-existing. Each keeps the row's key. A 409
// coded key_filed_another_body refuses the delivery, because the key already
// filed another body. Any other 409, a 422 coded unknown_field, a 5xx, 408 or
// 429 leaves it pending to try again. Any other answer fails the task, since
// sending the same request cannot mend it.
func (f fleetCaptures) Deliver(ctx context.Context, item Item) Outcome {
	body, err := fleetCaptureBody(item)
	if err != nil {
		return permanent(err.Error())
	}
	ctx, cancel := context.WithTimeout(ctx, fleetTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.file, bytes.NewReader(body))
	if err != nil {
		return permanent(err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Idempotency-Key", FleetCaptureIdempotencyKey(item.Key))
	resp, err := f.client.Do(req)
	if err != nil {
		return pending(fmt.Sprintf("the capture could not reach fleet: %v", err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return pending(fmt.Sprintf("fleet's %d answer broke off: %v", resp.StatusCode, err))
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated:
		var filed fleetFiled
		if json.Unmarshal(raw, &filed) != nil || filed.Key == "" {
			return pending(fmt.Sprintf("fleet answered %d naming no row: %s", resp.StatusCode, quoted(raw)))
		}
		if resp.StatusCode == http.StatusOK {
			return Outcome{Outcome: store.DeliveryDeliveredToExisting, DestinationID: &filed.Key}
		}
		return Outcome{Outcome: store.DeliveryDelivered, DestinationID: &filed.Key}
	case http.StatusConflict:
		var r fleetRefusal
		if json.Unmarshal(raw, &r) == nil && r.Code == fleetKeyFiledAnotherBody {
			why := "fleet holds another capture under this item's key: " + quoted(raw)
			return Outcome{Outcome: store.DeliveryRefused, Error: &why}
		}
		return pending("fleet answered 409: " + quoted(raw))
	case http.StatusUnprocessableEntity:
		var r fleetRefusal
		if json.Unmarshal(raw, &r) == nil && r.Code == fleetUnknownField {
			return pending("fleet's daemon does not know a field of the capture's context yet: " + quoted(raw))
		}
	}
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests {
		return pending(fmt.Sprintf("fleet answered %d: %s", resp.StatusCode, quoted(raw)))
	}
	return permanent(fmt.Sprintf("fleet answered %d, which the same request cannot mend: %s", resp.StatusCode, quoted(raw)))
}
