package store_test

import (
	"slices"
	"testing"

	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/store/storetest"
)

// An outsider's text can carry NUL, as a PDF's padded outline titles did, and
// Postgres refuses it in text and in jsonb. The write keeps the rest.
func TestAWriteKeepsOutsiderTextLessEachNUL(t *testing.T) {
	ctx := t.Context()
	st := storetest.Open(t)
	key, title := "https://example.com/padded.pdf", "Chapter 1\x00\x00"
	err := st.Update(ctx, func(tx *store.Tx) error {
		if err := tx.PutItem(ctx, store.Item{Key: key, MediaType: "application/pdf", Zone: store.Outside, Title: &title}); err != nil {
			return err
		}
		if err := tx.PutSighting(ctx, store.Sighting{
			ItemKey: key, Connector: "feeds", Zone: store.Outside, ExternalKey: "entry-1", Tags: []string{"pdf\x00", `\u0000`},
		}); err != nil {
			return err
		}
		return tx.PutOutputWithUnits(ctx, store.Output{
			ItemKey: key, Stage: store.StageParse,
			StageRun: store.StageRun{Producer: "pdf-text", ProducerVersion: "1", State: store.OutputDone},
		}, []store.Unit{{N: 1, Text: "page\x00one"}})
	})
	if err != nil {
		t.Fatal(err)
	}
	records, err := st.Item(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if got := *records.Item.Title; got != "Chapter 1" {
		t.Errorf("title = %q", got)
	}
	if got := records.Sightings[0].Tags; !slices.Equal(got, []string{"pdf", `\u0000`}) {
		t.Errorf("tags = %q, so a tag that spells the escape in its text loses it too", got)
	}
	parse, err := st.Parse(ctx, key, store.ParsePick{})
	if err != nil {
		t.Fatal(err)
	}
	if got := parse.Units[0].Text; got != "pageone" {
		t.Errorf("unit text = %q", got)
	}
}
