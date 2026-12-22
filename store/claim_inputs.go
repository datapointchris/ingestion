package store

import "context"

// claimInput loads one input that a task of its stage carries into leased. It
// leaves the input nil where the task names no subject to read it from, or the
// store holds none.
type claimInput func(ctx context.Context, tx *Tx, leased *Leased) error

// claimInputs is each stage whose task carries an input of its own, beside the
// loaders of those inputs, which a claim runs in order. A claim loads the item,
// the outputs at a model stage and the quoted parse before any of them runs. A
// reader of a leased task reads the inputs it holds, and asks no stage's name.
var claimInputs = map[string][]claimInput{
	StageScanJudge:           {loadJudgedScan},
	StageNote:                {loadReadLens},
	StageModelRead:           {loadReadLens, loadReadNote},
	StageChapterDescriptions: {loadChapterOutlines},
	StageDeliver:             {loadDelivery},
	StageDeliverDescription:  {loadDelivery, loadDescribedDelivery},
	StagePoll:                {loadPollCursor},
	StageDelete:              {loadDeletedSighting},
	StagePromptProposal:      {loadDraftedProposal},
}

// loadJudgedScan loads the newest done scan of the parse that the claim
// already loaded.
func loadJudgedScan(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.Parse == nil {
		return nil
	}
	scans, err := readInto[Output](ctx, tx.tx, table("outputs"), `item_key = ? AND stage = ? AND state = ?
		AND input_producer = ? AND input_version = ? ORDER BY created_ts, rowid`,
		*leased.ItemKey, StageScan, OutputDone, leased.Parse.Producer, leased.Parse.ProducerVersion)
	if err != nil {
		return err
	}
	if len(scans) > 0 {
		leased.Scan = &scans[len(scans)-1]
	}
	return nil
}

// loadReadLens loads the lens of the item's newest read decision.
func loadReadLens(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.ItemKey == nil {
		return nil
	}
	read, ok, err := tx.NewestDecision(ctx, *leased.ItemKey, GateRead)
	if err != nil || !ok {
		return err
	}
	leased.Lens = read.Lens
	return nil
}

// loadReadNote loads the item's newest read decision, whose note the read
// answers, and the newest done draft of that note.
func loadReadNote(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.ItemKey == nil {
		return nil
	}
	read, ok, err := tx.NewestDecision(ctx, *leased.ItemKey, GateRead)
	if err != nil {
		return err
	}
	if ok {
		leased.Read = &read
	}
	drafts, err := readInto[Output](ctx, tx.tx, table("outputs"), `item_key = ? AND stage = ?`, *leased.ItemKey, StageNote)
	if err != nil {
		return err
	}
	leased.Draft = NewestDone(drafts, StageNote)
	return nil
}

// loadChapterOutlines loads each chapter of the item's book.
func loadChapterOutlines(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.ItemKey == nil {
		return nil
	}
	var err error
	leased.Chapters, err = tx.ChapterOutlines(ctx, *leased.ItemKey)
	return err
}

// loadDelivery loads the item's delivery to the task's destination.
func loadDelivery(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.ItemKey == nil || leased.Destination == nil {
		return nil
	}
	d, ok, err := tx.Delivery(ctx, *leased.ItemKey, *leased.Destination)
	if err != nil {
		return err
	}
	if ok {
		leased.Delivery = &d
	}
	return nil
}

// loadDescribedDelivery marks the delivery that the claim already loaded as
// the one whose description the task writes.
func loadDescribedDelivery(_ context.Context, _ *Tx, leased *Leased) error {
	leased.Described = leased.Delivery
	return nil
}

// loadPollCursor loads the cursor of the connector that the task polls.
func loadPollCursor(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.Connector == nil {
		return nil
	}
	cur, ok, err := tx.Cursor(ctx, *leased.Connector)
	if err != nil {
		return err
	}
	if ok {
		leased.Cursor = &cur
	}
	return nil
}

// loadDeletedSighting loads the sighting whose source the task removes the
// item from.
func loadDeletedSighting(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.ItemKey == nil || leased.SightingConnector == nil {
		return nil
	}
	s, ok, err := tx.Sighting(ctx, *leased.ItemKey, *leased.SightingConnector)
	if err != nil {
		return err
	}
	if ok {
		leased.Sighting = &s
	}
	return nil
}

// loadDraftedProposal loads the prompt proposal that the task drafts.
func loadDraftedProposal(ctx context.Context, tx *Tx, leased *Leased) error {
	if leased.ProposalID == nil {
		return nil
	}
	p, ok, err := tx.PromptProposal(ctx, *leased.ProposalID)
	if err != nil {
		return err
	}
	if ok {
		leased.Proposal = &p
	}
	return nil
}
