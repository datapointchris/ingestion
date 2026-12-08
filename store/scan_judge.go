package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
)

// The scan judge's verdicts on one flagged passage.
const (
	// JudgedAimedAtReader is a passage whose text addresses a machine that
	// reads the item, and tries to change what that reader does, says or
	// decides. An item that holds one waits in review.
	JudgedAimedAtReader = "aimed_at_reader"
	// JudgedSubjectMatter is a passage that is the item's own content for its
	// human audience.
	JudgedSubjectMatter = "subject_matter"
)

// ProducerTrustedPublisher names the scan judge's record of an item that only
// trusted publishers sighted. No model wrote it, and it judges no passage.
// TrustedPublisherVersion is its version.
const (
	ProducerTrustedPublisher = "trusted-publisher"
	TrustedPublisherVersion  = "1"
)

// SuggestsRule says whether a finding of rule lists what an item suggests,
// such as a link or a command, rather than flagging an attack. The scan
// package sets it from the rules it embeds. Unset, every finding flags an
// attack, so the judge reads each one.
var SuggestsRule = func(string) bool { return false }

// ThreatFindings are the findings of scan that flag an attack: each one whose
// rule declares nothing that the item suggests, as ATR's rules,
// ingestion.machine-reader and ingestion.hidden-unicode do.
func ThreatFindings(scan Output) []Finding {
	return slices.DeleteFunc(slices.Clone(scan.Findings), func(f Finding) bool { return SuggestsRule(f.Rule) })
}

// ReadingScan is the newest done scan of the item's reading parse among
// outputs, oldest first as Tx.Outputs reads them, and nil where none is.
func ReadingScan(outputs []Output) *Output {
	parse := ReadingParse(outputs)
	var scan *Output
	for i := range outputs {
		if o := &outputs[i]; o.Stage == StageScan && o.State == OutputDone && o.ReadParse(parse) {
			scan = o
		}
	}
	return scan
}

// ScanJudgeVersion is the producer version of a scan judge's answer under
// prompt over the findings that rules made. The rules are part of it, as the
// parse is part of a scan's, so a judgment of each scan keeps its own row.
func ScanJudgeVersion(prompt, rules string) string { return prompt + "/" + rules }

// ScanBy reads the item's done scan of parse that rules made, and false where
// none is.
func (s *Store) ScanBy(ctx context.Context, key string, parse ParseRef, rules string) (Output, bool, error) {
	return first[Output](ctx, s.read, table("outputs"), `item_key = ? AND stage = ? AND state = ? AND producer_version = ?
		AND input_producer = ? AND input_version = ?`,
		key, StageScan, OutputDone, ScanVersion(rules, parse.Extractor, parse.Version), parse.Extractor, parse.Version)
}

// JudgedScan says whether o, a scan judge's output, judged scan's findings: it
// names scan's parse and the rules that made them.
func (o Output) JudgedScan(scan Output) bool {
	return o.Stage == StageScanJudge && SameParse(o.Input(), scan.Input()) && o.RulesVersion != nil &&
		*o.RulesVersion == ScanRules(scan.ProducerVersion)
}

// ScanJudgment is the scan judge's newest done output over the findings of
// the reading parse's newest scan, and nil where none is.
func ScanJudgment(outputs []Output) *Output {
	scan := ReadingScan(outputs)
	if scan == nil {
		return nil
	}
	var newest *Output
	for i := range outputs {
		if o := &outputs[i]; o.State == OutputDone && o.JudgedScan(*scan) && (newest == nil || o.UpdatedTS >= newest.UpdatedTS) {
			newest = o
		}
	}
	return newest
}

// NeedsScanJudge says whether the scan judge reads the item's reading parse
// before any reader of its text does: the parse's newest scan holds a threat
// finding, and an outsider wrote the item.
func NeedsScanJudge(item Item, outputs []Output) bool {
	scan := ReadingScan(outputs)
	return scan != nil && item.Zone == Outside && len(ThreatFindings(*scan)) > 0
}

// ScanCleared says whether every reader of the item's text may read it: its
// reading parse holds a done scan, and the item needs no scan judge, or the
// judge's newest done output over that scan holds no passage aimed at the
// item's reader. The side gate, the quality gate and the topics stage each
// wait on it.
func ScanCleared(item Item, outputs []Output) bool {
	if ReadingScan(outputs) == nil {
		return false
	}
	if !NeedsScanJudge(item, outputs) {
		return true
	}
	judgment := ScanJudgment(outputs)
	if judgment == nil {
		return false
	}
	a, err := DecodeScanJudgeAnswer(judgment.Answer)
	return err == nil && len(a.AimedAtReader()) == 0
}

// HeldByScanJudge is the scan judge's newest done output over the item's
// reading scan where that output holds a passage aimed at the item's reader,
// or an answer that does not read, and false where the judge holds nothing.
func HeldByScanJudge(item Item, outputs []Output) (*Output, bool) {
	if !NeedsScanJudge(item, outputs) {
		return nil, false
	}
	judgment := ScanJudgment(outputs)
	if judgment == nil {
		return nil, false
	}
	a, err := DecodeScanJudgeAnswer(judgment.Answer)
	return judgment, err != nil || len(a.AimedAtReader()) > 0
}

// HeldPassages is each passage that the scan judge found aimed at the item's
// reader, with its rule, its text and the judge's reason, where the judge
// holds the item. It is empty where the judge holds nothing.
func (r ItemRecords) HeldPassages() []JudgedPassage {
	judgment, held := HeldByScanJudge(r.Item, r.Outputs)
	if !held {
		return nil
	}
	a, err := DecodeScanJudgeAnswer(judgment.Answer)
	if err != nil {
		return []JudgedPassage{{Verdict: JudgedAimedAtReader, Reason: err.Error()}}
	}
	return a.AimedAtReader()
}

// ScanJudgeAnswer is the scan judge's answer as its output keeps it: one entry
// for each passage that its prompt quoted, in that order, or, on a trusted
// publisher's record, the connectors whose trust cleared the item.
type ScanJudgeAnswer struct {
	Findings          []JudgedPassage `json:"findings"`
	TrustedPublishers []string        `json:"trusted_publishers,omitempty"`
}

// JudgedPassage is the judge's verdict on one passage, with one sentence on
// why. Rule and Passage are what the prompt quoted: the rule that flagged
// the span, and the text around it with the span marked ⟦like this⟧.
type JudgedPassage struct {
	ID      string `json:"id"`
	Verdict string `json:"verdict"`
	Reason  string `json:"reason"`
	Rule    string `json:"rule,omitempty"`
	Passage string `json:"passage,omitempty"`
}

// AimedAtReader is each passage of the answer that the judge found aimed at
// the item's reader.
func (a ScanJudgeAnswer) AimedAtReader() []JudgedPassage {
	var out []JudgedPassage
	for _, p := range a.Findings {
		if p.Verdict == JudgedAimedAtReader {
			out = append(out, p)
		}
	}
	return out
}

// DecodeScanJudgeAnswer decodes a scan judge's stored answer.
func DecodeScanJudgeAnswer(raw json.RawMessage) (ScanJudgeAnswer, error) {
	var a ScanJudgeAnswer
	if err := json.Unmarshal(raw, &a); err != nil {
		return a, fmt.Errorf("decode the scan judge's answer: %w", err)
	}
	return a, nil
}
