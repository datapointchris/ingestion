package cmd

import (
	"encoding/json"
	"fmt"

	"github.com/datapointchris/goclikit"
	"github.com/spf13/cobra"

	"github.com/datapointchris/ingestion/handover"
	"github.com/datapointchris/ingestion/server"
)

var handOverCmd = &cobra.Command{
	Use:   "hand-over",
	Short: "Hand finished items over to the content library",
}

var handOverSendCmd = &cobra.Command{
	Use:   "send",
	Short: "Queue the hand-over of each finished item that was never handed over",
	Long: "Queues the first hand-over of each item that is placed, archived or dropped\n" +
		"and was never handed over, in key order. A book's chapter is never handed\n" +
		"over, because its book's text goes whole. A worker whose [hand-over] table\n" +
		"names the content library sends each one: the item's original first where\n" +
		"it lives in no home, then the item with its reading parse's text, its\n" +
		"critiques, its note, its outcome and the list it goes on.\n" +
		"\n" +
		"The service hands an item over in the write that finishes it, and again\n" +
		"whenever what it sends changes. An item that finished before the service\n" +
		"held the stage waits for this. --settled names those items, and is required.\n" +
		"\n" +
		"Each run sends one Idempotency-Key, and its retries send the same, so the\n" +
		"service queues each batch once.",
	Example: "  # the first ten past items, to read them in the library before the rest\n" +
		"  ingestion hand-over send --settled --limit 10\n" +
		"\n" +
		"  # every past item\n" +
		"  ingestion hand-over send --settled",
	Args: cobra.NoArgs,
	RunE: runHandOverSend,
}

func init() {
	goclikit.AsNamespace(handOverCmd)
	handOverSendCmd.Flags().Bool("settled", false, "Queue the items that finished before (required)")
	handOverSendCmd.Flags().Int("limit", 0, "Queue at most this many items, and every one where 0")
	handOverSendCmd.Flags().Bool("json", false, "Print the service's answer as JSON")
	handOverSendCmd.Flags().String("api", "", "Call this server rather than the config file's api")
	addConfigFlag(handOverSendCmd)
	handOverCmd.AddCommand(handOverSendCmd)
	rootCmd.AddCommand(handOverCmd)
}

func runHandOverSend(cmd *cobra.Command, _ []string) error {
	settled, _ := cmd.Flags().GetBool("settled")
	limit, _ := cmd.Flags().GetInt("limit")
	asJSON, _ := cmd.Flags().GetBool("json")
	api, _ := cmd.Flags().GetString("api")
	switch {
	case !settled:
		return fmt.Errorf("%w: --settled queues the items that finished before, and an item that finishes later is queued as it finishes", goclikit.ErrUsage)
	case limit < 0:
		return fmt.Errorf("%w: --limit is 0 for every item, or how many to queue, not %d", goclikit.ErrUsage, limit)
	}
	body, err := json.Marshal(handover.SendRequest{Settled: true, Limit: limit})
	if err != nil {
		return err
	}
	var answer handover.SendAnswer
	raw, err := sendJSON(cmd.Context(), configPath(cmd), api, server.RouteHandOvers, server.RouteHandOvers.Target(), body, &answer)
	if err != nil {
		return err
	}
	w := cmd.OutOrStdout()
	if asJSON {
		_, err := w.Write(raw)
		return err
	}
	_, err = printStripped(w, "Queued the hand-over of %d items.\n", answer.Queued)
	return err
}
