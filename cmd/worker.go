package cmd

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/datapointchris/goclikit"
	"github.com/datapointchris/goclilogin"
	"github.com/spf13/cobra"
	"golang.org/x/oauth2"

	"github.com/datapointchris/ingestion/chapterdescriptions"
	"github.com/datapointchris/ingestion/comments"
	"github.com/datapointchris/ingestion/connectors"
	"github.com/datapointchris/ingestion/contents"
	"github.com/datapointchris/ingestion/critique"
	"github.com/datapointchris/ingestion/deliver"
	"github.com/datapointchris/ingestion/extract"
	"github.com/datapointchris/ingestion/handover"
	"github.com/datapointchris/ingestion/kindsrefresh"
	"github.com/datapointchris/ingestion/lens"
	"github.com/datapointchris/ingestion/modelport"
	"github.com/datapointchris/ingestion/modelread"
	"github.com/datapointchris/ingestion/note"
	"github.com/datapointchris/ingestion/promptproposal"
	"github.com/datapointchris/ingestion/publicweb"
	"github.com/datapointchris/ingestion/qualitygate"
	"github.com/datapointchris/ingestion/scan"
	"github.com/datapointchris/ingestion/scanjudge"
	"github.com/datapointchris/ingestion/sections"
	"github.com/datapointchris/ingestion/sources"
	"github.com/datapointchris/ingestion/store"
	"github.com/datapointchris/ingestion/topics"
	"github.com/datapointchris/ingestion/worker"
)

const (
	defaultSlots = 3
	defaultLease = 5 * time.Minute
	defaultPoll  = 5 * time.Second
)

// workerHandlers lists the stage handlers for a worker to run. Each of
// extractors' runs where its program is installed. The structure's runs where pdf-structure is
// installed, and the scan's where scanner is set. Each model stage's runs
// where port is open, and the comments stage's only where opened also reads a
// source's comments. Each of deliverers runs by its name, with its write of a
// chapter's description where it registers one. Each handler of opened, which
// openSources answers, runs too. The model stages that quote a lens's context
// read it through contexts. A stage whose work runs in a worker adds its
// handler here.
func workerHandlers(client *worker.Client, extractors *extract.Registry, deliverers map[string]deliver.Deliverer, opened openedSources,
	port modelport.Port, scanner *scan.Scanner, contexts lens.Readers, log *slog.Logger,
) []worker.Handler {
	handlers := extractors.Handlers(client, publicweb.NewReader(publicweb.Client()), log)
	if structure := sections.NewHandler(sections.Program, client, log); structure != nil {
		handlers = append(handlers, structure)
	}
	if scanner != nil {
		handlers = append(handlers, scan.NewHandler(scanner, client, log))
	}
	if port != nil {
		handlers = append(handlers,
			contents.NewHandler(port, client, log),
			topics.NewHandler(port, client, log),
			scanjudge.NewHandler(port, client, scan.RuleTitles(scan.RulesDir), log),
			qualitygate.NewHandler(port, client, contexts, log), qualitygate.NewArmHandler(port, client, contexts, log),
			note.NewHandler(port, client, contexts, log),
			modelread.NewHandler(port, client, contexts, log),
			critique.NewHandler(port, client, contexts, log),
			promptproposal.NewHandler(port, log),
			chapterdescriptions.NewHandler(port, client, log))
	}
	if reader, ok := port.(modelport.KindTemplateReader); ok {
		handlers = append(handlers, kindsrefresh.Handler(reader, log))
	}
	if port != nil && len(opened.comments) > 0 {
		handlers = append(handlers, comments.NewHandler(port, opened.comments, log))
	}
	for _, name := range slices.Sorted(maps.Keys(deliverers)) {
		handlers = append(handlers, deliver.Handler(name, deliverers[name]))
		if describer, ok := deliverers[name].(deliver.Describer); ok && connectors.Describes(name) {
			handlers = append(handlers, deliver.DescriptionHandler(name, describer))
		}
	}
	return append(handlers, opened.handlers...)
}

// openedSources is what openSources opens: the handler of each stage that
// each opened source serves, and the reader of comments of each that reads
// them, by its media type.
type openedSources struct {
	handlers []worker.Handler
	comments comments.Readers
}

// openSources opens one client for each registered source, as its Reach
// says, and answers the handler of each stage the source serves through it,
// and its reader of comments. issuer is the file's, which a table takes where
// it names none. A poll keeps the bytes that its arrivals carry through
// blobs. Where a source needs a [source.<name>] table and cfg holds none, or
// its table cannot open, the source is logged and left out. So the worker's
// other stages run on, and the source's tasks wait queued for a worker that
// opens it.
func openSources(ctx context.Context, cfg fileConfig, issuer string, blobs worker.BlobWriter, log *slog.Logger) openedSources {
	out := openedSources{comments: comments.Readers{}}
	for _, name := range sources.Names() {
		r, _ := sources.Lookup(name)
		claimsNone := "so the worker claims no " + strings.Join(r.Capabilities(), " or ") + " task"
		table, ok := cfg.Sources[name]
		if !ok && r.Reach != sources.ReachPublicWeb {
			log.Warn("the config holds no [source."+name+"] table, "+claimsNone, "source", name)
			continue
		}
		client, err := sourceHTTPClient(ctx, name, r, table, issuer)
		if err != nil {
			log.Error("[source."+name+"] cannot open, "+claimsNone, "error", err)
			continue
		}
		out.handlers = append(out.handlers, r.Handlers(table.API, client, blobs, log)...)
		if r.Comments != nil {
			out.comments[r.Comments.MediaType] = r.Comments.Open(table.API, client)
		}
	}
	return out
}

// sourceHTTPClient is the client that r's Reach opens from its
// [source.<name>] table: a service client with r's scopes, the client that
// r's Login opens as the table's login with the password in
// sourcePasswordEnv, or the public web's client, which takes an empty table
// or none.
func sourceHTTPClient(ctx context.Context, name string, r sources.Registration, table sourceTable, issuer string) (*http.Client, error) {
	switch r.Reach {
	case sources.ReachPublicWeb:
		if !reflect.ValueOf(table).IsZero() {
			return nil, fmt.Errorf("it names a way to reach %s, which reads the public web alone and takes none", name)
		}
		return publicweb.Client(), nil
	case sources.ReachServiceClient:
		if table.Login != "" {
			return nil, fmt.Errorf("it names login %s, and %s signs in as a service client", table.Login, name)
		}
		return serviceHTTPClient(ctx, table.serviceClient, sourceSecretEnv(name), issuer, r.Scopes)
	case sources.ReachPersonLogin:
	default:
		return nil, fmt.Errorf("%s names a reach that this worker does not open", name)
	}
	switch {
	case table.API == "":
		return nil, errors.New("it names no api")
	case table.ClientID != "" || len(table.TokenCommand) > 0:
		return nil, fmt.Errorf("%s signs in as a person, so the table names login rather than client_id or token_command", name)
	case table.Login == "":
		return nil, fmt.Errorf("%s signs in as a person, so the table names the login", name)
	}
	password := os.Getenv(sourcePasswordEnv(name))
	if password == "" {
		return nil, fmt.Errorf("it names login %s, so set %s to its password", table.Login, sourcePasswordEnv(name))
	}
	return r.Login(table.API, table.Login, password), nil
}

// sourcesHelp lists each registered source: its name and the variable that
// holds its client's secret or its login's password on one line, and its
// client's scopes below, then each deliverer that writes through it. A source
// that reads the public web alone takes one line saying so.
func sourcesHelp() string {
	var b strings.Builder
	for _, name := range sources.Names() {
		r, _ := sources.Lookup(name)
		pad := strings.Repeat(" ", len(name))
		switch r.Reach {
		case sources.ReachPublicWeb:
			fmt.Fprintf(&b, "  %s  reads the public web, so it takes no table and no secret\n", name)
		case sources.ReachPersonLogin:
			fmt.Fprintf(&b, "  %s  %s\n  %s  signs in as the table's login\n", name, sourcePasswordEnv(name), pad)
		case sources.ReachServiceClient:
			indent := "  " + pad + "  "
			fmt.Fprintf(&b, "  %s  %s\n%s\n", name, sourceSecretEnv(name), wrapHelp(indent, indent, r.Scopes))
		default:
			fmt.Fprintf(&b, "  %s  names a reach that this worker does not open\n", name)
		}
		for _, d := range r.Deliverers {
			fmt.Fprintf(&b, "  %s  deliverer %s\n", pad, d.Name)
		}
	}
	return b.String()
}

// openLensReaders opens the context reader that each [lens.<name>.context]
// table in cfg names, by the lens's name, and reads it once, so the start log
// says whether it reads. issuer is the file's, which a table takes where it
// names none. A table that names no reader this build registers, or that
// cannot open, is logged and left out, so the stages under that lens run
// without its context, as they do where no table names one. Each lens with a
// note prompt and no reader is logged too.
func openLensReaders(ctx context.Context, cfg fileConfig, issuer string, log *slog.Logger) lens.Readers {
	out := lens.Readers{}
	for _, name := range slices.Sorted(maps.Keys(cfg.Lens)) {
		table := cfg.Lens[name].Context
		withoutIt := "so the note and the model read under the " + name + " lens run without its context"
		r, ok := lens.Lookup(table.Reader)
		if !ok {
			log.Error("[lens."+name+".context] names no context reader this build registers, "+withoutIt,
				"reader", table.Reader, "registered", strings.Join(lens.Names(), ", "))
			continue
		}
		client, err := serviceHTTPClient(ctx, table.serviceClient, lensSecretEnv(name), issuer, r.Scopes)
		if err != nil {
			log.Error("[lens."+name+".context] cannot open, "+withoutIt, "reader", table.Reader, "error", err)
			continue
		}
		out[name] = r.Open(table.API, client)
		log.Info("the lens's context reader opened", "lens", name, "reader", table.Reader, "api", table.API)
		if text := out.Text(ctx, name, log); text != "" {
			log.Info("the lens's context reader read the owner's current work", "lens", name, "runes", len([]rune(text)))
		}
	}
	for _, name := range store.Lenses(store.StageNote) {
		if _, ok := out[name]; !ok {
			log.Info("no [lens."+name+".context] table opens a reader, so the note and the model read under the "+name+
				" lens run without the owner's current work", "lens", name)
		}
	}
	return out
}

// logModels logs that each model stage asks its run for the model and effort
// that its kind's library row or definition names, naming each kind.
func logModels(log *slog.Logger) {
	log.Info("each model stage asks its run for the model at the effort that its kind's library row names",
		"kinds", strings.Join(store.RegisteredKinds(), ", "))
}

// openModelPort opens the adapter that cfg's [model] table names. With none
// named, or one that cannot open, it logs why and answers nil, so the worker
// claims no model stage's task and its other stages run on. items show then
// names the setting that a waiting item lacks.
func openModelPort(ctx context.Context, cfg modelConfig, issuer string, log *slog.Logger) modelport.Port {
	var port modelport.Port
	var err error
	switch cfg.Adapter {
	case "":
		log.Warn("the config names no [model] adapter, so the worker claims no model stage's task", "stages", store.ModelStages())
		return nil
	case modelport.AdapterQueue:
		var client *http.Client
		if client, err = serviceHTTPClient(ctx, cfg.Queue, modelSecretEnv, issuer, modelport.QueueScopes); err == nil {
			port = modelport.NewQueue(cfg.Queue.API, client)
		}
	case modelport.AdapterClaudeCLI:
		port, err = modelport.NewClaudeCLI(cfg.ClaudeCLI.Command, cfg.ClaudeCLI.LibraryDir)
	default:
		err = fmt.Errorf("adapter %q is none of %s", cfg.Adapter, strings.Join(modelport.Adapters, ", "))
	}
	if err != nil {
		log.Error("[model] cannot open, so the worker claims no model stage's task", "stages", store.ModelStages(),
			"adapter", cfg.Adapter, "error", err)
		return nil
	}
	return port
}

// openDeliverers opens the deliverer that each [deliver.<name>] table in cfg
// names, by that name. issuer is the file's, which a table takes where it
// names none. A table that names no deliverer this build registers, or that
// cannot open, is logged and left out, so the worker's other stages run on.
// A worker claims no task of a deliverer that it leaves out, and items show
// names the capability of each delivery that no worker claims.
func openDeliverers(ctx context.Context, cfg fileConfig, issuer string, log *slog.Logger) map[string]deliver.Deliverer {
	out := map[string]deliver.Deliverer{}
	for _, name := range slices.Sorted(maps.Keys(cfg.Deliver)) {
		table := cfg.Deliver[name]
		r, ok := deliver.Lookup(name)
		if !ok {
			log.Error("[deliver."+name+"] names no deliverer this build registers, so the worker opens none for it",
				"registered", strings.Join(deliver.Names(), ", "))
			continue
		}
		client, err := serviceHTTPClient(ctx, table.serviceClient, deliverSecretEnv(name), issuer, r.Scopes)
		if err != nil {
			log.Error("[deliver."+name+"] cannot open, so the worker claims no "+store.DeliverCapability(name)+" task", "error", err)
			continue
		}
		out[name] = r.Open(table.API, client)
	}
	return out
}

// serviceHTTPClient is the HTTP client that carries the token of the service
// client that table names: the token its token_command prints, or a
// client-credentials token for its client_id, whose secret is in the
// variable secretEnv. Each request sends the trace and baggage that its
// context carries, so a call made in an item's flow names the item's trace
// and key. Its token requests go through a client of their own, which sends
// neither.
func serviceHTTPClient(ctx context.Context, table serviceClient, secretEnv, issuer string, scopes []string) (*http.Client, error) {
	if table.API == "" {
		return nil, errors.New("it names no api")
	}
	var source oauth2.TokenSource
	var err error
	switch {
	case len(table.TokenCommand) > 0 && table.ClientID != "":
		return nil, errors.New("it names both token_command and client_id, and a client authenticates one way")
	case len(table.TokenCommand) > 0:
		source, err = goclilogin.CommandTokenSource(ctx, table.TokenCommand)
	case table.ClientID != "":
		secret := os.Getenv(secretEnv)
		if secret == "" {
			return nil, fmt.Errorf("it names client %s, so set %s to its secret", table.ClientID, secretEnv)
		}
		if table.Issuer != "" {
			issuer = table.Issuer
		}
		source, err = goclilogin.ClientCredentialsTokenSource(ctx,
			goclilogin.ServiceClient{Issuer: issuer, ClientID: table.ClientID, Scopes: scopes}, secret)
	default:
		return nil, errors.New("it names neither client_id nor token_command")
	}
	if err != nil {
		return nil, err
	}
	client := oauth2.NewClient(ctx, source)
	client.Transport = goclikit.TraceForwardingTransport(client.Transport)
	return client, nil
}

var workerCmd = &cobra.Command{
	Use:   "worker",
	Short: "Run a worker that leases tasks from the service",
	Example: "  # a worker, as a service client\n" +
		"  INGESTION_CLIENT_SECRET=... ingestion worker run \\\n" +
		"    --config /etc/ingestion/config.toml",
}

var workerRunCmd = &cobra.Command{
	Use:   "run",
	Short: "Lease tasks by capability from the service and run them",
	Long: "worker run leases tasks from the service whose capability one of its handlers\n" +
		"holds, runs each, extends the lease while it runs, and reports how it ended. It\n" +
		"holds no store, and reads and writes only through the service's API.\n" +
		"\n" +
		"It authenticates with the token the file's token_command prints, or else as\n" +
		"the service client the file's client_id names, with that client's secret in\n" +
		"INGESTION_CLIENT_SECRET or the file that client_secret_file names. It calls\n" +
		"the file's api, and reads its [worker] table:\n" +
		"\n" +
		"  slots               how many tasks run at once (default " + strconv.Itoa(defaultSlots) + ")\n" +
		"  lease               how long each lease runs before a heartbeat extends it\n" +
		"                      (default " + shortDuration(defaultLease) + ")\n" +
		"  poll                how often an idle worker claims again (default " + shortDuration(defaultPoll) + ")\n" +
		"  capabilities        the capabilities it leases, such as\n" +
		"                      [\"" + extract.Capability(extract.AudioWhisper) + "\"] on a desk. Left out, it leases\n" +
		"                      each that a handler here holds. A worker that lists them\n" +
		"                      hands each task whose run failed back, so another\n" +
		"                      client's worker runs it, and no claim by its own client\n" +
		"                      leases that task again, until a person runs tasks retry\n" +
		"                      on it. It refuses a name that no handler here holds\n" +
		"  client_secret_file  a file that holds the client's secret, read where\n" +
		"                      INGESTION_CLIENT_SECRET is unset. It refuses a file\n" +
		"                      that its group or others may open\n" +
		"\n" +
		"Its [worker.claim_after] table holds each claim back from a task of each\n" +
		"capability it names until the task has waited that long since it was\n" +
		"queued, so a worker that names no wait, such as a desk's, claims it first. A\n" +
		"task that a desk declined, or whose desk lease lapsed, still counts from\n" +
		"when it was queued:\n" +
		"\n" +
		"  [worker.claim_after]\n" +
		"  \"" + extract.Capability(extract.AudioWhisper) + "\" = \"15m\"\n" +
		"\n" +
		"Its [worker.whisper] table runs a memo's transcription with a program that\n" +
		"writes what audio-whisper writes, in place of the image's audio-whisper, such\n" +
		"as audio-whisper-mlx on a Mac. Its command names the program's absolute path\n" +
		"first. The worker runs the command with --describe once at start, and each\n" +
		"parse's version names the engine, its library, the model, a digest of every\n" +
		"pin and ffmpeg's version that the program describes:\n" +
		"\n" +
		"  [worker.whisper]\n" +
		"  command = [\"/opt/ingestion/venv-mlx/bin/python3\", \"-I\",\n" +
		"    \"/opt/ingestion/extract/programs/audio-whisper-mlx\",\n" +
		"    \"--model\", \"/opt/ingestion/whisper-models/whisper-large-v3-turbo\"]\n" +
		"\n" +
		"Its [worker.slot_limits] table caps how many tasks of a capability, or of a\n" +
		"slot group's capabilities together, run at once, within slots, so a long task\n" +
		"leaves the other slots free. Each key is a slot group or a capability in no\n" +
		"group, and each value 1 or more. The " + extract.SlotGroupHeavy + " group holds the Docling and\n" +
		"Whisper parses, whose runs each hold gigabytes, and runs " + strconv.Itoa(extract.SlotGroups[extract.SlotGroupHeavy]) + " at a time unless\n" +
		"the table names it. A captions parse runs one at a time, because ypl reads one\n" +
		"video at a time. A capability that nothing caps may take every slot:\n" +
		"\n" +
		"  [worker.slot_limits]\n" +
		"  " + extract.SlotGroupHeavy + " = 1\n" +
		"\n" +
		"It runs each deliverer that a [deliver.<name>] table opens, where <name> is a\n" +
		"deliverer this build registers:\n" +
		strings.Join(deliver.Names(), ", ") + ". A table names:\n" +
		"\n" +
		"  api            the app's address\n" +
		"  client_id      the service client it writes as, whose secret is in\n" +
		"                 INGESTION_DELIVER_<NAME>_CLIENT_SECRET, such as\n" +
		"                 " + deliverSecretEnv(deliver.LearningResources) + "\n" +
		"  token_command  in place of client_id, a command that prints an OAuth token\n" +
		"                 response, the JSON {\"access_token\": ..., \"expires_in\": ...}\n" +
		"  issuer         the OIDC provider that signs its tokens (default the file's\n" +
		"                 issuer)\n" +
		"  root           for a deliverer that writes an item by its file, the\n" +
		"                 [serve.homes] root its paths are below, which serve reads\n" +
		"\n" +
		"The " + deliver.LearningResources + " client needs the scope " + strings.Join(deliver.LearningResourcesScopes, " ") + ". A table\n" +
		"that cannot open is logged and left out, and the worker's other stages run on.\n" +
		"\n" +
		"It runs each stage that a source registers, such as its poll, its delete,\n" +
		"its refresh of metrics and a deliverer that writes through it, such as\n" +
		"ypl-watch, where a [source.<name>] table names how to reach that source.\n" +
		"The table takes api, client_id, token_command and issuer as a\n" +
		"[deliver.<name>] table does. A source that signs in as a person, such as\n" +
		"FreshRSS's Google Reader API, takes api and login instead, and reads the\n" +
		"login's password from the variable it names. A source that reads the public\n" +
		"web alone, such as Anthropic's indexes, runs with no table. Each source this\n" +
		"build registers, with the variable that holds its client's secret or its\n" +
		"login's password, and the scopes its client needs:\n" +
		"\n" +
		sourcesHelp() +
		"\n" +
		"It runs each model stage through the adapter that the [model] table names.\n" +
		"Every model stage dispatches a kind from the fleet library, whose row or\n" +
		"definition names the model and effort. An arm's task asks for the model\n" +
		"that its replay named:\n" +
		"\n" +
		"  [model]\n" +
		"  adapter            queue or claude-cli. With none, the worker claims no\n" +
		"                     model stage's task, and the item waits there\n" +
		"  [model.queue]      an HTTP dispatch service\n" +
		"  api                its address\n" +
		"  client_id         the service client it dispatches as, whose secret is in\n" +
		"                     " + modelSecretEnv + "\n" +
		"  token_command      in place of client_id, a command that prints an OAuth\n" +
		"                     token response, the JSON {\"access_token\": ...,\n" +
		"                     \"expires_in\": ...}\n" +
		"  issuer             the OIDC provider that signs its tokens (default the\n" +
		"                     file's)\n" +
		"  [model.claude-cli] claude -p on this machine, with no tools and no settings\n" +
		"  command            the claude binary (default claude, found on PATH)\n" +
		"  library_dir        the fleet library's checkout, whose render-prompt\n" +
		"                     renders each kind and reads its version (default\n" +
		"                     ~/" + modelport.DefaultLibraryDir + ")\n" +
		"\n" +
		"The [model.queue] client needs the scopes\n" +
		strings.Join(modelport.QueueScopes, " ") + ".\n" +
		"\n" +
		"The note and the model read quote the owner's current work under a lens\n" +
		"where a [lens.<lens>.context] table names a context reader this build\n" +
		"registers: " + strings.Join(lens.Names(), ", ") + ". The table takes api, client_id, token_command and\n" +
		"issuer as a [deliver.<name>] table does, and its client's secret is in\n" +
		"INGESTION_LENS_<LENS>_CONTEXT_CLIENT_SECRET, such as\n" +
		lensSecretEnv("fleet") + ".\n" +
		"With no table, or one that cannot open, each runs without the context.\n" +
		"A read that fails runs beside the last context read, or none.\n" +
		"\n" +
		"  [lens.fleet.context]\n" +
		"  reader             " + lens.Slate + ", whose client needs the scope " + strings.Join(lens.SlateScopes, " ") + "\n" +
		"  api                the reader's address\n" +
		"  client_id          the service client it reads as\n" +
		"\n" +
		"It hands each finished item over to the content library that the\n" +
		"[hand-over] table names, one at a time. The table takes api, client_id,\n" +
		"token_command and issuer as a [deliver.<name>] table does, and its client's\n" +
		"secret is in " + handOverSecretEnv + ". Its client needs the scope\n" +
		handover.Scope + ". With no table, the worker claims no hand-over task.\n" +
		"\n" +
		"  [hand-over]\n" +
		"  api                the content library's address\n" +
		"  client_id          the service client it hands items over as",
	Example: "  # a worker, as a service client\n" +
		"  INGESTION_CLIENT_SECRET=... ingestion worker run \\\n" +
		"    --config /etc/ingestion/config.toml",
	Args: cobra.NoArgs,
	RunE: runWorker,
}

func init() {
	goclikit.AsNamespace(workerCmd)
	addConfigFlag(workerRunCmd)
	workerCmd.AddCommand(workerRunCmd)
	rootCmd.AddCommand(workerCmd)
}

// workerNotConfigured names what the config file at path lacks for a worker.
// goclilogin's own error sends the reader to `auth login`, which writes a
// person's client, and a worker authenticates as a service client instead.
func workerNotConfigured(path string, d goclilogin.Deployment) error {
	required := []struct {
		name string
		set  goclilogin.Setting
	}{{"api", d.API}, {"issuer", d.Issuer}, {"client_id", d.ClientID}}
	if d.HandsTokens() {
		required = required[:1]
	}
	var missing []string
	for _, key := range required {
		if key.set.Value == "" {
			missing = append(missing, key.name)
		}
	}
	return fmt.Errorf("%s sets no %s. worker run calls the file's api as the service client that its client_id names, "+
		"with the token its issuer grants for the secret in %s, or with the token that the file's token_command prints. "+
		"`ingestion worker run --help` lists each setting", path, strings.Join(missing, " or "), clientSecretEnv)
}

func runWorker(cmd *cobra.Command, _ []string) error {
	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	return workerRun(ctx, configPath(cmd), slog.New(slog.NewJSONHandler(os.Stderr, nil)))
}

// workerRun runs a worker from the config file at path until ctx ends,
// logging to log.
func workerRun(ctx context.Context, path string, log *slog.Logger) error {
	cfg, err := readConfig(path)
	if err != nil {
		return err
	}
	d, err := loadDeployment(ctx, path, "")
	if errors.Is(err, goclilogin.ErrNotConfigured) {
		return workerNotConfigured(path, d)
	}
	if err != nil {
		return err
	}
	secret, err := workerClientSecret(cfg.Worker.ClientSecretFile)
	if err != nil {
		return err
	}
	if secret == "" && !d.HandsTokens() {
		return fmt.Errorf("worker run authenticates as a service client, so set %s, or the file that [worker] client_secret_file names, to the secret of client %s",
			clientSecretEnv, d.ClientID.Value)
	}
	source, err := tokenSourceWith(ctx, d, secret)
	if err != nil {
		return err
	}
	transcriber, err := openTranscriber(ctx, cfg.Worker.Whisper.Command, log)
	if err != nil {
		return err
	}
	host, _ := os.Hostname()
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	run := worker.Config{
		ID: host + "-" + hex.EncodeToString(suffix), Version: buildVersion(),
		Slots: cfg.Worker.Slots, SlotLimits: cfg.Worker.SlotLimits, Lease: cfg.Worker.Lease.Duration, Poll: cfg.Worker.Poll.Duration,
		HandsBackFailures: cfg.Worker.Capabilities != nil, Log: log,
	}
	for capability, wait := range cfg.Worker.ClaimAfter {
		if run.ClaimAfter == nil {
			run.ClaimAfter = map[string]time.Duration{}
		}
		run.ClaimAfter[capability] = wait.Duration
	}
	if run.Slots <= 0 {
		run.Slots = defaultSlots
	}
	if run.Lease <= 0 {
		run.Lease = defaultLease
	}
	if run.Poll <= 0 {
		run.Poll = defaultPoll
	}
	deliverers := openDeliverers(ctx, cfg, d.Issuer.Value, run.Log)
	port := openModelPort(ctx, cfg.Model, d.Issuer.Value, run.Log)
	if port != nil {
		logModels(run.Log)
	}
	contexts := openLensReaders(ctx, cfg, d.Issuer.Value, run.Log)
	client := worker.NewClient(d.API.Value, oauth2.NewClient(ctx, source))
	opened := openSources(ctx, cfg, d.Issuer.Value, client, run.Log)
	handlers := workerHandlers(client, extract.BuiltinTranscribedBy(transcriber), deliverers, opened, port, scan.Installed(run.Log), contexts, run.Log)
	if sender := openHandOver(ctx, cfg.HandOver, d.Issuer.Value, client, run.Log); sender != nil {
		handlers = append(handlers, sender)
	}
	if handlers, err = leasedHandlers(handlers, cfg.Worker.Capabilities); err != nil {
		return err
	}
	return worker.Run(ctx, client, run, handlers...)
}

// leasedHandlers is each of handlers whose capability listed names, in
// listed's order, or handlers whole where listed is nil, as a [worker] table
// with no capabilities leases every capability. It refuses a name that no
// handler holds, naming the ones that do, so a desk whose program is missing
// refuses to start rather than leasing nothing.
func leasedHandlers(handlers []worker.Handler, listed []string) ([]worker.Handler, error) {
	if listed == nil {
		return handlers, nil
	}
	if len(listed) == 0 {
		return nil, errors.New("[worker] capabilities lists none, so the worker would lease nothing: leave it out to lease every capability that a handler here holds")
	}
	byCapability := map[string]worker.Handler{}
	for _, h := range handlers {
		byCapability[h.Capability()] = h
	}
	var out []worker.Handler
	seen := map[string]bool{}
	for _, name := range listed {
		h, ok := byCapability[name]
		switch {
		case seen[name]:
			return nil, fmt.Errorf("[worker] capabilities names %s twice", name)
		case !ok:
			return nil, fmt.Errorf("[worker] capabilities names %s, which no handler here holds. The handlers here hold %s",
				name, strings.Join(slices.Sorted(maps.Keys(byCapability)), ", "))
		}
		seen[name] = true
		out = append(out, h)
	}
	return out, nil
}

// openTranscriber is the image's audio-whisper where command is empty, and
// otherwise the transcriber that command runs, under the version that its
// --describe builds. It refuses a program that cannot describe itself, so a
// desk's parses never name a version that its transcripts do not hold.
func openTranscriber(ctx context.Context, command []string, log *slog.Logger) (extract.Transcriber, error) {
	if len(command) == 0 {
		return extract.ImageTranscriber, nil
	}
	t, d, err := extract.DescribedTranscriber(ctx, command)
	if err != nil {
		return t, fmt.Errorf("[worker.whisper] command: %w", err)
	}
	log.Info("the memo's transcriber described itself", "command", command, "version", t.Version, "pins", d.Pins)
	return t, nil
}

// openHandOver is the sender of hand-overs to the content library that table
// names, and nil where it names none or cannot open, so the worker claims no
// hand-over task and each waits queued.
func openHandOver(ctx context.Context, table serviceClient, issuer string, serve *worker.Client, log *slog.Logger) worker.Handler {
	if table.API == "" {
		return nil
	}
	client, err := serviceHTTPClient(ctx, table, handOverSecretEnv, issuer, []string{handover.Scope})
	if err != nil {
		log.Error("[hand-over] cannot open, so the worker claims no "+store.StageHandOver+" task", "error", err)
		return nil
	}
	return handover.NewSender(serve, client, table.API, buildVersion())
}
