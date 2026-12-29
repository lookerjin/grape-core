package trpcruntime

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/coding"
	"github.com/lookerjin/grape-core/config"
	"github.com/lookerjin/grape-core/hooks"
	"github.com/lookerjin/grape-core/internal/journal"
	"github.com/lookerjin/grape-core/internal/modelaccess"
	"github.com/lookerjin/grape-core/internal/paths"
	"github.com/lookerjin/grape-core/mcp"
	"github.com/lookerjin/grape-core/memory"
	infra "github.com/lookerjin/grape-core/model"
	"github.com/lookerjin/grape-core/plugin"
	"github.com/lookerjin/grape-core/rules"
	"github.com/lookerjin/grape-core/sandbox"
	_ "github.com/mattn/go-sqlite3"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/agent/extension/goal"
	"trpc.group/trpc-go/trpc-agent-go/agent/llmagent"
	"trpc.group/trpc-go/trpc-agent-go/artifact"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/evolution"
	"trpc.group/trpc-go/trpc-agent-go/model"
	trpcplugin "trpc.group/trpc-go/trpc-agent-go/plugin"
	toolcallid "trpc.group/trpc-go/trpc-agent-go/plugin/toolcallid"
	"trpc.group/trpc-go/trpc-agent-go/runner"
	"trpc.group/trpc-go/trpc-agent-go/session"
	sqlitesession "trpc.group/trpc-go/trpc-agent-go/session/sqlite"
	trpcskill "trpc.group/trpc-go/trpc-agent-go/skill"
	"trpc.group/trpc-go/trpc-agent-go/tool"
	agenttool "trpc.group/trpc-go/trpc-agent-go/tool/agent"
	"trpc.group/trpc-go/trpc-agent-go/tool/function"
)

const defaultAppName = "grape-core"

// SubagentSpec is a child agent grape constructs. It is not a
// caller-built tRPC agent. Tools are classified the same way as the
// root's tools. Nested Subagents are also built by grape and exposed
// as agent tools, not as transfer_to_agent.
type SubagentSpec struct {
	Name        string
	Instruction string
	Model       model.Model
	Tools       []tool.Tool
	ToolSpecs   []ToolSpec
	// TrustToolSets authorizes provider discovery and provider-owned tools, including their own permission checkers.
	TrustToolSets   bool
	ToolSets        []tool.ToolSet
	RefreshToolSets bool
	Subagents       []SubagentSpec
	// SubagentConcurrency opts this subagent's direct read-only static subagents
	// into bounded parallel execution via tRPC's WithEnableParallelTools and
	// WithToolConcurrencyConfig. Zero value keeps tool execution serial.
	// Limits apply per invocation of this subagent only.
	SubagentConcurrency tool.ConcurrencyConfig
}

// Options configures a Runtime. Model, when set, replaces the configured
// provider. Tests and the offline example inject a mock model here.
type Options struct {
	// StartupContext bounds extension initialization during New. The caller
	// still owns each run's context after construction.
	StartupContext context.Context
	// DisableExtensions suppresses configured MCP, skill, rule and plugin
	// loading, including per-run rule loading and dynamic MCP changes.
	// It does not set workspace permissions or disable caller-injected tools.
	DisableExtensions bool

	// TurnCheckpoints records completed conversation boundaries for fork, rewind and side questions.
	TurnCheckpoints         bool
	ModelRegistry           *infra.Registry
	ArtifactService         artifact.Service
	Config                  *config.Config
	Model                   model.Model
	DataDir                 string
	AppName                 string
	Tools                   []tool.Tool
	Decider                 agent.Decider
	RejectConcurrentSession bool
	Instruction             string
	// Platform overrides GOOS for sandbox preflight. Leave it empty in
	// production. Tests set "windows" to exercise the fail-closed path.
	Platform      string
	External      sandbox.Backend
	PluginManager *plugin.Manager
	// PluginChange supplies a prepared candidate view in place of persisted
	// installs. The caller commits it before publishing the new Runtime.
	PluginChange *plugin.Change
	// PluginTools grants named, policy-checked tools to each "plugin/agent" key.
	PluginTools map[string][]ToolSpec
	// FixedAgent replaces the grape agent. The caller controls that
	// agent's tools, executor, and any calls it makes itself. The run
	// policy is still attached for framework-scheduled tool calls.
	// Grape does not promise those internal calls stay inside the policy
	// or the sandbox.
	FixedAgent trpcagent.Agent
	// Subagents are specs grape compiles into llmagent values. Each one
	// gets the same execution settings as the root: the code-execution
	// processor is off, skills are knowledge-only or use the executor
	// grape selected, and tools are classified by grape. A caller-built
	// agent.Agent is not accepted here.
	Subagents []SubagentSpec
	// SubagentConcurrency opts the root agent's direct read-only static subagents
	// into bounded parallel execution via tRPC's WithEnableParallelTools and
	// WithToolConcurrencyConfig. Zero value keeps tool execution serial.
	// Limits apply per invocation of the root agent; they do not enforce
	// cross-subtree write exclusion or replace run-level budgets.
	SubagentConcurrency tool.ConcurrencyConfig
	// TrustedAgents are caller-built agents. Grape does not rebuild
	// them, so their processor, executor, and tool kinds stay theirs.
	// This is an explicit bypass, not the static subagent entry.
	TrustedAgents []trpcagent.Agent
	// ToolSpecs classifies extra tools. An empty Kind is side_effect.
	// Kind "read" is the caller's own classification and grants read.
	// It is not inferred from the tool. Options.Tools are untrusted
	// side effects. Trusted skips the run policy. A raw
	// *tool/agent.Tool is rejected unless Trusted.
	ToolSpecs []ToolSpec
	// Hooks are shell hooks the embedder has already authorized.
	// Plugin hooks stay off until config hooks.allow lists their key.
	Hooks             []hooks.Spec
	EvolutionReviewer evolution.Reviewer
	// NestedReads are agent/tool pairs a nested caller may run as read.
	// Privilege comes from this list, not from the tool's name or description.
	NestedReads []NestedRead
	// UsageRetention optionally bounds how long persisted usage ledger records
	// are kept. Zero retains records until explicitly pruned or deleted.
	UsageRetention time.Duration
}

// Runtime is a tRPC-backed agent.Runtime.
//
// It owns the SQLite session service it opens. Close releases that database
// and the runner. A caller-supplied model is not closed.
type Runtime struct {
	mcpOp               sync.Mutex
	mcpMu               sync.RWMutex
	secretMu            sync.RWMutex
	usageWriteInit      sync.Once
	usageWriteSem       chan struct{}
	usageWriteMu        sync.Mutex
	usageWriteStatus    agent.UsageWriteStatus
	mcpVersion          uint64
	lifetime            context.Context
	cancelLifetime      context.CancelFunc
	turnDB              *sql.DB
	nativeDB            *sql.DB
	registry            *infra.Registry
	extraRoots          map[string]*coding.Directory
	builtinGrants       map[string][]string
	namedModels         map[string]bool
	profileUnsafe       bool
	artifacts           artifact.Service
	cfg                 config.Config
	appName             string
	runner              runner.Runner
	sessions            *originSessionService
	injectedModel       bool
	disableExtensions   bool
	model               *countingModel
	exec                *commandExecutor
	tools               []tool.Tool
	specs               []ToolSpec
	skillRoots          []string
	ruleText            string
	ruleSources         []rules.Source
	globalRules         string
	hookRunner          *hooks.Runner
	pluginHooks         []hooks.Spec
	mcpServers          []mcp.Server
	mcpGrants           mcp.GrantSet
	resolved            plugin.Resolved
	definitions         []plugin.Definition
	pluginTools         map[string][]tool.Tool
	fixed               trpcagent.Agent
	subagents           []SubagentSpec
	subagentConcurrency tool.ConcurrencyConfig
	trustedTools        []tool.Tool
	evolution           evolution.Service
	mcpSets             []tool.ToolSet
	mcpStatus           []mcp.Status
	decider             agent.Decider
	grantedHooks        []hooks.Spec
	reject              bool
	journal             *journal.Writer
	secrets             []string
	maxField            int
	instruction         string
	nested              map[string]map[string]struct{}

	mu    sync.Mutex
	locks map[sessionKey]*countedLock
	// holds is the in-flight drain for a session, keyed so an older run
	// cannot release or poison the run that replaced it.
	holds    map[sessionKey]*sessionHold
	active   map[*runHandle]struct{}
	taskHost *TaskHost
	starting sync.WaitGroup
	running  sync.WaitGroup
	skills   trpcskill.Repository

	closed    bool
	closeOnce sync.Once
	closeErr  error
	closeDone chan struct{}
}

// New validates options, opens SQLite, and builds a tRPC runner.
func New(opts Options) (_ *Runtime, resultErr error) {
	freezeDiagnosticsDefault()
	startup := opts.StartupContext
	if startup == nil {
		startup = context.Background()
	}
	if err := startup.Err(); err != nil {
		return nil, err
	}
	if opts.ModelRegistry != nil && (opts.Model != nil || opts.FixedAgent != nil || len(opts.TrustedAgents) > 0) {
		return nil, agent.Invalid("model_registry", fmt.Errorf("account routing requires Core-built agents and models"))
	}
	if opts.Model != nil && opts.Model.Info().ProviderDataProtocol != "" {
		return nil, agent.Invalid("model", errors.New("native history requires a registry connection"))
	}
	for _, child := range opts.Subagents {
		if child.Model != nil && child.Model.Info().ProviderDataProtocol != "" {
			return nil, agent.Invalid("subagents", errors.New("subagents with native history must inherit the registry connection"))
		}
	}
	cfg := config.Default()
	if opts.Config != nil {
		cfg = config.Normalize(*opts.Config)
	}
	if opts.UsageRetention < 0 {
		return nil, agent.Invalid("usage_retention", errors.New("must be non-negative"))
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := rejectReservedAgents(opts.FixedAgent, opts.TrustedAgents); err != nil {
		return nil, err
	}
	dataDir := opts.DataDir
	if dataDir == "" {
		var err error
		dataDir, err = paths.DataDir()
		if err != nil {
			return nil, agent.Wrap(agent.ErrInvalidConfig, "data dir", err)
		}
	}
	dataDir, err := paths.Expand(dataDir)
	if err != nil {
		return nil, agent.Wrap(agent.ErrInvalidConfig, "data dir", err)
	}
	cfg, err = resolvePaths(cfg, dataDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.Session.Path), 0o755); err != nil {
		return nil, agent.Wrap(agent.ErrSession, "mkdir", err)
	}
	f, e := os.OpenFile(cfg.Session.Path, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	e = f.Chmod(0600)
	ce := f.Close()
	if e != nil {
		return nil, e
	}
	if ce != nil {
		return nil, ce
	}
	instruction := opts.Instruction
	if instruction == "" {
		instruction = "You are grape-core, a local assistant. Use tools only when they are provided. Never claim that a command ran unless a tool result says so. Do not stage, commit, push, reset, or clean git state."
	}
	appName := opts.AppName
	if appName == "" {
		appName = defaultAppName
		if opts.ModelRegistry != nil {
			appName = opts.ModelRegistry.Scope().App
		}
	}
	if opts.ModelRegistry != nil && opts.ModelRegistry.Scope().App != appName {
		return nil, agent.Invalid("app_name", fmt.Errorf("registry application mismatch"))
	}
	if opts.ArtifactService == nil && cfg.Artifacts.Enabled {
		opts.ArtifactService = NewMemoryArtifactService()
	}
	dsn, err := paths.SQLiteFileURI(cfg.Session.Path, "_busy_timeout=5000&_foreign_keys=on&_journal_mode=WAL&_synchronous=NORMAL")
	if err != nil {
		return nil, agent.Wrap(agent.ErrSession, "sqlite uri", err)
	}
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, agent.Wrap(agent.ErrSession, "open sqlite", err)
	}
	rt := &Runtime{
		disableExtensions: opts.DisableExtensions,
		registry:          opts.ModelRegistry,
		cfg:               cfg,
		artifacts:         opts.ArtifactService,
		appName:           appName,
		nativeDB:          db,

		injectedModel:       opts.Model != nil,
		model:               initialModel(cfg, opts.Model),
		exec:                newCommandExecutor(cfg, filepath.Join(os.TempDir(), "grape-core-sandbox"), dataDir, opts.Platform, opts.External),
		tools:               append([]tool.Tool(nil), opts.Tools...),
		specs:               append([]ToolSpec(nil), opts.ToolSpecs...),
		decider:             opts.Decider,
		grantedHooks:        append([]hooks.Spec(nil), opts.Hooks...),
		reject:              opts.RejectConcurrentSession,
		secrets:             secretValues(cfg),
		maxField:            cfg.Journal.MaxFieldBytes,
		instruction:         instruction,
		locks:               map[sessionKey]*countedLock{},
		holds:               map[sessionKey]*sessionHold{},
		fixed:               opts.FixedAgent,
		subagents:           cloneSpecs(opts.Subagents),
		subagentConcurrency: cloneConcurrencyConfig(opts.SubagentConcurrency),
		nested:              nestedReadIndex(opts.NestedReads),
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, rt.releaseResources())
		}
	}()
	db.SetMaxOpenConns(1)
	sessOpts := []sqlitesession.ServiceOpt{
		sqlitesession.WithEnableAsyncPersist(false),
		sqlitesession.WithGetSessionHook(loadResponsesHistory),
		sqlitesession.WithAppendEventHook(observeResponsesWrite, rt.observeTaskInputWrite, rt.indexAppendedEvent),
	}
	if cfg.Session.EventLimit > 0 {
		sessOpts = append(sessOpts, sqlitesession.WithSessionEventLimit(cfg.Session.EventLimit))
	}
	if cfg.Context.Summary.Enabled {
		sessOpts = append(sessOpts,
			sqlitesession.WithSummarizer(rt.newSessionSummarizer()),
			sqlitesession.WithCascadeFullSessionSummary(false),
			sqlitesession.WithAsyncSummaryNum(1),
		)
	}
	sessions, err := sqlitesession.NewService(db, sessOpts...)
	if err != nil {
		return nil, agent.Wrap(agent.ErrSession, "sqlite", err)
	}
	rt.sessions = &originSessionService{Service: sessions}
	if _, err := db.ExecContext(startup, initNativeSessions+";"+initTaskInputs+";"+initSessionSummaryGuard); err != nil {
		return nil, agent.Wrap(agent.ErrSession, "native sessions", err)
	}
	if _, err := db.ExecContext(startup, initHistorySearch); err != nil {
		return nil, agent.Wrap(agent.ErrSession, "history search", err)
	}
	if _, err := db.ExecContext(startup, initUsageLedgerStmt); err != nil {
		return nil, agent.Wrap(agent.ErrUsageStorage, "init usage ledger", err)
	}
	if opts.UsageRetention > 0 {
		if _, err := rt.pruneUsageDB(startup, time.Now().UTC().Add(-opts.UsageRetention)); err != nil {
			return nil, err
		}
	}
	rt.lifetime, rt.cancelLifetime = context.WithCancel(context.Background())
	if opts.TurnCheckpoints {
		if _, err := db.ExecContext(startup, initTurns+";"+initRecovery); err != nil {
			return nil, err
		}
		if err := ensureFileChangeColumns(startup, db); err != nil {
			return nil, err
		}
		rt.turnDB = db
	}
	rt.profileUnsafe = opts.FixedAgent != nil || len(opts.TrustedAgents) > 0 || opaqueTools(opts.Subagents, opts.ToolSpecs) || !cfg.KnowledgeOnly()
	if err := rt.prepareModels(opts.Model != nil); err != nil {
		return nil, err
	}
	if err := rt.prepareSurface(opts.TrustedAgents); err != nil {
		return nil, err
	}
	if err := rt.validateSubagentConcurrency(opts.FixedAgent); err != nil {
		return nil, err
	}
	if cfg.Evolution.Enabled {
		if err := os.MkdirAll(cfg.Evolution.Root, 0o755); err != nil {
			return nil, err
		}
		eopts := []evolution.Option{
			evolution.WithManagedSkillsDir(filepath.Join(cfg.Evolution.Root, "skills")),
			evolution.WithCandidateStore(evolution.NewFileCandidateStore(filepath.Join(cfg.Evolution.Root, "candidates"))),
			evolution.WithHumanGate(evolution.NewAlwaysHoldGate()),
		}
		if opts.EvolutionReviewer != nil {
			eopts = append(eopts, evolution.WithReviewer(opts.EvolutionReviewer))
		}
		var reviewerModel model.Model = rt.model
		if !rt.injectedModel {
			reviewerModel = rt.model.inner
		}
		rt.evolution = evolution.NewService(reviewerModel, eopts...)
	}
	if !rt.disableExtensions {
		var listPlugins func() ([]plugin.Record, error)
		if opts.PluginChange != nil {
			listPlugins = opts.PluginChange.List
		} else if opts.PluginManager != nil {
			listPlugins = opts.PluginManager.List
		}
		if err := rt.collectExtensions(listPlugins, dataDir, opts.PluginTools); err != nil {
			return nil, err
		}
	}
	runnerOpts := []runner.Option{
		runner.WithSessionService(rt.sessions),
		runner.WithPlugins(&hookPlugin{rt: rt}),
	}
	for _, d := range rt.definitions {
		if d.Kind != plugin.KindAgent {
			continue
		}
		runnerOpts = append(runnerOpts, runner.WithAgentFactory(d.Name, func(ctx context.Context, ro trpcagent.RunOptions) (trpcagent.Agent, error) {
			ws, _ := ro.RuntimeState["workspace"].(string)
			tools := append([]tool.Tool(nil), rt.pluginTools[d.Name]...)
			if names := rt.builtinGrants[d.Name]; len(names) > 0 {
				for _, item := range rt.runWorkspaceTools(ws, ro) {
					if slices.Contains(names, item.Declaration().Name) {
						tools = append(tools, item)
					}
				}
			}
			options, err := rt.executionOptions(ws, d.Instruction, rt.model, tools, false)
			if err != nil {
				return nil, err
			}
			return llmagent.New(d.Name, append(options, llmagent.WithDescription(d.Description))...), nil
		}))
	}
	if rt.artifacts != nil {
		runnerOpts = append(runnerOpts, runner.WithArtifactService(runnerArtifacts{}))
	}
	if rt.evolution != nil {
		runnerOpts = append(runnerOpts, runner.WithEvolutionService(rt.evolution))
	}
	var r runner.Runner
	if rt.fixed != nil {
		r = runner.NewRunner(appName, rt.fixed, runnerOpts...)
	} else {
		r = runner.NewRunnerWithAgentFactory(appName, "grape", rt.agentFactory, runnerOpts...)
	}
	rt.runner = r
	if err := rt.openMCP(startup); err != nil {
		return nil, err
	}
	if cfg.Journal.Enabled {
		jw, err := journal.Open(cfg.Journal.Path, cfg.Journal.MaxFieldBytes, rt.secrets)
		if err != nil {
			return nil, agent.Wrap(agent.ErrInvalidConfig, "journal", err)
		}
		rt.journal = jw
	}
	if err := rt.openExtraRoots(); err != nil {
		return nil, err
	}
	if err := startup.Err(); err != nil {
		return nil, err
	}
	return rt, nil
}

func (rt *Runtime) agentFactory(ctx context.Context, ro trpcagent.RunOptions) (trpcagent.Agent, error) {
	ws := rt.cfg.Workspace.Root
	if ro.RuntimeState != nil {
		if v, ok := ro.RuntimeState["workspace"].(string); ok && v != "" {
			ws = v
		}
	}
	var tools []tool.Tool
	if !rt.cfg.Workspace.DisableCodingTools {
		tools = rt.runWorkspaceTools(ws, ro)
	}
	for _, spec := range rt.specs {
		if spec.Tool == nil {
			continue
		}
		tools = append(tools, spec.Tool)
	}
	tools = append(tools, rt.tools...)
	mode := ""
	if ro.RuntimeState != nil {
		mode, _ = ro.RuntimeState["mode"].(string)
	}
	for _, spec := range rt.subagents {
		child, err := rt.buildSubagent(spec, ws)
		if err != nil {
			return nil, err
		}
		tools = append(tools, child)
	}
	tools = append(tools, rt.trustedTools...)
	if rt.cfg.Memory.Enabled {
		tools = append(tools, rt.memoryTool())
	}
	instruction := rt.instruction
	if text, err := rt.ruleTextFor(ws); err == nil && text != "" {
		instruction += "\n\nRules:\n" + text
	}
	opts, err := rt.executionOptions(ws, instruction, rt.model, tools, true)
	if err != nil {
		return nil, err
	}
	var mcpSets []tool.ToolSet
	if sets, _ := ro.RuntimeState["grape_mcp_sets"].([]tool.ToolSet); len(sets) > 0 {
		mcpSets = sets
		opts = append(opts, llmagent.WithToolSets(sets))
	}
	if mode == string(agent.ModeGoal) {
		retries := rt.cfg.Goal.MaxIterations
		opts = append(opts, llmagent.WithExtensions(goal.New(goal.WithMaxRetries(retries))))
	} else {
		repo, _ := rt.skillRepository()
		compiled, parallel, err := rt.compileConcurrencyConfig(ctx, rt.subagentConcurrency, rt.subagents, tools, mcpSets, repo != nil)
		if err != nil {
			return nil, err
		}
		if parallel {
			opts = append(opts,
				llmagent.WithEnableParallelTools(true),
				llmagent.WithToolConcurrencyConfig(compiled),
			)
		}
	}
	// Spec subagents are tRPC AgentTools. WithSubAgents would also
	// register transfer_to_agent, which this runtime does not expose.
	return llmagent.New(rootAgentName, opts...), nil
}

func (rt *Runtime) executionOptions(ws, instruction string, mdl model.Model, tools []tool.Tool, skillsEnabled bool) ([]llmagent.Option, error) {
	if mdl == nil {
		mdl = rt.model
	}
	if len(rt.extraRoots) > 0 && slices.ContainsFunc(tools, func(t tool.Tool) bool {
		return t.Declaration() != nil && slices.Contains([]string{"read_file", "list_file", "search_file", "search_content", "read_multiple_files", "save_file", "replace_content"}, t.Declaration().Name)
	}) {
		paths := slices.Sorted(maps.Keys(rt.extraRoots))
		instruction += fmt.Sprintf("\nWorkspace file tools accept an optional root. Granted extra roots: %q. Paths within each root are relative.", paths)
	}
	opts := []llmagent.Option{
		llmagent.WithModel(mdl),
		llmagent.WithInstruction(instruction),
		llmagent.WithGenerationConfig(generationConfig(rt.cfg)),
		llmagent.WithMaxHistoryRuns(rt.cfg.Context.MaxHistoryMessages),
		llmagent.WithAddSessionSummary(rt.cfg.Context.Summary.Enabled),
		llmagent.WithEnableContextCompaction(rt.cfg.Context.Compaction),
		llmagent.WithContextCompactionOversizedToolResultMaxTokens(rt.cfg.Context.OversizedToolResultTokens),
		// The framework default executes fenced code blocks without the
		// tool permission policy. Keep it off on every agent grape builds.
		llmagent.WithEnableCodeExecutionResponseProcessor(false),
		llmagent.WithWorkspaceExecSurfaceEnabled(false),
		llmagent.WithMaxLLMCalls(positiveLimit(rt.cfg.Context.MaxLLMCalls)),
		llmagent.WithMaxToolIterations(positiveLimit(rt.cfg.Context.MaxToolIterations)),
		llmagent.WithTools(tools),
	}
	if !skillsEnabled {
		return opts, nil
	}
	repo, err := rt.skillRepository()
	if err != nil {
		return nil, err
	}
	if repo == nil {
		return opts, nil
	}
	opts = append(opts, llmagent.WithSkills(repo))
	if rt.cfg.KnowledgeOnly() {
		opts = append(opts, llmagent.WithSkillToolProfile(llmagent.SkillToolProfileKnowledgeOnly))
		return opts, nil
	}
	exec, _, err := rt.exec.skillCodeExecutor(ws)
	if err != nil {
		return nil, err
	}
	opts = append(opts,
		llmagent.WithCodeExecutor(exec),
		llmagent.WithSkillToolProfile(llmagent.SkillToolProfileFull),
	)
	return opts, nil
}

func (rt *Runtime) buildSubagent(spec SubagentSpec, ws string) (tool.Tool, error) {
	var tools []tool.Tool
	tools = append(tools, spec.Tools...)
	for _, item := range spec.ToolSpecs {
		if item.Tool != nil {
			tools = append(tools, item.Tool)
		}
	}
	for _, child := range spec.Subagents {
		nested, err := rt.buildSubagent(child, ws)
		if err != nil {
			return nil, err
		}
		tools = append(tools, nested)
	}
	pinned := spec.Model
	if pinned != nil {
		if _, ok := pinned.(*countingModel); !ok {
			pinned = &countingModel{inner: pinned}
		}
	}
	opts, err := rt.executionOptions(ws, spec.Instruction, pinned, tools, true)
	if err != nil {
		return nil, err
	}
	if len(spec.ToolSets) > 0 {
		opts = append(opts, llmagent.WithToolSets(spec.ToolSets))
	}
	if spec.RefreshToolSets {
		opts = append(opts, llmagent.WithRefreshToolSetsOnRun(true))
	}
	repo, _ := rt.skillRepository()
	compiled, parallel, err := rt.compileConcurrencyConfig(context.Background(), spec.SubagentConcurrency, spec.Subagents, tools, nil, repo != nil)
	if err != nil {
		return nil, err
	}
	if parallel {
		opts = append(opts,
			llmagent.WithEnableParallelTools(true),
			llmagent.WithToolConcurrencyConfig(compiled),
		)
	}
	mdl := spec.Model
	if mdl == nil {
		mdl = rt.model
	}
	ag := observedChild{Agent: llmagent.New(spec.Name, opts...), model: mdl.Info().Name}
	return kindTool(agenttool.NewTool(ag, agenttool.WithPinModel(spec.Model != nil)), "side_effect"), nil
}

func (rt *Runtime) prepareSurface(trusted []trpcagent.Agent) error {
	if err := prepareTools(rt.tools, rt.specs); err != nil {
		return err
	}
	if err := prepareSpecs(rt.subagents); err != nil {
		return err
	}
	wrapped := make([]tool.Tool, 0, len(trusted))
	for _, ag := range trusted {
		if ag == nil {
			continue
		}
		wrapped = append(wrapped, wrapTrusted(agenttool.NewTool(ag)))
	}
	rt.trustedTools = wrapped
	return nil
}

func prepareSpecs(specs []SubagentSpec) error {
	for i := range specs {
		if len(specs[i].ToolSets) > 0 && !specs[i].TrustToolSets {
			return agent.Invalid("subagent.tool_sets", fmt.Errorf("provider code requires TrustToolSets"))
		}
		if strings.TrimSpace(specs[i].Name) == "" {
			return agent.Invalid("subagent", fmt.Errorf("name is required"))
		}
		if specs[i].Name == rootAgentName {
			return agent.Wrap(agent.ErrInvalidConfig, "agent", fmt.Errorf("non-root agent named %q is reserved", rootAgentName))
		}
		if err := prepareTools(specs[i].Tools, specs[i].ToolSpecs); err != nil {
			return err
		}
		if err := prepareSpecs(specs[i].Subagents); err != nil {
			return err
		}
	}
	return nil
}

// New owns these slices via cloneSpecs and the copies in Runtime.
func prepareTools(raw []tool.Tool, specs []ToolSpec) error {
	for i, item := range raw {
		if err := rejectRawAgentTool(item); err != nil {
			return err
		}
		raw[i] = kindTool(item, "side_effect")
	}
	for i, spec := range specs {
		if spec.Tool == nil {
			continue
		}
		if spec.Trusted {
			if err := rejectReservedTool(spec.Tool); err != nil {
				return err
			}
			specs[i].Tool = wrapTrusted(spec.Tool)
			continue
		}
		if err := rejectRawAgentTool(spec.Tool); err != nil {
			return err
		}
		switch spec.Kind {
		case "", "read", "write", "command", "side_effect":
		default:
			return agent.Invalid("tool.kind", fmt.Errorf("unknown kind %q", spec.Kind))
		}
		kind := spec.Kind
		if kind == "" {
			kind = "side_effect"
		}
		specs[i].Tool = kindTool(spec.Tool, kind)
	}
	return nil
}

func cloneSpecs(in []SubagentSpec) []SubagentSpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]SubagentSpec, len(in))
	for i, spec := range in {
		spec.Tools = append([]tool.Tool(nil), spec.Tools...)
		spec.ToolSpecs = append([]ToolSpec(nil), spec.ToolSpecs...)
		spec.ToolSets = append([]tool.ToolSet(nil), spec.ToolSets...)
		spec.Subagents = cloneSpecs(spec.Subagents)
		spec.SubagentConcurrency = cloneConcurrencyConfig(spec.SubagentConcurrency)
		out[i] = spec
	}
	return out
}

func (rt *Runtime) memoryTool() tool.Tool {
	return rt.asRead(function.NewFunctionTool(
		func(ctx context.Context, in struct {
			Query string `json:"query"`
		}) ([]memory.Entry, error) {
			store, err := memory.Open(rt.cfg.Memory.Root)
			if err != nil {
				return nil, err
			}
			return store.Recall(in.Query)
		},
		function.WithName("memory_recall"),
		function.WithDescription("Search Markdown memory notes. This does not write memories or call a model."),
	))
}

// EvolutionEnabled reports whether an evolution service was constructed.
func (rt *Runtime) EvolutionEnabled() bool { return rt.evolution != nil }

func resolvePaths(cfg config.Config, dataDir string) (config.Config, error) {
	var err error
	if cfg.Session.Path == "" {
		cfg.Session.Path = filepath.Join(dataDir, "session.db")
	}
	if cfg.Session.Path, err = paths.Expand(cfg.Session.Path); err != nil {
		return cfg, agent.Wrap(agent.ErrInvalidConfig, "session.path", err)
	}
	if cfg.Session.Path, err = filepath.Abs(cfg.Session.Path); err != nil {
		return cfg, agent.Wrap(agent.ErrInvalidConfig, "session.path", err)
	}
	if cfg.Workspace.Root == "" {
		cfg.Workspace.Root = "."
	}
	if cfg.Workspace.Root, err = paths.Expand(cfg.Workspace.Root); err != nil {
		return cfg, agent.Wrap(agent.ErrInvalidConfig, "workspace.root", err)
	}
	if resolved, err := coding.Resolve(cfg.Workspace.Root); err == nil {
		cfg.Workspace.Root = resolved
	}
	if cfg.Memory.Root == "" {
		cfg.Memory.Root = filepath.Join(dataDir, "memory")
	}
	if cfg.Memory.Root, err = paths.Expand(cfg.Memory.Root); err != nil {
		return cfg, agent.Wrap(agent.ErrInvalidConfig, "memory.root", err)
	}
	if cfg.Evolution.Root == "" {
		cfg.Evolution.Root = filepath.Join(dataDir, "evolution")
	}
	if cfg.Evolution.Root, err = paths.Expand(cfg.Evolution.Root); err != nil {
		return cfg, agent.Wrap(agent.ErrInvalidConfig, "evolution.root", err)
	}
	if cfg.Journal.Path == "" {
		cfg.Journal.Path = filepath.Join(dataDir, "journal.ndjson")
	}
	if cfg.Journal.Path, err = paths.Expand(cfg.Journal.Path); err != nil {
		return cfg, agent.Wrap(agent.ErrInvalidConfig, "journal.path", err)
	}
	return cfg, nil
}

func secretValues(cfg config.Config) []string {
	var out []string
	if cfg.Model.APIKeyEnv != "" {
		if v := os.Getenv(cfg.Model.APIKeyEnv); v != "" {
			out = append(out, v)
		}
	}
	if cfg.Model.SecretIDEnv != "" {
		if v := os.Getenv(cfg.Model.SecretIDEnv); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// Config returns the resolved configuration.
func (rt *Runtime) Config() config.Config { return rt.cfg }

// ModelCalls reports how many times the wrapped model was invoked.
func (rt *Runtime) ModelCalls() int64 {
	if rt.model == nil {
		return 0
	}
	return rt.model.calls.Load()
}

// Start implements agent.Runtime.
//
// The caller context bounds the run. Cancel on the handle aborts it as well.
func (rt *Runtime) Start(ctx context.Context, req agent.RunRequest) (agent.RunHandle, error) {
	if rt == nil || rt.runner == nil {
		return nil, agent.Wrap(agent.ErrInvalidConfig, "start", fmt.Errorf("runtime is closed"))
	}
	if err := ctx.Err(); err != nil {
		return nil, agent.Wrap(agent.ErrRunCancelled, "start", err)
	}
	if req.UserID == "" || req.SessionID == "" {
		return nil, agent.Invalid("run", fmt.Errorf("user_id and session_id are required"))
	}
	if req.Message == "" && len(req.Attachments) == 0 {
		return nil, agent.Invalid("run", fmt.Errorf("message is required"))
	}
	if req.Mode == "" {
		req.Mode = agent.ModeDefault
	}
	switch req.Mode {
	case agent.ModeDefault, agent.ModePlan, agent.ModeGoal:
	default:
		return nil, agent.Invalid("mode", fmt.Errorf("unsupported mode %q", req.Mode))
	}
	unlock, err := rt.lockSession(ctx, req.UserID, req.SessionID)
	if err != nil {
		return nil, err
	}
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		unlock()
		return nil, agent.Invalid("start", fmt.Errorf("runtime is closed"))
	}
	rt.starting.Add(1)
	rt.mu.Unlock()
	defer rt.starting.Done()
	ctx, cancelStart := context.WithCancel(ctx)
	stopLifetimeWatch := context.AfterFunc(rt.lifetime, cancelStart)
	launched := false
	defer func() {
		if !launched {
			stopLifetimeWatch()
			cancelStart()
		}
	}()

	workspace := req.Workspace
	if workspace == "" {
		workspace = rt.cfg.Workspace.Root
	}
	if resolved, resolveErr := coding.Resolve(workspace); resolveErr == nil {
		workspace = resolved
	} else {
		workspace, err = filepath.Abs(workspace)
		if err != nil {
			unlock()
			return nil, agent.Invalid("workspace", err)
		}
	}
	if err := rt.checkProfile(req); err != nil {
		unlock()
		return nil, err
	}
	if rt.registry != nil && req.ModelRef == nil && req.ModelName == "" {
		ref, e := rt.registry.Default(ctx, infra.Scope{App: rt.appName, User: req.UserID})
		if e != nil {
			unlock()
			return nil, e
		}
		req.ModelRef = &ref
	}
	if req.ModelRef != nil {
		ref := *req.ModelRef
		req.ModelRef = &ref
	}
	selected, caps, key, err := rt.selectModel(ctx, req)
	if err != nil {
		unlock()
		return nil, err
	}
	if req.Reasoning != nil && *req.Reasoning != (agent.ReasoningOptions{}) {
		m, ok := selected.(*countingModel)
		if !ok {
			unlock()
			return nil, agent.Invalid("reasoning", fmt.Errorf("requires a Core-managed model"))
		}
		m.reasoning, err = reasoningPatch(caps, *req.Reasoning, rt.cfg.Model.Generation.MaxTokens)
		if err != nil {
			unlock()
			return nil, err
		}
	}
	owner := ""
	if req.ModelRef != nil {
		owner = req.ModelRef.ConnectionID
	}
	input, err := inputMessage(req, caps, owner)
	if err != nil {
		unlock()
		return nil, agent.Invalid("attachments", err)
	}
	schema, output, err := outputOption(req.Output, caps)
	if err != nil {
		unlock()
		return nil, agent.Invalid("output", err)
	}
	runID := uuid.NewString()
	runCtx, cancel := context.WithCancel(ctx)
	st := newRunState(runID, req.SessionID, req.Mode)
	st.user = req.UserID
	st.taskID, _ = ctx.Value(hostedTaskKey{}).(string)
	st.taskCapture, _ = ctx.Value(hostedTaskCaptureKey{}).(*taskInputCapture)
	nativeOwner := nativeModelOwner(selected)
	st.native = nativeOwner != ""
	st.nativeEventLimit = rt.cfg.Session.EventLimit
	if st.nativeEventLimit <= 0 {
		st.nativeEventLimit = 1000
	}
	st.connectionID = owner
	st.secrets = rt.secretSnapshot()
	if key != "" {
		st.secrets = append(append([]string(nil), st.secrets...), key)
	}
	st.maxField = rt.maxField
	st.permission = req.Permission
	st.requireApproval = req.RequireApproval
	st.compaction = rt.cfg.Context.Compaction
	st.outputSchema = schema
	if rt.artifacts != nil {
		store, e := rt.Artifacts(req.UserID, req.SessionID)
		if e != nil {
			cancel()
			unlock()
			return nil, e
		}
		runCtx = context.WithValue(runCtx, artifactScopeKey{}, store)
	}
	if selected != nil {
		runCtx = context.WithValue(runCtx, turnModelKey{}, selected)
	}
	runCtx = withState(runCtx, st)
	runCtx = context.WithValue(runCtx, workspaceKey{}, workspace)
	runOpts := []trpcagent.RunOption{
		trpcagent.WithRequestID(runID),
		trpcagent.WithToolPermissionPolicyFunc(rt.toolPermission),
		trpcagent.WithRuntimeState(map[string]any{
			"grape_mcp_sets": rt.snapshotMCP(),
			"workspace":      workspace,
			"permission":     req.Permission,

			"mode": string(req.Mode),
		}),
	}
	if !st.native {
		// Native tool results must retain the provider's opaque call IDs.
		runOpts = append(runOpts, trpcplugin.WithPlugins(toolcallid.New()))
	}
	if selected != nil {
		runOpts = append(runOpts, trpcagent.WithModel(selected))
	}
	if output != nil {
		runOpts = append(runOpts, output)
	}
	if req.AgentID != "" {
		// tRPC resolves the name. An unknown name is an error from the
		// runner. Grape does not keep its own agent registry.
		runOpts = append(runOpts, trpcagent.WithAgentByName(req.AgentID))
	}
	if rt.turnDB != nil {
		if err := rt.ensureBaseline(runCtx, req.UserID, req.SessionID); err != nil {
			cancel()
			unlock()
			return nil, agent.Wrap(agent.ErrSession, "baseline", err)
		}
	}
	createdBinding, err := rt.beginNativeTurn(runCtx, req.UserID, req.SessionID, nativeOwner, runID)
	if err != nil {
		cancel()
		unlock()
		return nil, err
	}
	events, err := rt.runner.Run(
		runCtx,
		req.UserID,
		req.SessionID,
		input,
		runOpts...,
	)
	if err != nil {
		cancel()
		err = classifyRunError(err)
		// Selection and other Runner setup can fail synchronously. Once
		// persistence or execution starts, only completion or recovery may
		// clear the reservation.
		if st.native && events == nil && !st.nativeTurnStarted.Load() {
			if cleanupErr := rt.abortNativeReservation(runCtx, req.UserID, req.SessionID, nativeOwner, runID, createdBinding); cleanupErr != nil {
				err = errors.Join(err, cleanupErr)
			}
		}
		unlock()
		return nil, err
	}
	box := newEventBox(256)
	ch := make(chan agent.Event, 3)
	h := &runHandle{
		state:      st,
		id:         runID,
		events:     ch,
		box:        box,
		stop:       make(chan struct{}),
		resultDone: make(chan struct{}),
		cancel: func() error {
			cancel()
			if managed, ok := rt.runner.(runner.ManagedRunner); ok {
				managed.Cancel(runID)
			}
			return nil
		},
		enqueue: func(message string) error {
			return runner.EnqueueUserMessage(rt.runner, runID, model.NewUserMessage(message))
		},
	}
	rt.track(h)
	go func() {
		if box.pump(ch, h.stop, rt.eventHoldTimeout(), rt.eventIdleTimeout()) {
			h.noteStreamDelivered()
		} else {
			h.noteDeliveryClosed()
		}
		close(ch)
		rt.untrack(h)
	}()
	launched = true
	rt.running.Go(func() {
		defer cancelStart()
		defer stopLifetimeWatch()
		rt.forward(runCtx, req, runID, st, events, box, h, unlock)
		cancel()
		st.waitTools()
	})
	return h, nil
}

func classifyRunError(err error) error {
	if err == nil {
		return nil
	}
	return agent.Wrap(agent.ErrModel, "run", err)
}

func (rt *Runtime) forward(ctx context.Context, req agent.RunRequest, runID string, st *runState, in <-chan *event.Event, out *eventBox, h *runHandle, unlock func()) {
	defer rt.finishSession(req.UserID, req.SessionID, runID, st, unlock)
	defer out.close()
	conv := newConverter(runID, req.SessionID, rt.maxField, st.secrets)
	conv.state = st
	conv.schema = st.outputSchema
	conv.outputAuthor = rootAgentName
	if req.AgentID != "" {
		conv.outputAuthor = req.AgentID
	} else if rt.fixed != nil {
		conv.outputAuthor = rt.fixed.Info().Name
	}
	terminal := false
	selected, _ := ctx.Value(turnModelKey{}).(*countingModel)
	chatGPT := selected != nil && selected.chatGPT
	var providerFailure *model.ResponseError
	modelResponded := false
	emit := func(evt agent.Event) {
		if evt.RunID == "" {
			evt.RunID = runID
		}
		if evt.SessionID == "" {
			evt.SessionID = req.SessionID
		}
		evt = applyStop(st, evt)
		if evt.Kind == agent.EventCompleted && ctx.Err() != nil {
			evt.Kind = agent.EventCancelled
			evt.Payload = agent.MustPayload(agent.TerminalPayload{
				Status: string(agent.EventCancelled),
				Error:  ctx.Err().Error(),
			})
		}
		if evt.Kind == agent.EventCompleted && providerFailure != nil {
			evt.Kind = agent.EventFailed
			evt.Payload = agent.MustPayload(agent.TerminalPayload{Status: string(evt.Kind), Reason: agent.ReasonError, Error: conv.clean(providerFailure.Message)})
		}
		if evt.Kind == agent.EventCompleted && conv.schema != nil && !conv.validOutput {
			evt.Kind = agent.EventFailed
			evt.Payload = agent.MustPayload(agent.TerminalPayload{Status: string(evt.Kind), Reason: agent.ReasonError, Error: "missing, schema-invalid or redacted structured output"})
		}
		if evt.Kind == agent.EventCompleted {
			var err error
			switch {
			case st.native && (st.nativeWriteFailed.Load() || !modelResponded):
				err = errors.New("native model turn is not durable")
			case st.native:
				err = rt.completeNativeTurn(ctx, req.UserID, req.SessionID, runID)
			case rt.turnDB != nil:
				err = rt.recordTurn(ctx, rt.turnDB, req.UserID, req.SessionID, runID)
			}
			if err != nil {
				evt.Kind = agent.EventFailed
				evt.Payload = agent.MustPayload(agent.TerminalPayload{Status: string(evt.Kind), Reason: agent.ReasonError, Error: "cannot persist completed turn checkpoint"})
			}
		}
		if evt.Terminal() {
			if req.ModelRef != nil && rt.registry != nil {
				class := ""
				if value := st.httpClass.Load(); value != nil {
					class = *value
				}
				var body agent.TerminalPayload
				if json.Unmarshal(evt.Payload, &body) == nil {
					body.ConnectionID = req.ModelRef.ConnectionID
					body.Model = req.ModelRef.ModelID
					if evt.Kind == agent.EventFailed {
						body.ModelError = class
						if chatGPT && providerFailure != nil && providerFailure.Code != nil {
							var param string
							if providerFailure.Param != nil {
								param = *providerFailure.Param
							}
							_, body.ModelErrorCode, body.ModelErrorParam = infra.ChatGPTErrorDetails(modelaccess.Native{}, *providerFailure.Code, param)
						}
						body.ModelHTTPStatus = int(st.modelHTTPStatus.Load())
						if requestID := st.modelRequestID.Load(); requestID != nil {
							body.ModelRequestID = *requestID
						}
						if st.attachmentMismatch.Load() {
							body.ModelError = "attachment_scope"
						}
					}
					evt.Payload = agent.MustPayload(body)
				}
				if modelResponded && evt.Kind == agent.EventCompleted || evt.Kind == agent.EventFailed && class == "model_not_found" {
					if selected != nil && selected.binding != nil {
						_ = rt.registry.RecordResult(ctx, modelaccess.Native{}, *selected.binding, evt.Kind == agent.EventCompleted)
					}
				}
			}
			rt.finishSession(req.UserID, req.SessionID, runID, st, unlock)
			if h != nil {
				h.noteResult(evt, ctx.Err() == context.Canceled)
			}
		}
		if rt.journal != nil {
			_ = rt.journal.Append(evt)
		}
		out.push(evt)
		if evt.Terminal() {
			terminal = true
		}
	}
	flush := func() {
		for _, evt := range st.drain() {
			emit(conv.stamp(evt))
			if terminal {
				return
			}
		}
	}
	cancelled := ctx.Done()
	for {
		if terminal {
			go func() {
				for range in {
				}
			}()
			break
		}
		select {
		case evt, ok := <-in:
			if !ok {
				goto drained
			}
			flush()
			if terminal {
				continue
			}
			rt.observeLimit(st, evt)
			if evt != nil && evt.Response != nil && evt.InvocationID == st.rootInvocation() && !evt.IsRunnerCompletion() {
				if evt.Done && evt.Error != nil && (evt.Error.Type == model.ErrorTypeAPIError || evt.Error.Type == model.ErrorTypeStreamError) {
					providerFailure = evt.Error
				}
				if evt.Error == nil && evt.IsFinalResponse() && len(evt.Choices) > 0 {
					providerFailure = nil
					modelResponded = true
				}
			}
			if ctx.Err() != nil {
				conv.closeStatus = "cancelled"
			}
			for _, next := range conv.convert(evt) {
				emit(next)
				if terminal {
					break
				}
			}
		case <-cancelled:
			// Keep reading until the runner closes the channel. Its
			// completion is the terminal. A dropped completion is mapped
			// once, after the channel closes.
			cancelled = nil
		}
	}
drained:
	if !terminal {
		flush()
	}
	for _, evt := range st.drain() {
		if evt.Terminal() {
			continue
		}
		emit(conv.stamp(evt))
	}
	if !terminal {
		if ctx.Err() != nil {
			for _, next := range conv.closeOpenTools(nil, "cancelled") {
				emit(next)
			}
			emit(conv.stamp(agent.Event{
				RunID:     runID,
				SessionID: req.SessionID,
				Kind:      agent.EventCancelled,
				Time:      time.Now().UTC(),
				Payload: agent.MustPayload(agent.TerminalPayload{
					Status: string(agent.EventCancelled),
					Error:  ctx.Err().Error(),
				}),
			}))
		} else {
			emit(conv.stamp(agent.Event{
				RunID:     runID,
				SessionID: req.SessionID,
				Kind:      agent.EventFailed,
				Time:      time.Now().UTC(),
				Payload: agent.MustPayload(agent.TerminalPayload{
					Status: string(agent.EventFailed),
					Reason: agent.ReasonError,
				}),
			}))
		}
	}
}

func (rt *Runtime) eventHoldTimeout() time.Duration {
	d, err := config.Duration(rt.cfg.Context.EventHoldTimeout)
	if err != nil || d <= 0 {
		return 30 * time.Second
	}
	return d
}

func (rt *Runtime) eventIdleTimeout() time.Duration {
	d, err := config.Duration(rt.cfg.Context.EventIdleTimeout)
	if err != nil || d <= 0 {
		return 5 * time.Minute
	}
	return d
}

func (rt *Runtime) track(h *runHandle) {
	if rt == nil || h == nil {
		return
	}
	rt.mu.Lock()
	if rt.active == nil {
		rt.active = map[*runHandle]struct{}{}
	}
	rt.active[h] = struct{}{}
	rt.mu.Unlock()
}

func (rt *Runtime) untrack(h *runHandle) {
	if rt == nil || h == nil {
		return
	}
	rt.mu.Lock()
	delete(rt.active, h)
	rt.mu.Unlock()
}

func (rt *Runtime) stopPumps() {
	rt.mu.Lock()
	handles := make([]*runHandle, 0, len(rt.active))
	for h := range rt.active {
		handles = append(handles, h)
	}
	rt.mu.Unlock()
	for _, h := range handles {
		_ = h.Close()
	}
}

func (rt *Runtime) toolDrainTimeout() time.Duration {
	d, err := config.Duration(rt.cfg.Context.ToolDrainTimeout)
	if err != nil || d <= 0 {
		return 30 * time.Second
	}
	return d
}

// sessionKey is one app, user, and session. tRPC does not serialize
// concurrent runs, so grape keeps this lock. The entry is removed when
// its refcount hits zero.
type sessionKey struct {
	app     string
	user    string
	session string
}

type countedLock struct {
	mu   sync.Mutex
	refs int
}

// sessionHold is one run's claim on a session lock while its tools drain.
type sessionHold struct {
	runID  string
	unlock func()
	err    error
	st     *runState
}

func (rt *Runtime) sessionOf(user, session string) sessionKey {
	return sessionKey{app: rt.appName, user: user, session: session}
}

func (rt *Runtime) finishSession(user, session, runID string, st *runState, unlock func()) {
	key := rt.sessionOf(user, session)
	if st == nil {
		unlock()
		return
	}
	busy, owner := st.claimFinish()
	if !owner {
		return
	}
	if !busy {
		unlock()
		return
	}
	rt.mu.Lock()
	rt.holds[key] = &sessionHold{
		runID:  runID,
		unlock: unlock,
		st:     st,
		err:    fmt.Errorf("session %s is still finishing tool execution", session),
	}
	rt.mu.Unlock()
	timeout := rt.toolDrainTimeout()
	go func() {
		done := make(chan struct{})
		go func() {
			st.waitTools()
			close(done)
		}()
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-done:
			rt.releaseHold(key, runID)
		case <-timer.C:
			rt.mu.Lock()
			if hold := rt.holds[key]; hold != nil && hold.runID == runID {
				hold.err = fmt.Errorf("session %s is poisoned: a tool did not finish within %s", session, timeout)
			}
			rt.mu.Unlock()
		}
	}()
}

// ForceReleaseSession drops the current poisoned or draining lock.
// It refuses while a tool, streaming reader, or child may still be running
// unless AcceptConcurrentTools is set. That flag is not safe recovery.
// An older run cannot release a later run's lock.
func (rt *Runtime) ForceReleaseSession(sessionID string, rel agent.SessionRelease) error {
	if rt == nil {
		return fmt.Errorf("runtime is nil")
	}
	if rel.UserID == "" || sessionID == "" {
		return agent.Invalid("session", fmt.Errorf("user_id and session_id are required"))
	}
	key := rt.sessionOf(rel.UserID, sessionID)
	rt.mu.Lock()
	hold := rt.holds[key]
	runID := ""
	var st *runState
	if hold != nil {
		runID = hold.runID
		st = hold.st
	}
	rt.mu.Unlock()
	busy := st != nil && st.toolBusy()
	if runID == "" || (rel.RunID != "" && rel.RunID != runID) {
		return agent.Wrap(agent.ErrSession, "force_release", fmt.Errorf("session %s has no matching drain", sessionID))
	}
	if busy && !rel.AcceptConcurrentTools {
		return agent.Wrap(agent.ErrSession, "session", fmt.Errorf("session %s has a tool still running; ForceRelease is not safe recovery", sessionID))
	}
	if !rt.releaseHold(key, runID) {
		return agent.Wrap(agent.ErrSession, "force_release", fmt.Errorf("session %s has no matching drain", sessionID))
	}
	return nil
}

func (rt *Runtime) releaseHold(key sessionKey, runID string) bool {
	rt.mu.Lock()
	hold := rt.holds[key]
	if hold == nil || hold.runID != runID {
		rt.mu.Unlock()
		return false
	}
	delete(rt.holds, key)
	unlock := hold.unlock
	rt.mu.Unlock()
	if unlock != nil {
		unlock()
	}
	return true
}

func (rt *Runtime) lockSession(ctx context.Context, user, session string) (func(), error) {
	key := rt.sessionOf(user, session)
	rt.mu.Lock()
	if rt.closed {
		rt.mu.Unlock()
		return nil, agent.Invalid("start", fmt.Errorf("runtime is closed"))
	}
	if hold := rt.holds[key]; hold != nil && hold.err != nil {
		err := hold.err
		rt.mu.Unlock()
		return nil, agent.Wrap(agent.ErrSession, "session", err)
	}
	lk := rt.locks[key]
	if lk == nil {
		lk = &countedLock{}
		rt.locks[key] = lk
	}
	lk.refs++
	rt.mu.Unlock()
	drop := func() {
		rt.mu.Lock()
		lk.refs--
		if lk.refs <= 0 {
			delete(rt.locks, key)
		}
		rt.mu.Unlock()
	}
	unlock := func() {
		lk.mu.Unlock()
		drop()
	}
	if rt.reject {
		if !lk.mu.TryLock() {
			drop()
			return nil, agent.Wrap(agent.ErrSession, "session", fmt.Errorf("session %s already has an active run", session))
		}
		return unlock, nil
	}
	locked := make(chan struct{})
	go func() {
		lk.mu.Lock()
		close(locked)
	}()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-locked:
			return unlock, nil
		case <-ctx.Done():
			go func() {
				<-locked
				lk.mu.Unlock()
				drop()
			}()
			return nil, agent.Wrap(agent.ErrRunCancelled, "session", ctx.Err())
		case <-ticker.C:
			rt.mu.Lock()
			var err error
			if hold := rt.holds[key]; hold != nil {
				err = hold.err
			}
			rt.mu.Unlock()
			if err != nil {
				go func() {
					<-locked
					lk.mu.Unlock()
					drop()
				}()
				return nil, agent.Wrap(agent.ErrSession, "session", err)
			}
		}
	}
}

// beginSessionOperation registers callers that use the session database or
// recovery resources outside a Runner turn. Cancellation stops new work;
// callers can still finish an already committed change before releasing done.
func (rt *Runtime) beginSessionOperation(ctx context.Context) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.closed {
		return nil, nil, agent.Invalid("session", errors.New("runtime is closed"))
	}
	rt.starting.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(rt.lifetime, cancel)
	return ctx, func() {
		stop()
		cancel()
		rt.starting.Done()
	}, nil
}

// DeleteSession removes one session.
func (rt *Runtime) DeleteSession(ctx context.Context, userID, sessionID string) error {
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	unlock, err := rt.lockSession(ctx, userID, sessionID)
	if err != nil {
		return err
	}
	defer unlock()
	err = rt.sessions.DeleteSession(ctx, session.Key{
		AppName:   rt.appName,
		UserID:    userID,
		SessionID: sessionID,
	})
	if err != nil {
		return agent.Wrap(agent.ErrSession, "delete", err)
	}
	if _, err := rt.nativeDB.ExecContext(context.WithoutCancel(ctx), "DELETE FROM grape_native_sessions WHERE "+nativeSessionScope, rt.appName, userID, sessionID); err != nil {
		return agent.Wrap(agent.ErrSession, "delete native session", err)
	}
	if _, err := rt.nativeDB.ExecContext(context.WithoutCancel(ctx), "DELETE FROM grape_task_inputs WHERE "+nativeSessionScope, rt.appName, userID, sessionID); err != nil {
		return agent.Wrap(agent.ErrSession, "delete task inputs", err)
	}
	if _, err := rt.nativeDB.ExecContext(context.WithoutCancel(ctx), "DELETE FROM grape_history_search_fts WHERE docid IN (SELECT id FROM session_events WHERE "+nativeSessionScope+")", rt.appName, userID, sessionID); err != nil {
		return agent.Wrap(agent.ErrSession, "delete search index", err)
	}
	return nil
}

// MCPStatus reports each configured server after New. Stdio servers that
// were launched have Isolation "none".
func (rt *Runtime) MCPStatus() []mcp.Status {
	if rt == nil {
		return nil
	}
	rt.mcpMu.RLock()
	defer rt.mcpMu.RUnlock()
	out := make([]mcp.Status, len(rt.mcpStatus))
	copy(out, rt.mcpStatus)
	for i := range out {
		out[i].Tools = slices.Clone(out[i].Tools)
	}
	return out
}

// Close stops accepting work, cancels active operations, and releases owned
// resources. If shutdown is still in progress, a later Close can observe its result.
func (rt *Runtime) Close() error {
	if rt == nil {
		return nil
	}
	rt.closeOnce.Do(func() {
		rt.mu.Lock()
		rt.closed = true
		rt.closeDone = make(chan struct{})
		if rt.cancelLifetime != nil {
			rt.cancelLifetime()
		}
		host := rt.taskHost
		rt.mu.Unlock()
		if host != nil {
			host.beginClose()
		}
		go func() {
			defer close(rt.closeDone)
			rt.starting.Wait()
			rt.stopPumps()
			if host != nil {
				<-host.done
				rt.closeErr = host.Err()
			}
			rt.running.Wait()
			rt.closeErr = errors.Join(rt.closeErr, rt.releaseResources())
		}()
	})
	select {
	case <-rt.closeDone:
		return rt.closeErr
	case <-time.After(taskGoroutineWait):
		return agent.ErrShutdownIncomplete
	}
}

// releaseResources also handles a partially constructed instance. Services and
// tool sets published here are owned by Core; the Registry and supplied model are borrowed.
func (rt *Runtime) releaseResources() (err error) {
	if rt.cancelLifetime != nil {
		rt.cancelLifetime()
	}
	if rt.runner != nil {
		err = errors.Join(err, rt.runner.Close())
	}
	if rt.evolution != nil {
		err = errors.Join(err, rt.evolution.Close())
	}
	for _, set := range rt.mcpSets {
		err = errors.Join(err, set.Close())
	}
	if rt.exec != nil {
		err = errors.Join(err, rt.exec.closeSkillExecutors())
	}
	for _, dir := range rt.extraRoots {
		err = errors.Join(err, dir.Close())
	}
	if rt.sessions != nil {
		err = errors.Join(err, rt.sessions.Close())
	} else if rt.nativeDB != nil {
		err = errors.Join(err, rt.nativeDB.Close())
	}
	return err
}

type runHandle struct {
	state    *runState
	id       string
	events   <-chan agent.Event
	cancel   func() error
	enqueue  func(string) error
	box      *eventBox
	stop     chan struct{}
	stopOnce sync.Once

	mu         sync.Mutex
	result     agent.RunStatus
	resultDone chan struct{}
	userCancel bool
}

func (h *runHandle) noteResult(evt agent.Event, startCanceled bool) {
	if h == nil || !evt.Terminal() {
		return
	}
	var body agent.TerminalPayload
	_ = json.Unmarshal(evt.Payload, &body)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.result.Status != "" {
		return
	}
	delivery := h.result.Delivery
	if h.resultDone != nil {
		defer close(h.resultDone)
	}
	h.result = agent.RunStatus{
		ConnectionID: body.ConnectionID, Model: body.Model, ModelError: body.ModelError,
		ModelErrorCode: body.ModelErrorCode, ModelErrorParam: body.ModelErrorParam,
		ModelHTTPStatus: body.ModelHTTPStatus, ModelRequestID: body.ModelRequestID,
		Status:  body.Status,
		Error:   body.Error,
		Reason:  body.Reason,
		Scope:   body.Scope,
		AgentID: body.AgentID,
	}
	if h.result.Status == "" {
		h.result.Status = string(evt.Kind)
	}
	if evt.Kind == agent.EventCancelled && h.result.Cause == "" && (h.userCancel || startCanceled) {
		h.result.Cause = agent.CauseUser
	}
	if delivery == agent.DeliveryAbandoned {
		h.result.Delivery = delivery
		if evt.Kind == agent.EventCancelled && !h.userCancel {
			h.result.Cause = agent.CauseDelivery
		}
	} else {
		h.result.Delivery = agent.DeliveryOpen
	}
}

func (h *runHandle) noteStreamDelivered() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.result.Delivery = agent.DeliveryDelivered
}

func (h *runHandle) noteDeliveryClosed() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.result.Delivery != agent.DeliveryDelivered {
		h.result.Delivery = agent.DeliveryAbandoned
	}
}

func (h *runHandle) Status() agent.RunStatus {
	if h == nil {
		return agent.RunStatus{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.result.Status == "" {
		delivery := h.result.Delivery
		if delivery == "" {
			delivery = agent.DeliveryOpen
		}
		return agent.RunStatus{Status: agent.StatusPending, Delivery: delivery}
	}
	return h.result
}

func (h *runHandle) Wait(ctx context.Context) (agent.RunStatus, error) {
	if h == nil {
		return agent.RunStatus{}, nil
	}
	if status := h.Status(); status.Status != agent.StatusPending {
		return status, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return agent.RunStatus{}, err
	}
	select {
	case <-h.resultDone:
		return h.Status(), nil
	case <-ctx.Done():
		return agent.RunStatus{}, ctx.Err()
	}
}

// Close unblocks the event pump and drops events still buffered.
// A live consumer should read Events until the terminal event. Close is
// for an abandoned handle. The pump also exits after the run finishes
// and the queued events have been delivered.
func (h *runHandle) Close() error {
	if h == nil || h.stop == nil {
		return nil
	}
	h.stopOnce.Do(func() {
		h.mu.Lock()
		pending := h.result.Status == ""
		if h.result.Delivery != agent.DeliveryDelivered {
			h.result.Delivery = agent.DeliveryAbandoned
		}
		h.mu.Unlock()
		if pending && h.cancel != nil {
			_ = h.cancel()
		}
		if h.box != nil {
			h.box.abandon()
		}
		close(h.stop)
	})
	return nil
}

func (h *runHandle) ID() string                 { return h.id }
func (h *runHandle) Events() <-chan agent.Event { return h.events }
func (h *runHandle) Cancel() error {
	if h == nil || h.cancel == nil {
		return nil
	}
	h.mu.Lock()
	h.userCancel = true
	h.mu.Unlock()
	return h.cancel()
}
func (h *runHandle) Enqueue(message string) error {
	if h.enqueue == nil {
		return agent.Wrap(agent.ErrInvalidConfig, "enqueue", fmt.Errorf("runner cannot steer"))
	}
	return h.enqueue(message)
}

// Compile-time check that the concrete handle satisfies the public interface.
var _ agent.RunHandle = (*runHandle)(nil)
var _ agent.Runtime = (*Runtime)(nil)
