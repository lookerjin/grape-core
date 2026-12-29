# Model infrastructure

The SDK has three independent entry points. `model/catalog` serves discovery data. `model.Registry` owns account-scoped connections, credentials and model selections. `runtime/trpc` binds a selection to one native Agent Run. Products can open any of these without an account or network access.

## Connect a product

The host authenticates the user and supplies trusted application configuration. Create a registry scoped to that principal, keep it open for the Runtime's lifetime, then close the Runtime before the registry. Separate processes may open the same registry database. Choose an absolute path in a directory controlled by the application. Any process with arbitrary filesystem or native code access to a user's account is outside this boundary.

```go
scope := model.Scope{App: "my-desktop", User: authenticatedUser}
registry, err := model.Open(model.Options{Scope: scope, Database: absoluteDBPath})
if err != nil { return err }
defer registry.Close()

// Run this step when the user explicitly creates a connection.
conn, err := registry.AddEnv(ctx, model.Provider{
    ID: "openai", Protocol: model.Chat, Endpoint: "https://api.openai.com/v1",
}, "Personal", "MY_OPENAI_KEY")
if err != nil { return err }

rt, err := trpcruntime.New(trpcruntime.Options{
    AppName: scope.App, ModelRegistry: registry, DataDir: appDataDir,
})
if err != nil { return err }
defer rt.Close()

ref := model.Ref{ConnectionID: conn.ID, ModelID: selectedModel}
handle, err := rt.Start(ctx, agent.RunRequest{
    UserID: scope.User, SessionID: sessionID, ModelRef: &ref, Message: prompt,
})
if err != nil { return err }
for event := range handle.Events() { consume(event) }
```

* `AddKey` stores a direct API key in the supplied `model.Store`. The default is the operating system keychain. `AddEnv` stores only an environment-variable name. A headless host can explicitly supply `&model.MemoryStore{}` for ephemeral credentials or its own secure store. Use the same backend after restart. A keychain error is surfaced to the caller.
* `List`, `SetEnabled`, `Remove`, `CredentialStatus` and `SetDefault` act on the registry's principal. Changing an endpoint or account requires creating a connection with a distinct ID. Authenticate the principal independently of `RunRequest.UserID`. A registry-bound Runtime verifies both app and user before resolving a selection.
* `SetDefault` persists the selection for subsequent runs. Explicit `ModelRef` overrides it. Selecting both `ModelName` and `ModelRef` is an error. An installed registry never falls back to an environment-configured account when resolution fails. TaskHost snapshots the default on submission. Core-built plugin agents and ordinary subagents inherit the native model override. Explicit subagent models stay pinned.
* Without a registry, the single-provider config and injected model entry points continue to work. `New` can open the SQLite session, inspect tools and serve management operations before login. A model-dependent `Start` reports `model.ErrNotConfigured`, `model.ErrCredentialUnavailable` or `model.ErrReauth` as applicable. No placeholder API key or process-wide environment change is needed.
* `agent.RunInspector.ContextStatus()` includes the actual root model and connection ID once the root request is projected. `RunStatus.ModelError` classifies recognized registry-backed terminal HTTP failures, including authentication, rate limits, explicit quota exhaustion and model-not-found responses. Provider error bodies are removed before native error reporting.
* An uploaded file reference must carry its owning `Attachment.ConnectionID` in a registry run. Inline bytes have no provider account binding. Session history and `ReadAttachment` preserve the owner. When a different connection projects that file the model call fails before transport. Returning to the original connection restores access while the provider file exists. To use another account independently, attach appropriate files in a fresh session. Core does not upload or transfer provider files.

## Catalog and availability

`catalog.Open` loads the last validated cache or an embedded eight-provider snapshot. It never starts a network request. Use `List()` and `Status()` immediately. Run `Refresh(ctx)` in a product-owned goroutine for asynchronous updates. It returns the new status or an error. The status digest identifies the accepted content version. Failure retains the previous snapshot.

Supply an application-controlled `SourcesPath` to replace the embedded YAML. Each enabled source has an ID, priority, format and either an absolute file path or an HTTPS URL. A positive timeout bounds each HTTP attempt. `max_bytes` uses bytes. The loader rejects redirects. Explicit `AllowLoopbackHTTP` is limited to numeric loopback addresses. `Offline` disables every HTTP source. Set `TTL` to skip refreshes inside a freshness window. HTTP validators, bounded retries for transient status codes, content digests and atomic cache replacement protect the previous catalog. A bad source configuration is reported in `Status.Warning`. Trusted custom parsers and model overrides are accepted through `catalog.Options`; an override is a complete record, including its own unknown fields.

Models.dev pricing is published per million tokens. Optional capability flags distinguish unknown from false. Published metadata and endpoint hints do not establish account entitlement. `model.BuiltinProviders()` supplies separately maintained inference destinations. Custom provider IDs and model IDs need no public catalog entry. Do not construct a credential-bearing endpoint from untrusted discovery data or workspace settings.

`registry.Discover(ctx, connectionID)` queries the selected connection's authenticated models endpoint, atomically persists the normalized ordered model list for offline reads, and returns `ErrDiscoveryUnsupported` for protocols without a models endpoint. Advertised models initially have unknown availability. `registry.AccountCatalog(ctx, connectionID)` reads that persisted snapshot offline without contacting the network or rotating tokens; it distinguishes `unsupported`, `none`, and `ready` (including a successful empty list when `DiscoveredAt` is set), fails closed when the connection is disabled, unauthorized, or bound to a different credential identity, and never grants inference authorization. `registry.Models(ctx, connectionID)` independently reads durable, timestamped inference observations offline. A successful completed inference provides positive evidence. Only a model-specific not-found response records unavailability. Observed availability is joined by model ID only for models present in the catalog; delisted observed models are not merged back into the catalog. These observations are historical and may go stale.

The embedded snapshot was selected from the Models.dev API on 2026-11-11. The selected provider and model keys are present in `model/catalog/snapshot.json`. To regenerate, select those same keys from the configured source and retain the identity, modalities, capabilities, limits, costs and update dates. Upstream licensing accompanies the snapshot in `model/catalog/LICENSE.models-dev`.

## OAuth

Register the consuming application with the provider. For Hugging Face, configure `model.HuggingFace(clientID, clientSecret)` in `model.Options.OAuth`. Supply only the credentials appropriate to that application's registration. An application that cannot keep a client secret must use a registration permitted for its client type. The adapter uses the account's authenticated userinfo subject and requests the inference scope. Core verifies the signed ID token's issuer, audience, expiry and subject. Browser callbacks must also match the pending nonce. The authenticated router uses Chat Completions. Catalog providers cannot change these OAuth destinations.

1. Call `BeginLogin(ctx, providerID, registeredLoopbackURL)` or `BeginDevice(ctx, providerID)`. The PKCE flow owns its loopback listener. Port zero selects an available port when permitted by the provider's registration. The product presents `login.Challenge.URL` and the device user code when present.
2. Call `login.Complete(label)` to await login, or `Cancel()` to abandon it. This returns the connection only after an authenticated userinfo response identifies the account. Reauthorization of the same subject under the same registration retains its connection ID. Distinct registrations or accounts receive distinct connections.
3. Use `Discover` or explicitly select a model. Starting an OAuth background task or enabling automatic Evolution with OAuth also requires `AllowBackground(ctx, connectionID, true)` following the user's consent. Inference refreshes tokens at the request boundary. A SQLite write transaction coordinates rotation across registry handles using the same database and store. Rejected refresh grants require user interaction.
4. `Remove` removes the local connection and secret. The user can revoke the application at the provider. Hugging Face's discovery document does not advertise a token revocation endpoint.

| Path | Verification |
| --- | --- |
| API-key chat, Anthropic Messages, Gemini | Native tRPC protocol adapters. Deterministic local HTTP tests. |
| OAuth PKCE, device authorization, scoped discovery, refresh, streaming and tool calls | Local OAuth and inference servers exercise actual HTTP exchanges, the tRPC runner and a real workspace tool. |
| Hugging Face production OAuth | Official OAuth and inference endpoints configured. Real user consent, subscription entitlements and production model calls require an application registration and eligible account. |
| API-key Responses and Sign in with ChatGPT | Local HTTP/SSE and OAuth/JWKS tests exercise the public Registry, Core Runtime, tRPC Runner and SQLite. Live ChatGPT authorization and plan usage require a separately authorized test. |

## Responses with an API key

Use `model.Responses` in an explicit Registry connection created with `AddKey` or `AddEnv`. Use a trusted Responses base URL such as `https://api.openai.com/v1`, then choose a new session and pass its `ModelRef` to `Start`. Existing `model.Chat` connections retain their Chat Completions behavior.

Core uses the upstream tRPC Responses model for both API-key and ChatGPT plan connections. It keeps client-managed native items in SQLite with `store=false` on the wire. These items include encrypted reasoning when returned by the provider, complete assistant and function-call items, and the associated tool results. Public session history, run events and the journal carry display projections. The native SQLite file can still contain sensitive user, assistant and tool text. Keep it in an application-controlled directory and give access only to processes trusted with the conversation.

A Responses session is bound to its app, local principal, connection, endpoint and model. Changing an API key, even in the same environment variable, requires a new session. Switching to another ChatGPT registration or inference protocol also requires a new session. Reauthorization of the same verified registration retains the connection. Opening a new Responses session requires a fresh session ID. Completed checkpoints preserve ownership when forked or rewound. Native state requires a Registry connection, which Core-built subagents can inherit. Keep a single writer per native session. During development, upgrade Core and Grape CLI together.

Core loads the whole native session before the upstream message-aware history projection. It fails closed when the saved history exceeds `session.event_limit` (1,000 events by default) or a native turn remains unfinished. An event-limit rejection occurs before the turn starts, so the caller can raise the limit and retry. A synchronous Runner rejection before any input append or execution hook also permits retry in the same session. Use `context.max_history_messages` for prompt projection. Completed rounds can be omitted by message limits, and enabled compaction can shorten tool results. Those settings change the model's supplied context. With `TurnCheckpoints` enabled, use a completed checkpoint to fork or rewind after a failed run. Otherwise start a fresh session. Tool side effects have their own recovery and idempotency requirements. A failed or interrupted turn never triggers automatic replay of local tools.

## Sign in with ChatGPT

The embedding application must be eligible for the [official OSS integration](https://developers.openai.com/siwc/token-sharing-open-source) and comply with the [Sign in with ChatGPT terms](https://openai.com/policies/sign-in-with-chatgpt-terms/). Opt in with `model.Options.ChatGPT = &model.ChatGPTOptions{AppName: "Actual product name"}`. The identity of the local principal still comes from the embedding application. Use a persistent Registry database and a secure `Store` owned by the app.

1. Call `BeginChatGPTLogin(ctx, model.ChatGPTLoginOptions{})`. Present `login.Challenge.URL` in the user's system browser. Core listens on `127.0.0.1` with an available port and validates state, PKCE, and the signed ID-token identity. Pass a lifetime context that remains active through `Complete`, or call `Cancel` to abandon the flow.
2. Call `login.Complete(label)`. Keep `Connection.ID` with the selected account. A completed identity login with no plan consent reports `sharing_disabled` via `CredentialStatus`. `Discover` and `Resolve` return `ErrPlanNotAuthorized` for this state. To reauthorize, supply `ChatGPTLoginOptions.ConnectionID`. Set `Reconsent` only after the user explicitly asks to enable plan usage. When a new registration is issued but its one-time exchange or verification fails, `Complete` can return the pending connection along with the error. `CredentialStatus` reports `authorization_pending` for this state, and the pending connection is unusable until a later verified login.
3. Call `Discover(ctx, id)` after consent. SIWC lists displayable models in server order and returns `AccountModel.DisplayName` alongside the slug. Select that slug as `ModelRef.ModelID`. Call `Start` only for the selected account and a user-initiated request. Core does not enable SIWC for TaskHost or automatic Evolution.
4. Cancel active run handles before signing out. An in-progress refresh exchange and identity check have a deadline. The SQLite writer lock protects credential writeback so sign-out can revoke the current grant. `SignOutChatGPT(ctx, id)` stops new requests, attempts to revoke the refresh token, clears local tokens and retains the registration for a later sign-in, reporting `signed_out` via `CredentialStatus`. `ErrRevocationUnconfirmed` means the user should check ChatGPT's connection settings. Invalidated grants that require reauthorization report `reauth_required`. Use `Remove` to forget the local connection after sign-out.

The first credential read runs outside the Registry's SQLite writer lock. A credential that can be used immediately requires no writer lock. The `Store` interface, including the default Keychain, does not support cancellation. The caller can still wait for a blocked read to return. While refresh, sign-out or sign-in holds the writer lock for credential validation or updates, a blocked store operation can delay other Registry writes. A network deadline does not interrupt these store operations.

SIWC forces upstream HTTP streaming with `store:false` and permits text plus Core-controlled local function tools in a namespace. Its initial capability set omits attachments, structured outputs and explicit sampling or reasoning settings. The provider's hosted tools and alternate billing paths are outside this connection. Terminal errors can include a sanitized `ModelError`, HTTP status and request ID. SIWC exposes recognized protocol codes in `ModelErrorCode` and recognized request field names in `ModelErrorParam` when supplied by the provider. Unknown codes and parameters, and upstream error messages, stay out of public events and run status. [ChatGPT Usage](https://chatgpt.com/settings/usage) lets the user manage plan use. The SDK integrates the local browser and credential flow. It has no credential export or cross-host import API.

For a separately authorized live test, the app owner must confirm eligibility and the actual app name, and an eligible user must choose their account or workspace and personally complete consent in the system browser. Verify the model list with that connection. Obtain separate approval for inference before running a small text request and a read-only local tool round against the chosen model. Then check ChatGPT Usage and sign out. Use a dedicated test data directory and store for this test.

## Headless example

Run the example from the Core checkout. `GRAPE_MODEL_DATA` can select an absolute local directory.

```sh
go run ./examples/models catalog
go run ./examples/models refresh
go run ./examples/models add-env https://api.openai.com/v1 OPENAI_API_KEY MODEL_ID
go run ./examples/models run 'List the workspace files using the file tool.'
```

For OAuth, set the registered application's `HF_CLIENT_ID` and, when applicable, `HF_CLIENT_SECRET` locally. Run `go run ./examples/models device MODEL_ID`, then repeat the same `run` command in a new process. Browser-based PKCE uses `login MODEL_ID` and an exact registered loopback URI in `HF_CALLBACK`. Use `accounts` to inspect saved connections and `logout CONNECTION_ID` to remove one. The example uses the system keychain for durable login.
