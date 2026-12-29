package model

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/internal/modelaccess"
)

// ErrDiscoveryUnsupported reports that a connection's protocol has no model listing endpoint.
var ErrDiscoveryUnsupported = errors.New("model discovery not supported for this connection")

// AccountModel is local to one connection. Discovery alone leaves availability unknown.
type AccountModel struct {
	ID, Availability, Source string
	ObservedAt               time.Time
	DisplayName              string
}

// AccountCatalog is the locally persisted model discovery snapshot for one connection.
// Reading it never contacts the network or rotates tokens, and never authorizes inference.
// Status is "unsupported", "none", or "ready". A "ready" snapshot matches the connection's
// current local credential identity (including a successful empty list when DiscoveredAt is set),
// but does not imply live online verification or inference authorization.
type AccountCatalog struct {
	Status       string
	Source       string
	DiscoveredAt time.Time
	Models       []AccountModel
}

type catalogEntry struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name,omitempty"`
}

// Models lists last observed model selections for the connection's current local credential
// identity without contacting the provider.
func (r *Registry) Models(ctx context.Context, id string) ([]AccountModel, error) {
	c, env, e := r.connection(ctx, r.db, id)
	if e != nil {
		return nil, e
	}
	if c.Disabled {
		return nil, nil
	}
	owner, err := r.catalogOwner(ctx, r.db, c, env)
	if err != nil || owner == "" {
		return nil, nil
	}
	return r.observations(ctx, r.db, id, owner)
}

func (r *Registry) observations(ctx context.Context, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, id, owner string) ([]AccountModel, error) {
	if owner == "" {
		return nil, nil
	}
	rows, e := db.QueryContext(ctx, "SELECT model,status,observed FROM model_observations WHERE connection=? AND owner=? ORDER BY model", id, owner)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []AccountModel
	for rows.Next() {
		var m AccountModel
		var ts string
		if e = rows.Scan(&m.ID, &m.Availability, &ts); e != nil {
			return nil, e
		}
		m.Source = "inference"
		m.ObservedAt, e = time.Parse(time.RFC3339Nano, ts)
		if e != nil {
			return nil, e
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// RecordResult records a completed native model invocation or a model-specific rejection
// bound to the actual credential identity carried by the resolved binding.
func (r *Registry) RecordResult(ctx context.Context, _ modelaccess.Native, binding Binding, available bool) error {
	owner := binding.ObservationOwner(modelaccess.Native{})
	if owner == "" || binding.Ref.ConnectionID == "" || binding.Ref.ModelID == "" {
		return ErrReauth
	}
	status := "unavailable"
	if available {
		status = "available"
	}
	_, e := r.db.ExecContext(ctx, `INSERT OR REPLACE INTO model_observations(connection,owner,model,observed,status)
		SELECT id,?,?,?,? FROM model_connections WHERE id=? AND app=? AND user=?`,
		owner, binding.Ref.ModelID, time.Now().UTC().Format(time.RFC3339Nano), status, binding.Ref.ConnectionID, r.scope.App, r.scope.User)
	return e
}

func (r *Registry) supportsDiscovery(c Connection) bool {
	return c.Method == "oauth" || c.Method == chatGPTMethod || c.Provider.Protocol == Chat || c.Provider.Protocol == Responses
}

func (r *Registry) hashCatalogIdentity(secret, method string, c Connection, extra ...string) string {
	parts := make([]string, 0, 7+len(extra))
	parts = append(parts, method, r.scope.App, r.scope.User, c.ID, c.Provider.ID, c.Provider.Endpoint, string(c.Provider.Protocol))
	parts = append(parts, extra...)
	data, _ := json.Marshal(parts)
	if secret != "" {
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(data)
		return hex.EncodeToString(mac.Sum(nil))
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (r *Registry) chatGPTOwner(c Connection, saved chatGPTSession) string {
	return r.hashCatalogIdentity("", chatGPTMethod, c, saved.ClientID, saved.Subject, saved.Revision)
}

func (r *Registry) catalogOwner(ctx context.Context, db connectionReader, c Connection, env string) (string, error) {
	switch c.Method {
	case "environment":
		secret := os.Getenv(env)
		if secret == "" {
			return "", ErrCredentialUnavailable
		}
		return r.hashCatalogIdentity(secret, "environment", c, env), nil
	case "api_key":
		secret, err := r.store.Get(r.secretID(c.ID))
		if err != nil || secret == "" {
			return "", ErrCredentialUnavailable
		}
		return r.hashCatalogIdentity(secret, "api_key", c), nil
	case "oauth":
		p, ok := r.oauth[c.Provider.ID]
		if !ok || p.provider != c.Provider {
			return "", ErrReauth
		}
		var subject string
		if err := db.QueryRowContext(ctx, "SELECT subject FROM model_connections WHERE id=? AND app=? AND user=?", c.ID, r.scope.App, r.scope.User).Scan(&subject); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return "", ErrNotConfigured
			}
			return "", err
		}
		raw, err := r.store.Get(r.secretID(c.ID))
		if err != nil || raw == "" {
			return "", ErrCredentialUnavailable
		}
		var cred credential
		if json.Unmarshal([]byte(raw), &cred) != nil || cred.Registration != p.registration() || cred.Reauth || cred.Token == nil {
			return "", ErrReauth
		}
		if !cred.Token.Valid() && cred.Token.RefreshToken == "" {
			return "", ErrReauth
		}
		return r.hashCatalogIdentity("", "oauth", c, cred.Registration, subject), nil
	case chatGPTMethod:
		if r.chatGPT == nil || c.Provider != r.chatGPT.provider.provider {
			return "", ErrReauth
		}
		saved, err := r.readChatGPT(c.ID)
		if err != nil {
			return "", err
		}
		switch saved.status() {
		case "ready":
		case "refresh_required":
			if saved.VerifyAt.IsZero() && saved.RefreshToken == "" {
				return "", ErrReauth
			}
		case "sharing_disabled":
			return "", ErrPlanNotAuthorized
		default:
			return "", ErrReauth
		}
		return r.chatGPTOwner(c, saved), nil
	default:
		return "", ErrNotConfigured
	}
}

type discoveryOwnerKey struct{}

func withDiscoveryOwner(ctx context.Context, dst *string) context.Context {
	return context.WithValue(ctx, discoveryOwnerKey{}, dst)
}

func recordDiscoveryOwner(ctx context.Context, owner string) {
	if dst, ok := ctx.Value(discoveryOwnerKey{}).(*string); ok && dst != nil {
		*dst = owner
	}
}

func (r *Registry) projectCatalogModels(ctx context.Context, id, owner string, entries []catalogEntry) ([]AccountModel, error) {
	known, err := r.observations(ctx, r.db, id, owner)
	if err != nil {
		return nil, err
	}
	observed := make(map[string]AccountModel, len(known))
	for _, v := range known {
		observed[v.ID] = v
	}
	out := make([]AccountModel, 0, len(entries))
	for _, entry := range entries {
		item, ok := observed[entry.ID]
		if !ok {
			item = AccountModel{ID: entry.ID, Availability: "unknown", Source: "provider"}
		}
		item.DisplayName = entry.DisplayName
		out = append(out, item)
	}
	return out, nil
}

// AccountCatalog reads the last locally persisted discovery snapshot without contacting the
// network or rotating tokens. It fails closed when the connection is disabled, unauthorized,
// or bound to a different credential identity.
func (r *Registry) AccountCatalog(ctx context.Context, id string) (AccountCatalog, error) {
	c, env, err := r.connection(ctx, r.db, id)
	if err != nil {
		return AccountCatalog{}, err
	}
	if !r.supportsDiscovery(c) {
		return AccountCatalog{Status: "unsupported"}, nil
	}
	if c.Disabled {
		return AccountCatalog{Status: "none"}, nil
	}
	owner, err := r.catalogOwner(ctx, r.db, c, env)
	if err != nil {
		return AccountCatalog{Status: "none"}, nil
	}
	var source, discoveredRaw, modelsJSON, savedOwner string
	err = r.db.QueryRowContext(ctx,
		"SELECT source,discovered_at,models_json,owner FROM model_catalog_snapshots WHERE connection=?",
		c.ID,
	).Scan(&source, &discoveredRaw, &modelsJSON, &savedOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return AccountCatalog{Status: "none"}, nil
	}
	if err != nil {
		return AccountCatalog{}, err
	}
	if discoveredRaw == "" || subtle.ConstantTimeCompare([]byte(savedOwner), []byte(owner)) != 1 {
		return AccountCatalog{Status: "none"}, nil
	}
	discoveredAt, err := time.Parse(time.RFC3339Nano, discoveredRaw)
	if err != nil {
		return AccountCatalog{Status: "none"}, nil
	}
	var entries []catalogEntry
	if err := json.Unmarshal([]byte(modelsJSON), &entries); err != nil {
		return AccountCatalog{Status: "none"}, nil
	}
	models, err := r.projectCatalogModels(ctx, c.ID, owner, entries)
	if err != nil {
		return AccountCatalog{}, err
	}
	return AccountCatalog{
		Status:       "ready",
		Source:       source,
		DiscoveredAt: discoveredAt,
		Models:       models,
	}, nil
}

func (r *Registry) beginDiscovery(ctx context.Context, id, startOwner string) (string, int64, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return "", 0, err
	}
	defer tx.Rollback()
	c, env, err := r.connection(ctx, tx, id)
	if err != nil {
		return "", 0, err
	}
	if c.Disabled {
		return "", 0, ErrNotConfigured
	}
	currentOwner, err := r.catalogOwner(ctx, tx, c, env)
	if err != nil {
		return "", 0, err
	}
	if subtle.ConstantTimeCompare([]byte(currentOwner), []byte(startOwner)) != 1 {
		return "", 0, ErrReauth
	}
	var generation, existingOwner string
	var nextSeq int64
	err = tx.QueryRowContext(ctx,
		"SELECT generation,next_seq,owner FROM model_catalog_snapshots WHERE connection=?",
		id,
	).Scan(&generation, &nextSeq, &existingOwner)
	if err == nil && subtle.ConstantTimeCompare([]byte(existingOwner), []byte(startOwner)) == 1 {
		nextSeq++
		if _, err = tx.ExecContext(ctx,
			"UPDATE model_catalog_snapshots SET next_seq=? WHERE connection=? AND generation=?",
			nextSeq, id, generation,
		); err != nil {
			return "", 0, err
		}
	} else if errors.Is(err, sql.ErrNoRows) || err == nil {
		generation = uuid.NewString()
		nextSeq = 1
		if _, err = tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO model_catalog_snapshots(connection,generation,next_seq,committed_seq,source,discovered_at,models_json,owner)
			VALUES(?,?,1,0,'','','',?)`,
			id, generation, startOwner,
		); err != nil {
			return "", 0, err
		}
	} else {
		return "", 0, err
	}
	if err := tx.Commit(); err != nil {
		return "", 0, err
	}
	return generation, nextSeq, nil
}

func (r *Registry) commitDiscovery(ctx context.Context, id, startOwner, generation string, requestSeq int64, entries []catalogEntry) ([]AccountModel, error) {
	if entries == nil {
		entries = []catalogEntry{}
	}
	modelsJSON, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}
	discoveredAt := time.Now().UTC().Format(time.RFC3339Nano)
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	c, env, err := r.connection(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	if c.Disabled {
		return nil, ErrNotConfigured
	}
	currentOwner, err := r.catalogOwner(ctx, tx, c, env)
	if err != nil {
		return nil, err
	}
	if subtle.ConstantTimeCompare([]byte(currentOwner), []byte(startOwner)) != 1 {
		return nil, ErrReauth
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE model_catalog_snapshots
		SET committed_seq=?, source='provider', discovered_at=?, models_json=?
		WHERE connection=? AND generation=? AND owner=? AND committed_seq<?`,
		requestSeq, discoveredAt, string(modelsJSON), id, generation, startOwner, requestSeq,
	)
	if err != nil {
		return nil, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if n == 1 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		return r.projectCatalogModels(ctx, id, startOwner, entries)
	}
	var rowGen, rowModelsJSON, rowOwner string
	var rowCommitted int64
	err = tx.QueryRowContext(ctx,
		"SELECT generation,committed_seq,models_json,owner FROM model_catalog_snapshots WHERE connection=?",
		id,
	).Scan(&rowGen, &rowCommitted, &rowModelsJSON, &rowOwner)
	if err == nil && rowGen == generation && subtle.ConstantTimeCompare([]byte(rowOwner), []byte(startOwner)) == 1 && rowCommitted >= requestSeq {
		var newer []catalogEntry
		if json.Unmarshal([]byte(rowModelsJSON), &newer) != nil {
			return nil, ErrReauth
		}
		_ = tx.Rollback()
		return r.projectCatalogModels(ctx, id, startOwner, newer)
	}
	return nil, ErrReauth
}

func normalizeModelIDs(ids []string) []catalogEntry {
	seen := make(map[string]bool, len(ids))
	out := make([]catalogEntry, 0, len(ids))
	for _, id := range ids {
		if id != "" && !seen[id] {
			seen[id] = true
			out = append(out, catalogEntry{ID: id})
		}
	}
	slices.SortFunc(out, func(a, b catalogEntry) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// Discover queries the connection's models endpoint, atomically persists the normalized
// catalog snapshot for offline reads, and associates local inference observations by model ID.
// A provider may advertise models this account cannot invoke.
func (r *Registry) Discover(ctx context.Context, id string) ([]AccountModel, error) {
	c, _, e := r.connection(ctx, r.db, id)
	if e != nil {
		return nil, e
	}
	if c.Disabled {
		return nil, ErrNotConfigured
	}
	if !r.supportsDiscovery(c) {
		return nil, ErrDiscoveryUnsupported
	}
	b, startOwner, e := r.resolveWithOwner(ctx, r.scope, Ref{ConnectionID: id}, false)
	if e != nil {
		return nil, e
	}
	generation, requestSeq, e := r.beginDiscovery(ctx, c.ID, startOwner)
	if e != nil {
		return nil, e
	}
	route := "/models"
	decode := defaultModelIDs
	if c.Method == "oauth" {
		w := r.oauth[c.Provider.ID].inferenceRoutes()
		route = w.Models
		if w.DecodeModels != nil {
			decode = w.DecodeModels
		}
	}
	var wireOwner string
	q, e := http.NewRequestWithContext(withDiscoveryOwner(ctx, &wireOwner), "GET", strings.TrimRight(b.Provider.Endpoint, "/")+route, nil)
	if e != nil {
		return nil, e
	}
	client := b.Client(modelaccess.Native{})
	client.Timeout = 15 * time.Second
	res, e := client.Do(q)
	if e != nil {
		return nil, e
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		if class := res.Header.Get("X-Grape-Model-Error"); c.Method == chatGPTMethod && class != "" {
			return nil, fmt.Errorf("models endpoint: HTTP %d (%s)", res.StatusCode, class)
		}
		return nil, fmt.Errorf("models endpoint: HTTP %d", res.StatusCode)
	}
	if wireOwner == "" || subtle.ConstantTimeCompare([]byte(wireOwner), []byte(startOwner)) != 1 {
		return nil, ErrReauth
	}
	const limit = 8 << 20
	data, e := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if e != nil || len(data) > limit {
		return nil, errors.New("invalid model discovery response")
	}
	var entries []catalogEntry
	if c.Method == chatGPTMethod {
		entries, e = chatGPTCatalogEntries(data)
		if e != nil {
			return nil, e
		}
	} else {
		ids, err := decode(data)
		if err != nil {
			return nil, errors.New("invalid model discovery response")
		}
		entries = normalizeModelIDs(ids)
	}
	return r.commitDiscovery(ctx, c.ID, startOwner, generation, requestSeq, entries)
}
