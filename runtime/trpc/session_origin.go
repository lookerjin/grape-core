package trpcruntime

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/lookerjin/grape-core/agent"
	"trpc.group/trpc-go/trpc-agent-go/session"
	sqlitesession "trpc.group/trpc-go/trpc-agent-go/session/sqlite"
)

const (
	sessionOriginKey     = "grape:session-origin"
	foregroundOrigin     = "foreground"
	sessionCursorVersion = "v1"
)

var _ agent.SessionPageLister = (*Runtime)(nil)

type hostedTaskKey struct{}

// Both Runner and checkpoint setup use this creation path. The origin is
// committed with the initial session state, before any event can be written.
// A hosted task against an existing session never calls CreateSession.
type originSessionService struct {
	*sqlitesession.Service
	listSessionsHook func(ctx context.Context, key session.UserKey, opts ...session.Option) ([]*session.Session, error)
}

func (s *originSessionService) CreateSession(ctx context.Context, key session.Key, state session.StateMap, opts ...session.Option) (*session.Session, error) {
	initial := make(session.StateMap, len(state)+1)
	for k, v := range state {
		initial[k] = v
	}
	task, _ := ctx.Value(hostedTaskKey{}).(string)
	origin := foregroundOrigin
	if task != "" {
		origin = task
	}
	initial[sessionOriginKey] = []byte(origin)
	return s.Service.CreateSession(ctx, key, initial, opts...)
}

// EnqueueSummaryJob suppresses automatic background summarization from tRPC's
// Runner. Session summarization in grape-core is strictly explicit.
func (s *originSessionService) EnqueueSummaryJob(context.Context, *session.Session, string, bool) error {
	return nil
}

func (s *originSessionService) ListSessions(ctx context.Context, userKey session.UserKey, opts ...session.Option) ([]*session.Session, error) {
	if s.listSessionsHook != nil {
		return s.listSessionsHook(ctx, userKey, opts...)
	}
	return s.Service.ListSessions(ctx, userKey, opts...)
}

// ListSessions returns session metadata for a user, including task sessions.
func (rt *Runtime) ListSessions(ctx context.Context, userID string) ([]agent.SessionInfo, error) {
	return rt.listSessions(ctx, userID, false)
}

// ListForegroundSessions returns sessions eligible for default continuation.
// Explicit history reads may still open independently hosted sessions.
func (rt *Runtime) ListForegroundSessions(ctx context.Context, userID string) ([]agent.SessionInfo, error) {
	return rt.listSessions(ctx, userID, true)
}

// ListSessionsPage returns one bounded page of session metadata for a user,
// including task sessions. Results follow tRPC SQLite order: updated_at DESC,
// then session_id DESC for equal timestamps. Because tRPC's ListSessions page
// option is offset-based, concurrent inserts or updates ahead of the cursor can
// shift later pages and repeat an earlier session, while concurrent deletes can
// skip one.
func (rt *Runtime) ListSessionsPage(ctx context.Context, userID string, opts agent.SessionListOptions) (agent.SessionPage, error) {
	return rt.listSessionsPage(ctx, userID, false, opts)
}

// ListForegroundSessionsPage returns one bounded page of sessions eligible for
// default continuation. It uses the same ordering and offset-pagination
// semantics as ListSessionsPage while skipping background task sessions across
// underlying pages without reporting end-of-list prematurely.
func (rt *Runtime) ListForegroundSessionsPage(ctx context.Context, userID string, opts agent.SessionListOptions) (agent.SessionPage, error) {
	return rt.listSessionsPage(ctx, userID, true, opts)
}

func (rt *Runtime) listSessions(ctx context.Context, userID string, foreground bool) ([]agent.SessionInfo, error) {
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	list, err := rt.sessions.ListSessions(ctx, session.UserKey{AppName: rt.appName, UserID: userID}, session.WithListSessionOnlyMeta())
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, agent.Wrap(agent.ErrSession, "list", err)
	}
	var filter *foregroundFilter
	if foreground {
		filter = &foregroundFilter{rt: rt, userID: userID}
	}
	out := make([]agent.SessionInfo, 0, len(list))
	for _, sess := range list {
		if filter != nil {
			ok, err := filter.match(ctx, sess)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		out = append(out, sessionInfoFromNative(sess))
	}
	return out, nil
}

func (rt *Runtime) listSessionsPage(ctx context.Context, userID string, foreground bool, opts agent.SessionListOptions) (agent.SessionPage, error) {
	if opts.Limit <= 0 || opts.Limit > agent.MaxSessionPageLimit {
		return agent.SessionPage{}, agent.Invalid("limit", fmt.Errorf("must be between 1 and %d", agent.MaxSessionPageLimit))
	}
	offset, err := decodeSessionCursor(opts.Cursor, rt.appName, userID, foreground)
	if err != nil {
		return agent.SessionPage{}, err
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return agent.SessionPage{}, err
	}
	defer done()

	userKey := session.UserKey{AppName: rt.appName, UserID: userID}
	batchSize := opts.Limit + 1
	out := make([]agent.SessionInfo, 0, opts.Limit)
	var filter *foregroundFilter
	if foreground {
		filter = &foregroundFilter{rt: rt, userID: userID}
	}

	nextOffset := offset
	for {
		if err := ctx.Err(); err != nil {
			return agent.SessionPage{}, err
		}
		if nextOffset > math.MaxInt-batchSize {
			return agent.SessionPage{}, agent.Invalid("cursor", errors.New("session page cursor out of range"))
		}
		batchStart := nextOffset
		batch, err := rt.sessions.ListSessions(
			ctx,
			userKey,
			session.WithListSessionOnlyMeta(),
			session.WithListSessionPage(batchStart, batchSize),
		)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return agent.SessionPage{}, ctxErr
			}
			return agent.SessionPage{}, agent.Wrap(agent.ErrSession, "list", err)
		}

		exhausted := len(batch) < batchSize
		for i, sess := range batch {
			if filter != nil {
				ok, err := filter.match(ctx, sess)
				if err != nil {
					return agent.SessionPage{}, err
				}
				if !ok {
					continue
				}
			}
			if len(out) < opts.Limit {
				out = append(out, sessionInfoFromNative(sess))
				continue
			}
			return agent.SessionPage{
				Sessions:   out,
				NextCursor: encodeSessionCursor(rt.appName, userID, foreground, batchStart+i),
				HasMore:    true,
			}, nil
		}

		nextOffset = batchStart + len(batch)
		if exhausted {
			return agent.SessionPage{
				Sessions: out,
				HasMore:  false,
			}, nil
		}
		if len(out) == opts.Limit {
			return agent.SessionPage{
				Sessions:   out,
				NextCursor: encodeSessionCursor(rt.appName, userID, foreground, nextOffset),
				HasMore:    true,
			}, nil
		}
	}
}

type foregroundFilter struct {
	rt     *Runtime
	userID string
	loaded bool
	legacy map[string][]taskRecord
}

func (f *foregroundFilter) match(ctx context.Context, sess *session.Session) (bool, error) {
	origin, _ := sess.GetState(sessionOriginKey)
	switch string(origin) {
	case foregroundOrigin:
		return true, nil
	case "":
		if err := f.loadLegacy(ctx); err != nil {
			return false, err
		}
		return !slices.ContainsFunc(f.legacy[sess.ID], func(task taskRecord) bool {
			return !sess.CreatedAt.Before(task.CreatedAt) &&
				(task.UpdatedAt.IsZero() || !sess.CreatedAt.After(task.UpdatedAt))
		}), nil
	default:
		return false, nil
	}
}

func (f *foregroundFilter) loadLegacy(ctx context.Context) error {
	if f.loaded {
		return nil
	}
	host, err := NewTaskHost(f.rt)
	if err != nil {
		return err
	}
	records, err := host.readRecords(ctx)
	if err != nil {
		return err
	}
	f.legacy = make(map[string][]taskRecord)
	for _, task := range records {
		// Unassigned old tasks are never exposed or attributed. A plausible
		// match is enough to withhold an unmarked session from auto-resume.
		if task.UserID == f.userID && (task.AppName == f.rt.appName || task.Unassigned) && !task.CreatedAt.IsZero() {
			f.legacy[task.SessionID] = append(f.legacy[task.SessionID], task)
		}
	}
	f.loaded = true
	return nil
}

func sessionInfoFromNative(sess *session.Session) agent.SessionInfo {
	return agent.SessionInfo{
		ID:        sess.ID,
		UserID:    sess.UserID,
		AppName:   sess.AppName,
		CreatedAt: sess.CreatedAt,
		UpdatedAt: sess.UpdatedAt,
	}
}

func sessionCursorScope(appName, userID string, foreground bool) string {
	mode := "all"
	if foreground {
		mode = "fg"
	}
	sum := sha256.Sum256([]byte(appName + "\x00" + userID + "\x00" + mode))
	return hex.EncodeToString(sum[:8])
}

func encodeSessionCursor(appName, userID string, foreground bool, offset int) string {
	raw := fmt.Sprintf("%s:%s:%d", sessionCursorVersion, sessionCursorScope(appName, userID, foreground), offset)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeSessionCursor(cursor, appName, userID string, foreground bool) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, agent.Invalid("cursor", errors.New("invalid session page cursor"))
	}
	parts := strings.Split(string(raw), ":")
	if len(parts) != 3 || parts[0] != sessionCursorVersion || parts[1] != sessionCursorScope(appName, userID, foreground) {
		return 0, agent.Invalid("cursor", errors.New("invalid session page cursor"))
	}
	offset, err := strconv.Atoi(parts[2])
	if err != nil || offset < 0 || strconv.Itoa(offset) != parts[2] || offset > math.MaxInt-agent.MaxSessionPageLimit-1 {
		return 0, agent.Invalid("cursor", errors.New("invalid session page cursor"))
	}
	return offset, nil
}
