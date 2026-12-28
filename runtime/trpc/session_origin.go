package trpcruntime

import (
	"context"
	"slices"

	"github.com/lookerjin/grape-core/agent"
	"trpc.group/trpc-go/trpc-agent-go/session"
	sqlitesession "trpc.group/trpc-go/trpc-agent-go/session/sqlite"
)

const sessionOriginKey = "grape:session-origin"
const foregroundOrigin = "foreground"

type hostedTaskKey struct{}

// Both Runner and checkpoint setup use this creation path. The origin is
// committed with the initial session state, before any event can be written.
// A hosted task against an existing session never calls CreateSession.
type originSessionService struct {
	*sqlitesession.Service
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

// ListSessions returns session metadata for a user, including task sessions.
func (rt *Runtime) ListSessions(ctx context.Context, userID string) ([]agent.SessionInfo, error) {
	return rt.listSessions(ctx, userID, false)
}

// ListForegroundSessions returns sessions eligible for default continuation.
// Explicit history reads may still open independently hosted sessions.
func (rt *Runtime) ListForegroundSessions(ctx context.Context, userID string) ([]agent.SessionInfo, error) {
	return rt.listSessions(ctx, userID, true)
}

func (rt *Runtime) listSessions(ctx context.Context, userID string, foreground bool) ([]agent.SessionInfo, error) {
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	list, err := rt.sessions.ListSessions(ctx, session.UserKey{AppName: rt.appName, UserID: userID}, session.WithListSessionOnlyMeta())
	if err != nil {
		return nil, agent.Wrap(agent.ErrSession, "list", err)
	}
	var legacy map[string][]taskRecord
	if foreground && slices.ContainsFunc(list, func(s *session.Session) bool {
		origin, _ := s.GetState(sessionOriginKey)
		return len(origin) == 0
	}) {
		host, err := NewTaskHost(rt)
		if err != nil {
			return nil, err
		}
		records, err := host.readRecords(ctx)
		if err != nil {
			return nil, err
		}
		legacy = make(map[string][]taskRecord)
		for _, task := range records {
			// Unassigned old tasks are never exposed or attributed. A plausible
			// match is enough to withhold an unmarked session from auto-resume.
			if task.UserID == userID && (task.AppName == rt.appName || task.Unassigned) && !task.CreatedAt.IsZero() {
				legacy[task.SessionID] = append(legacy[task.SessionID], task)
			}
		}
	}
	out := make([]agent.SessionInfo, 0, len(list))
	for _, sess := range list {
		if foreground {
			origin, _ := sess.GetState(sessionOriginKey)
			switch string(origin) {
			case foregroundOrigin:
			case "":
				if slices.ContainsFunc(legacy[sess.ID], func(task taskRecord) bool {
					return !sess.CreatedAt.Before(task.CreatedAt) &&
						(task.UpdatedAt.IsZero() || !sess.CreatedAt.After(task.UpdatedAt))
				}) {
					continue
				}
			default:
				continue
			}
		}
		out = append(out, agent.SessionInfo{
			ID: sess.ID, UserID: sess.UserID, AppName: sess.AppName,
			CreatedAt: sess.CreatedAt, UpdatedAt: sess.UpdatedAt,
		})
	}
	return out, nil
}
