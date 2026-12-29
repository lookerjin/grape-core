package trpcruntime

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"math"
	"net/http"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/modelaccess"
	"github.com/lookerjin/grape-core/internal/redact"
	infra "github.com/lookerjin/grape-core/model"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
)

const initNativeSessions = `CREATE TABLE IF NOT EXISTS grape_native_sessions (
	app_name TEXT NOT NULL, user_id TEXT NOT NULL, session_id TEXT NOT NULL,
	owner TEXT NOT NULL, pending TEXT NOT NULL,
	PRIMARY KEY(app_name,user_id,session_id)
)`
const nativeSessionScope = "app_name=? AND user_id=? AND session_id=?"

func responsesOwner(b infra.Binding) string {
	data, _ := json.Marshal([]string{b.Ref.ConnectionID, b.Provider.ID, b.Provider.Endpoint, string(b.Provider.Protocol), b.Ref.ModelID})
	if key := b.NativeAPIKey(modelaccess.Native{}); key != "" {
		// Environment references can point at a different API account after restart.
		// Bind to that credential without storing it in the session database.
		mac := hmac.New(sha256.New, []byte(key))
		_, _ = mac.Write(data)
		return hex.EncodeToString(mac.Sum(nil))
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func nativeModelOwner(m model.Model) string {
	if counted, ok := m.(*countingModel); ok {
		return counted.nativeOwner
	}
	return ""
}

// A native turn reserves the session before the Runner can write. Persisting
// the reservation keeps a failed or interrupted tool round out of future prompts.
func (rt *Runtime) beginNativeTurn(ctx context.Context, user, id, owner, run string) (createdBinding bool, err error) {
	if owner == "" {
		return false, rt.checkNativeSession(ctx, rt.nativeDB, user, id, owner)
	}
	binding, err := rt.readNativeSession(ctx, rt.nativeDB, user, id)
	if err != nil {
		return false, err
	}
	if err := binding.check(owner); err != nil {
		return false, err
	}
	// The native GetSession hook validates the full history and event limit.
	// Reject an oversized session before reserving a turn.
	key := session.Key{AppName: rt.appName, UserID: user, SessionID: id}
	sess, err := rt.sessions.GetSession(ctx, key)
	if err != nil {
		return false, agent.Wrap(agent.ErrSession, "native session", err)
	}
	createdBinding = binding.owner == ""
	var res sql.Result
	if createdBinding {
		if sess != nil && len(sess.GetEvents()) != 0 {
			return false, agent.Wrap(agent.ErrSession, "native session", errors.New("select a new session for Responses"))
		}
		res, err = rt.nativeDB.ExecContext(ctx, `INSERT INTO grape_native_sessions(app_name,user_id,session_id,owner,pending)
			VALUES(?,?,?,?,?) ON CONFLICT(app_name,user_id,session_id) DO NOTHING`, rt.appName, user, id, owner, run)
	} else {
		res, err = rt.nativeDB.ExecContext(ctx, "UPDATE grape_native_sessions SET pending=? WHERE "+nativeSessionScope+
			" AND owner=? AND pending=''", run, rt.appName, user, id, owner)
	}
	if err != nil {
		return false, agent.Wrap(agent.ErrSession, "native session", err)
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		if err := rt.checkNativeSession(ctx, rt.nativeDB, user, id, owner); err != nil {
			return false, err
		}
		return false, agent.Wrap(agent.ErrSession, "native session", errors.New("native session changed while reserving the turn"))
	}
	return createdBinding, nil
}

func (rt *Runtime) abortNativeReservation(ctx context.Context, user, id, owner, run string, createdBinding bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	query := "UPDATE grape_native_sessions SET pending='' WHERE "
	if createdBinding {
		query = "DELETE FROM grape_native_sessions WHERE "
	}
	_, err := rt.nativeDB.ExecContext(ctx, query+nativeSessionScope+" AND owner=? AND pending=?", rt.appName, user, id, owner, run)
	if err != nil {
		return agent.Wrap(agent.ErrSession, "release native reservation", err)
	}
	return nil
}

type nativeSessionReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type nativeSessionBinding struct {
	owner, pending string
}

func (rt *Runtime) readNativeSession(ctx context.Context, db nativeSessionReader, user, id string) (nativeSessionBinding, error) {
	var b nativeSessionBinding
	err := db.QueryRowContext(ctx, "SELECT owner,pending FROM grape_native_sessions WHERE "+nativeSessionScope, rt.appName, user, id).Scan(&b.owner, &b.pending)
	if errors.Is(err, sql.ErrNoRows) {
		return b, nil
	}
	if err != nil {
		return b, agent.Wrap(agent.ErrSession, "native session", err)
	}
	return b, nil
}

func (rt *Runtime) checkNativeSession(ctx context.Context, db nativeSessionReader, user, id, owner string) error {
	b, err := rt.readNativeSession(ctx, db, user, id)
	if err != nil {
		return err
	}
	return b.check(owner)
}

func (b nativeSessionBinding) check(owner string) error {
	if b.owner == "" {
		return nil
	}
	if b.owner != owner {
		return agent.Wrap(agent.ErrSession, "native session", errors.New("native history belongs to another model connection"))
	}
	if b.pending != "" {
		return agent.Wrap(agent.ErrSession, "native session", errors.New("previous native turn is unfinished; rewind, fork a completed checkpoint, or start a new session"))
	}
	return nil
}

func (rt *Runtime) completeNativeTurn(ctx context.Context, user, id, run string) error {
	tx, err := rt.nativeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "UPDATE grape_native_sessions SET pending='' WHERE "+nativeSessionScope+" AND pending=?", rt.appName, user, id, run)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return errors.New("native session reservation is missing")
	}
	if rt.turnDB != nil {
		if err := rt.recordTurn(ctx, tx, user, id, run); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func loadResponsesHistory(c *session.GetSessionContext, next func() (*session.Session, error)) (*session.Session, error) {
	st := stateFrom(c.Context)
	if st == nil || !st.native || c.Key.UserID != st.user || c.Key.SessionID != st.session {
		return next()
	}
	// SQLite's ordinary event window can split a tool round before the model
	// sees it. Load it whole and let tRPC apply its message-aware projection.
	original := c.Options.EventNum
	c.Options.EventNum = math.MaxInt
	defer func() { c.Options.EventNum = original }()
	sess, err := next()
	if err == nil && sess != nil && len(sess.GetEvents()) > st.nativeEventLimit {
		return nil, agent.Wrap(agent.ErrSession, "native session", errors.New("native history exceeds the session event limit"))
	}
	return sess, err
}

func observeResponsesWrite(c *session.AppendEventContext, next func() error) error {
	st := stateFrom(c.Context)
	if st == nil || !st.native {
		return next()
	}
	// A failed append can still leave partial state. Protect from the attempt.
	st.nativeTurnStarted.Store(true)
	err := next()
	if err != nil {
		st.nativeWriteFailed.Store(true)
	}
	return err
}

func (st *runState) noteModelHTTP(res *http.Response) {
	// The credential transport has already validated this response header.
	st.modelHTTPStatus.Store(int64(res.StatusCode))
	st.modelRequestID.Store(new(res.Header.Get("X-Request-Id")))
}

func (m *countingModel) generateResponses(ctx context.Context, request *model.Request) (<-chan *model.Response, error) {
	st := stateFrom(ctx)
	if st != nil && st.nativeWriteFailed.Load() {
		return nil, errors.New("cannot continue after native session persistence failed")
	}
	if st != nil {
		if id, _ := invocationMeta(ctx); id == st.rootInvocation() {
			st.httpClass.Store(nil)
			st.modelRequestID.Store(nil)
			st.modelHTTPStatus.Store(0)
		}
	}
	if m.chatGPT && request != nil {
		if request.MaxTokens != nil || request.Temperature != nil || request.TopP != nil || request.ReasoningEffort != nil {
			return nil, errors.New("selected generation settings are unsupported for ChatGPT plan usage")
		}
		copy := *request
		copy.Stream = true
		request = &copy
	}
	ctx, cancel := context.WithCancel(ctx)
	source, err := m.inner.GenerateContent(ctx, request)
	if err != nil {
		cancel()
		return nil, errors.New("Responses request or native history is invalid")
	}
	out := make(chan *model.Response)
	meta := modelCallFrom(ctx)
	go func() {
		defer close(out)
		defer cancel()
		for response := range source {
			if response == nil {
				continue
			}
			clean := m.safeResponsesResult(ctx, request, response)
			if clean.Error == nil {
				meta.observeRaw(clean)
			}
			select {
			case out <- clean:
			case <-ctx.Done():
				return
			}
			if clean.Error != nil {
				return
			}
		}
	}()
	return out, nil
}

func (m *countingModel) safeResponsesResult(ctx context.Context, request *model.Request, response *model.Response) *model.Response {
	st := stateFrom(ctx)
	if response.Error != nil {
		failed := responsesFailure("Responses request failed or did not complete")
		if m.chatGPT && response.Error.Code != nil {
			var param string
			if response.Error.Param != nil {
				param = *response.Error.Param
			}
			class, code, param := infra.ChatGPTErrorDetails(modelaccess.Native{}, *response.Error.Code, param)
			if code != "" {
				failed.Error.Code = new(code)
			}
			if param != "" {
				failed.Error.Param = new(param)
			}
			if st != nil && class != "" {
				if id, _ := invocationMeta(ctx); id == st.rootInvocation() {
					st.httpClass.Store(&class)
				}
			}
		}
		return failed
	}
	for _, choice := range response.Choices {
		if st != nil {
			for _, value := range []string{choice.Message.Content, choice.Message.ReasoningContent, choice.Delta.Content, choice.Delta.ReasoningContent} {
				if redact.Text(value, st.secrets) != value {
					return responsesFailure("Responses output contains a protected value")
				}
			}
		}
		record := choice.Message.ProviderData
		if record == nil {
			if m.chatGPT && len(choice.Message.ToolCalls) != 0 {
				return responsesFailure("ChatGPT returned a tool call without native history")
			}
			continue
		}
		if st != nil {
			for _, secret := range st.secrets {
				if secret != "" && bytes.Contains(record.Payload, []byte(secret)) {
					return responsesFailure("Responses native output contains a protected value")
				}
			}
		}
		if m.chatGPT && !chatGPTCallsAllowed(record, request) {
			return responsesFailure("ChatGPT returned a function outside the allowed namespace")
		}
	}
	return response
}

func responsesFailure(message string) *model.Response {
	return &model.Response{Object: model.ObjectTypeError, Done: true, Error: &model.ResponseError{Type: model.ErrorTypeAPIError, Message: message}}
}

func chatGPTCallsAllowed(record *model.ProviderData, request *model.Request) bool {
	var items []struct {
		Type      string `json:"type"`
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	}
	if json.Unmarshal(record.Payload, &items) != nil {
		return false
	}
	for _, item := range items {
		if item.Type != "function_call" {
			continue
		}
		if item.Namespace != infra.ChatGPTToolNamespace || request == nil || request.Tools[item.Name] == nil {
			return false
		}
	}
	return true
}
