package trpcruntime

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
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

	"github.com/gofrs/flock"
	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/agent"
	infra "github.com/lookerjin/grape-core/model"
)

// TaskHost runs work on a context it owns. Runtime.Start still uses the
// caller context. Cancelling some other context does not stop a hosted task.
type TaskHost struct {
	rt    *Runtime
	index string

	mu        sync.Mutex
	cancel    map[string]activeTask
	closed    bool
	writeErr  error
	wg        sync.WaitGroup
	closeOnce sync.Once
	done      chan struct{}
}

type activeTask struct {
	user   string
	cancel context.CancelFunc
}

// taskGoroutineWait is how long Runtime.Close waits for hosted task
// goroutines after cancelling them. It is not a caller-facing setting.
const taskGoroutineWait = 5 * time.Second

// NewTaskHost stores task status next to the runtime data directory.
func NewTaskHost(rt *Runtime) (*TaskHost, error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.closed {
		return nil, errors.New("runtime closed")
	}
	if rt.taskHost != nil {
		return rt.taskHost, nil
	}
	index := filepath.Join(filepath.Dir(rt.cfg.Session.Path), "tasks.json")
	if err := os.MkdirAll(filepath.Dir(index), 0o755); err != nil {
		return nil, err
	}
	h := &TaskHost{rt: rt, index: index, cancel: map[string]activeTask{}, done: make(chan struct{})}
	rt.taskHost = h
	return h, nil
}

// List returns the app-wide snapshot for embedders authorized to see all users.
func (h *TaskHost) List() ([]agent.Task, error) { return h.list(context.Background(), "") }

// ListForUser returns tasks in this app for an authenticated user.
func (h *TaskHost) ListForUser(user string) ([]agent.Task, error) {
	return h.ListForUserContext(context.Background(), user)
}

// ListForUserContext bounds the index wait and legacy migration by ctx.
func (h *TaskHost) ListForUserContext(ctx context.Context, user string) ([]agent.Task, error) {
	if user == "" {
		return nil, agent.Invalid("task scope", errors.New("user is required"))
	}
	return h.list(ctx, user)
}

func (h *TaskHost) list(ctx context.Context, user string) ([]agent.Task, error) {
	records, err := h.readRecords(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]agent.Task, 0, len(records))
	for record := range maps.Values(records) {
		if h.inScope(record, user) {
			out = append(out, record.Task)
		}
	}
	slices.SortFunc(out, func(a, b agent.Task) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out, nil
}

type taskRecord struct {
	agent.Task
	Owner            string `json:"owner,omitempty"`
	Unassigned       bool   `json:"legacy_unassigned,omitzero"`
	RetryFingerprint string `json:"retry_fingerprint,omitempty"`
}

func (h *TaskHost) inScope(record taskRecord, user string) bool {
	return !record.Unassigned && record.AppName == h.rt.appName && (user == "" || record.UserID == user)
}

func (h *TaskHost) ownerPath(id string) string {
	return h.index + ".owner-" + id
}

// A same-name session is not evidence of ownership on its own. Use a
// persisted task-origin marker or a matching run event, including deleted
// history. Records without one provable app stay archived in place.
func (h *TaskHost) migrateLegacy(ctx context.Context, task *taskRecord) error {
	ctx, done, err := h.rt.beginSessionOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	var created, updated int64
	if !task.CreatedAt.IsZero() {
		created = task.CreatedAt.UnixNano()
	}
	if !task.UpdatedAt.IsZero() {
		updated = task.UpdatedAt.UnixNano()
	}
	err = h.rt.nativeDB.QueryRowContext(ctx, `SELECT CASE WHEN COUNT(DISTINCT s.app_name)=1 THEN MIN(s.app_name) ELSE '' END
		FROM session_states s WHERE s.user_id=? AND s.session_id=? AND s.app_name<>''
		AND ((?<>'' AND json_extract(s.state, '$.state."grape:session-origin"')=?)
		OR (?<>'' AND EXISTS (
			SELECT 1 FROM session_events e WHERE e.app_name=s.app_name AND e.user_id=s.user_id AND e.session_id=s.session_id
			AND e.created_at>=MAX(s.created_at, ?) AND (s.deleted_at IS NULL OR e.created_at<=s.deleted_at)
			AND (?=0 OR e.created_at<=?) AND json_extract(e.event, '$.requestID')=?
		)))`, task.UserID, task.SessionID, task.ID, base64.StdEncoding.EncodeToString([]byte(task.ID)),
		task.RunID, created, updated, updated, task.RunID).Scan(&task.AppName)
	if err != nil {
		return fmt.Errorf("determine legacy task scope: %w", err)
	}
	task.Unassigned = task.AppName == ""
	return nil
}

// readRecords performs migration and orphan recovery under the same index
// lock used for publication. Owner probes never wait for another host.
func (h *TaskHost) readRecords(ctx context.Context) (records map[string]taskRecord, err error) {
	err = h.indexTransaction(ctx, func() error {
		var err error
		records, err = h.readRecordsLocked(ctx)
		return err
	})
	return records, err
}

func (h *TaskHost) readRecordsLocked(ctx context.Context) (map[string]taskRecord, error) {
	records, err := h.load()
	if err != nil {
		return nil, err
	}
	gone := make(map[string]bool)
	entries, err := os.ReadDir(filepath.Dir(h.index))
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		id, ownerFile := strings.CutPrefix(entry.Name(), "tasks.json.owner-")
		if !ownerFile || entry.IsDir() {
			continue
		}
		if _, err := uuid.Parse(id); err != nil {
			continue
		}
		dead, err := h.reapOwner(h.ownerPath(id))
		if err != nil {
			return nil, err
		}
		gone[id] = dead
	}
	changed := false
	for id, task := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if task.Unassigned {
			continue
		}
		if task.AppName == "" {
			if err := h.migrateLegacy(ctx, &task); err != nil {
				return nil, err
			}
			records[id], changed = task, true
			if task.Unassigned {
				continue
			}
		}
		if taskTerminal(task.Status) {
			continue
		}
		if dead, found := gone[task.Owner]; !found || dead {
			task.Status = "failed"
			task.Error = agent.TaskInterrupted
			task.Owner = ""
			records[id], changed = task, true
		}
	}
	if changed {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := h.write(records); err != nil {
			return nil, err
		}
	}
	return records, nil
}

func taskTerminal(status string) bool {
	return status == "completed" || status == "failed" || status == "cancelled"
}

func (h *TaskHost) reapOwner(path string) (bool, error) {
	lock := flock.New(path)
	acquired, err := lock.TryLock()
	if err != nil {
		return false, err
	}
	if !acquired {
		return false, lock.Close()
	}
	// New owners are created only under the index lock and IDs are never reused.
	return true, retireTaskOwner(lock)
}

// Close requests cancellation and reports when tasks have yet to finish.
// Cleanup continues under Core ownership if the wait expires.
func (h *TaskHost) Close() error {
	if h == nil {
		return nil
	}
	h.beginClose()
	select {
	case <-h.done:
		return h.Err()
	case <-time.After(taskGoroutineWait):
		return agent.ErrShutdownIncomplete
	}
}

func (h *TaskHost) beginClose() {
	h.closeOnce.Do(func() {
		h.mu.Lock()
		h.closed = true
		for _, task := range h.cancel {
			task.cancel()
		}
		h.mu.Unlock()
		go func() {
			h.wg.Wait()
			h.rt.mu.Lock()
			if h.rt.taskHost == h {
				h.rt.taskHost = nil
			}
			h.rt.mu.Unlock()
			close(h.done)
		}()
	})
}

func (h *TaskHost) clearCancel(id string) {
	h.mu.Lock()
	if task, ok := h.cancel[id]; ok {
		task.cancel()
	}
	delete(h.cancel, id)
	h.mu.Unlock()
}

// Start launches req on a host-owned context and returns immediately.
func (h *TaskHost) Start(req agent.RunRequest) (agent.Task, error) {
	if req.UserID == "" || req.SessionID == "" {
		return agent.Task{}, agent.Invalid("task scope", errors.New("user and session are required"))
	}
	// Start runs asynchronously. Retain no caller-owned attachment or schema buffers.
	if h.rt.registry != nil && req.ModelRef == nil && req.ModelName == "" {
		ref, e := h.rt.registry.Default(context.Background(), infra.Scope{App: h.rt.appName, User: req.UserID})
		if e != nil {
			return agent.Task{}, e
		}
		req.ModelRef = &ref
	}
	if req.Reasoning != nil {
		opt := *req.Reasoning
		req.Reasoning = &opt
	}
	if req.ModelRef != nil {
		ref := *req.ModelRef
		req.ModelRef = &ref
	}
	req.Attachments = slices.Clone(req.Attachments)
	for i := range req.Attachments {
		req.Attachments[i].Data = bytes.Clone(req.Attachments[i].Data)
	}
	if req.Output != nil {
		output := *req.Output
		output.Schema = bytes.Clone(output.Schema)
		req.Output = &output
	}
	ctx, cancel := context.WithCancel(context.Background())
	task := agent.Task{
		ID:        uuid.NewString(),
		SessionID: req.SessionID,
		UserID:    req.UserID,
		AppName:   h.rt.appName,
		Status:    "running",
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		cancel()
		return agent.Task{}, errors.New("task host closed")
	}
	h.cancel[task.ID] = activeTask{user: req.UserID, cancel: cancel}
	// Reserve while holding mu, so shutdown cannot begin waiting between
	// publication and tracking. Index I/O must not hold the cancellation lock.
	h.wg.Add(1)
	h.mu.Unlock()
	owner := flock.New(h.ownerPath(task.ID))
	err := h.indexTransaction(ctx, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		tasks, err := h.load()
		if err != nil {
			return err
		}
		if err := owner.Lock(); err != nil {
			return err
		}
		if err := h.saveInitialTaskInput(ctx, task, req); err != nil {
			return errors.Join(err, retireTaskOwner(owner))
		}
		tasks[task.ID] = taskRecord{Task: task, Owner: task.ID}
		if err := h.write(tasks); err != nil {
			return errors.Join(err, h.deleteTaskInput(ctx, task.UserID, task.ID), retireTaskOwner(owner))
		}
		return nil
	})
	if err != nil {
		h.clearCancel(task.ID)
		h.wg.Done()
		return agent.Task{}, errors.Join(err, owner.Close())
	}
	go func() {
		defer h.wg.Done()
		h.run(context.WithValue(ctx, hostedTaskKey{}, task.ID), task, req, owner)
	}()
	return task, nil
}

// Cancel requests cancellation of a task owned by this host. Use CancelOwned
// when the caller needs to distinguish an inactive or remote task.
func (h *TaskHost) Cancel(id string) { _ = h.CancelOwned(id) }

// CancelOwned requests cancellation through this host's active handle.
func (h *TaskHost) CancelOwned(id string) error { return h.cancelOwned("", id) }

// CancelForUser cancels an active task in this app owned by the authenticated user.
func (h *TaskHost) CancelForUser(user, id string) error {
	if user == "" {
		return agent.Invalid("task scope", errors.New("user is required"))
	}
	return h.cancelOwned(user, id)
}

func (h *TaskHost) cancelOwned(user, id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	task, ok := h.cancel[id]
	if !ok || (user != "" && task.user != user) {
		return fmt.Errorf("task %q: %w", id, agent.ErrTaskNotOwned)
	}
	task.cancel()
	return nil
}

// HasActive reports whether work still depends on the host's runtime.
func (h *TaskHost) HasActive() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.cancel) != 0
}

// Err reports a background persistence or shutdown error.
func (h *TaskHost) Err() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.writeErr
}

// Get returns the last stored task record.
func (h *TaskHost) Get(id string) (agent.Task, bool) {
	task, ok, _ := h.Lookup(id)
	return task, ok
}

// Lookup returns the last stored record and any storage error.
func (h *TaskHost) Lookup(id string) (agent.Task, bool, error) {
	return h.lookup(context.Background(), "", id)
}

// LookupForUser returns a stored record in this app for the authenticated user.
func (h *TaskHost) LookupForUser(user, id string) (agent.Task, bool, error) {
	return h.LookupForUserContext(context.Background(), user, id)
}

// LookupForUserContext bounds the index wait and legacy migration by ctx.
func (h *TaskHost) LookupForUserContext(ctx context.Context, user, id string) (agent.Task, bool, error) {
	if user == "" {
		return agent.Task{}, false, agent.Invalid("task scope", errors.New("user is required"))
	}
	return h.lookup(ctx, user, id)
}

func (h *TaskHost) lookup(ctx context.Context, user, id string) (agent.Task, bool, error) {
	tasks, err := h.readRecords(ctx)
	if err != nil {
		return agent.Task{}, false, err
	}
	record, ok := tasks[id]
	if !ok || !h.inScope(record, user) {
		return agent.Task{}, false, nil
	}
	return record.Task, true, nil
}

func (h *TaskHost) run(ctx context.Context, task agent.Task, req agent.RunRequest, owner *flock.Flock) {
	defer h.clearCancel(task.ID)
	capture := &taskInputCapture{}
	runCtx := context.WithValue(ctx, hostedTaskCaptureKey{}, capture)
	handle, err := h.rt.Start(runCtx, req)
	if err != nil {
		if runID, eventID := capture.snapshot(); runID != "" {
			task.RunID = runID
			task.InputEventID = eventID
		}
		task.Status = "failed"
		task.Error = err.Error()
		if ctx.Err() != nil {
			task.Status = "cancelled"
		}
		task.UpdatedAt = time.Now().UTC()
		h.persistProgress(task, owner)
		return
	}
	task.RunID = handle.ID()
	if _, eventID := capture.snapshot(); eventID != "" {
		task.InputEventID = eventID
	}
	h.persistProgress(task, owner)
	for range handle.Events() {
	}
	// The stream can close without the terminal when the runtime is closed.
	// Wait on context.Background so a cancelled task still settles its real
	// execution status before persisting.
	status, err := handle.Wait(context.Background())
	if err != nil {
		status = handle.Status()
	}
	switch status.Status {
	case string(agent.EventCancelled):
		task.Status = "cancelled"
	case string(agent.EventFailed):
		task.Status = "failed"
		if task.Error == "" {
			task.Error = status.Error
		}
	case string(agent.EventCompleted):
		task.Status = "completed"
	default:
		if ctx.Err() != nil {
			task.Status = "cancelled"
		} else {
			task.Status = "failed"
		}
	}
	task.UpdatedAt = time.Now().UTC()
	h.persistProgress(task, owner)
}

func retireTaskOwner(owner *flock.Flock) error {
	if err := owner.Close(); err != nil {
		return err
	}
	return os.Remove(owner.Path())
}

func (h *TaskHost) persistProgress(task agent.Task, owner *flock.Flock) {
	terminal := taskTerminal(task.Status)
	err := h.indexTransaction(context.Background(), func() (err error) {
		record := taskRecord{Task: task, Owner: task.ID}
		if terminal {
			record.Owner = ""
			defer func() { err = errors.Join(err, retireTaskOwner(owner)) }()
		}
		tasks, err := h.load()
		if err != nil {
			return err
		}
		record.RetryFingerprint = tasks[task.ID].RetryFingerprint
		tasks[task.ID] = record
		return h.write(tasks)
	})
	if err != nil {
		if terminal {
			// If the index could not be locked, a later transaction reaps the file.
			err = errors.Join(err, owner.Close())
		}
		h.mu.Lock()
		h.writeErr = errors.Join(h.writeErr, err)
		h.mu.Unlock()
	}
}

// indexTransaction serializes record changes and creation/reclamation of owner files.
func (h *TaskHost) indexTransaction(ctx context.Context, change func() error) (err error) {
	lock := flock.New(h.index + ".lock")
	defer func() { err = errors.Join(err, lock.Close()) }()
	if ctx.Done() == nil {
		if err := lock.Lock(); err != nil {
			return err
		}
	} else {
		acquired, err := lock.TryLockContext(ctx, 10*time.Millisecond)
		if err != nil {
			return err
		}
		if !acquired {
			return ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return change()
}

func (h *TaskHost) write(tasks map[string]taskRecord) error {
	raw, err := json.MarshalIndent(tasks, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(h.index), ".tasks-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(raw)
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), h.index)
}

func (h *TaskHost) load() (map[string]taskRecord, error) {
	raw, err := os.ReadFile(h.index)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]taskRecord{}, nil
		}
		return nil, err
	}
	tasks := make(map[string]taskRecord)
	if err := json.Unmarshal(raw, &tasks); err != nil {
		return nil, err
	}
	if tasks == nil {
		tasks = make(map[string]taskRecord)
	}
	return tasks, nil
}
