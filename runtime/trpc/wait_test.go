package trpcruntime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lookerjin/grape-core/agent"
	"github.com/lookerjin/grape-core/internal/mockmodel"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/runner"
)

type waitOutcome struct {
	status agent.RunStatus
	err    error
}

// gatedRunner wraps a real tRPC Runner so tests can deterministically hold
// runner completion open across Cancel, Close, and early stream closure until
// release is closed.
type gatedRunner struct {
	inner     runner.Runner
	started   chan struct{}
	ctxDone   chan struct{}
	release   <-chan struct{}
	startOnce sync.Once
	doneOnce  sync.Once
}

func (g *gatedRunner) Run(ctx context.Context, userID, sessionID string, message model.Message, runOpts ...trpcagent.RunOption) (<-chan *event.Event, error) {
	in, err := g.inner.Run(ctx, userID, sessionID, message, runOpts...)
	if err != nil {
		return nil, err
	}
	out := make(chan *event.Event, 8)
	go func() {
		defer close(out)
		g.startOnce.Do(func() {
			if g.started != nil {
				close(g.started)
			}
		})
		done := make(chan struct{})
		defer close(done)
		if g.ctxDone != nil {
			go func() {
				select {
				case <-ctx.Done():
					g.doneOnce.Do(func() { close(g.ctxDone) })
				case <-done:
				}
			}()
		}
		<-g.release
		for evt := range in {
			out <- evt
		}
	}()
	return out, nil
}

func (g *gatedRunner) Close() error { return g.inner.Close() }

func (g *gatedRunner) Cancel(requestID string) bool {
	if managed, ok := g.inner.(runner.ManagedRunner); ok {
		return managed.Cancel(requestID)
	}
	return false
}

func (g *gatedRunner) RunStatus(requestID string) (runner.RunStatus, bool) {
	if managed, ok := g.inner.(runner.ManagedRunner); ok {
		return managed.RunStatus(requestID)
	}
	return runner.RunStatus{}, false
}

func startWaiter(ctx context.Context, h agent.RunHandle) <-chan waitOutcome {
	ch := make(chan waitOutcome, 1)
	go func() {
		status, err := h.Wait(ctx)
		ch <- waitOutcome{status: status, err: err}
	}()
	return ch
}

func assertStillBlocked(t *testing.T, ch <-chan waitOutcome, label string) {
	t.Helper()
	select {
	case out := <-ch:
		t.Fatalf("%s returned early: status=%#v err=%v", label, out.status, out.err)
	case <-time.After(60 * time.Millisecond):
	}
}

func recvWaitOutcome(t *testing.T, ch <-chan waitOutcome, label string) waitOutcome {
	t.Helper()
	select {
	case out := <-ch:
		return out
	case <-time.After(5 * time.Second):
		t.Fatalf("%s timed out waiting for result", label)
		return waitOutcome{}
	}
}

func waitForEventsClosed(t *testing.T, events <-chan agent.Event) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-events:
			if !ok {
				return
			}
		case <-timer.C:
			t.Fatal("events channel did not close")
		}
	}
}

func assertSingleTerminal(t *testing.T, events []agent.Event, wantKind agent.EventKind) {
	t.Helper()
	if len(events) == 0 {
		t.Fatalf("expected events ending with %s, got none", wantKind)
	}
	terminals := 0
	for _, evt := range events {
		if evt.Terminal() {
			terminals++
		}
	}
	last := events[len(events)-1]
	if terminals != 1 || last.Kind != wantKind {
		t.Fatalf("terminals=%d last=%s want=%s events=%s", terminals, last.Kind, wantKind, eventBlob(events))
	}
}

func TestRunHandleWaitBlocksUntilRealResult(t *testing.T) {
	t.Run("completed", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("wait-completed", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			close(started)
			<-release
			return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("ok")}}}, nil
		})
		rt := newTestRuntime(t, mdl, cfg)
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "wait-completed", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		waiter := startWaiter(context.Background(), h)
		if st := h.Status(); st.Status != agent.StatusPending || st.Delivery != agent.DeliveryOpen {
			t.Fatalf("pending status mismatch: %#v", st)
		}
		assertStillBlocked(t, waiter, "wait before release")

		eventsCh := make(chan []agent.Event, 1)
		go func() {
			eventsCh <- collect(t, h)
		}()

		close(release)
		out := recvWaitOutcome(t, waiter, "completed wait")
		if out.err != nil {
			t.Fatalf("unexpected wait error: %v", out.err)
		}
		events := <-eventsCh
		assertSingleTerminal(t, events, agent.EventCompleted)

		finalStatus := h.Status()
		if out.status.Status != string(agent.EventCompleted) || out.status.Cause != "" {
			t.Fatalf("unexpected wait status: %#v", out.status)
		}
		if finalStatus.Status != out.status.Status || finalStatus.Cause != out.status.Cause || finalStatus.Delivery != agent.DeliveryDelivered {
			t.Fatalf("final status mismatch: wait=%#v status=%#v", out.status, finalStatus)
		}
		if out.status.Delivery != agent.DeliveryOpen && out.status.Delivery != agent.DeliveryDelivered {
			t.Fatalf("unexpected delivery state at wait return: %#v", out.status)
		}

		again, err := h.Wait(context.Background())
		if err != nil || again != finalStatus {
			t.Fatalf("repeat wait mismatch: got=(%#v, %v) want=%#v", again, err, finalStatus)
		}
	})

	t.Run("failed", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("wait-failed", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			close(started)
			<-release
			return nil, errors.New("upstream boom")
		})
		rt := newTestRuntime(t, mdl, cfg)
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "wait-failed", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		waiter := startWaiter(context.Background(), h)
		assertStillBlocked(t, waiter, "wait before failure release")

		eventsCh := make(chan []agent.Event, 1)
		go func() {
			eventsCh <- collect(t, h)
		}()

		close(release)
		out := recvWaitOutcome(t, waiter, "failed wait")
		if out.err != nil {
			t.Fatalf("run failure must be reported via RunStatus, got err=%v", out.err)
		}
		events := <-eventsCh
		assertSingleTerminal(t, events, agent.EventFailed)

		finalStatus := h.Status()
		if out.status.Status != string(agent.EventFailed) || out.status.Reason != agent.ReasonError || out.status.Cause != "" {
			t.Fatalf("unexpected failed wait status: %#v", out.status)
		}
		if finalStatus.Status != out.status.Status || finalStatus.Error != out.status.Error || finalStatus.Reason != out.status.Reason || finalStatus.Delivery != agent.DeliveryDelivered {
			t.Fatalf("final status mismatch: wait=%#v status=%#v", out.status, finalStatus)
		}
	})

	t.Run("cancel_waits_for_unwind", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		ctxDone := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("wait-cancel", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		rt := newTestRuntime(t, mdl, cfg)
		rt.runner = &gatedRunner{inner: rt.runner, started: started, ctxDone: ctxDone, release: release}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "wait-cancel", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		waiter := startWaiter(context.Background(), h)
		if err := h.Cancel(); err != nil {
			t.Fatal(err)
		}
		<-ctxDone

		if st := h.Status(); st.Status != agent.StatusPending || st.Delivery != agent.DeliveryOpen {
			t.Fatalf("status after cancel before unwind: %#v", st)
		}
		assertStillBlocked(t, waiter, "wait during cancel unwind")

		eventsCh := make(chan []agent.Event, 1)
		go func() {
			eventsCh <- collect(t, h)
		}()

		close(release)
		out := recvWaitOutcome(t, waiter, "cancelled wait")
		if out.err != nil {
			t.Fatalf("run cancellation must be reported via RunStatus, got err=%v", out.err)
		}
		events := <-eventsCh
		assertSingleTerminal(t, events, agent.EventCancelled)

		finalStatus := h.Status()
		if out.status.Status != string(agent.EventCancelled) || out.status.Cause != agent.CauseUser {
			t.Fatalf("unexpected cancelled wait status: %#v", out.status)
		}
		if finalStatus.Status != out.status.Status || finalStatus.Cause != out.status.Cause || finalStatus.Delivery != agent.DeliveryDelivered {
			t.Fatalf("final status mismatch: wait=%#v status=%#v", out.status, finalStatus)
		}
	})

	t.Run("start_context_cancel_waits_for_unwind", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		ctxDone := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("wait-start-cancel", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		rt := newTestRuntime(t, mdl, cfg)
		rt.runner = &gatedRunner{inner: rt.runner, started: started, ctxDone: ctxDone, release: release}
		defer rt.Close()

		startCtx, cancelStart := context.WithCancel(context.Background())
		h, err := rt.Start(startCtx, agent.RunRequest{UserID: "u", SessionID: "wait-start-cancel", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		waiter := startWaiter(context.Background(), h)
		cancelStart()
		<-ctxDone
		if st := h.Status(); st.Status != agent.StatusPending || st.Delivery != agent.DeliveryOpen {
			t.Fatalf("status after start cancel before unwind: %#v", st)
		}
		assertStillBlocked(t, waiter, "wait during start context cancel unwind")

		eventsCh := make(chan []agent.Event, 1)
		go func() {
			eventsCh <- collect(t, h)
		}()

		close(release)
		out := recvWaitOutcome(t, waiter, "start-cancelled wait")
		if out.err != nil {
			t.Fatalf("unexpected wait error: %v", out.err)
		}
		events := <-eventsCh
		assertSingleTerminal(t, events, agent.EventCancelled)

		finalStatus := h.Status()
		if out.status.Status != string(agent.EventCancelled) || out.status.Cause != agent.CauseUser {
			t.Fatalf("unexpected start-cancelled status: %#v", out.status)
		}
		if finalStatus.Status != out.status.Status || finalStatus.Cause != out.status.Cause || finalStatus.Delivery != agent.DeliveryDelivered {
			t.Fatalf("final status mismatch: wait=%#v status=%#v", out.status, finalStatus)
		}
	})

	t.Run("close_early_stream_close_waits_for_unwind", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		ctxDone := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("wait-close", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		rt := newTestRuntime(t, mdl, cfg)
		rt.runner = &gatedRunner{inner: rt.runner, started: started, ctxDone: ctxDone, release: release}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "wait-close", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		waiter := startWaiter(context.Background(), h)
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		waitForEventsClosed(t, h.Events())
		<-ctxDone

		if st := h.Status(); st.Status != agent.StatusPending || st.Delivery != agent.DeliveryAbandoned {
			t.Fatalf("status after early close before unwind: %#v", st)
		}
		assertStillBlocked(t, waiter, "wait after Close and early Events close")

		close(release)
		out := recvWaitOutcome(t, waiter, "closed wait")
		if out.err != nil {
			t.Fatalf("unexpected wait error: %v", out.err)
		}
		finalStatus := h.Status()
		if out.status.Status != string(agent.EventCancelled) || out.status.Cause != agent.CauseDelivery || out.status.Delivery != agent.DeliveryAbandoned {
			t.Fatalf("unexpected closed wait status: %#v", out.status)
		}
		if out.status != finalStatus {
			t.Fatalf("wait/status mismatch: wait=%#v status=%#v", out.status, finalStatus)
		}
	})

	t.Run("cancel_then_close_preserves_user_cause", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		ctxDone := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("wait-cancel-close", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		rt := newTestRuntime(t, mdl, cfg)
		rt.runner = &gatedRunner{inner: rt.runner, started: started, ctxDone: ctxDone, release: release}
		defer rt.Close()

		h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "wait-cancel-close", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		waiter := startWaiter(context.Background(), h)
		if err := h.Cancel(); err != nil {
			t.Fatal(err)
		}
		<-ctxDone
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		waitForEventsClosed(t, h.Events())

		if st := h.Status(); st.Status != agent.StatusPending || st.Delivery != agent.DeliveryAbandoned {
			t.Fatalf("status after cancel+close before unwind: %#v", st)
		}
		assertStillBlocked(t, waiter, "wait after Cancel+Close before unwind")

		close(release)
		out := recvWaitOutcome(t, waiter, "cancel+close wait")
		if out.err != nil {
			t.Fatalf("unexpected wait error: %v", out.err)
		}
		finalStatus := h.Status()
		if out.status.Status != string(agent.EventCancelled) || out.status.Cause != agent.CauseUser || out.status.Delivery != agent.DeliveryAbandoned {
			t.Fatalf("unexpected cancel+close status: %#v", out.status)
		}
		if out.status != finalStatus {
			t.Fatalf("wait/status mismatch: wait=%#v status=%#v", out.status, finalStatus)
		}
	})
}

func TestRunHandleWaitAbandonedByHoldTimeout(t *testing.T) {
	cfg := quietConfig(t)
	cfg.Workspace.Permission = agent.PermissionWorkspaceWrite
	cfg.Approvals.Required = false
	cfg.Context.EventHoldTimeout = "50ms"
	cfg.Context.EventIdleTimeout = "50ms"

	started := make(chan struct{})
	release := make(chan struct{})
	var step atomic.Int32
	mdl := mockmodel.New("wait-hold-timeout", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		if step.Add(1) == 1 {
			close(started)
			<-release
			// Emit enough events (> channel buffer 3) so the pump blocks without a reader.
			return &model.Response{Choices: []model.Choice{{
				Message: model.Message{
					Role: model.RoleAssistant,
					ToolCalls: []model.ToolCall{
						{ID: "c1", Type: "function", Function: model.FunctionDefinitionParam{Name: "echo", Arguments: []byte(`{"text":"1"}`)}},
						{ID: "c2", Type: "function", Function: model.FunctionDefinitionParam{Name: "echo", Arguments: []byte(`{"text":"2"}`)}},
					},
				},
			}}}, nil
		}
		return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("finished")}}}, nil
	})
	rt := newTestRuntime(t, mdl, cfg)
	defer rt.Close()

	h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "wait-hold-timeout", Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	<-started

	waiter := startWaiter(context.Background(), h)
	assertStillBlocked(t, waiter, "wait before hold-timeout run release")
	close(release)

	// Wait returns as soon as execution settles without waiting for event delivery.
	out := recvWaitOutcome(t, waiter, "wait after completion without event reader")
	if out.err != nil {
		t.Fatalf("unexpected wait error: %v", out.err)
	}
	if out.status.Status != string(agent.EventCompleted) || out.status.Cause != "" {
		t.Fatalf("unexpected wait status: %#v", out.status)
	}

	// Because nobody reads Events(), hold timeout abandons delivery while keeping the completed result.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st := h.Status(); st.Delivery == agent.DeliveryAbandoned {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	abandoned := h.Status()
	if abandoned.Status != string(agent.EventCompleted) || abandoned.Delivery != agent.DeliveryAbandoned {
		t.Fatalf("expected completed+abandoned after hold timeout, got %#v", abandoned)
	}

	// Subsequent Wait calls immediately return the settled status with updated delivery state.
	again, err := h.Wait(context.Background())
	if err != nil || again != abandoned {
		t.Fatalf("repeat wait after abandonment: got=(%#v, %v) want=%#v", again, err, abandoned)
	}
}

func TestRunHandleWaitMultipleWaitersIsolationAndRepeat(t *testing.T) {
	cfg := quietConfig(t)
	started := make(chan struct{})
	release := make(chan struct{})
	var sawRunCtxErr atomic.Bool
	mdl := mockmodel.New("wait-multi", func(ctx context.Context, req *model.Request) (*model.Response, error) {
		close(started)
		<-release
		if ctx.Err() != nil {
			sawRunCtxErr.Store(true)
			return nil, ctx.Err()
		}
		return &model.Response{Choices: []model.Choice{{Message: model.NewAssistantMessage("done")}}}, nil
	})
	rt := newTestRuntime(t, mdl, cfg)
	defer rt.Close()

	h, err := rt.Start(context.Background(), agent.RunRequest{UserID: "u", SessionID: "wait-multi", Message: "go"})
	if err != nil {
		t.Fatal(err)
	}
	<-started

	// Pre-cancelled context on a pending handle returns context.Canceled immediately without affecting the run.
	preCanceled, cancelPre := context.WithCancel(context.Background())
	cancelPre()
	if st, err := h.Wait(preCanceled); !errors.Is(err, context.Canceled) || st != (agent.RunStatus{}) {
		t.Fatalf("pre-cancelled wait: got=(%#v, %v) want=(zero, context.Canceled)", st, err)
	}

	ctxCancel, cancelW1 := context.WithCancel(context.Background())
	defer cancelW1()
	ctxTimeout, cancelW2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelW2()

	w1 := startWaiter(ctxCancel, h)
	w2 := startWaiter(ctxTimeout, h)
	w3 := startWaiter(context.Background(), h)

	cancelW1()
	out1 := recvWaitOutcome(t, w1, "cancelled waiter")
	if !errors.Is(out1.err, context.Canceled) || out1.status != (agent.RunStatus{}) {
		t.Fatalf("waiter 1: got=(%#v, %v) want=(zero, context.Canceled)", out1.status, out1.err)
	}

	out2 := recvWaitOutcome(t, w2, "timed-out waiter")
	if !errors.Is(out2.err, context.DeadlineExceeded) || out2.status != (agent.RunStatus{}) {
		t.Fatalf("waiter 2: got=(%#v, %v) want=(zero, context.DeadlineExceeded)", out2.status, out2.err)
	}

	// Neither waiter cancellation nor timeout affects the run or the remaining waiter.
	if st := h.Status(); st.Status != agent.StatusPending || st.Delivery != agent.DeliveryOpen {
		t.Fatalf("run status affected by waiter cancellation: %#v", st)
	}
	assertStillBlocked(t, w3, "surviving waiter before release")

	eventsCh := make(chan []agent.Event, 1)
	go func() {
		eventsCh <- collect(t, h)
	}()

	close(release)
	out3 := recvWaitOutcome(t, w3, "surviving waiter after release")
	if out3.err != nil {
		t.Fatalf("surviving waiter unexpected error: %v", out3.err)
	}
	events := <-eventsCh
	assertSingleTerminal(t, events, agent.EventCompleted)

	if sawRunCtxErr.Load() {
		t.Fatal("waiter context cancellation/timeout leaked to run context")
	}
	finalStatus := h.Status()
	if out3.status.Status != string(agent.EventCompleted) || finalStatus.Status != string(agent.EventCompleted) || finalStatus.Delivery != agent.DeliveryDelivered {
		t.Fatalf("unexpected final status: wait=%#v status=%#v", out3.status, finalStatus)
	}

	// Repeated concurrent Wait calls after completion return immediately, even with an already-cancelled context.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(useCanceled bool) {
			defer wg.Done()
			ctx := context.Background()
			if useCanceled {
				ctx = preCanceled
			}
			got, err := h.Wait(ctx)
			if err != nil || got != finalStatus {
				t.Errorf("repeat wait mismatch: got=(%#v, %v) want=%#v", got, err, finalStatus)
			}
		}(i == 0)
	}
	wg.Wait()
}

func TestRunHandleWaitNilAndSyntheticHandle(t *testing.T) {
	var nilHandle *runHandle
	if st, err := nilHandle.Wait(context.Background()); err != nil || st != (agent.RunStatus{}) {
		t.Fatalf("nil handle wait: got=(%#v, %v)", st, err)
	}

	h := &runHandle{stop: make(chan struct{})}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if st, err := h.Wait(canceledCtx); !errors.Is(err, context.Canceled) || st != (agent.RunStatus{}) {
		t.Fatalf("pending synthetic wait with canceled ctx: got=(%#v, %v)", st, err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	h.noteResult(agent.Event{Kind: agent.EventFailed}, false)
	got, err := h.Wait(context.Background())
	if err != nil || got.Status != string(agent.EventFailed) || got.Delivery != agent.DeliveryAbandoned {
		t.Fatalf("settled synthetic wait: got=(%#v, %v)", got, err)
	}
}

func TestTaskHostCancelWaitsForRealResultBeforePersisting(t *testing.T) {
	waitTaskPersisted := func(t *testing.T, host *TaskHost, user, id string) agent.Task {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			task, ok, err := host.LookupForUser(user, id)
			if err != nil {
				t.Fatal(err)
			}
			if ok && taskTerminal(task.Status) && !host.HasActive() {
				return task
			}
			time.Sleep(10 * time.Millisecond)
		}
		task, _, _ := host.LookupForUser(user, id)
		t.Fatalf("task %s did not settle and release active state: %+v active=%v", id, task, host.HasActive())
		return agent.Task{}
	}

	t.Run("cancel_waits_for_real_result", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		ctxDone := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("task-cancel-wait", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		rt := newTestRuntime(t, mdl, cfg)
		rt.runner = &gatedRunner{inner: rt.runner, started: started, ctxDone: ctxDone, release: release}
		defer rt.Close()
		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}

		task, err := host.Start(agent.RunRequest{UserID: "u", SessionID: "task-cancel-wait", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		if err := host.CancelOwned(task.ID); err != nil {
			t.Fatal(err)
		}
		<-ctxDone

		// While the run is still unwinding, TaskHost must not persist a premature terminal state.
		time.Sleep(60 * time.Millisecond)
		cur, ok, err := host.LookupForUser("u", task.ID)
		if err != nil || !ok {
			t.Fatalf("lookup while unwinding: ok=%v err=%v", ok, err)
		}
		if cur.Status != "running" || !host.HasActive() {
			t.Fatalf("task persisted early before real result settled: task=%+v active=%v", cur, host.HasActive())
		}

		close(release)
		final := waitTaskPersisted(t, host, "u", task.ID)
		if final.Status != "cancelled" {
			t.Fatalf("expected cancelled terminal task, got %+v", final)
		}
		if err := host.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("early_stream_close_still_waits_for_real_result", func(t *testing.T) {
		cfg := quietConfig(t)
		started := make(chan struct{})
		ctxDone := make(chan struct{})
		release := make(chan struct{})
		mdl := mockmodel.New("task-early-close-wait", func(ctx context.Context, req *model.Request) (*model.Response, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		rt := newTestRuntime(t, mdl, cfg)
		rt.runner = &gatedRunner{inner: rt.runner, started: started, ctxDone: ctxDone, release: release}
		defer rt.Close()
		host, err := NewTaskHost(rt)
		if err != nil {
			t.Fatal(err)
		}

		task, err := host.Start(agent.RunRequest{UserID: "u", SessionID: "task-early-close-wait", Message: "go"})
		if err != nil {
			t.Fatal(err)
		}
		<-started

		// Cancel the task and also close the event stream early (as Runtime.Close does via stopPumps).
		if err := host.CancelOwned(task.ID); err != nil {
			t.Fatal(err)
		}
		rt.stopPumps()
		<-ctxDone

		// Even after handle.Events() closed early and the task context is cancelled,
		// TaskHost.run must stay blocked in handle.Wait(context.Background()) until noteResult settles.
		time.Sleep(60 * time.Millisecond)
		cur, ok, err := host.LookupForUser("u", task.ID)
		if err != nil || !ok {
			t.Fatalf("lookup while unwinding after early stream close: ok=%v err=%v", ok, err)
		}
		if cur.Status != "running" || !host.HasActive() {
			t.Fatalf("task persisted early after stream close: task=%+v active=%v", cur, host.HasActive())
		}

		close(release)
		final := waitTaskPersisted(t, host, "u", task.ID)
		if final.Status != "cancelled" {
			t.Fatalf("expected cancelled terminal task after early stream close, got %+v", final)
		}
		if err := host.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
