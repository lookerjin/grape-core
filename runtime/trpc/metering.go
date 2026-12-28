package trpcruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/agent"
	"github.com/openai/openai-go/v3/packages/ssestream"
	"trpc.group/trpc-go/trpc-agent-go/model"
)

const (
	// llmflow.normalizeResponseIDs (trpc-agent-go v1.13.0) synthesizes IDs with
	// this prefix when a provider omits Response.ID.
	syntheticResponseIDPrefix = "llmflow-response-"
	maxResponsesMetaScanBytes = 4 << 20
)

type modelCallKey struct{}

// modelCallMeta tracks the stable metering identity and verifiable provider
// metadata across all chunks and the final response of a single model call.
type modelCallMeta struct {
	callID string

	mu                sync.Mutex
	responsesProtocol bool
	rawObserved       bool
	rawResponseID     string
	rawModel          string
	wireResponseID    string
	wireModel         string
}

func newModelCallMeta() *modelCallMeta {
	return &modelCallMeta{callID: uuid.NewString()}
}

func withModelCall(ctx context.Context, meta *modelCallMeta) context.Context {
	if meta == nil {
		return ctx
	}
	return context.WithValue(ctx, modelCallKey{}, meta)
}

func modelCallFrom(ctx context.Context) *modelCallMeta {
	if ctx == nil {
		return nil
	}
	meta, _ := ctx.Value(modelCallKey{}).(*modelCallMeta)
	return meta
}

func isSyntheticResponseID(id string) bool {
	return strings.HasPrefix(id, syntheticResponseIDPrefix)
}

func (m *modelCallMeta) setResponsesProtocol() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.responsesProtocol = true
	m.mu.Unlock()
}

func (m *modelCallMeta) isResponsesProtocol() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.responsesProtocol
}

// observeRaw records provider response ID and model before llmflow's
// normalizeResponseIDs runs.
func (m *modelCallMeta) observeRaw(resp *model.Response) {
	if m == nil || resp == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rawObserved = true
	if resp.ID != "" && !isSyntheticResponseID(resp.ID) {
		m.rawResponseID = resp.ID
	}
	if !m.responsesProtocol && resp.Model != "" {
		m.rawModel = resp.Model
	}
}

// observeAfterNormalize fills metadata when a model was not wrapped in
// countingModel (for example a caller-supplied TrustedAgent).
func (m *modelCallMeta) observeAfterNormalize(resp *model.Response) {
	if m == nil || resp == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rawObserved {
		return
	}
	if resp.ID != "" && !isSyntheticResponseID(resp.ID) {
		m.rawResponseID = resp.ID
	}
	if !m.responsesProtocol && resp.Model != "" {
		m.rawModel = resp.Model
	}
}

// observeResponsesWire records the wire-level id/model returned by an OpenAI
// Responses endpoint. Upstream trpc-agent-go/model/openai/sdkv3@v1.13.0
// populates Response.Model with the configured model name ahead of resp.Model.
func (m *modelCallMeta) observeResponsesWire(id, mdl string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if id != "" && !isSyntheticResponseID(id) {
		m.wireResponseID = id
	}
	if mdl != "" {
		m.wireModel = mdl
	}
}

func (m *modelCallMeta) resolve(resp *model.Response) (callID, responseID, returnedModel string) {
	if m != nil {
		m.mu.Lock()
		callID = m.callID
		responsesProto := m.responsesProtocol
		rawObserved := m.rawObserved
		rawID := m.rawResponseID
		rawModel := m.rawModel
		wireID := m.wireResponseID
		wireModel := m.wireModel
		m.mu.Unlock()

		switch {
		case wireID != "":
			responseID = wireID
		case rawID != "":
			responseID = rawID
		case !rawObserved && resp != nil && resp.ID != "" && !isSyntheticResponseID(resp.ID):
			responseID = resp.ID
		}

		if responsesProto {
			returnedModel = wireModel
		} else if rawModel != "" {
			returnedModel = rawModel
		} else if !rawObserved && resp != nil {
			returnedModel = resp.Model
		}
		return callID, responseID, returnedModel
	}
	if resp != nil {
		if resp.ID != "" && !isSyntheticResponseID(resp.ID) {
			responseID = resp.ID
		}
		returnedModel = resp.Model
	}
	return "", responseID, returnedModel
}

func observeModelResponses(ctx context.Context, src <-chan *model.Response, meta *modelCallMeta) <-chan *model.Response {
	if src == nil || meta == nil {
		return src
	}
	out := make(chan *model.Response)
	go func() {
		defer close(out)
		for resp := range src {
			meta.observeRaw(resp)
			select {
			case out <- resp:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

func publicCacheAccounting(a model.PromptCacheAccounting) agent.PromptCacheAccounting {
	switch a {
	case model.PromptCacheAccountingInclusive:
		return agent.PromptCacheAccountingInclusive
	case model.PromptCacheAccountingExclusive:
		return agent.PromptCacheAccountingExclusive
	default:
		return agent.PromptCacheAccountingUnknown
	}
}

func publicUsageForResponse(resp *model.Response, meta *modelCallMeta, fallbackCallID string, clean func(string) string) *agent.Usage {
	if resp == nil {
		return nil
	}
	out := publicUsage(resp.Usage)
	if out == nil {
		return nil
	}
	callID, responseID, returnedModel := meta.resolve(resp)
	if callID == "" {
		callID = fallbackCallID
	}
	if clean != nil {
		responseID = clean(responseID)
		returnedModel = clean(returnedModel)
	}
	out.CallID = callID
	out.ResponseID = responseID
	if returnedModel != "" {
		out.Model = returnedModel
		out.ModelStatus = agent.UsageModelReported
	} else {
		out.Model = ""
		out.ModelStatus = agent.UsageModelUnknown
	}
	return out
}

func (st *runState) bindResponse(resp *model.Response, meta *modelCallMeta) {
	if st == nil || resp == nil || meta == nil {
		return
	}
	st.mu.Lock()
	if st.respMeta == nil {
		st.respMeta = map[*model.Response][]*modelCallMeta{}
	}
	st.respMeta[resp] = append(st.respMeta[resp], meta)
	st.mu.Unlock()
}

func (st *runState) takeResponse(resp *model.Response) *modelCallMeta {
	if st == nil || resp == nil {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	list := st.respMeta[resp]
	if len(list) == 0 {
		return nil
	}
	meta := list[0]
	if len(list) == 1 {
		delete(st.respMeta, resp)
	} else {
		st.respMeta[resp] = list[1:]
	}
	return meta
}

// wrapResponsesMetaReader inspects only id and model metadata from OpenAI
// Responses HTTP payloads without altering or logging body content.
func wrapResponsesMetaReader(body io.ReadCloser, contentType string, meta *modelCallMeta) io.ReadCloser {
	if body == nil || meta == nil {
		return body
	}
	ct := strings.ToLower(contentType)
	if strings.Contains(ct, "text/event-stream") {
		return &responsesSSEReader{inner: body, meta: meta}
	}
	if strings.Contains(ct, "application/json") || ct == "" {
		return &responsesJSONReader{inner: body, meta: meta}
	}
	return body
}

type responsesJSONReader struct {
	inner    io.ReadCloser
	meta     *modelCallMeta
	buf      bytes.Buffer
	overflow bool
	parsed   bool
}

func (r *responsesJSONReader) Read(p []byte) (int, error) {
	n, err := r.inner.Read(p)
	if n > 0 && !r.overflow {
		if r.buf.Len()+n > maxResponsesMetaScanBytes {
			r.overflow = true
			r.buf.Reset()
		} else {
			_, _ = r.buf.Write(p[:n])
		}
	}
	if err == io.EOF {
		r.finish()
	}
	return n, err
}

func (r *responsesJSONReader) Close() error {
	r.finish()
	return r.inner.Close()
}

func (r *responsesJSONReader) finish() {
	if r.parsed {
		return
	}
	r.parsed = true
	if r.overflow || r.buf.Len() == 0 {
		r.buf.Reset()
		return
	}
	var top struct {
		ID    string `json:"id"`
		Model string `json:"model"`
	}
	if json.Unmarshal(r.buf.Bytes(), &top) == nil {
		r.meta.observeResponsesWire(top.ID, top.Model)
	}
	r.buf.Reset()
}

// responsesSSEReader frames SSE events synchronously across arbitrary Read
// boundaries under maxResponsesMetaScanBytes and delegates event parsing
// (multi-line data, comments, optional space after colon, CRLF/LF) to
// openai-go/v3's ssestream.NewDecoder.
//
// ssestream.NewDecoder cannot wrap res.Body directly here because it is a
// pull-based bufio.Scanner (32 MiB max buffer) owned by the upstream SDK;
// duplicating res.Body through an io.Pipe/goroutine would risk read/cancel
// coupling and async ordering races before upstream finishes the final event.
type responsesSSEReader struct {
	inner       io.ReadCloser
	meta        *modelCallMeta
	event       bytes.Buffer
	lineBytes   int
	lineFirstCR bool
	overflow    bool
}

func (r *responsesSSEReader) Read(p []byte) (int, error) {
	n, err := r.inner.Read(p)
	if n > 0 {
		r.scan(p[:n])
	}
	if err == io.EOF {
		r.dispatchEvent()
	}
	return n, err
}

func (r *responsesSSEReader) Close() error {
	r.dispatchEvent()
	return r.inner.Close()
}

func (r *responsesSSEReader) scan(chunk []byte) {
	for len(chunk) > 0 {
		idx := bytes.IndexByte(chunk, '\n')
		if idx < 0 {
			r.appendSegment(chunk)
			return
		}
		if idx > 0 {
			r.appendSegment(chunk[:idx])
		}
		isBlank := r.lineBytes == 0 || (r.lineBytes == 1 && r.lineFirstCR)
		wasCR := r.lineBytes == 1 && r.lineFirstCR
		r.lineBytes = 0
		r.lineFirstCR = false
		if isBlank {
			if wasCR && !r.overflow && r.event.Len() > 0 {
				r.event.Truncate(r.event.Len() - 1)
			}
			r.dispatchEvent()
		} else if !r.overflow {
			if r.event.Len()+1 > maxResponsesMetaScanBytes {
				r.overflow = true
				r.event.Reset()
			} else {
				_ = r.event.WriteByte('\n')
			}
		}
		chunk = chunk[idx+1:]
	}
}

func (r *responsesSSEReader) appendSegment(seg []byte) {
	if r.lineBytes == 0 && len(seg) > 0 {
		r.lineFirstCR = seg[0] == '\r'
	}
	r.lineBytes += len(seg)
	if r.overflow {
		return
	}
	if r.event.Len()+len(seg) > maxResponsesMetaScanBytes {
		r.overflow = true
		r.event.Reset()
		return
	}
	_, _ = r.event.Write(seg)
}

func (r *responsesSSEReader) dispatchEvent() {
	if r.overflow || r.event.Len() == 0 {
		r.overflow = false
		r.event.Reset()
		return
	}
	if !bytes.Contains(r.event.Bytes(), []byte(`"response"`)) {
		r.event.Reset()
		return
	}
	_, _ = r.event.WriteString("\n\n")
	dec := ssestream.NewDecoder(&http.Response{
		Header: http.Header{},
		Body:   io.NopCloser(bytes.NewReader(r.event.Bytes())),
	})
	for dec.Next() {
		var env struct {
			Response struct {
				ID    string `json:"id"`
				Model string `json:"model"`
			} `json:"response"`
		}
		if json.Unmarshal(dec.Event().Data, &env) == nil {
			r.meta.observeResponsesWire(env.Response.ID, env.Response.Model)
		}
	}
	_ = dec.Close()
	r.event.Reset()
}
