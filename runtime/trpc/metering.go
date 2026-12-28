package trpcruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/lookerjin/grape-core/agent"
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

type responsesSSEReader struct {
	inner    io.ReadCloser
	meta     *modelCallMeta
	line     bytes.Buffer
	overflow bool
}

func (r *responsesSSEReader) Read(p []byte) (int, error) {
	n, err := r.inner.Read(p)
	if n > 0 {
		r.scan(p[:n])
	}
	if err == io.EOF {
		r.flushLine()
	}
	return n, err
}

func (r *responsesSSEReader) Close() error {
	r.flushLine()
	return r.inner.Close()
}

func (r *responsesSSEReader) scan(chunk []byte) {
	for len(chunk) > 0 {
		idx := bytes.IndexByte(chunk, '\n')
		if idx < 0 {
			if !r.overflow {
				if r.line.Len()+len(chunk) > maxResponsesMetaScanBytes {
					r.overflow = true
					r.line.Reset()
				} else {
					_, _ = r.line.Write(chunk)
				}
			}
			return
		}
		if !r.overflow {
			if r.line.Len()+idx > maxResponsesMetaScanBytes {
				r.overflow = true
				r.line.Reset()
			} else {
				_, _ = r.line.Write(chunk[:idx])
				r.flushLine()
			}
		} else {
			r.overflow = false
			r.line.Reset()
		}
		chunk = chunk[idx+1:]
	}
}

func (r *responsesSSEReader) flushLine() {
	if r.overflow || r.line.Len() == 0 {
		r.overflow = false
		r.line.Reset()
		return
	}
	raw := bytes.TrimSpace(r.line.Bytes())
	r.line.Reset()
	payload, ok := bytes.CutPrefix(raw, []byte("data:"))
	if !ok {
		return
	}
	payload = bytes.TrimSpace(payload)
	if len(payload) == 0 || payload[0] != '{' || !bytes.Contains(payload, []byte(`"response"`)) {
		return
	}
	var env struct {
		Response struct {
			ID    string `json:"id"`
			Model string `json:"model"`
		} `json:"response"`
	}
	if json.Unmarshal(payload, &env) == nil {
		r.meta.observeResponsesWire(env.Response.ID, env.Response.Model)
	}
}
