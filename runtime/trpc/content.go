package trpcruntime

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"mime"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/lookerjin/grape-core/agent"
	infra "github.com/lookerjin/grape-core/model"
	"github.com/santhosh-tekuri/jsonschema/v6"
	trpcagent "trpc.group/trpc-go/trpc-agent-go/agent"
	"trpc.group/trpc-go/trpc-agent-go/event"
	"trpc.group/trpc-go/trpc-agent-go/model"
	"trpc.group/trpc-go/trpc-agent-go/session"
)

var fileIDPattern = regexp.MustCompile(`^file-[A-Za-z0-9_-]{1,128}$`)
var schemaName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// The OpenAI adapter infers three variant protocols from their official hosts,
// even for an openai_compatible config. Some variants omit binary content.
func modelProtocol(provider, baseURL string) string {
	if provider != "" && provider != "openai" && provider != "openai_compatible" {
		return provider
	}
	endpoint, err := url.Parse(baseURL)
	if err != nil {
		return provider
	}
	switch strings.ToLower(endpoint.Hostname()) {
	case "api.deepseek.com":
		return "deepseek"
	case "api.minimax.io", "api.minimaxi.com":
		return "minimax"
	case "api.moonshot.ai", "api.moonshot.cn":
		return "kimi"
	}
	return provider
}

func inputMessage(req agent.RunRequest, caps agent.ModelInfo, owner string) (model.Message, error) {
	msg := model.NewUserMessage(req.Message)
	if len(req.Attachments) == 0 {
		return msg, nil
	}
	if len(req.Attachments) > 16 {
		return msg, fmt.Errorf("at most 16 attachments")
	}
	provider := caps.Provider
	if caps.KnownAdapter && !caps.Multipart {
		return msg, fmt.Errorf("attachment support is not established for provider %q", provider)
	}
	if req.Message != "" {
		msg.Content = ""
		msg.ContentParts = []model.ContentPart{{Type: model.ContentTypeText, Text: &req.Message}}
	}
	total := 0
	for _, a := range req.Attachments {
		mt, params, err := mime.ParseMediaType(a.MIME)
		if err != nil || len(params) > 0 || (!strings.Contains(mt, "/") || strings.Contains(mt, "*")) {
			return msg, fmt.Errorf("invalid attachment MIME")
		}
		if a.Name != "" && !validSegment(a.Name) {
			return msg, fmt.Errorf("invalid display name")
		}
		if a.FileID != "" {
			if a.ConnectionID != owner {
				return msg, infra.ErrAttachmentScope
			}
			id := a.FileID
			if owner != "" {
				id = "grape-file/" + owner + "/" + id
			}
			if a.Kind != "file" || len(a.Data) != 0 || !fileIDPattern.MatchString(a.FileID) || (caps.KnownAdapter && provider != "openai" && provider != "" && provider != "openai_compatible") {
				return msg, fmt.Errorf("unsupported provider file reference")
			}
			msg.ContentParts = append(msg.ContentParts, model.ContentPart{Type: model.ContentTypeFile, File: &model.File{Name: a.Name, FileID: id, MimeType: mt}})
			continue
		}
		if len(a.Data) == 0 || len(a.Data) > 8<<20 || total+len(a.Data) > 16<<20 {
			return msg, fmt.Errorf("empty attachment or attachment size limit exceeded")
		}
		total += len(a.Data)
		switch a.Kind {
		case "image":
			if !slices.Contains([]string{"image/png", "image/jpeg", "image/webp", "image/gif"}, mt) || http.DetectContentType(a.Data) != mt {
				return msg, fmt.Errorf("unsupported or mismatched image MIME")
			}
			if a.Name != "" {
				return msg, fmt.Errorf("native image parts have no filename")
			}
			msg.AddImageData(bytes.Clone(a.Data), "auto", strings.TrimPrefix(mt, "image/"))
		case "file":
			if a.Name == "" {
				return msg, fmt.Errorf("inline file requires name")
			}
			if caps.KnownAdapter && provider == "anthropic" && mt != "application/pdf" && mt != "text/plain" {
				return msg, fmt.Errorf("unsupported Anthropic document MIME")
			}
			msg.AddFileData(a.Name, bytes.Clone(a.Data), mt)
		default:
			return msg, fmt.Errorf("unknown attachment kind %q", a.Kind)
		}
	}
	return msg, nil
}

func outputOption(out *agent.OutputSchema, caps agent.ModelInfo) (*jsonschema.Schema, trpcagent.RunOption, error) {
	if out == nil {
		return nil, nil, nil
	}
	if caps.KnownAdapter && !caps.JSONSchema {
		return nil, nil, fmt.Errorf("provider does not expose native schema mode")
	}
	var doc map[string]any
	if !schemaName.MatchString(out.Name) || len(out.Schema) > 65536 || json.Unmarshal(out.Schema, &doc) != nil || doc == nil {
		return nil, nil, fmt.Errorf("invalid schema name or JSON object")
	}
	if doc["type"] != "object" && doc["type"] != "array" {
		return nil, nil, fmt.Errorf("native extraction supports object or array roots")
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(jsonschema.SchemeURLLoader{})
	const location = "urn:grape:output"
	if err := c.AddResource(location, doc); err != nil {
		return nil, nil, err
	}
	schema, err := c.Compile(location)
	if err != nil {
		return nil, nil, err
	}
	return schema, trpcagent.WithStructuredOutputJSONSchema(out.Name, doc, out.Strict, out.Description), nil
}

func attachmentPart(p model.ContentPart) (agent.Attachment, bool) {
	if p.Image != nil && len(p.Image.Data) > 0 {
		return agent.Attachment{Kind: "image", MIME: "image/" + strings.TrimPrefix(p.Image.Format, "image/"), Data: p.Image.Data}, true
	}
	if p.File != nil && (len(p.File.Data) > 0 || p.File.FileID != "") {
		owner, id := splitFileID(p.File.FileID)
		return agent.Attachment{ConnectionID: owner, Kind: "file", Name: p.File.Name, MIME: p.File.MimeType, FileID: id, Data: p.File.Data}, true
	}
	return agent.Attachment{}, false
}

func rawMessageText(msg model.Message) string {
	var text strings.Builder
	text.WriteString(msg.Content)
	for _, part := range msg.ContentParts {
		if part.Text != nil {
			text.WriteString(*part.Text)
		}
	}
	return text.String()
}

func (rt *Runtime) readUserEvent(ctx context.Context, user, id, eventID string) (event.Event, bool, error) {
	window, err := rt.sessions.GetEventWindow(ctx, session.EventWindowRequest{
		Key:           session.Key{AppName: rt.appName, UserID: user, SessionID: id},
		AnchorEventID: eventID,
		Roles:         []model.Role{model.RoleUser},
	})
	if err == nil {
		for _, entry := range window.Entries {
			if entry.Event.ID == eventID {
				return entry.Event, true, nil
			}
		}
	} else if !errors.Is(err, session.ErrEventWindowAnchorNotFound) {
		return event.Event{}, false, err
	}
	// trpc-agent-go v1.13.0 session/internal/window.ExtractEventText rejects
	// events with empty/whitespace text, including valid attachment-only user
	// turns. Fall back to reading the exact anchored user event under the same
	// active-session, expiry, epoch, and soft-delete predicates as GetEventWindow.
	return rt.readUserEventDirect(ctx, user, id, eventID)
}

func (rt *Runtime) readUserEventDirect(ctx context.Context, user, id, eventID string) (event.Event, bool, error) {
	var createdNs int64
	err := rt.nativeDB.QueryRowContext(ctx, `SELECT created_at FROM session_states
		WHERE app_name=? AND user_id=? AND session_id=?
		AND (expires_at IS NULL OR expires_at > ?)
		AND deleted_at IS NULL`,
		rt.appName, user, id, time.Now().UTC().UnixNano(),
	).Scan(&createdNs)
	if errors.Is(err, sql.ErrNoRows) {
		return event.Event{}, false, nil
	}
	if err != nil {
		return event.Event{}, false, err
	}
	quoted, err := json.Marshal(eventID)
	if err != nil {
		return event.Event{}, false, err
	}
	rows, err := rt.nativeDB.QueryContext(ctx, `SELECT event FROM session_events
		WHERE app_name=? AND user_id=? AND session_id=?
		AND created_at >= ?
		AND deleted_at IS NULL
		AND instr(CAST(event AS TEXT), ?) > 0
		ORDER BY created_at ASC, id ASC`,
		rt.appName, user, id, createdNs, `"id":`+string(quoted),
	)
	if err != nil {
		return event.Event{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return event.Event{}, false, err
		}
		var evt event.Event
		if err := json.Unmarshal(raw, &evt); err != nil {
			return event.Event{}, false, err
		}
		if evt.ID != eventID {
			continue
		}
		if evt.Response == nil || evt.IsPartial || len(evt.Choices) == 0 ||
			evt.Choices[0].Message.Role != model.RoleUser || !evt.IsValidContent() {
			return event.Event{}, false, nil
		}
		return evt, true, nil
	}
	return event.Event{}, false, rows.Err()
}

// ReadAttachment returns a retained user attachment from this app/user/session.
func (rt *Runtime) ReadAttachment(ctx context.Context, user, id string, ref agent.AttachmentRef) (agent.Attachment, error) {
	var empty agent.Attachment
	if user == "" || id == "" || ref.EventID == "" || ref.Choice < 0 || ref.Part < 0 {
		return empty, agent.Invalid("attachment", fmt.Errorf("invalid reference"))
	}
	ctx, done, err := rt.beginSessionOperation(ctx)
	if err != nil {
		return empty, err
	}
	defer done()
	e, found, err := rt.readUserEvent(ctx, user, id, ref.EventID)
	if err != nil {
		return empty, agent.Wrap(agent.ErrSession, "attachment", err)
	}
	if !found || e.Response == nil || ref.Choice >= len(e.Choices) {
		return empty, agent.Wrap(agent.ErrSession, "attachment", fmt.Errorf("reference not found"))
	}
	m := e.Choices[ref.Choice].Message
	if m.Role == model.RoleUser && ref.Part < len(m.ContentParts) {
		if a, ok := attachmentPart(m.ContentParts[ref.Part]); ok {
			return a, nil
		}
	}
	return empty, agent.Wrap(agent.ErrSession, "attachment", fmt.Errorf("reference not found"))
}
