package model

import (
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/lookerjin/grape-core/internal/modelaccess"
)

// ChatGPTToolNamespace is the namespace the transport uses for Core's local functions.
const ChatGPTToolNamespace = "grape_tools"

func prepareChatGPTRequest(q *http.Request) error {
	if q.Body == nil {
		return errors.New("missing ChatGPT request body")
	}
	defer q.Body.Close()
	const limit = 32 << 20
	raw, err := io.ReadAll(io.LimitReader(q.Body, limit+1))
	if err != nil || len(raw) > limit {
		return errors.New("ChatGPT request exceeds the wire limit or cannot be read")
	}
	var body struct {
		Model             string
		Store             *bool
		Stream            bool
		Input             []jsontext.Value
		Tools             []jsontext.Value `json:",omitempty"`
		Include           []string         `json:",omitempty"`
		Instructions      string           `json:",omitempty"`
		ParallelToolCalls *bool            `json:"parallel_tool_calls,omitempty"`
		ToolChoice        string           `json:"tool_choice,omitempty"`
	}
	// Treat field names as part of the wire contract. The SDK uses lowercase.
	var fields map[string]jsontext.Value
	if json.Unmarshal(raw, &fields) != nil {
		return errors.New("invalid ChatGPT request body")
	}
	for field := range fields {
		switch field {
		case "model", "store", "stream", "input", "tools", "include", "instructions", "parallel_tool_calls", "tool_choice":
		default:
			return errors.New("request contains an unsupported ChatGPT field")
		}
	}
	if json.Unmarshal(raw, &body, json.MatchCaseInsensitiveNames(true)) != nil || body.Model == "" ||
		body.Store == nil || *body.Store || !body.Stream || body.Input == nil {
		return errors.New("invalid ChatGPT Responses parameters")
	}
	if body.ToolChoice != "" && body.ToolChoice != "auto" && body.ToolChoice != "none" && body.ToolChoice != "required" {
		return errors.New("unsupported ChatGPT tool choice")
	}
	for i, encoded := range body.Input {
		var item struct {
			Role string `json:"role"`
			Type string `json:"type"`
		}
		if json.Unmarshal(encoded, &item) != nil {
			return errors.New("invalid ChatGPT input item")
		}
		if item.Role != "system" || (item.Type != "" && item.Type != "message") {
			continue
		}
		var guidance map[string]jsontext.Value
		if json.Unmarshal(encoded, &guidance) != nil {
			return errors.New("invalid ChatGPT system guidance")
		}
		guidance["role"] = jsontext.Value(`"developer"`)
		body.Input[i], err = json.Marshal(guidance)
		if err != nil {
			return errors.New("cannot encode ChatGPT system guidance")
		}
	}
	fields["input"], err = json.Marshal(body.Input)
	if err != nil {
		return errors.New("cannot encode ChatGPT model input")
	}
	if len(body.Tools) != 0 {
		names := make(map[string]bool, len(body.Tools))
		for _, encoded := range body.Tools {
			var tool struct {
				Name string `json:"name"`
				Type string `json:"type"`
			}
			if json.Unmarshal(encoded, &tool) != nil || tool.Type != "function" || tool.Name == "" || names[tool.Name] {
				return errors.New("unsupported or duplicate ChatGPT function declaration")
			}
			names[tool.Name] = true
		}
		fields["tools"], err = json.Marshal([]struct {
			Type        string           `json:"type"`
			Name        string           `json:"name"`
			Description string           `json:"description"`
			Tools       []jsontext.Value `json:"tools"`
		}{{"namespace", ChatGPTToolNamespace, "Local application functions", body.Tools}})
		if err != nil {
			return errors.New("cannot encode ChatGPT tool namespace")
		}
	}
	data, err := json.Marshal(fields)
	if err != nil || len(data) > limit {
		return errors.New("cannot encode ChatGPT request within the wire limit")
	}
	q.Body = io.NopCloser(bytes.NewReader(data))
	q.ContentLength = int64(len(data))
	q.GetBody = nil
	return nil
}

func chatGPTModels(data []byte, known []AccountModel) ([]AccountModel, error) {
	var list struct {
		Models []struct {
			Slug        string `json:"slug"`
			DisplayName string `json:"display_name"`
			Visibility  string `json:"visibility"`
		} `json:"models"`
	}
	if json.Unmarshal(data, &list) != nil || list.Models == nil {
		return nil, errors.New("invalid ChatGPT model catalog")
	}
	observed := make(map[string]AccountModel, len(known))
	for _, m := range known {
		observed[m.ID] = m
	}
	seen := make(map[string]bool)
	out := make([]AccountModel, 0, len(list.Models))
	for _, m := range list.Models {
		if m.Visibility != "list" || seen[m.Slug] {
			continue
		}
		if strings.TrimSpace(m.Slug) == "" || strings.TrimSpace(m.DisplayName) == "" || len(m.Slug) > 200 || len(m.DisplayName) > 200 {
			return nil, errors.New("invalid ChatGPT model listing")
		}
		item, ok := observed[m.Slug]
		if !ok {
			item = AccountModel{ID: m.Slug, Availability: "unknown", Source: "provider"}
		}
		item.DisplayName = m.DisplayName
		out = append(out, item)
		seen[m.Slug] = true
	}
	return out, nil
}

// ChatGPTErrorDetails exposes only recognized protocol codes and field names.
func ChatGPTErrorDetails(_ modelaccess.Native, code, param string) (class, safeCode, safeParam string) {
	class = chatGPTErrorClass(code)
	if class == "" {
		return "", "", ""
	}
	switch param {
	case "input", "tools", "tool_choice", "parallel_tool_calls", "instructions", "include",
		"model", "service_tier", "store", "stream", "background", "conversation",
		"previous_response_id", "max_output_tokens", "max_tool_calls", "metadata",
		"moderation", "multi_agent", "prompt", "prompt_cache_retention", "reasoning",
		"safety_identifier", "temperature", "text", "top_logprobs", "top_p", "truncation", "user":
		return class, code, param
	default:
		return class, code, ""
	}
}

func chatGPTErrorClass(code string) string {
	switch code {
	case "subscription_sharing_user_not_eligible":
		return "plan_not_eligible"
	case "subscription_sharing_usage_limit_exceeded":
		return "plan_usage_limit"
	case "subscription_sharing_usage_unavailable", "subscription_sharing_user_unavailable":
		return "plan_unavailable"
	case "subscription_sharing_unsupported_capability":
		return "unsupported_capability"
	case "subscription_sharing_route_not_supported":
		return "unsupported_route"
	case "subscription_sharing_invalid_user":
		return "authentication"
	case "chatpass_v2_scope_not_authorized", "chatpass_v2_invalid_authorization_context":
		return "plan_not_authorized"
	default:
		return ""
	}
}

func chatGPTErrorBody(code, param string) []byte {
	detail := map[string]string{"code": code, "message": "ChatGPT plan request was rejected"}
	if param != "" {
		detail["param"] = param
	}
	body, _ := json.Marshal(map[string]map[string]string{"error": detail})
	return body
}

func safeRequestID(id string) bool {
	if len(id) > 100 || !strings.HasPrefix(id, "req_") {
		return false
	}
	for _, c := range id {
		if c != '_' && c != '-' && !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') && !(c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
