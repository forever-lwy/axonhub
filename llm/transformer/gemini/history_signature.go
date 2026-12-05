// 职责: 读取 Gemini 返回的签名，并按来源迁移请求历史中不兼容的签名。
// 关联文件:
//   llm/transformer/gemini/thinking_signature.go
//   llm/transformer/gemini/openai/outbound.go
//   internal/server/orchestrator/gemini_signature.go
// 注意事项:
//   同一段历史可包含多个模型的回复。只在每步首个工具调用上写迁移占位值，工具参数和结果是用户数据。

package gemini

import (
	"bytes"
	"cmp"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"

	"github.com/looplj/axonhub/llm"
)

const openAIToolSignature = "extra_content.google.thought_signature"
const wrappedToolSignature = "extra_fields." + openAIToolSignature

// VisitResponseSignatures visits provider-issued signatures in the raw response or SSE
// event, including signature-only parts and multiple candidates. Tool arguments are opaque.
func VisitResponseSignatures(body []byte, format llm.APIFormat, visit func(string)) {
	if !bytes.Contains(body, []byte("thought")) && !bytes.Contains(body, []byte(`\u`)) {
		return
	}
	record := func(part gjson.Result, path, alternate string) {
		sig := part.Get(path).Str
		if sig == "" {
			sig = part.Get(alternate).Str
		}
		if sig != "" && sig != ContextEngineeringThoughtSignature && sig != "context_engineering_is_the_way_to_go" {
			visit(sig)
		}
	}
	switch format {
	case llm.APIFormatGeminiContents:
		for _, candidate := range gjson.GetBytes(body, "candidates").Array() {
			for _, part := range candidate.Get("content.parts").Array() {
				record(part, "thoughtSignature", "thought_signature")
			}
		}
	case llm.APIFormatOpenAIChatCompletion:
		for _, choice := range gjson.GetBytes(body, "choices").Array() {
			msg := choice.Get("delta")
			if !msg.Exists() {
				msg = choice.Get("message")
			}
			for _, call := range msg.Get("tool_calls").Array() {
				record(call, openAIToolSignature, wrappedToolSignature)
			}
		}
	}
}

// MigrateHistorySignatures edits a copy of the final Gemini request body,
// keeping pass-through fields not represented by the transformers.
// A false result means the original body should be used.
func MigrateHistorySignatures(body []byte, format llm.APIFormat) ([]byte, bool) {
	return MigrateHistorySignaturesIf(body, format, func(string) bool { return true })
}

// MigrateHistorySignaturesIf applies the migration only to incompatible signatures.
// The empty signature is passed for an unsigned first function call.
func MigrateHistorySignaturesIf(body []byte, format llm.APIFormat, incompatible func(string) bool) ([]byte, bool) {
	key, role, migrate := "contents", "model", migrateNativeContent
	switch format {
	case llm.APIFormatGeminiContents:
		if !bytes.Contains(body, []byte("thought")) && !bytes.Contains(body, []byte("function")) && !bytes.Contains(body, []byte(`\u`)) {
			return body, false
		}
	case llm.APIFormatOpenAIChatCompletion:
		if !bytes.Contains(body, []byte("tool_calls")) && !bytes.Contains(body, []byte(`\u`)) {
			return body, false
		}
		key, role, migrate = "messages", "assistant", migrateOpenAIMessage
	default:
		return body, false
	}
	contents := gjson.GetBytes(body, key)
	if !contents.IsArray() {
		return body, false
	}

	changed := false
	items := contents.Array()
	// Keep spans of the original JSON until an edit is required. In particular
	// a no-op replay must not copy every base64 media part into a RawMessage.
	kept := make([]string, 0, len(items))
	for _, content := range items {
		raw := content.Raw
		contentRole := content.Get("role").Str
		if contentRole == role || format == llm.APIFormatGeminiContents && (contentRole == "user" || contentRole == "") {
			next, edited, err := migrate(content, incompatible)
			if err != nil {
				return body, false
			}
			if edited {
				changed = true
				if next == "" {
					continue
				}
				raw = next
			}
		}
		kept = append(kept, raw)
	}
	if !changed || len(kept) == 0 {
		return body, false
	}
	next, err := sjson.SetRawBytes(body, key, []byte(rawHistoryArray(kept)))
	if err != nil {
		return body, false
	}
	return next, true
}

func rawHistoryArray(items []string) string {
	return "[" + strings.Join(items, ",") + "]"
}

func migrateNativeContent(content gjson.Result, incompatible func(string) bool) (string, bool, error) {
	model := content.Get("role").Str == "model"
	if !model && !strings.Contains(content.Raw, "thought") && !strings.Contains(content.Raw, `\u`) {
		return "", false, nil
	}
	parts := content.Get("parts").Array()
	changed, seenCall := false, false
	kept := make([]string, 0, len(parts))
	for _, part := range parts {
		// A native proxy forwards the Part signature on a tool result too. Its
		// nested response and arbitrary user text remain client data.
		if !model && !part.Get("functionResponse").IsObject() && !part.Get("function_response").IsObject() &&
			!part.Get("toolResponse").IsObject() && !part.Get("tool_response").IsObject() {
			kept = append(kept, part.Raw)
			continue
		}
		call := model && (part.Get("functionCall").IsObject() || part.Get("function_call").IsObject())
		raw, err := migrateNativePart(part, call && !seenCall, incompatible)
		if err != nil {
			return "", false, err
		}
		seenCall = seenCall || call
		changed = changed || raw != part.Raw
		if raw != "" {
			kept = append(kept, raw)
		}
	}
	if !changed || len(kept) == 0 {
		return "", changed, nil
	}
	raw, err := sjson.SetRaw(content.Raw, "parts", rawHistoryArray(kept))
	return raw, true, err
}

func migrateNativePart(part gjson.Result, firstCall bool, incompatible func(string) bool) (string, error) {
	camel, snake := part.Get("thoughtSignature"), part.Get("thought_signature")
	if !firstCall && !camel.Exists() && !snake.Exists() {
		return part.Raw, nil
	}
	if !incompatible(cmp.Or(camel.Str, snake.Str)) {
		return part.Raw, nil
	}
	raw := part.Raw
	var err error
	if snake.Exists() {
		raw, err = sjson.Delete(raw, "thought_signature")
		if err != nil {
			return "", err
		}
	}
	if firstCall {
		if camel.Str == ContextEngineeringThoughtSignature {
			return raw, nil
		}
		return sjson.Set(raw, "thoughtSignature", ContextEngineeringThoughtSignature)
	}
	if camel.Exists() {
		raw, err = sjson.Delete(raw, "thoughtSignature")
		if err != nil {
			return "", err
		}
	}
	if emptySignaturePart(gjson.Parse(raw)) {
		return "", nil
	}
	return raw, nil
}

func emptySignaturePart(part gjson.Result) bool {
	for key, value := range part.Map() {
		if key != "thought" && (key != "text" || value.Raw != `""`) {
			return false
		}
	}
	return true
}

func migrateOpenAIMessage(message gjson.Result, incompatible func(string) bool) (string, bool, error) {
	calls := message.Get("tool_calls").Array()
	kept := make([]string, 0, len(calls))
	changed, seenCall := false, false
	for _, call := range calls {
		raw := call.Raw
		var err error
		if call.Get("function").IsObject() {
			canonical, wrapped := call.Get(openAIToolSignature), call.Get(wrappedToolSignature)
			if !incompatible(cmp.Or(canonical.Str, wrapped.Str)) {
				seenCall = true
				kept = append(kept, raw)
				continue
			}
			if !seenCall && canonical.Str != ContextEngineeringThoughtSignature {
				raw, err = sjson.Set(raw, openAIToolSignature, ContextEngineeringThoughtSignature)
			} else if seenCall && canonical.Exists() {
				raw, err = sjson.Delete(raw, openAIToolSignature)
			}
			if err != nil {
				return "", false, err
			}
			if wrapped.Exists() {
				raw, err = sjson.Delete(raw, wrappedToolSignature)
				if err != nil {
					return "", false, err
				}
			}
			seenCall = true
		}
		changed = changed || raw != call.Raw
		kept = append(kept, raw)
	}
	if !changed {
		return "", false, nil
	}
	raw, err := sjson.SetRaw(message.Raw, "tool_calls", rawHistoryArray(kept))
	return raw, true, err
}
