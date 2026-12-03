// 职责: 在切换 Gemini 后端或上游拒绝签名时，处理发往目标渠道的历史签名。
// 关联文件:
//   internal/server/orchestrator/outbound.go
//   internal/server/orchestrator/orchestrator.go
//   llm/transformer/gemini/history_signature.go
// 注意事项:
//   迁移只作用于当前目标的最终请求体。原始历史还要用于其他渠道及后续重试。

package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/pipeline"
	"github.com/looplj/axonhub/llm/transformer/gemini"
)

type geminiSignatureReplay uint8

const (
	keepGeminiHistory geminiSignatureReplay = iota
	retryGeminiHistory
	migrateGeminiHistory
)

func applyGeminiHistorySignatures(p *PersistentOutboundTransformer) pipeline.Middleware {
	return pipeline.OnRawRequest("gemini_history_signatures", func(_ context.Context, req *httpclient.Request) (*httpclient.Request, error) {
		if !p.isGeminiHistoryRequest(req) {
			return req, nil
		}
		p.state.RawProviderRequest = req
		if p.geminiReplay == migrateGeminiHistory || p.switchedGeminiBackend() {
			req.Body, _ = gemini.MigrateHistorySignatures(req.Body, llm.APIFormat(req.APIFormat))
			p.geminiReplay = migrateGeminiHistory
		}
		return req, nil
	})
}

// Migrate on the first attempt at a different backend, even with a retry budget
// or a different model alias. Returning to the first Gemini backend reuses the original history.
func (p *PersistentOutboundTransformer) switchedGeminiBackend() bool {
	current := p.GetCurrentChannel()
	if current == nil || current.Channel == nil {
		return false
	}
	for index, previous := range p.state.ChannelModelsCandidates {
		if index >= p.state.CurrentCandidateIndex {
			break
		}
		if previous == nil || previous.Channel == nil || previous.Channel.Channel == nil {
			continue
		}
		from := previous.Channel.Type
		if from == channel.TypeGeminiVertex {
			return isGeminiAPIChannel(current.Type)
		}
		if isGeminiAPIChannel(from) {
			return current.Type == channel.TypeGeminiVertex
		}
	}
	return false
}

func isGeminiAPIChannel(kind channel.Type) bool {
	return kind == channel.TypeGemini || kind == channel.TypeZenmuxGemini || kind == channel.TypeGeminiOpenai
}

func (p *PersistentOutboundTransformer) isGeminiHistoryRequest(req *httpclient.Request) bool {
	if req == nil {
		return false
	}
	switch llm.APIFormat(req.APIFormat) {
	case llm.APIFormatGeminiContents:
		return true
	case llm.APIFormatOpenAIChatCompletion:
		ch := p.GetCurrentChannel()
		return ch != nil && ch.Channel != nil && (isGeminiAPIChannel(ch.Type) || ch.Type == channel.TypeGeminiVertex)
	default:
		return false
	}
}

func isGeminiSignatureRejection(err error) bool {
	if !pipeline.IsUpstreamError(err) {
		return false
	}
	response, ok := errors.AsType[*llm.ResponseError](err)
	if !ok || response.StatusCode != http.StatusBadRequest {
		return false
	}
	message := strings.ToLower(response.Detail.Message)
	message = strings.ReplaceAll(message, "thought_signature", "thought signature")
	message = strings.ReplaceAll(message, "thoughtsignature", "thought signature")
	return strings.Contains(message, "invalid thought signature") ||
		strings.Contains(message, "corrupted thought signature") ||
		strings.Contains(message, "thought signature is not valid") ||
		strings.Contains(message, "thought signature is invalid") ||
		strings.Contains(message, "missing a thought signature")
}
