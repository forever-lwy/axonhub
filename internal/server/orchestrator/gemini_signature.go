// 职责: 在切换 Gemini 后端或上游拒绝签名时，处理发往目标渠道的历史签名。
// 关联文件:
//   internal/server/orchestrator/gemini_signature_origin.go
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

func applyGeminiHistorySignatures(p *PersistentOutboundTransformer, origins *geminiSignatureOrigins) pipeline.Middleware {
	var first geminiTarget
	return pipeline.OnRawRequest("gemini_history_signatures", func(_ context.Context, req *httpclient.Request) (*httpclient.Request, error) {
		p.geminiAttempt = geminiSignatureAttempt{}
		ch := p.GetCurrentChannel()
		if ch == nil || ch.Channel == nil || !p.isGeminiHistoryRequest(req) {
			return req, nil
		}
		p.state.RawProviderRequest = req
		attempt := p.signatureAttempt(req, origins)
		p.geminiAttempt = attempt
		switched := attempt.target != first
		if first == (geminiTarget{}) {
			first = attempt.target
			switched = p.state.CurrentCandidateIndex > 0 || p.state.CurrentModelIndex > 0
		}
		// Imported history has no source metadata. Keep it when a rejection can be
		// repaired. With a single attempt, use the documented import format up front.
		policy := p.state.settings().RetryPolicy
		limit, override := p.SameChannelRetryLimit()
		if !override {
			limit = policy.MaxSingleChannelRetries
		}
		repair := p.geminiReplay == migrateGeminiHistory
		migrateUnknown := repair || switched || !policy.Enabled || limit <= 0
		req.Body, _ = gemini.MigrateHistorySignaturesIf(req.Body, attempt.format, func(signature string) bool {
			return (repair && p.geminiRepairAll) || attempt.needsMigration(signature, migrateUnknown)
		})
		return req, nil
	})
}

func (p *PersistentOutboundTransformer) prepareGeminiSignatureRepair(req *httpclient.Request) bool {
	if p.geminiReplay == migrateGeminiHistory {
		return false
	}
	format := llm.APIFormat(req.APIFormat)
	// A rejected old/imported turn does not invalidate a later signature from this target.
	_, changed := gemini.MigrateHistorySignaturesIf(req.Body, format, func(sig string) bool {
		return p.geminiAttempt.needsMigration(sig, true)
	})
	p.geminiRepairAll = !changed
	if !changed {
		// Even a previously observed signature can be rejected, e.g. after key rotation.
		_, changed = gemini.MigrateHistorySignatures(req.Body, format)
	}
	if changed {
		p.geminiReplay = retryGeminiHistory
	}
	return changed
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
