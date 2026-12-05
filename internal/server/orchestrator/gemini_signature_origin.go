// 职责: 按实际模型和服务地址记录 Gemini 返回的签名来源，供后续请求接续历史。
// 关联文件:
//   internal/server/orchestrator/gemini_signature.go
//   internal/server/orchestrator/outbound.go
//   llm/transformer/gemini/history_signature.go
// 注意事项:
//   签名不透明。缓存按项目隔离，只存摘要，淘汰或重启后将来源视为未知。

package orchestrator

import (
	"crypto/sha256"
	"net/url"
	"strconv"
	"strings"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/tidwall/gjson"

	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/transformer/gemini"
)

type geminiSignatureKey struct {
	project int
	digest  [sha256.Size]byte
}

type geminiTarget [sha256.Size]byte

type geminiSignatureOrigins = lru.Cache[geminiSignatureKey, geminiTarget]

// All inbound protocols can return the same Gemini signature to the client.
var issuedGeminiSignatures, _ = lru.New[geminiSignatureKey, geminiTarget](16384)

type geminiSignatureAttempt struct {
	origins *geminiSignatureOrigins
	target  geminiTarget
	format  llm.APIFormat
	project int
}

func (p *PersistentOutboundTransformer) signatureAttempt(req *httpclient.Request, origins *geminiSignatureOrigins) geminiSignatureAttempt {
	ch := p.GetCurrentChannel()
	kind := "gemini"
	if ch.Type == channel.TypeGeminiVertex {
		kind = "vertex"
	}
	endpoint, model := geminiWireTarget(req, ch.ID, p.GetCurrentModelID())
	var project int
	if p.state.APIKey != nil {
		project = p.state.APIKey.ProjectID
	}
	return geminiSignatureAttempt{
		origins: origins,
		target:  sha256.Sum256([]byte(kind + "\x00" + endpoint + "\x00" + model)),
		format:  llm.APIFormat(req.APIFormat),
		project: project,
	}
}

func geminiWireTarget(req *httpclient.Request, channelID int, model string) (string, string) {
	if llm.APIFormat(req.APIFormat) == llm.APIFormatOpenAIChatCompletion {
		if override := gjson.GetBytes(req.Body, "model").Str; override != "" {
			model = override
		}
	}
	u, err := url.Parse(req.URL)
	if err != nil || u.Host == "" {
		return "channel/" + strconv.Itoa(channelID), model
	}
	// Proxy deployments can share a host, including a mount containing "/models/".
	// Remove only the method/model suffix from the actual wire destination.
	path := strings.TrimRight(u.EscapedPath(), "/")
	if llm.APIFormat(req.APIFormat) == llm.APIFormatGeminiContents {
		methodless := strings.TrimSuffix(strings.TrimSuffix(path, ":streamGenerateContent"), ":generateContent")
		if methodless != path {
			path = methodless
			if index := strings.LastIndex(path, "/models/"); index >= 0 {
				if name, err := url.PathUnescape(path[index+len("/models/"):]); err == nil && name != "" {
					model = name
				}
				path = path[:index]
			}
		}
	} else {
		path = strings.TrimSuffix(path, "/chat/completions")
	}
	host := strings.ToLower(u.Hostname())
	switch {
	case host == "aiplatform.googleapis.com" || strings.HasSuffix(host, "-aiplatform.googleapis.com"):
		return "aiplatform.googleapis.com", model
	case host == "generativelanguage.googleapis.com":
		return host, model
	}
	authority := strings.ToLower(u.Host)
	if (u.Scheme == "https" && u.Port() == "443") || (u.Scheme == "http" && u.Port() == "80") {
		authority = strings.TrimSuffix(authority, ":"+u.Port())
	}
	return u.Scheme + "://" + authority + path, model
}

func (a geminiSignatureAttempt) key(signature string) geminiSignatureKey {
	return geminiSignatureKey{project: a.project, digest: sha256.Sum256([]byte(signature))}
}

func (a geminiSignatureAttempt) needsMigration(signature string, migrateUnknown bool) bool {
	if signature == "" {
		return true
	}
	if a.origins != nil {
		if owner, ok := a.origins.Get(a.key(signature)); ok {
			return owner != a.target
		}
	}
	return migrateUnknown
}

func (a geminiSignatureAttempt) remember(body []byte) {
	if a.origins == nil {
		return
	}
	gemini.VisitResponseSignatures(body, a.format, func(signature string) {
		a.origins.Add(a.key(signature), a.target)
	})
}
