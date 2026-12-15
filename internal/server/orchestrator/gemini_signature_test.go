// 职责: 用本地 Gemini 上游验证工具调用跨渠道接续，包括流式、透传和重试次数限制。
// 关联文件:
//   internal/server/orchestrator/gemini_signature.go
//   internal/server/orchestrator/outbound.go
//   internal/server/orchestrator/pass_through.go
//   llm/transformer/gemini/outbound.go
//   llm/transformer/gemini/openai/outbound.go

package orchestrator

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/channel"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/server/biz"
	"github.com/looplj/axonhub/llm"
	"github.com/looplj/axonhub/llm/auth"
	"github.com/looplj/axonhub/llm/httpclient"
	"github.com/looplj/axonhub/llm/pipeline"
	"github.com/looplj/axonhub/llm/streams"
	"github.com/looplj/axonhub/llm/transformer/gemini"
	geminiopenai "github.com/looplj/axonhub/llm/transformer/gemini/openai"
)

func TestGeminiSignatureFailover(t *testing.T) {
	const model = "gemini-4-carbon"
	const original = "AQIDBAUG"
	const migrated = "skip_thought_signature_validator"
	const toolResponse = `{"candidates":[{"content":{"role":"model","parts":[
		{"functionCall":{"name":"read","args":{"n":1}},"thoughtSignature":"AQIDBAUG"},
		{"functionCall":{"name":"read","args":{"n":2}}}]},"finishReason":"STOP"}]}`
	const continuedResponse = `{"candidates":[{"content":{"role":"model","parts":[{"text":"continued"}]},"finishReason":"STOP"}]}`
	const firstUser = `{"role":"user","parts":[{"text":"read both"}]}`
	const results = `{"role":"user","parts":[{"functionResponse":{"name":"read","response":{"value":"one"}}},{"functionResponse":{"name":"read","response":{"value":"two"}}}]}`
	const earlierUser = `{"role":"user","parts":[{"text":"ready?"}]}`
	const rejection = "Corrupted thought signature."
	studio, vertex := channel.TypeGemini, channel.TypeGeminiVertex
	type attempt struct {
		route, signature string
		status           int
		message          string
	}
	offline := attempt{"route0", original, 503, "resource exhausted"}
	fixed := attempt{"route1", migrated, 200, ""}
	aliases := []string{model, "another-model"}
	mapped := []string{"gemini-4-carbon-preview"}
	tests := []struct {
		name         string
		routes       []channel.Type
		retries      int
		passThrough  bool
		stream       bool
		backupModels []string
		attempts     []attempt
	}{
		{"studio to vertex SSE pass-through", []channel.Type{studio, vertex}, 1, true, true, aliases, []attempt{offline, fixed}},
		{"studio first-event timeout to vertex", []channel.Type{studio, vertex}, 1, true, true, nil, []attempt{{"route0", original, 0, ""}, fixed}},
		{"studio to vertex mapped model without same-channel retry", []channel.Type{studio, vertex}, 0, false, false, mapped, []attempt{{"route0", original, 429, "rate limited"}, fixed}},
		{"vertex to studio converted", []channel.Type{vertex, studio}, 1, false, false, aliases, []attempt{offline, fixed}},
		{"vertex to studio SSE pass-through with no same-channel retry", []channel.Type{vertex, studio}, 0, true, true, nil, []attempt{offline, fixed}},
		{"vertex to Gemini OpenAI endpoint", []channel.Type{vertex, channel.TypeGeminiOpenai}, 1, false, false, nil, []attempt{offline, fixed}},
		{"vertex to studio then back to vertex", []channel.Type{vertex, studio, vertex}, 1, true, false, nil, []attempt{offline, {"route1", migrated, 400, rejection}, {"route2", original, 200, ""}}},
		{"studio to studio", []channel.Type{studio, studio}, 1, true, false, nil, []attempt{offline, {"route1", original, 200, ""}}},
		{"issuer rejects its original signature", []channel.Type{studio, studio}, 1, true, false, nil, []attempt{offline, {"route1", original, 400, rejection}, fixed}},
		{"vertex to vertex", []channel.Type{vertex, vertex}, 0, false, false, nil, []attempt{offline, {"route1", original, 200, ""}}},
		{"unclassified channel before studio to vertex", []channel.Type{channel.TypeOpenai, studio, vertex}, 1, true, false, nil, []attempt{offline, {"route1", original, 429, "rate limited"}, {"route2", migrated, 200, ""}}},
		{"one attempt on each vertex backup", []channel.Type{studio, vertex, vertex}, 0, true, false, nil, []attempt{offline, {"route1", migrated, 503, "busy"}, {"route2", migrated, 200, ""}}},
		{"different first route on next turn", []channel.Type{vertex}, 1, false, true, nil, []attempt{{"route0", original, 400, "Thought signature is not valid."}, {"route0", migrated, 200, ""}}},
		{"proxy rejects imported history after committing HTTP 200", []channel.Type{studio}, 1, true, false, nil, []attempt{{"route0", original, 200, rejection}, {"route0", migrated, 200, ""}}},
		{"studio to vertex then back to studio", []channel.Type{studio, vertex, studio}, 2, true, false, nil, []attempt{offline, {"route1", migrated, 400, rejection}, {"route2", original, 200, ""}}},
		{"unrelated bad request", []channel.Type{vertex}, 1, true, false, nil, []attempt{{"route0", original, 400, "Invalid function argument."}}},
		{"imported history with one attempt on Studio", []channel.Type{studio}, 0, true, false, nil, []attempt{{"route0", migrated, 200, ""}}},
		{"imported history with disabled same-channel retry", []channel.Type{vertex}, 0, true, false, nil, []attempt{{"route0", migrated, 400, rejection}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			type observed struct {
				route string
				path  string
				body  []byte
			}
			seen := make(chan observed, (tc.retries+1)*len(tc.routes)+1)
			steps := make(chan attempt, len(tc.attempts))
			for _, step := range tc.attempts {
				steps <- step
			}
			close(steps)
			origins, err := lru.New[geminiSignatureKey, geminiTarget](32)
			require.NoError(t, err)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if gjson.GetBytes(body, "contents.#").Int() == 1 {
					if gjson.GetBytes(body, "contents.0.parts.0.text").Str == "ready?" {
						fmt.Fprint(w, `{"candidates":[{"content":{"role":"model","parts":[{"text":"ready","thoughtSignature":"BQYHCA=="}]}}]}`)
						return
					}
					fmt.Fprint(w, toolResponse)
					return
				}
				route := r.Header.Get("X-Goog-Api-Key")
				if route == "" {
					route = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
				}
				seen <- observed{route: route, path: r.URL.Path, body: body}
				step, ok := <-steps
				if !ok {
					http.Error(w, "unexpected extra attempt", http.StatusBadRequest)
					return
				}
				if step.status == 0 {
					w.Header().Set("Content-Type", "text/event-stream")
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				signaturePath := "contents.3.parts.0.thoughtSignature"
				if strings.HasSuffix(r.URL.Path, "/chat/completions") {
					signaturePath = "messages.3.tool_calls.0.extra_content.google.thought_signature"
				}
				if step.signature == migrated && gjson.GetBytes(body, signaturePath).Str != migrated {
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprintf(w, `{"error":{"code":400,"status":"INVALID_ARGUMENT","message":%q}}`, rejection)
					return
				}
				if step.status != http.StatusOK {
					w.WriteHeader(step.status)
					fmt.Fprintf(w, `{"error":{"code":%d,"message":%q}}`, step.status, step.message)
					return
				}
				if step.message != "" {
					// AIStudio2API can write keepalive whitespace before it receives an upstream error.
					fmt.Fprintf(w, "\n\n"+`{"error":{"code":400,"status":"INVALID_ARGUMENT","message":%q}}`, step.message)
					return
				}
				if strings.HasSuffix(r.URL.Path, "/chat/completions") {
					fmt.Fprintf(w, `{"id":"ok","model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"continued"},"finish_reason":"stop"}]}`, model)
					return
				}
				if strings.HasSuffix(r.URL.Path, ":streamGenerateContent") {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprintf(w, "data: %s\n\n", continuedResponse)
					return
				}
				fmt.Fprint(w, continuedResponse)
			}))
			defer upstream.Close()

			run := func(ctx context.Context, body, action string, routes []channel.Type) (*pipeline.Result, error) {
				state := &PersistenceState{OriginalModel: model, Settings: &RequestSettings{
					PassThrough: tc.passThrough, RetryPolicy: biz.RetryPolicy{Enabled: true, MaxSingleChannelRetries: tc.retries},
				}}
				for i, kind := range routes {
					name := fmt.Sprintf("route%d", i)
					config := gemini.Config{BaseURL: upstream.URL, APIKeyProvider: auth.NewStaticKeyProvider(name)}
					if kind == vertex {
						config.PlatformType = gemini.PlatformVertex
					}
					out, err := gemini.NewOutboundTransformerWithConfig(config)
					if kind == channel.TypeGeminiOpenai {
						out, err = geminiopenai.NewOutboundTransformer(config.BaseURL, name)
					}
					require.NoError(t, err)
					settings := &objects.ChannelSettings{}
					if i == 0 && len(routes) > 1 {
						settings.MaxSingleChannelRetries = lo.ToPtr(0)
					}
					models := []biz.ChannelModelEntry{{ActualModel: model, RequestModel: model}}
					if i == 1 && len(tc.backupModels) != 0 {
						models = nil
						for _, actual := range tc.backupModels {
							models = append(models, biz.ChannelModelEntry{ActualModel: actual, RequestModel: model})
						}
					}
					state.ChannelModelsCandidates = append(state.ChannelModelsCandidates, &ChannelModelsCandidate{
						Channel: &biz.Channel{Channel: &ent.Channel{ID: i + 1, Type: kind, Name: name, Settings: settings}, Outbound: out},
						Models:  models, APIFormat: out.APIFormat().String(),
					})
				}
				in, out := NewPersistentTransformers(state, gemini.NewInboundTransformer())
				var firstEventTimeout time.Duration
				if tc.attempts[0].status == 0 {
					firstEventTimeout = time.Second
				}
				pipe := pipeline.NewFactory(httpclient.NewHttpClientWithClient(upstream.Client())).Pipeline(in, out,
					pipeline.WithRetry(len(routes)-1, tc.retries, 0),
					pipeline.WithResponseTimeouts(firstEventTimeout, 0),
					pipeline.WithMiddlewares(applyPassThroughResponse(out), applyPassThroughStream(out),
						applyPassThroughRequestBody(out, nil), finalizeTransportRequest(out), applyGeminiHistorySignatures(out, origins),
						captureRawProviderResponse(out), captureRawProviderStream(out)),
				)
				request := &httpclient.Request{Path: "/v1beta/models/" + model + ":" + action, Body: []byte(body)}
				result, err := pipe.Process(ctx, request)
				require.Equal(t, body, string(request.Body), "client history")
				return result, err
			}

			// Send the model's actual first response back with both parallel tool results.
			initial := tc.routes[:1]
			if len(tc.routes) == 1 && tc.routes[0] == vertex {
				initial = []channel.Type{studio}
			} else if len(tc.routes) == 1 {
				initial = []channel.Type{vertex}
			}
			earlier, err := run(t.Context(), `{"contents":[`+earlierUser+`]}`, "generateContent", initial)
			require.NoError(t, err)
			earlierTurn := earlierUser + "," + gjson.GetBytes(earlier.Response.Body, "candidates.0.content").Raw
			first, err := run(t.Context(), `{"contents":[`+firstUser+`]}`, "generateContent", initial)
			require.NoError(t, err)
			if len(tc.routes) == 1 {
				// These cases import history for which this gateway has no prior observation.
				origins.Purge()
			}
			calls := gjson.GetBytes(first.Response.Body, "candidates.0.content").Raw
			history := `{"contents":[` + earlierTurn + "," + firstUser + "," + calls + "," + results + `],"extraField":"keep"}`
			action := "generateContent"
			if tc.stream {
				action = "streamGenerateContent"
			}
			result, err := run(t.Context(), history, action, tc.routes)
			if last := tc.attempts[len(tc.attempts)-1]; last.status != http.StatusOK {
				require.ErrorContains(t, err, last.message)
			} else {
				require.NoError(t, err)
				if tc.stream {
					events, err := streams.All(result.EventStream)
					require.NoError(t, err)
					require.NoError(t, result.EventStream.Close())
					require.NotEmpty(t, events)
					require.Contains(t, string(events[0].Data), "continued")
				} else {
					require.Equal(t, "continued", gjson.GetBytes(result.Response.Body, "candidates.0.content.parts.0.text").Str)
				}
			}
			require.Len(t, seen, len(tc.attempts))
			for _, step := range tc.attempts {
				got := <-seen
				require.Equal(t, step.route, got.route)
				wantModel := model
				if step.route == "route1" && len(tc.backupModels) != 0 {
					wantModel = tc.backupModels[0]
				}
				if strings.HasSuffix(got.path, "/chat/completions") {
					require.Equal(t, wantModel, gjson.GetBytes(got.body, "model").Str)
					calls := gjson.GetBytes(got.body, "messages.3.tool_calls").Array()
					require.Len(t, calls, 2)
					require.Equal(t, step.signature, calls[0].Get("extra_content.google.thought_signature").Str)
					require.False(t, calls[1].Get("extra_content.google.thought_signature").Exists())
					for i, value := range []string{"one", "two"} {
						tool := gjson.GetBytes(got.body, fmt.Sprintf("messages.%d", i+4))
						require.Equal(t, calls[i].Get("id").Str, tool.Get("tool_call_id").Str)
						require.JSONEq(t, fmt.Sprintf(`{"value":%q}`, value), tool.Get("content").Str)
					}
					continue
				}
				require.True(t, strings.HasSuffix(got.path, "/models/"+wantModel+":"+action), got.path)
				previousReply := gjson.GetBytes(got.body, "contents.1.parts.0")
				require.Equal(t, "ready", previousReply.Get("text").Str)
				if step.signature == migrated {
					require.False(t, previousReply.Get("thoughtSignature").Exists())
				} else {
					require.Equal(t, "BQYHCA==", previousReply.Get("thoughtSignature").Str)
				}
				require.Equal(t, step.signature, gjson.GetBytes(got.body, "contents.3.parts.0.thoughtSignature").Str)
				require.False(t, gjson.GetBytes(got.body, "contents.3.parts.1.thoughtSignature").Exists())
				require.Equal(t, "1", gjson.GetBytes(got.body, "contents.3.parts.0.functionCall.args.n").Raw)
				require.Equal(t, "2", gjson.GetBytes(got.body, "contents.3.parts.1.functionCall.args.n").Raw)
				parts := gjson.GetBytes(got.body, "contents.4.parts").Array()
				require.Len(t, parts, 2)
				for i, value := range []string{"one", "two"} {
					response := parts[i].Get("functionResponse")
					require.Equal(t, "read", response.Get("name").Str)
					require.Equal(t, value, response.Get("response.value").Str)
					if !tc.passThrough {
						callID := gjson.GetBytes(got.body, fmt.Sprintf("contents.3.parts.%d.functionCall.id", i))
						require.Equal(t, callID.Str, response.Get("id").Str)
					}
				}
				if tc.passThrough {
					require.Equal(t, "keep", gjson.GetBytes(got.body, "extraField").Str)
				}
			}
		})
	}
}

func TestGeminiSignatureRetryRequiresGoogleEndpointAndUpstreamValidation(t *testing.T) {
	out := &PersistentOutboundTransformer{state: &PersistenceState{CurrentCandidate: &ChannelModelsCandidate{
		Channel: &biz.Channel{Channel: &ent.Channel{Type: channel.TypeOpenai}},
	}}}
	require.False(t, out.isGeminiHistoryRequest(&httpclient.Request{APIFormat: llm.APIFormatOpenAIChatCompletion.String()}))
	require.False(t, out.isGeminiHistoryRequest(&httpclient.Request{APIFormat: llm.APIFormatGeminiEmbedding.String()}))
	response := &llm.ResponseError{StatusCode: http.StatusBadRequest, Detail: llm.ErrorDetail{Message: "Invalid thought signature."}}
	require.False(t, isGeminiSignatureRejection(response))
	require.True(t, isGeminiSignatureRejection(pipeline.WrapUpstreamError(response)))
	response.StatusCode = http.StatusForbidden
	require.False(t, isGeminiSignatureRejection(pipeline.WrapUpstreamError(response)))
}

func TestGeminiSignatureOriginUsesActualServiceAndProject(t *testing.T) {
	origins, err := lru.New[geminiSignatureKey, geminiTarget](4)
	require.NoError(t, err)
	out := &PersistentOutboundTransformer{state: &PersistenceState{APIKey: &ent.APIKey{ProjectID: 1}, CurrentCandidate: &ChannelModelsCandidate{
		Channel: &biz.Channel{Channel: &ent.Channel{Type: channel.TypeGemini}}, Models: []biz.ChannelModelEntry{{ActualModel: "gemini-4-neon"}},
	}}}
	at := func(url string) geminiSignatureAttempt {
		return out.signatureAttempt(&httpclient.Request{URL: url, APIFormat: llm.APIFormatGeminiContents.String()}, origins)
	}
	const path = "/v1beta/models/gemini-4-neon:generateContent"
	studio := at("https://generativelanguage.googleapis.com" + path)
	proxy := at("https://proxy.example" + path)
	require.NotEqual(t, studio.target, proxy.target)
	require.NotEqual(t, studio.target, at("https://generativelanguage.googleapis.com/v1beta/models/gemini-4-carbon:generateContent").target)
	require.Equal(t, proxy.target, at("https://PROXY.example:443/v1beta/models/gemini-4-neon:streamGenerateContent?alt=sse").target)
	require.NotEqual(t, at("https://gw.example/models/studio"+path).target, at("https://gw.example/models/proxy"+path).target)
	out.state.CurrentCandidate.Channel.Type = channel.TypeGeminiVertex
	require.Equal(t, at("https://us-central1-aiplatform.googleapis.com"+path).target, at("https://aiplatform.googleapis.com"+path).target)
	studio.remember([]byte(`{"candidates":[{"content":{"parts":[{"thoughtSignature":"issued"}]}}]}`))
	require.True(t, origins.Contains(studio.key("issued")))
	out.state.APIKey.ProjectID = 2
	require.False(t, origins.Contains(at("https://proxy.example"+path).key("issued")))
}

func TestGeminiSignedHistoryAcrossRequests(t *testing.T) {
	type route struct {
		mount, model string
		kind         channel.Type
	}
	carbon := route{"/studio", "gemini-4-carbon", channel.TypeGemini}
	neon := route{"/studio", "gemini-4-neon", channel.TypeGemini}
	vertex := route{"/vertex", neon.model, channel.TypeGeminiVertex}
	proxy := route{"/aistudio2api", neon.model, channel.TypeGemini}
	const sourceSig, targetSig = "AQIDBAUG", "BwgJCgsM"
	for _, tc := range []struct {
		name            string
		source, target  route
		failover, alias bool
		streamSource    bool
		passThrough     bool
	}{
		{"official Carbon to Vertex Neon on a new request", carbon, vertex, false, false, true, false},
		{"official Carbon to Vertex Neon during failover", carbon, vertex, true, false, false, true},
		{"Carbon to Neon on the next client request", carbon, neon, false, false, true, true},
		{"Carbon to Neon as a same-channel model retry", carbon, neon, true, true, false, false},
		{"official Studio to native proxy during failover", neon, proxy, true, false, false, true},
		{"official Studio to native proxy on a new request", neon, proxy, false, false, true, false},
		{"Vertex to native proxy during failover", vertex, proxy, true, false, true, true},
		{"Vertex to native proxy on a new request", vertex, proxy, false, false, false, true},
		{"same Neon endpoint across requests", neon, neon, false, false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origins, err := lru.New[geminiSignatureKey, geminiTarget](32)
			require.NoError(t, err)
			wantSource := sourceSig
			if tc.source != tc.target {
				wantSource = gemini.ContextEngineeringThoughtSignature
			}
			seen := make(chan string, 8)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				seen <- r.URL.Path
				turns := gjson.GetBytes(body, "contents").Array()
				if len(turns) == 3 && tc.failover && strings.HasPrefix(r.URL.Path, tc.source.mount+"/") && strings.HasSuffix(r.URL.Path, "/"+tc.source.model+":generateContent") {
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprint(w, `{"error":{"code":503,"message":"busy"}}`)
					return
				}
				validStep := func(index int, signature, value string) bool {
					return turns[index].Get("parts.0.thoughtSignature").Str == signature &&
						turns[index+1].Get("parts.0.functionResponse.response.value").Str == value
				}
				if len(turns) != 1 && len(turns) != 3 && len(turns) != 5 ||
					len(turns) >= 3 && !validStep(1, wantSource, "first") ||
					len(turns) >= 3 && tc.source != tc.target && turns[2].Get("parts.0.thoughtSignature").Exists() ||
					len(turns) == 5 && !validStep(3, targetSig, "second") {
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprint(w, `{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"Corrupted thought signature."}}`)
					return
				}
				part := `{"text":"continued"}`
				if len(turns) < 5 {
					signature := sourceSig
					if len(turns) == 3 {
						signature = targetSig
					}
					part = fmt.Sprintf(`{"functionCall":{"name":"read","args":{}},"thoughtSignature":%q}`, signature)
				}
				data := fmt.Sprintf(`{"candidates":[{"content":{"role":"model","parts":[%s]},"finishReason":"STOP"}]}`, part)
				if strings.HasSuffix(r.URL.Path, ":streamGenerateContent") {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprintf(w, "data: %s\n\n", data)
				} else {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, data)
				}
			}))
			defer upstream.Close()

			run := func(routes []route, history string, stream bool, retries int) string {
				t.Helper()
				state := &PersistenceState{OriginalModel: routes[0].model, Settings: &RequestSettings{
					PassThrough: tc.passThrough, RetryPolicy: biz.RetryPolicy{Enabled: true, MaxSingleChannelRetries: retries},
				}}
				for i, r := range routes {
					model := biz.ChannelModelEntry{RequestModel: routes[0].model, ActualModel: r.model}
					if tc.alias && i > 0 {
						first := state.ChannelModelsCandidates[0]
						first.Models = append(first.Models, model)
						continue
					}
					config := gemini.Config{BaseURL: upstream.URL + r.mount}
					if r.kind == channel.TypeGeminiVertex {
						config.PlatformType = gemini.PlatformVertex
					}
					out, err := gemini.NewOutboundTransformerWithConfig(config)
					require.NoError(t, err)
					settings := &objects.ChannelSettings{}
					if !tc.alias && i == 0 && len(routes) > 1 {
						settings.MaxSingleChannelRetries = lo.ToPtr(0)
					}
					state.ChannelModelsCandidates = append(state.ChannelModelsCandidates, &ChannelModelsCandidate{
						Channel: &biz.Channel{Channel: &ent.Channel{ID: i + 1, Type: r.kind, BaseURL: config.BaseURL, Settings: settings}, Outbound: out},
						Models:  []biz.ChannelModelEntry{model}, APIFormat: out.APIFormat().String(),
					})
				}
				in, out := NewPersistentTransformers(state, gemini.NewInboundTransformer())
				pipe := pipeline.NewFactory(httpclient.NewHttpClientWithClient(upstream.Client())).Pipeline(in, out,
					pipeline.WithRetry(len(state.ChannelModelsCandidates)-1, retries, 0),
					pipeline.WithMiddlewares(applyPassThroughResponse(out), applyPassThroughStream(out),
						applyPassThroughRequestBody(out, nil), applyGeminiHistorySignatures(out, origins),
						captureRawProviderResponse(out), captureRawProviderStream(out)))
				action := "generateContent"
				if stream {
					action = "streamGenerateContent"
				}
				raw := `{"contents":[` + history + `]}`
				req := &httpclient.Request{Path: "/v1beta/models/" + routes[0].model + ":" + action, Body: []byte(raw)}
				result, err := pipe.Process(t.Context(), req)
				require.NoError(t, err)
				require.Equal(t, raw, string(req.Body))
				if stream {
					events, err := streams.All(result.EventStream)
					require.NoError(t, err)
					require.NoError(t, result.EventStream.Close())
					require.NotEmpty(t, events)
					return gjson.GetBytes(events[0].Data, "candidates.0.content").Raw
				}
				return gjson.GetBytes(result.Response.Body, "candidates.0.content").Raw
			}
			history := `{"role":"user","parts":[{"text":"read"}]}`
			first := run([]route{tc.source}, history, tc.streamSource, 0)
			require.Equal(t, sourceSig, gjson.Get(first, "parts.0.thoughtSignature").Str)
			history += "," + first + fmt.Sprintf(`,{"role":"user","parts":[{"functionResponse":{"name":"read","response":{"value":"first"}},"thoughtSignature":%q}]}`, sourceSig)
			routes := []route{tc.target}
			if tc.failover {
				routes = []route{tc.source, tc.target}
			}
			second := run(routes, history, false, 1)
			require.Equal(t, targetSig, gjson.Get(second, "parts.0.thoughtSignature").Str)
			history += "," + second + `,{"role":"user","parts":[{"functionResponse":{"name":"read","response":{"value":"second"}}}]}`
			third := run([]route{tc.target}, history, false, 0)
			require.Equal(t, "continued", gjson.Get(third, "parts.0.text").Str)
			require.Len(t, seen, 2+len(routes))
			expectedRoutes := append([]route{tc.source}, routes...)
			expectedRoutes = append(expectedRoutes, tc.target)
			for i, route := range expectedRoutes {
				action := "generateContent"
				if i == 0 && tc.streamSource {
					action = "streamGenerateContent"
				}
				path := <-seen
				require.True(t, strings.HasPrefix(path, route.mount+"/"), path)
				require.True(t, strings.HasSuffix(path, "/models/"+route.model+":"+action), path)
			}
			if tc.source != tc.target {
				// A worker may still know the latest Neon reply after an older signature is evicted.
				origins.Remove(geminiSignatureAttempt{}.key(sourceSig))
				recovered := run([]route{tc.target}, history, false, 1)
				require.Equal(t, "continued", gjson.Get(recovered, "parts.0.text").Str)
				require.Len(t, seen, 2)
			}
		})
	}
}
