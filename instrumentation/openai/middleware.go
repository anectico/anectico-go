package anecticoopenai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	anectico "go.anectico.com/sdk"
	"go.anectico.com/sdk/instrumentation/openai/internal/bodybuffer"
)

const (
	providerOpenAI   = "openai"
	maxBufferedBody  = 32 << 20
	maxSSELineBytes  = 4 << 20
	operationChat    = "chat"
	operationText    = "text_completion"
	operationEmbed   = "embeddings"
	responsesSuffix  = "/responses"
	chatSuffix       = "/chat/completions"
	completionSuffix = "/completions"
	embeddingsSuffix = "/embeddings"
)

type Option func(*options)

type options struct {
	captureContent bool
}

func WithCaptureContent() Option {
	return func(o *options) { o.captureContent = true }
}

func Middleware(client *anectico.Client, opts ...Option) func(*http.Request, func(*http.Request) (*http.Response, error)) (*http.Response, error) {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return func(req *http.Request, next func(*http.Request) (*http.Response, error)) (*http.Response, error) {
		operation, api := classify(req)
		if operation == "" || client == nil {
			return next(req)
		}
		body, ok := readRequestBody(req)
		if !ok {
			return next(req)
		}
		var request requestFields
		if json.Unmarshal(body, &request) != nil {
			return next(req)
		}
		call := anectico.LLMCall{
			Model:     request.Model,
			Provider:  providerOpenAI,
			Operation: operation,
			StartTime: time.Now(),
		}
		if o.captureContent {
			call.Messages = request.messages()
		}
		ctx := req.Context()
		resp, err := next(req)
		if err != nil || resp == nil || resp.StatusCode >= http.StatusBadRequest {
			call.EndTime = time.Now()
			call.IsError = true
			record(ctx, client, call)
			return resp, err
		}
		if request.Stream || strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
			resp.Body = &streamRecorder{
				body: resp.Body, ctx: ctx, client: client, call: call, api: api, capture: o.captureContent,
				requestedChoices: max(request.N, 1),
			}
			return resp, nil
		}
		if resp.ContentLength > maxBufferedBody {
			return resp, nil
		}
		raw, replay, readErr := bodybuffer.Read(resp.Body, maxBufferedBody)
		resp.Body = replay
		if len(raw) > maxBufferedBody {
			return resp, nil
		}
		call.EndTime = time.Now()
		if readErr != nil {
			call.IsError = true
		} else {
			var response responseFields
			if json.Unmarshal(raw, &response) == nil {
				response.apply(&call, api, o.captureContent)
			}
		}
		record(ctx, client, call)
		return resp, nil
	}
}

type apiKind int

const (
	apiChat apiKind = iota
	apiResponses
	apiCompletions
	apiEmbeddings
)

func classify(req *http.Request) (string, apiKind) {
	if req.Method != http.MethodPost {
		return "", 0
	}
	path := strings.TrimRight(req.URL.Path, "/")
	switch {
	case strings.HasSuffix(path, chatSuffix):
		return operationChat, apiChat
	case strings.HasSuffix(path, responsesSuffix):
		return operationChat, apiResponses
	case strings.HasSuffix(path, embeddingsSuffix):
		return operationEmbed, apiEmbeddings
	case strings.HasSuffix(path, completionSuffix):
		return operationText, apiCompletions
	default:
		return "", 0
	}
}

func readRequestBody(req *http.Request) ([]byte, bool) {
	if req.Body == nil || req.Body == http.NoBody || req.ContentLength > maxBufferedBody {
		return nil, false
	}
	raw, replay, err := bodybuffer.Read(req.Body, maxBufferedBody)
	req.Body = replay
	if err != nil || len(raw) > maxBufferedBody {
		return nil, false
	}
	return raw, true
}

type requestFields struct {
	Model    string            `json:"model"`
	Stream   bool              `json:"stream"`
	N        int               `json:"n"`
	Messages []json.RawMessage `json:"messages"`
	Input    json.RawMessage   `json:"input"`
}

func (r requestFields) messages() []anectico.LLMMessage {
	var out []anectico.LLMMessage
	for _, raw := range r.Messages {
		var message struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(raw, &message) == nil {
			out = append(out, anectico.LLMMessage{Role: message.Role, Content: contentText(message.Content)})
		}
	}
	if len(r.Input) > 0 {
		var text string
		if json.Unmarshal(r.Input, &text) == nil {
			out = append(out, anectico.LLMMessage{Role: "user", Content: text})
		} else {
			var items []struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			}
			if json.Unmarshal(r.Input, &items) == nil {
				for _, item := range items {
					out = append(out, anectico.LLMMessage{Role: item.Role, Content: contentText(item.Content)})
				}
			}
		}
	}
	return out
}

func contentText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) != nil {
		return ""
	}
	var b strings.Builder
	for _, part := range parts {
		b.WriteString(part.Text)
	}
	return b.String()
}

type usageFields struct {
	PromptTokens        *int64 `json:"prompt_tokens"`
	CompletionTokens    *int64 `json:"completion_tokens"`
	InputTokens         *int64 `json:"input_tokens"`
	OutputTokens        *int64 `json:"output_tokens"`
	PromptTokensDetails *struct {
		CachedTokens *int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	InputTokensDetails *struct {
		CachedTokens *int64 `json:"cached_tokens"`
	} `json:"input_tokens_details"`
	CompletionTokensDetails *struct {
		ReasoningTokens int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
	OutputTokensDetails *struct {
		ReasoningTokens int64 `json:"reasoning_tokens"`
	} `json:"output_tokens_details"`
}

func (u *usageFields) apply(call *anectico.LLMCall) bool {
	if u == nil {
		return false
	}
	call.InputTokens = value(u.PromptTokens, u.InputTokens)
	call.OutputTokens = value(u.CompletionTokens, u.OutputTokens)
	if u.CompletionTokensDetails != nil {
		call.ReasoningTokens = u.CompletionTokensDetails.ReasoningTokens
	}
	if u.OutputTokensDetails != nil {
		call.ReasoningTokens = u.OutputTokensDetails.ReasoningTokens
	}
	var cached *int64
	if u.PromptTokensDetails != nil {
		cached = u.PromptTokensDetails.CachedTokens
	}
	if u.InputTokensDetails != nil && u.InputTokensDetails.CachedTokens != nil {
		cached = u.InputTokensDetails.CachedTokens
	}
	if cached != nil {
		call.CacheReadTokens = *cached
		call.ContextCache = cacheEvidence(*cached)
	}
	return true
}

func value(values ...*int64) int64 {
	for _, v := range values {
		if v != nil {
			return *v
		}
	}
	return 0
}

type responseFields struct {
	ID      string       `json:"id"`
	Model   string       `json:"model"`
	Usage   *usageFields `json:"usage"`
	Error   *struct{}    `json:"error"`
	Choices []struct {
		Index        int    `json:"index"`
		FinishReason string `json:"finish_reason"`
		Text         string `json:"text"`
		Message      struct {
			Content string `json:"content"`
		} `json:"message"`
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Status string `json:"status"`
	Output []struct {
		Type    string `json:"type"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	} `json:"output"`
}

func (r *responseFields) apply(call *anectico.LLMCall, api apiKind, capture bool) {
	call.IsError = call.IsError || r.Error != nil || (api == apiResponses && r.Status == "failed")
	if r.Model != "" {
		call.ResponseModel = r.Model
	}
	if r.ID != "" {
		call.ResponseID = r.ID
	}
	r.Usage.apply(call)
	switch api {
	case apiResponses:
		if r.Status != "" && r.Status != "completed" {
			call.FinishReason = r.Status
		} else if r.Status == "completed" {
			call.FinishReason = "stop"
		}
		if capture {
			var b strings.Builder
			for _, item := range r.Output {
				for _, part := range item.Content {
					if part.Type == "output_text" {
						b.WriteString(part.Text)
					}
				}
			}
			call.Output = b.String()
		}
	default:
		for _, choice := range r.Choices {
			if choice.Index != 0 {
				continue
			}
			if choice.FinishReason != "" {
				call.FinishReason = choice.FinishReason
			}
			if capture {
				call.Output += choice.Message.Content + choice.Delta.Content + choice.Text
			}
		}
	}
}

func cacheEvidence(reused int64) *anectico.ContextCache {
	outcome := anectico.ContextCacheOutcomeMiss
	if reused > 0 {
		outcome = anectico.ContextCacheOutcomeHit
	}
	return &anectico.ContextCache{Provider: anectico.ContextCacheProviderOpenAI, Outcome: outcome, ReusedTokens: &reused}
}

type streamRecorder struct {
	body             io.ReadCloser
	ctx              context.Context
	client           *anectico.Client
	api              apiKind
	capture          bool
	requestedChoices int
	finishedChoices  map[int]struct{}

	mu       sync.Mutex
	call     anectico.LLMCall
	output   strings.Builder
	line     []byte
	complete bool
	once     sync.Once
}

func (s *streamRecorder) Read(p []byte) (int, error) {
	n, err := s.body.Read(p)
	if n > 0 {
		s.observe(p[:n])
	}
	switch {
	case errors.Is(err, io.EOF):
		s.finish(false, false)
	case err != nil:
		s.finishError(err)
	}
	return n, err
}

func (s *streamRecorder) Close() error {
	err := s.body.Close()
	s.mu.Lock()
	complete := s.complete
	s.mu.Unlock()
	switch {
	case err != nil:
		s.finishError(err)
	case complete:
		s.finish(false, false)
	case errors.Is(s.ctx.Err(), context.DeadlineExceeded):
		s.finish(true, false)
	default:
		s.finish(false, true)
	}
	return err
}

func (s *streamRecorder) finishError(err error) {
	canceled := errors.Is(s.ctx.Err(), context.Canceled) &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.Cause(s.ctx)))
	s.finish(!canceled, canceled)
}

func (s *streamRecorder) observe(chunk []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(chunk) > 0 {
		i := bytes.IndexByte(chunk, '\n')
		if i < 0 {
			if len(s.line)+len(chunk) <= maxSSELineBytes {
				s.line = append(s.line, chunk...)
			}
			return
		}
		if len(s.line)+i <= maxSSELineBytes {
			s.line = append(s.line, chunk[:i]...)
		}
		s.handleLine(bytes.TrimRight(s.line, "\r"))
		s.line = s.line[:0]
		chunk = chunk[i+1:]
	}
}

func (s *streamRecorder) handleLine(line []byte) {
	data, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return
	}
	data = bytes.TrimSpace(data)
	if string(data) == "[DONE]" {
		s.complete = true
		return
	}
	if s.api == apiResponses {
		var event struct {
			Type     string          `json:"type"`
			Delta    string          `json:"delta"`
			Response *responseFields `json:"response"`
			Error    *struct{}       `json:"error"`
		}
		if json.Unmarshal(data, &event) != nil {
			return
		}
		if event.Error != nil {
			s.call.IsError = true
			s.complete = true
		}
		if event.Response != nil && event.Response.ID != "" {
			s.call.ResponseID = event.Response.ID
		}
		switch event.Type {
		case "error":
			s.call.IsError = true
			s.complete = true
		case "response.output_text.delta":
			if s.capture {
				s.output.WriteString(event.Delta)
			}
		case "response.completed", "response.incomplete", "response.failed":
			if event.Response != nil {
				event.Response.apply(&s.call, s.api, false)
			}
			s.call.IsError = s.call.IsError || event.Type == "response.failed"
			s.complete = true
		}
		return
	}
	var chunk responseFields
	if json.Unmarshal(data, &chunk) != nil {
		return
	}
	if chunk.Error != nil {
		s.call.IsError = true
		s.complete = true
	}
	if chunk.Model != "" {
		s.call.ResponseModel = chunk.Model
	}
	if chunk.ID != "" {
		s.call.ResponseID = chunk.ID
	}
	for _, choice := range chunk.Choices {
		if choice.FinishReason != "" && choice.Index >= 0 && choice.Index < s.requestedChoices {
			if s.finishedChoices == nil {
				s.finishedChoices = make(map[int]struct{})
			}
			s.finishedChoices[choice.Index] = struct{}{}
			if len(s.finishedChoices) == s.requestedChoices {
				s.complete = true
			}
		}
		if choice.Index != 0 {
			continue
		}
		if choice.FinishReason != "" {
			s.call.FinishReason = choice.FinishReason
		}
		if s.capture {
			s.output.WriteString(choice.Delta.Content)
			s.output.WriteString(choice.Text)
		}
	}
	if chunk.Usage.apply(&s.call) {
		s.complete = true
	}
}

func (s *streamRecorder) finish(failed, abandoned bool) {
	s.once.Do(func() {
		s.mu.Lock()
		call := s.call
		call.Output = s.output.String()
		s.mu.Unlock()
		call.EndTime = time.Now()
		call.IsError = call.IsError || failed
		call.StreamAbandoned = abandoned
		record(s.ctx, s.client, call)
	})
}

func record(ctx context.Context, client *anectico.Client, call anectico.LLMCall) {
	defer func() {
		if r := recover(); r != nil {
			_ = r
		}
	}()
	if err := client.RecordLLMCall(ctx, call); err != nil {
		return
	}
}
