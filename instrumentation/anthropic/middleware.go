package anecticoanthropic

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
	"go.anectico.com/sdk/instrumentation/anthropic/internal/bodybuffer"
)

const (
	providerAnthropic = "anthropic"
	maxBufferedBody   = 32 << 20
	maxSSELineBytes   = 4 << 20
	messagesSuffix    = "/messages"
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
		if client == nil || req.Method != http.MethodPost || !strings.HasSuffix(strings.TrimRight(req.URL.Path, "/"), messagesSuffix) {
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
			Provider:  providerAnthropic,
			Operation: "chat",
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
			resp.Body = &streamRecorder{body: resp.Body, ctx: ctx, client: client, call: call, capture: o.captureContent}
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
			var message messageFields
			if json.Unmarshal(raw, &message) == nil {
				message.apply(&call, o.captureContent)
			}
		}
		record(ctx, client, call)
		return resp, nil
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
	Model    string `json:"model"`
	Stream   bool   `json:"stream"`
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
}

func (r requestFields) messages() []anectico.LLMMessage {
	out := make([]anectico.LLMMessage, 0, len(r.Messages))
	for _, message := range r.Messages {
		out = append(out, anectico.LLMMessage{Role: message.Role, Content: contentText(message.Content)})
	}
	return out
}

func contentText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var blocks []contentBlock
	if json.Unmarshal(raw, &blocks) != nil {
		return ""
	}
	return blocksText(blocks)
}

type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

func blocksText(blocks []contentBlock) string {
	var b strings.Builder
	for _, block := range blocks {
		if block.Type == "text" {
			b.WriteString(block.Text)
		}
	}
	return b.String()
}

type usageFields struct {
	InputTokens              *int64 `json:"input_tokens"`
	OutputTokens             *int64 `json:"output_tokens"`
	CacheReadInputTokens     *int64 `json:"cache_read_input_tokens"`
	CacheCreationInputTokens *int64 `json:"cache_creation_input_tokens"`
}

type usageState struct {
	input, output, cacheRead, cacheWrite int64
	cacheReported, seen                  bool
}

func (u *usageState) absorb(fields *usageFields) {
	if fields == nil {
		return
	}
	u.seen = true
	if fields.InputTokens != nil {
		u.input = *fields.InputTokens
	}
	if fields.OutputTokens != nil {
		u.output = *fields.OutputTokens
	}
	if fields.CacheReadInputTokens != nil {
		u.cacheRead = *fields.CacheReadInputTokens
		u.cacheReported = true
	}
	if fields.CacheCreationInputTokens != nil {
		u.cacheWrite = *fields.CacheCreationInputTokens
		u.cacheReported = true
	}
}

func (u *usageState) apply(call *anectico.LLMCall) {
	if !u.seen {
		return
	}
	call.InputTokens = u.input + u.cacheRead + u.cacheWrite
	call.OutputTokens = u.output
	call.CacheReadTokens = u.cacheRead
	call.CacheWriteTokens = u.cacheWrite
	if u.cacheReported {
		reused := u.cacheRead
		outcome := anectico.ContextCacheOutcomeMiss
		if reused > 0 {
			outcome = anectico.ContextCacheOutcomeHit
		}
		call.ContextCache = &anectico.ContextCache{Provider: anectico.ContextCacheProviderAnthropic, Outcome: outcome, ReusedTokens: &reused}
	}
}

type messageFields struct {
	ID         string         `json:"id"`
	Model      string         `json:"model"`
	StopReason string         `json:"stop_reason"`
	Content    []contentBlock `json:"content"`
	Usage      *usageFields   `json:"usage"`
}

func (m *messageFields) apply(call *anectico.LLMCall, capture bool) {
	call.ResponseModel = m.Model
	call.ResponseID = m.ID
	call.FinishReason = m.StopReason
	var usage usageState
	usage.absorb(m.Usage)
	usage.apply(call)
	if capture {
		call.Output = blocksText(m.Content)
	}
}

type streamRecorder struct {
	body    io.ReadCloser
	ctx     context.Context
	client  *anectico.Client
	capture bool

	mu       sync.Mutex
	call     anectico.LLMCall
	output   strings.Builder
	usage    usageState
	line     []byte
	complete bool
	failed   bool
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
	var event struct {
		Type    string         `json:"type"`
		Message *messageFields `json:"message"`
		Delta   struct {
			Type       string `json:"type"`
			Text       string `json:"text"`
			StopReason string `json:"stop_reason"`
		} `json:"delta"`
		Usage *usageFields `json:"usage"`
	}
	if json.Unmarshal(bytes.TrimSpace(data), &event) != nil {
		return
	}
	switch event.Type {
	case "message_start":
		if event.Message != nil {
			s.call.ResponseModel = event.Message.Model
			s.call.ResponseID = event.Message.ID
			s.usage.absorb(event.Message.Usage)
		}
	case "content_block_delta":
		if s.capture && event.Delta.Type == "text_delta" {
			s.output.WriteString(event.Delta.Text)
		}
	case "message_delta":
		if event.Delta.StopReason != "" {
			s.call.FinishReason = event.Delta.StopReason
		}
		s.usage.absorb(event.Usage)
	case "message_stop":
		s.complete = true
	case "error":
		s.failed = true
		s.complete = true
	}
}

func (s *streamRecorder) finish(failed, abandoned bool) {
	s.once.Do(func() {
		s.mu.Lock()
		call := s.call
		call.Output = s.output.String()
		s.usage.apply(&call)
		failed = failed || s.failed
		s.mu.Unlock()
		call.EndTime = time.Now()
		call.IsError = failed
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
