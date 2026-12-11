package anectico

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	aiFeedbackEvent           = "$ai_feedback"
	aiFeedbackEvaluationName  = "user_feedback"
	aiFeedbackCommentMaxBytes = 4000
)

var aiFeedbackTraceID = regexp.MustCompile(`^[0-9a-f]{32}$`)

type AIFeedback struct {
	ResponseID string
	TraceID    string
	Score      int
	Comment    string
}

func aiFeedbackScoreLabel(score int) string {
	switch {
	case score < 0:
		return "negative"
	case score > 0:
		return "positive"
	default:
		return "neutral"
	}
}

func boundAIFeedbackComment(comment string) string {
	if len(comment) <= aiFeedbackCommentMaxBytes {
		return comment
	}
	cut := aiFeedbackCommentMaxBytes
	for cut > 0 && !utf8.RuneStart(comment[cut]) {
		cut--
	}
	return comment[:cut]
}

func aiFeedbackProperties(feedback AIFeedback) (map[string]any, error) {
	if feedback.Score < -1 || feedback.Score > 1 {
		return nil, fmt.Errorf("%w: ai feedback score must be -1, 0 or 1", ErrInvalidArgument)
	}
	responseID := strings.TrimSpace(feedback.ResponseID)
	traceID := strings.ToLower(strings.TrimSpace(feedback.TraceID))
	if responseID == "" && traceID == "" {
		return nil, fmt.Errorf("%w: ai feedback needs the answer's ResponseID or TraceID", ErrInvalidArgument)
	}
	if traceID != "" && !aiFeedbackTraceID.MatchString(traceID) {
		return nil, fmt.Errorf("%w: ai feedback TraceID must be 32 hexadecimal characters", ErrInvalidArgument)
	}
	properties := map[string]any{
		"gen_ai.evaluation.name":        aiFeedbackEvaluationName,
		"gen_ai.evaluation.score.value": feedback.Score,
		"gen_ai.evaluation.score.label": aiFeedbackScoreLabel(feedback.Score),
	}
	if responseID != "" {
		properties["gen_ai.response.id"] = responseID
	}
	if traceID != "" {
		properties["trace_id"] = traceID
	}
	if comment := strings.TrimSpace(feedback.Comment); comment != "" {
		properties["gen_ai.evaluation.explanation"] = boundAIFeedbackComment(comment)
	}
	return properties, nil
}

func (c *Client) AIFeedback(ctx context.Context, feedback AIFeedback, opts ...CaptureOption) (string, error) {
	properties, err := aiFeedbackProperties(feedback)
	if err != nil {
		return "", err
	}
	return c.Capture(ctx, aiFeedbackEvent, properties, opts...)
}
