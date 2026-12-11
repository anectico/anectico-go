package anectico

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"
)

type captureReceipt struct {
	Version   *int                   `json:"version"`
	RequestID string                 `json:"request_id"`
	Batch     *captureReceiptBatch   `json:"batch"`
	Failure   *captureReceiptFailure `json:"failure"`
}

type captureReceiptBatch struct {
	Received *int                 `json:"received"`
	Queued   *int                 `json:"queued"`
	Rejected *int                 `json:"rejected"`
	Unknown  *int                 `json:"unknown"`
	Items    []captureReceiptItem `json:"items"`
}

type captureReceiptItem struct {
	Index    *int   `json:"index"`
	Delivery string `json:"delivery"`
	Code     string `json:"code"`
	Retry    string `json:"retry"`
	Field    string `json:"field"`
	Rule     string `json:"rule"`
}

type captureReceiptFailure struct {
	Code  string `json:"code"`
	Retry string `json:"retry"`
}

type analyticsRejectedItem struct {
	index  int
	reason DeliveryErrorReason
	field  string
	rule   string
}

func decodeCaptureReceipt(raw []byte, status int, batch []analyticsEvent) (analyticsSendResult, error) {
	invalid := errors.New("invalid capture acknowledgement")
	var receipt captureReceipt
	d := json.NewDecoder(bytes.NewReader(raw))
	if err := d.Decode(&receipt); err != nil {
		return analyticsSendResult{}, invalid
	}
	var trailing any
	if err := d.Decode(&trailing); !errors.Is(err, io.EOF) {
		return analyticsSendResult{}, invalid
	}
	id, err := uuid.Parse(receipt.RequestID)
	if err != nil || id == uuid.Nil || id.String() != receipt.RequestID || receipt.Version == nil || *receipt.Version != 1 || (receipt.Batch == nil) == (receipt.Failure == nil) {
		return analyticsSendResult{}, invalid
	}
	if receipt.Failure != nil {
		return decodeCaptureFailure(receipt.Failure, status, len(batch))
	}
	return decodeCaptureBatch(receipt.Batch, status, batch)
}

func decodeCaptureBatch(b *captureReceiptBatch, status int, batch []analyticsEvent) (analyticsSendResult, error) {
	invalid := errors.New("invalid capture batch acknowledgement")
	if status != http.StatusOK || !validCaptureBatchSize(b, len(batch)) {
		return analyticsSendResult{}, invalid
	}
	result := analyticsSendResult{status: status, classified: true}
	for i, item := range b.Items {
		if item.Index == nil || *item.Index != i {
			return analyticsSendResult{}, invalid
		}
		switch item.Delivery {
		case "CAPTURE_DELIVERY_QUEUED":
			if item.Code != "CAPTURE_FAILURE_CODE_UNSPECIFIED" || item.Retry != "CAPTURE_RETRY_NONE" {
				return analyticsSendResult{}, invalid
			}
			result.delivered++
		case "CAPTURE_DELIVERY_REJECTED":
			if (item.Code != "CAPTURE_FAILURE_CODE_INVALID_EVENT" && item.Code != "CAPTURE_FAILURE_CODE_QUOTA_EXCEEDED") || item.Retry != "CAPTURE_RETRY_AFTER_CHANGE" {
				return analyticsSendResult{}, invalid
			}
			if item.Code == "CAPTURE_FAILURE_CODE_QUOTA_EXCEEDED" && (batch[i].Event == "identify" || batch[i].Event == "$groupidentify") {
				return analyticsSendResult{}, invalid
			}
			rejected := analyticsRejectedItem{index: i, reason: DeliveryErrorReason(strings.ToLower(strings.TrimPrefix(item.Code, "CAPTURE_FAILURE_CODE_")))}
			if item.Code == "CAPTURE_FAILURE_CODE_INVALID_EVENT" {
				rejected.field = item.Field
				rejected.rule = captureRefusalRule(item.Rule)
			}
			result.rejected = append(result.rejected, rejected)
		case "CAPTURE_DELIVERY_UNKNOWN":

			if item.Code != "CAPTURE_FAILURE_CODE_PUBLISH_UNCERTAIN" || item.Retry != "CAPTURE_RETRY_SAME_MESSAGE_ID" || batch[i].MessageID == "" {
				return analyticsSendResult{}, invalid
			}
			result.retryIndices = append(result.retryIndices, i)
		default:
			return analyticsSendResult{}, invalid
		}
	}
	if *b.Queued != result.delivered || *b.Rejected != len(result.rejected) || *b.Unknown != len(result.retryIndices) {
		return analyticsSendResult{}, invalid
	}
	if len(result.retryIndices) > 0 {
		result.err = ErrRetryPending
	}
	return result, nil
}

func captureRefusalRule(rule string) string {
	if rule == "CAPTURE_REFUSAL_RULE_UNSPECIFIED" {
		return ""
	}
	return strings.ToLower(strings.TrimPrefix(rule, "CAPTURE_REFUSAL_RULE_"))
}

func validCaptureBatchSize(b *captureReceiptBatch, count int) bool {
	return count > 0 && count <= maxAnalyticsBatch && b.Received != nil && *b.Received == count && len(b.Items) == count && b.Queued != nil && b.Rejected != nil && b.Unknown != nil
}

func decodeCaptureFailure(f *captureReceiptFailure, status, count int) (analyticsSendResult, error) {
	wantStatus := map[string]int{
		"INVALID_REQUEST": 400, "UNAUTHENTICATED": 401, "FORBIDDEN": 403,
		"PROXY_SIGNATURE_INVALID": 403, "PROXY_SIGNATURE_STALE": 403,
		"TOO_LARGE": 413, "RATE_LIMITED": 429, "DEPENDENCY_UNAVAILABLE": 503,
	}
	code := strings.TrimPrefix(f.Code, "CAPTURE_FAILURE_CODE_")
	expected, ok := wantStatus[code]
	retry := "CAPTURE_RETRY_AFTER_CHANGE"
	if expected == 429 || expected == 503 {
		retry = "CAPTURE_RETRY_BACKOFF"
	}
	if !ok || f.Code != "CAPTURE_FAILURE_CODE_"+code || expected != status || f.Retry != retry {
		return analyticsSendResult{}, errors.New("invalid capture request failure")
	}
	result := analyticsSendResult{status: status, classified: true}
	if retry == "CAPTURE_RETRY_BACKOFF" {
		for i := 0; i < count; i++ {
			result.retryIndices = append(result.retryIndices, i)
		}
		result.err = ErrRetryPending
	} else {
		for i := 0; i < count; i++ {
			result.rejected = append(result.rejected, analyticsRejectedItem{index: i, reason: dropReason(status)})
		}
	}
	return result, nil
}
