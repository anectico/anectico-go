package anectico

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type DeliveryErrorReason string

const (
	DeliveryErrorReasonBadRequest         DeliveryErrorReason = "bad_request"
	DeliveryErrorReasonUnauthorized       DeliveryErrorReason = "unauthorized"
	DeliveryErrorReasonForbidden          DeliveryErrorReason = "forbidden"
	DeliveryErrorReasonNotFound           DeliveryErrorReason = "not_found"
	DeliveryErrorReasonPayloadTooLarge    DeliveryErrorReason = "payload_too_large"
	DeliveryErrorReasonUnprocessable      DeliveryErrorReason = "unprocessable"
	DeliveryErrorReasonRejected           DeliveryErrorReason = "rejected"
	DeliveryErrorReasonInvalidEvent       DeliveryErrorReason = "invalid_event"
	DeliveryErrorReasonQuotaExceeded      DeliveryErrorReason = "quota_exceeded"
	DeliveryErrorReasonMixedRejection     DeliveryErrorReason = "mixed_rejection"
	DeliveryErrorReasonQueueOverflow      DeliveryErrorReason = "queue_overflow"
	DeliveryErrorReasonCollectionDisabled DeliveryErrorReason = "collection_disabled"
	DeliveryErrorReasonNotSerializable    DeliveryErrorReason = "not_serializable"
	DeliveryErrorReasonUnreachable        DeliveryErrorReason = "unreachable"
	DeliveryErrorReasonRetryPending       DeliveryErrorReason = "retry_pending"
	DeliveryErrorReasonUncertain          DeliveryErrorReason = "uncertain"
)

type DeliveryError struct {
	Status  int
	Dropped int
	Reason  DeliveryErrorReason
}

func (e DeliveryError) Error() string {
	if e.Reason == DeliveryErrorReasonUnreachable {
		return "anectico: capture endpoint unreachable; events stay queued"
	}
	return fmt.Sprintf("anectico: %d events dropped (%s, status %d)", e.Dropped, e.Reason, e.Status)
}

type analyticsStats struct {
	Recorded  int
	Delivered int
	Dropped   int
	Queued    int
}

type analyticsConfig struct {
	Endpoint        string
	APIKey          string
	FlushAt         int
	Interval        time.Duration
	HTTPClient      *http.Client
	Logger          *slog.Logger
	OnDeliveryError func(DeliveryError)
	OnEventOutcome  func(EventOutcome)
	Release         string
	Environment     string
}

const (
	analyticsCapturePath        = "/api/v1/capture"
	defaultAnalyticsFlushAt     = 20
	defaultAnalyticsInterval    = 5 * time.Second
	defaultAnalyticsHTTPTimeout = 10 * time.Second
	maxAnalyticsRetryAfter      = time.Minute
	captureRetryBase            = time.Second
	maxCaptureRetryBackoff      = time.Minute
	maxCaptureRetryShift        = 6
	maxAnalyticsBatch           = 100
	maxAnalyticsRequest         = 1 << 20
	maxAnalyticsQueue           = 10_000
	maxAnalyticsResponse        = 64 << 10
	maxMessageIDLength          = 128
	unreachableAfterFailures    = 5
)

var dropReasons = map[int]DeliveryErrorReason{
	400: DeliveryErrorReasonBadRequest,
	401: DeliveryErrorReasonUnauthorized,
	403: DeliveryErrorReasonForbidden,
	404: DeliveryErrorReasonNotFound,
	413: DeliveryErrorReasonPayloadTooLarge,
	422: DeliveryErrorReasonUnprocessable,
}

func dropReason(status int) DeliveryErrorReason {
	if reason, ok := dropReasons[status]; ok {
		return reason
	}
	return DeliveryErrorReasonRejected
}

type analyticsEvent struct {
	outcome        *eventOutcomeState
	Event          string         `json:"event"`
	DistinctID     string         `json:"distinct_id"`
	AnonDistinctID string         `json:"anon_distinct_id,omitempty"`
	SessionID      string         `json:"session_id,omitempty"`
	Properties     map[string]any `json:"properties,omitempty"`
	Set            map[string]any `json:"set,omitempty"`
	GroupType      string         `json:"group_type,omitempty"`
	GroupKey       string         `json:"group_key,omitempty"`
	MessageID      string         `json:"message_id"`
	Timestamp      string         `json:"timestamp"`
	groups         map[string]string
}

type analyticsQueue struct {
	endpoint            string
	apiKey              string
	flushAt             int
	client              *http.Client
	logger              *slog.Logger
	onDeliveryError     func(DeliveryError)
	deliveryErrors      []DeliveryError
	onEventOutcome      func(EventOutcome)
	cancelWorker        context.CancelFunc
	pendingOutcomes     map[*eventOutcomeState]*analyticsEvent
	outcomes            []EventOutcome
	dispatchingOutcomes bool
	ended               bool
	stopping            bool
	stopResultDone      chan struct{}
	stopResult          error
	release             string
	environment         string

	mu          sync.Mutex
	flushMu     contextMutex
	queue       []analyticsEvent
	wake        chan struct{}
	stop        chan struct{}
	done        chan struct{}
	closed      bool
	disabled    bool
	recorded    int
	delivered   int
	dropped     int
	retryAfter  time.Time
	failures    int
	unreachable int
	authWarned  map[int]bool
	random      func() float64
}

func newAnalyticsQueue(cfg analyticsConfig) (*analyticsQueue, error) {
	if err := validateAnalyticsConfig(cfg); err != nil {
		return nil, err
	}
	if cfg.FlushAt == 0 {
		cfg.FlushAt = defaultAnalyticsFlushAt
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: defaultAnalyticsHTTPTimeout}
	}
	client = withoutRedirects(client)
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	a := &analyticsQueue{
		endpoint:        strings.TrimRight(cfg.Endpoint, "/"),
		apiKey:          cfg.APIKey,
		flushAt:         cfg.FlushAt,
		client:          client,
		logger:          logger,
		onDeliveryError: cfg.OnDeliveryError,
		onEventOutcome:  cfg.OnEventOutcome,
		pendingOutcomes: make(map[*eventOutcomeState]*analyticsEvent),
		stopResultDone:  make(chan struct{}),
		release:         strings.TrimSpace(cfg.Release),
		environment:     strings.TrimSpace(cfg.Environment),
		wake:            make(chan struct{}, 1),
		stop:            make(chan struct{}),
		done:            make(chan struct{}),
		random:          uniformJitter,
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.cancelWorker = cancel
	interval := cfg.Interval
	if interval == 0 {
		interval = defaultAnalyticsInterval
	}
	if interval < 0 {
		close(a.done)
	} else {
		go a.run(ctx, interval)
	}
	return a, nil
}

func validateAnalyticsConfig(cfg analyticsConfig) error {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return fmt.Errorf("analytics endpoint is required")
	}
	if err := validateBaseEndpoint(cfg.Endpoint); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.APIKey) == "" {
		return fmt.Errorf("analytics API key is required")
	}
	if cfg.FlushAt < 0 {
		return fmt.Errorf("analytics flush threshold must be non-negative")
	}
	return nil
}

func (a *analyticsQueue) Capture(ctx context.Context, event string, props map[string]any, opts ...CaptureOption) (string, error) {
	if err := a.checkOpen(); err != nil {
		return "", err
	}
	if activity := activityAttributes(ctx); len(activity) > 0 {
		merged := make(map[string]any, len(props)+len(activity))
		for key, value := range activity {
			merged[key] = value
		}
		for key, value := range props {
			merged[key] = value
		}
		props = merged
	}
	if a.release != "" || a.environment != "" {
		merged := make(map[string]any, len(props)+2)
		if a.release != "" {
			merged["$release"] = a.release
		}
		if a.environment != "" {
			merged["$environment"] = a.environment
		}
		for key, value := range props {
			merged[key] = value
		}
		props = merged
	}
	ev := analyticsEvent{Event: event, Properties: props, Timestamp: nowISO()}
	for _, o := range opts {
		o(&ev)
	}
	if event == "" {
		return "", fmt.Errorf("%w: event is required", ErrInvalidArgument)
	}
	if ev.DistinctID == "" {
		ev.DistinctID = scopedDistinctID(ctx)
	}
	if ev.DistinctID == "" {
		return "", ErrDistinctIDRequired
	}
	if err := checkMessageID(ev.MessageID); err != nil {
		return "", err
	}
	attachGroups(ctx, &ev)
	if a.isOptedOut() {
		return "", nil
	}
	return a.enqueue(ev)
}

const (
	revenueAmountScale = 4
	maxRevenueAmount   = 99_999_999_999.9999
)

func (a *analyticsQueue) CaptureRevenue(ctx context.Context, event string, amount float64, currency string, props map[string]any, opts ...CaptureOption) (string, error) {
	rounded, err := validateRevenue(amount, currency)
	if err != nil {
		return "", err
	}
	properties := make(map[string]any, len(props)+2)
	for key, value := range props {
		properties[key] = value
	}
	properties["$revenue"] = rounded
	properties["$currency"] = currency
	return a.Capture(ctx, event, properties, opts...)
}

func validateRevenue(amount float64, currency string) (float64, error) {
	if math.IsNaN(amount) || math.IsInf(amount, 0) {
		return 0, fmt.Errorf("%w: revenue amount must be a finite number", ErrInvalidArgument)
	}
	rounded, err := strconv.ParseFloat(strconv.FormatFloat(amount, 'f', revenueAmountScale, 64), 64)
	if err != nil || math.Abs(rounded) > maxRevenueAmount {
		return 0, fmt.Errorf("%w: revenue amount must have a magnitude of at most 99999999999.9999", ErrInvalidArgument)
	}
	if len(currency) != 3 || strings.IndexFunc(currency, func(r rune) bool { return r < 'A' || r > 'Z' }) >= 0 {
		return 0, fmt.Errorf("%w: revenue currency must be three uppercase letters, for example USD", ErrInvalidArgument)
	}
	return rounded, nil
}

func (a *analyticsQueue) CaptureVerification(ctx context.Context, event string, props map[string]any, opts ...CaptureOption) (string, error) {
	properties := make(map[string]any, len(props)+1)
	for key, value := range props {
		properties[key] = value
	}
	properties["$verification"] = true
	return a.Capture(ctx, event, properties, opts...)
}

func attachGroups(ctx context.Context, ev *analyticsEvent) {
	groups := map[string]string{}
	scoped, _ := GroupsFromContext(ctx)
	for k, v := range scoped {
		groups[k] = v
	}
	for k, v := range ev.groups {
		groups[k] = v
	}
	if len(groups) == 0 {
		return
	}
	merged := make(map[string]any, len(ev.Properties)+1)
	for k, v := range ev.Properties {
		merged[k] = v
	}
	if _, ok := merged["$groups"]; !ok {
		g := make(map[string]any, len(groups))
		for k, v := range groups {
			g[k] = v
		}
		merged["$groups"] = g
	}
	ev.Properties = merged
}

func (a *analyticsQueue) Identify(_ context.Context, distinctID string, props map[string]any, opts ...CaptureOption) (string, error) {
	if err := a.checkOpen(); err != nil {
		return "", err
	}
	ev := analyticsEvent{Event: "identify", Set: props, Timestamp: nowISO()}
	applyControlOptions(&ev, opts)
	ev.DistinctID = distinctID
	if distinctID == "" {
		return "", ErrDistinctIDRequired
	}
	if err := checkMessageID(ev.MessageID); err != nil {
		return "", err
	}
	if a.isOptedOut() {
		return "", nil
	}
	return a.enqueue(ev)
}

func (a *analyticsQueue) Group(ctx context.Context, groupType, groupKey string, props map[string]any, opts ...CaptureOption) (string, error) {
	if err := a.checkOpen(); err != nil {
		return "", err
	}
	if groupType == "" || groupKey == "" {
		return "", fmt.Errorf("%w: group type and group key are required", ErrInvalidArgument)
	}
	ev := analyticsEvent{
		Event:     "$groupidentify",
		GroupType: groupType,
		GroupKey:  groupKey,
		Set:       props,
		Timestamp: nowISO(),
	}
	applyControlOptions(&ev, opts)
	if ev.DistinctID == "" {
		ev.DistinctID = scopedDistinctID(ctx)
	}
	if ev.DistinctID == "" {
		return "", ErrDistinctIDRequired
	}
	if err := checkMessageID(ev.MessageID); err != nil {
		return "", err
	}
	if a.isOptedOut() {
		return "", nil
	}
	return a.enqueue(ev)
}

func applyControlOptions(ev *analyticsEvent, opts []CaptureOption) {
	for _, o := range opts {
		if o != nil {
			o(ev)
		}
	}
	ev.Properties = nil
	ev.groups = nil
}

func checkMessageID(id string) error {
	if id != "" && !validMessageID(id) {
		return fmt.Errorf("%w: message id must be 1 to 128 printable ASCII characters", ErrInvalidArgument)
	}
	return nil
}

func validMessageID(id string) bool {
	if id == "" || len(id) > maxMessageIDLength {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 || id[i] > 0x7e {
			return false
		}
	}
	return true
}

func (a *analyticsQueue) Flush(ctx context.Context) error {
	err := a.flush(ctx, false)
	a.deliverErrors()
	return err
}

func (a *analyticsQueue) stopRequested() bool {
	select {
	case <-a.stop:
		return true
	default:
		return false
	}
}

func (a *analyticsQueue) flush(ctx context.Context, worker bool) error {
	a.mu.Lock()
	ended, terminal := a.ended, a.stopResult
	a.mu.Unlock()
	if ended {
		return terminal
	}
	if err := a.flushMu.Lock(ctx); err != nil {
		return err
	}
	defer a.flushMu.Unlock()

	a.mu.Lock()
	if a.ended {
		terminal := a.stopResult
		a.mu.Unlock()
		return terminal
	}
	if !a.retryAfter.IsZero() && time.Now().Before(a.retryAfter) {
		hasBufferedEvents := len(a.queue) > 0
		a.mu.Unlock()
		if hasBufferedEvents {
			return ErrRetryPending
		}
		return nil
	}
	batch := a.queue
	a.queue = nil
	a.mu.Unlock()

	var firstErr error
	var end int
	for i := 0; i < len(batch); i = end {
		if worker && a.stopRequested() {
			if !a.requeueFront(batch[i:]) {
				return errors.Join(firstErr, ErrDropped)
			}
			return firstErr
		}
		a.mu.Lock()
		disabled := a.disabled
		a.mu.Unlock()
		if disabled {
			a.dropEventOutcomes(batch[i:], DeliveryErrorReasonCollectionDisabled)
			a.reportDrop(0, len(batch)-i, DeliveryErrorReasonCollectionDisabled)
			return errors.Join(firstErr, ErrDropped)
		}
		end = i + analyticsChunkLength(batch[i:])
		res := a.send(ctx, batch[i:end])
		a.noteReachability(res)
		a.mu.Lock()
		a.delivered += res.delivered
		a.mu.Unlock()
		if res.classified {
			a.receiptOutcomes(batch[i:end], res)
			done, err := a.applyClassifiedCapture(res, batch, i, end)
			firstErr = errors.Join(firstErr, err)
			if done {
				return firstErr
			}
			continue
		}
		if res.err == nil {
			a.resetRetryBackoff()
			continue
		}
		if !res.retryable {
			a.dropEventOutcomes(batch[i:end], res.reason)
			a.reportDrop(res.status, end-i-res.delivered, res.reason)
			if firstErr == nil {
				firstErr = fmt.Errorf("%w: %w", ErrDropped, res.err)
			}
			continue
		}
		a.armRetry(res.retryAfter)
		a.mu.Lock()
		for j := i; j < end; j++ {
			batch[j].outcome.retryPending = true
		}
		a.mu.Unlock()
		if !a.requeueFront(batch[i:]) {
			return errors.Join(firstErr, ErrDropped)
		}
		return errors.Join(firstErr, res.err)
	}
	return firstErr
}

func (a *analyticsQueue) applyClassifiedCapture(res analyticsSendResult, batch []analyticsEvent, i, end int) (bool, error) {
	var firstErr error
	if len(res.rejected) > 0 {
		reason := res.rejected[0].reason
		for _, item := range res.rejected {
			if item.reason != reason {
				reason = DeliveryErrorReasonMixedRejection
				break
			}
		}
		a.reportDrop(res.status, len(res.rejected), reason)
		firstErr = fmt.Errorf("%w: %s", ErrDropped, reason)
	}
	if len(res.retryIndices) > 0 {
		retry := make([]analyticsEvent, 0, len(res.retryIndices)+len(batch)-end)
		for _, index := range res.retryIndices {
			retry = append(retry, batch[i+index])
		}
		retry = append(retry, batch[end:]...)
		a.armRetry(res.retryAfter)
		if !a.requeueFront(retry) {
			return true, errors.Join(firstErr, ErrDropped)
		}
		return true, errors.Join(firstErr, ErrRetryPending, res.err)
	}
	a.resetRetryBackoff()
	return false, firstErr
}

func (a *analyticsQueue) noteReachability(res analyticsSendResult) {
	if res.transportErr == nil {
		if res.status != 0 {
			a.mu.Lock()
			a.unreachable = 0
			a.mu.Unlock()
		}
		return
	}
	a.mu.Lock()
	a.unreachable++
	failures := a.unreachable
	a.mu.Unlock()
	if failures != unreachableAfterFailures {
		return
	}
	a.logger.Warn("anectico analytics: capture endpoint unreachable; events stay queued",
		slog.Int("failures", failures), slog.String("error", res.transportErr.Error()))
	if a.onDeliveryError == nil {
		return
	}
	a.mu.Lock()
	a.deliveryErrors = append(a.deliveryErrors, DeliveryError{Reason: DeliveryErrorReasonUnreachable})
	a.mu.Unlock()
}

func (a *analyticsQueue) armRetry(hint time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.failures++
	a.retryAfter = time.Now().Add(captureRetryDelay(a.failures, hint, a.random()))
}

func (a *analyticsQueue) resetRetryBackoff() {
	a.mu.Lock()
	a.failures = 0
	a.mu.Unlock()
}

func captureRetryDelay(failures int, hint time.Duration, random float64) time.Duration {
	shift := min(max(failures-1, 0), maxCaptureRetryShift)
	delay := max(min(captureRetryBase<<shift, maxCaptureRetryBackoff), min(hint, maxAnalyticsRetryAfter))
	return delay + time.Duration(random*float64(delay)/2)
}

const (
	jitterMantissaBits = 53
	jitterDiscardBits  = 11
)

func uniformJitter() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0
	}
	return float64(binary.BigEndian.Uint64(b[:])>>jitterDiscardBits) / (1 << jitterMantissaBits)
}

func (a *analyticsQueue) Stats() analyticsStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return analyticsStats{
		Recorded:  a.recorded,
		Delivered: a.delivered,
		Dropped:   a.dropped,
		Queued:    a.recorded - a.delivered - a.dropped,
	}
}

func (a *analyticsQueue) reportDrop(status, count int, reason DeliveryErrorReason) {
	a.mu.Lock()
	a.dropped += count
	log := a.logger.Warn
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		if a.authWarned[status] {
			log = a.logger.Debug
		}
		if a.authWarned == nil {
			a.authWarned = map[int]bool{}
		}
		a.authWarned[status] = true
	}
	a.mu.Unlock()
	log("anectico analytics: capture batch permanently dropped",
		slog.Int("status", status), slog.Int("dropped", count), slog.String("reason", string(reason)))
	if a.onDeliveryError == nil {
		return
	}
	a.mu.Lock()
	a.deliveryErrors = append(a.deliveryErrors, DeliveryError{Status: status, Dropped: count, Reason: reason})
	a.mu.Unlock()
}

func (a *analyticsQueue) hasDeliveryErrors() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.deliveryErrors) > 0
}

func (a *analyticsQueue) deliverErrors() {
	for {
		a.mu.Lock()
		if len(a.deliveryErrors) == 0 {
			a.deliveryErrors = nil
			a.mu.Unlock()
			return
		}
		next := a.deliveryErrors[0]
		a.deliveryErrors = a.deliveryErrors[1:]
		a.mu.Unlock()
		func() {
			defer func() {
				if r := recover(); r != nil {
					a.logger.Warn("anectico analytics: OnDeliveryError handler panicked", slog.Any("panic", r))
				}
			}()
			a.onDeliveryError(next)
		}()
	}
}

func (a *analyticsQueue) requeueFront(events []analyticsEvent) bool {
	if len(events) == 0 {
		return true
	}
	a.mu.Lock()
	if a.ended {
		a.mu.Unlock()
		return false
	}
	if a.disabled {
		a.mu.Unlock()
		a.dropEventOutcomes(events, DeliveryErrorReasonCollectionDisabled)
		a.reportDrop(0, len(events), DeliveryErrorReasonCollectionDisabled)
		return false
	}
	merged := make([]analyticsEvent, 0, len(events)+len(a.queue))
	merged = append(merged, events...)
	merged = append(merged, a.queue...)
	overflow := 0
	var removed []analyticsEvent
	if len(merged) > maxAnalyticsQueue {
		overflow = len(merged) - maxAnalyticsQueue
		removed = merged[:overflow]
		merged = merged[overflow:]
	}
	a.queue = merged
	a.mu.Unlock()
	if overflow > 0 {
		a.dropEventOutcomes(removed, DeliveryErrorReasonQueueOverflow)
		a.reportDrop(0, overflow, DeliveryErrorReasonQueueOverflow)
	}
	return true
}

func (a *analyticsQueue) optOut() {
	a.mu.Lock()
	a.disabled = true
	pendingEvents := a.queue
	a.queue = nil
	a.mu.Unlock()
	if len(pendingEvents) > 0 {
		a.dropEventOutcomes(pendingEvents, DeliveryErrorReasonCollectionDisabled)
		a.reportDrop(0, len(pendingEvents), DeliveryErrorReasonCollectionDisabled)
	}
	a.deliverErrors()
}

func (a *analyticsQueue) optIn() {
	a.mu.Lock()
	a.disabled = false
	a.mu.Unlock()
}

func (a *analyticsQueue) isOptedOut() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.disabled
}

func (a *analyticsQueue) checkOpen() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrShutdown
	}
	return nil
}

func (a *analyticsQueue) Shutdown(ctx context.Context) (result error) {
	a.mu.Lock()
	if a.stopping {
		done := a.stopResultDone
		a.mu.Unlock()
		select {
		case <-done:
			a.mu.Lock()
			result = a.stopResult
			a.mu.Unlock()
			return result
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	a.stopping = true
	if !a.closed {
		a.closed = true
		close(a.stop)
	}
	a.mu.Unlock()
	defer func() {
		a.cancelWorker()
		a.retireEventOutcomes(result)
		a.mu.Lock()
		close(a.stopResultDone)
		a.mu.Unlock()
		if a.hasDeliveryErrors() {
			go a.deliverErrors()
		}
	}()
	select {
	case <-a.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return a.flush(ctx, false)
}

func (a *analyticsQueue) enqueue(ev analyticsEvent) (string, error) {
	raw, err := json.Marshal(ev)
	if err != nil {
		return "", fmt.Errorf("%w: analytics event is not JSON serializable: %w", ErrInvalidArgument, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	ev = analyticsEvent{}
	if err := decoder.Decode(&ev); err != nil {
		return "", fmt.Errorf("snapshot analytics event: %w", err)
	}

	if ev.MessageID == "" {
		ev.MessageID = newMessageID()
	}
	messageID := ev.MessageID
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return "", ErrShutdown
	}
	ev.outcome = &eventOutcomeState{}
	a.pendingOutcomes[ev.outcome] = &ev
	a.queue = append(a.queue, ev)
	a.recorded++
	overflow := 0
	var removed []analyticsEvent
	if len(a.queue) > maxAnalyticsQueue {
		overflow = len(a.queue) - maxAnalyticsQueue
		removed = a.queue[:overflow]
		a.queue = a.queue[overflow:]
	}
	shouldFlush := len(a.queue) >= a.flushAt
	a.mu.Unlock()
	if overflow > 0 {
		a.dropEventOutcomes(removed, DeliveryErrorReasonQueueOverflow)
		a.reportDrop(0, overflow, DeliveryErrorReasonQueueOverflow)
		a.deliverErrors()
	}
	if shouldFlush {
		select {
		case a.wake <- struct{}{}:
		default:
		}
	}
	return messageID, nil
}

func (a *analyticsQueue) run(ctx context.Context, interval time.Duration) {
	defer close(a.done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-a.stop:
			return
		case <-ctx.Done():
			return
		case <-a.wake:
			a.workerFlush(ctx)
		case <-t.C:
			a.workerFlush(ctx)
		}
	}
}

func (a *analyticsQueue) workerFlush(ctx context.Context) {
	if a.stopRequested() {
		return
	}
	_ = a.flush(ctx, true)
	if a.hasDeliveryErrors() {
		go a.deliverErrors()
	}
}

type analyticsSendResult struct {
	classified   bool
	rejected     []analyticsRejectedItem
	retryIndices []int
	delivered    int
	status       int
	retryable    bool
	retryAfter   time.Duration
	reason       DeliveryErrorReason
	err          error
	transportErr error
}

func analyticsChunkLength(events []analyticsEvent) int {
	encodedBytes := len(`{"events":[]}`)
	for index := range events {
		if index == maxAnalyticsBatch {
			return index
		}
		raw, err := json.Marshal(&events[index])
		if err != nil {
			return max(1, index)
		}
		if index > 0 {
			encodedBytes++
		}
		encodedBytes += len(raw)
		if encodedBytes > maxAnalyticsRequest {
			return max(1, index)
		}
	}
	return len(events)
}

func (a *analyticsQueue) send(ctx context.Context, batch []analyticsEvent) analyticsSendResult {
	if len(batch) == 0 {
		return analyticsSendResult{}
	}
	body, err := json.Marshal(map[string]any{"events": batch})
	if err != nil {
		return analyticsSendResult{reason: DeliveryErrorReasonNotSerializable, err: fmt.Errorf("marshal analytics batch: %w", err)}
	}
	if len(body) > maxAnalyticsRequest {
		return analyticsSendResult{reason: DeliveryErrorReasonPayloadTooLarge, err: errors.New("analytics event exceeds the capture body limit")}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.endpoint+analyticsCapturePath, bytes.NewReader(body))
	if err != nil {
		return analyticsSendResult{reason: DeliveryErrorReasonBadRequest, err: fmt.Errorf("build capture request: %w", err)}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", a.apiKey)
	setSDKHeaders(req.Header)
	resp, err := a.client.Do(req)
	if err != nil {
		var safeErr error
		switch {
		case errors.Is(err, context.Canceled):
			safeErr = context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			safeErr = context.DeadlineExceeded
		default:
			safeErr = errors.New(strings.ReplaceAll(err.Error(), a.apiKey, "[redacted]"))
		}
		res := analyticsSendResult{retryable: true, err: fmt.Errorf("%w: send capture: %w", ErrRetryPending, safeErr)}
		if !errors.Is(safeErr, context.Canceled) {
			res.transportErr = safeErr
		}
		return res
	}
	defer func() { _ = resp.Body.Close() }()
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxAnalyticsResponse+1))
	if readErr != nil {
		return analyticsSendResult{status: resp.StatusCode, retryable: true, err: fmt.Errorf("%w: read capture response failed", ErrRetryPending)}
	}
	result, receiptErr := decodeCaptureReceipt(raw, resp.StatusCode, batch)
	if len(raw) > maxAnalyticsResponse || receiptErr != nil {
		return analyticsSendResult{status: resp.StatusCode, retryable: true, retryAfter: parseRetryAfterDuration(resp.Header.Get("Retry-After")), err: fmt.Errorf("%w: invalid capture acknowledgement", ErrRetryPending)}
	}
	result.retryAfter = parseRetryAfterDuration(resp.Header.Get("Retry-After"))
	return result
}

func parseRetryAfterDuration(v string) time.Duration {
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
		if secs > 0 {
			if secs > int64(maxAnalyticsRetryAfter/time.Second) {
				return maxAnalyticsRetryAfter
			}
			return time.Duration(secs) * time.Second
		}
		return 0
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return min(d, maxAnalyticsRetryAfter)
		}
	}
	return 0
}

func newMessageID() string {
	return randomHexID()
}

func nowISO() string { return time.Now().UTC().Format(time.RFC3339Nano) }
