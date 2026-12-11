package anectico

type EventOutcomeKind string

const (
	EventOutcomeKindQueued   EventOutcomeKind = "queued"
	EventOutcomeKindRejected EventOutcomeKind = "rejected"
	EventOutcomeKindDropped  EventOutcomeKind = "dropped"
	EventOutcomeKindUnknown  EventOutcomeKind = "unknown"
)

type EventOutcome struct {
	MessageID string
	Event     string
	Outcome   EventOutcomeKind
	Reason    DeliveryErrorReason
	Field     string
	Rule      string
	Status    int
}

type eventOutcomeState struct {
	retryPending bool
}

func (a *analyticsQueue) eventOutcome(event analyticsEvent, outcome EventOutcomeKind, reason DeliveryErrorReason, status int) {
	a.recordEventOutcome(event, EventOutcome{Outcome: outcome, Reason: reason, Status: status})
}

func (a *analyticsQueue) recordEventOutcome(event analyticsEvent, detail EventOutcome) {
	a.mu.Lock()
	if _, pending := a.pendingOutcomes[event.outcome]; !pending {
		a.mu.Unlock()
		return
	}
	delete(a.pendingOutcomes, event.outcome)
	if a.onEventOutcome == nil {
		a.mu.Unlock()
		return
	}
	detail.MessageID = event.MessageID
	detail.Event = event.Event
	a.outcomes = append(a.outcomes, detail)
	start := !a.dispatchingOutcomes
	a.dispatchingOutcomes = true
	a.mu.Unlock()
	if start {
		go a.dispatchOutcomes()
	}
}

func (a *analyticsQueue) dispatchOutcomes() {
	for {
		a.mu.Lock()
		if len(a.outcomes) == 0 {
			a.outcomes = nil
			a.dispatchingOutcomes = false
			a.mu.Unlock()
			return
		}
		outcome := a.outcomes[0]
		a.outcomes[0] = EventOutcome{}
		a.outcomes = a.outcomes[1:]
		a.mu.Unlock()
		func() {
			defer func() {
				if recover() != nil {
					a.logger.Warn("anectico analytics: OnEventOutcome handler panicked")
				}
			}()
			a.onEventOutcome(outcome)
		}()
	}
}

func (a *analyticsQueue) receiptOutcomes(events []analyticsEvent, result analyticsSendResult) {
	rejected := make(map[int]analyticsRejectedItem, len(result.rejected))
	for _, item := range result.rejected {
		rejected[item.index] = item
	}
	retrying := make(map[int]bool, len(result.retryIndices))
	for _, index := range result.retryIndices {
		retrying[index] = true
	}
	for index := range events {
		event := &events[index]
		switch {
		case retrying[index]:
			a.mu.Lock()
			event.outcome.retryPending = true
			a.mu.Unlock()
		case rejected[index].reason != "":
			item := rejected[index]
			a.recordEventOutcome(*event, EventOutcome{Outcome: EventOutcomeKindRejected, Reason: item.reason, Field: item.field, Rule: item.rule, Status: result.status})
		default:
			a.eventOutcome(*event, EventOutcomeKindQueued, "", result.status)
		}
	}
}

func (a *analyticsQueue) dropEventOutcomes(events []analyticsEvent, reason DeliveryErrorReason) {
	for index := range events {
		event := &events[index]
		a.mu.Lock()
		uncertain := event.outcome != nil && event.outcome.retryPending
		a.mu.Unlock()
		if reason == DeliveryErrorReasonCollectionDisabled && uncertain {
			a.eventOutcome(*event, EventOutcomeKindUnknown, DeliveryErrorReasonRetryPending, 0)
		} else {
			a.eventOutcome(*event, EventOutcomeKindDropped, reason, 0)
		}
	}
}

func (a *analyticsQueue) retireEventOutcomes(result error) {
	a.mu.Lock()
	events := make([]*analyticsEvent, 0, len(a.pendingOutcomes))
	for _, event := range a.pendingOutcomes {
		events = append(events, event)
	}

	a.queue = nil
	a.stopResult = result
	a.ended = true
	a.mu.Unlock()
	for _, event := range events {
		a.mu.Lock()
		retrying := event.outcome.retryPending
		a.mu.Unlock()
		reason := DeliveryErrorReasonUncertain
		if retrying {
			reason = DeliveryErrorReasonRetryPending
		}
		a.eventOutcome(*event, EventOutcomeKindUnknown, reason, 0)
	}
}
