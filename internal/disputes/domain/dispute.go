// Package domain is the dispute saga as pure functions: inputs (bank notices, the merchant, the
// deadline, step results) change the dispute, and Next says which step is due.
package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/google/uuid"

	"github.com/Gandalff2k/PayFlow/internal/contracts"
	"github.com/Gandalff2k/PayFlow/internal/platform/money"
)

type Status string

const (
	StatusOpening       Status = "opening"
	StatusUnmatched     Status = "unmatched"
	StatusNeedsResponse Status = "needs_response"
	StatusSubmitting    Status = "submitting"
	StatusUnderReview   Status = "under_review"
	StatusWon           Status = "won"
	StatusLost          Status = "lost"
	StatusWithdrawn     Status = "withdrawn"
)

// Closed: the outcome is known. Ledger steps may still be due.
func (s Status) Closed() bool {
	return s == StatusWon || s == StatusLost || s == StatusWithdrawn || s == StatusUnmatched
}

type Funds string

const (
	FundsNone     Funds = "none"
	FundsFrozen   Funds = "frozen"
	FundsReleased Funds = "released"
	FundsDebited  Funds = "debited"
)

type Step string

const (
	StepCollect Step = "collect"
	StepFreeze  Step = "freeze"
	StepSubmit  Step = "submit"
	StepRelease Step = "release"
	StepDebit   Step = "debit"
)

const (
	ActionContest = "contest"
	ActionAccept  = "accept"
)

const ReasonFraudulent = "fraudulent"

var Reasons = map[string]bool{
	ReasonFraudulent: true, "product_not_received": true, "duplicate": true, "subscription_canceled": true, "general": true,
}

var (
	ErrNotOpen          = errors.New("dispute is not waiting for a response")
	ErrEvidenceRequired = errors.New("contesting needs evidence text")
	ErrUnknownAction    = errors.New("action must be contest or accept")
)

type Evidence struct {
	Text  string   `json:"text"`
	Items []string `json:"items,omitempty"`
}

type Response struct {
	Action   string    `json:"action"`
	Evidence *Evidence `json:"evidence,omitempty"`
	// By is "merchant" or "deadline".
	By string    `json:"by"`
	At time.Time `json:"at"`
}

type Dispute struct {
	ID             uuid.UUID
	Bank           string
	CaseID         string
	PaymentID      uuid.UUID
	MerchantID     string
	SubscriptionID *uuid.UUID
	Amount         money.Amount
	Fee            money.Amount
	Reason         string
	Fraud          bool
	RespondBy      time.Time
	Status         Status
	Funds          Funds
	// Announced: dispute.opened is out. Outcome events wait for it, so merchants never hear of
	// an outcome before the dispute itself.
	Announced  bool
	Evidence   json.RawMessage
	Response   *Response
	Resolution string
	Done       map[Step]bool
	Version    int
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type Event struct {
	Type string
	Data any
}

type Opened struct {
	Bank      string
	CaseID    string
	PaymentID uuid.UUID
	Amount    money.Amount
	Reason    string
	RespondBy time.Time
}

func Open(id uuid.UUID, n Opened, fee money.Amount, now time.Time) Dispute {
	return Dispute{
		ID: id, Bank: n.Bank, CaseID: n.CaseID, PaymentID: n.PaymentID, Amount: n.Amount, Fee: fee,
		Reason: n.Reason, Fraud: n.Reason == ReasonFraudulent, RespondBy: n.RespondBy,
		Status: StatusOpening, Funds: FundsNone, Done: map[Step]bool{}, CreatedAt: now, UpdatedAt: now,
	}
}

// Next is the step due now, or "" when the saga waits for an input or is finished. It is asked
// only when no step is in flight, so steps run one at a time.
func Next(d Dispute) Step {
	switch {
	case !d.Done[StepCollect]:
		return StepCollect
	case d.Status == StatusUnmatched:
		return ""
	case !d.Done[StepFreeze]:
		return StepFreeze
	case d.Response != nil && !d.Done[StepSubmit] && d.Resolution != contracts.ResolutionBank && d.Resolution != contracts.ResolutionWithdrawn:
		return StepSubmit
	case (d.Status == StatusWon || d.Status == StatusWithdrawn) && !d.Done[StepRelease]:
		return StepRelease
	case d.Status == StatusLost && !d.Done[StepDebit]:
		return StepDebit
	}
	return ""
}

type Payment struct {
	MerchantID     string
	SubscriptionID *uuid.UUID
}

func Collected(d Dispute, p Payment, evidence json.RawMessage) (Dispute, []Event) {
	d.MerchantID, d.SubscriptionID, d.Evidence = p.MerchantID, p.SubscriptionID, evidence
	d.Done = done(d, StepCollect)
	return d, nil
}

// Unmatched: the bank's reference is not a payment of ours. Nothing is frozen and no merchant is
// told; ops see it in the metric and the console.
func Unmatched(d Dispute) (Dispute, []Event) {
	d.Status = StatusUnmatched
	d.Done = done(d, StepCollect)
	return d, nil
}

// Frozen announces the dispute. If the bank closed the case while the freeze was running, the
// outcome follows the announcement at once.
func Frozen(d Dispute) (Dispute, []Event) {
	d.Funds = FundsFrozen
	d.Done = done(d, StepFreeze)
	if d.Status == StatusOpening {
		d.Status = StatusNeedsResponse
	}
	d.Announced = true
	events := []Event{{contracts.TypeDisputeOpened, contracts.DisputeOpened{
		DisputeID: d.ID, PaymentID: d.PaymentID, MerchantID: d.MerchantID, Amount: d.Amount, ReasonCode: d.Reason,
		Fraud: d.Fraud, RespondBy: d.RespondBy, SubscriptionID: d.SubscriptionID,
	}}}
	return d, append(events, outcome(d)...)
}

// Respond applies the merchant's answer. The same answer again changes nothing.
func Respond(d Dispute, action string, evidence *Evidence, now time.Time) (Dispute, []Event, error) {
	if action != ActionContest && action != ActionAccept {
		return d, nil, ErrUnknownAction
	}
	if d.Response != nil && d.Response.By == "merchant" && d.Response.Action == action {
		return d, nil, nil
	}
	if d.Status != StatusNeedsResponse {
		return d, nil, ErrNotOpen
	}
	if action == ActionContest && (evidence == nil || evidence.Text == "") {
		return d, nil, ErrEvidenceRequired
	}
	d.Response = &Response{Action: action, Evidence: evidence, By: "merchant", At: now}
	if action == ActionContest {
		d.Status = StatusSubmitting
		return d, nil, nil
	}
	d, events := lose(d, contracts.ResolutionAccepted)
	return d, events, nil
}

// Deadline: silence until respond_by accepts the dispute.
func Deadline(d Dispute, now time.Time) (Dispute, []Event) {
	if d.Status != StatusNeedsResponse {
		return d, nil
	}
	d.Response = &Response{Action: ActionAccept, By: "deadline", At: now}
	return lose(d, contracts.ResolutionDeadline)
}

func Submitted(d Dispute) (Dispute, []Event) {
	d.Done = done(d, StepSubmit)
	if d.Status == StatusSubmitting {
		d.Status = StatusUnderReview
	}
	return d, nil
}

// Resolved is the bank's decision. A dispute already closed keeps its outcome: after an accept
// the bank's "lost" only confirms it.
func Resolved(d Dispute, won bool) (Dispute, []Event) {
	if d.Status.Closed() {
		return d, nil
	}
	if won {
		d.Status, d.Resolution = StatusWon, contracts.ResolutionBank
		return d, outcome(d)
	}
	return lose(d, contracts.ResolutionBank)
}

func Withdrawn(d Dispute) (Dispute, []Event) {
	if d.Status.Closed() {
		return d, nil
	}
	d.Status, d.Resolution = StatusWithdrawn, contracts.ResolutionWithdrawn
	return d, outcome(d)
}

func Released(d Dispute) (Dispute, []Event) {
	d.Funds = FundsReleased
	d.Done = done(d, StepRelease)
	return d, nil
}

func Debited(d Dispute) (Dispute, []Event) {
	d.Funds = FundsDebited
	d.Done = done(d, StepDebit)
	return d, nil
}

// StepDone applies a successful step result other than collect.
func StepDone(d Dispute, s Step) (Dispute, []Event, error) {
	var events []Event
	switch s {
	case StepFreeze:
		d, events = Frozen(d)
	case StepSubmit:
		d, events = Submitted(d)
	case StepRelease:
		d, events = Released(d)
	case StepDebit:
		d, events = Debited(d)
	default:
		return d, nil, fmt.Errorf("step %q has no plain result", s)
	}
	return d, events, nil
}

func lose(d Dispute, resolution string) (Dispute, []Event) {
	d.Status, d.Resolution = StatusLost, resolution
	return d, outcome(d)
}

func outcome(d Dispute) []Event {
	if !d.Announced {
		return nil
	}
	switch d.Status {
	case StatusWon, StatusWithdrawn:
		return []Event{{contracts.TypeDisputeWon, contracts.DisputeWon{
			DisputeID: d.ID, PaymentID: d.PaymentID, MerchantID: d.MerchantID, Amount: d.Amount, Resolution: d.Resolution,
		}}}
	case StatusLost:
		return []Event{{contracts.TypeDisputeLost, contracts.DisputeLost{
			DisputeID: d.ID, PaymentID: d.PaymentID, MerchantID: d.MerchantID, Amount: d.Amount, Fee: d.Fee,
			Fraud: d.Fraud, Resolution: d.Resolution, SubscriptionID: d.SubscriptionID,
		}}}
	}
	return nil
}

func done(d Dispute, s Step) map[Step]bool {
	out := maps.Clone(d.Done)
	if out == nil {
		out = map[Step]bool{}
	}
	out[s] = true
	return out
}
