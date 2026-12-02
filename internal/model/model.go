package model

import (
	"errors"
	"regexp"
	"time"
)

var (
	eventID = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	minTime = time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)
	maxTime = time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC)
)

type Event struct {
	ID          string    `json:"id"`
	Type        string    `json:"type"`
	OccurredAt  time.Time `json:"occurred_at"`
	AmountMinor int64     `json:"amount_minor"`
}

func (e Event) Validate() error {
	if !eventID.MatchString(e.ID) {
		return errors.New("id must be a UUID")
	}
	if e.OccurredAt.Before(minTime) || !e.OccurredAt.Before(maxTime) {
		return errors.New("occurred_at must be between 1900 and 2299")
	}

	switch e.Type {
	case "purchase":
		if e.AmountMinor <= 0 {
			return errors.New("purchase amount_minor must be positive")
		}
	case "view", "add_to_cart":
		if e.AmountMinor != 0 {
			return errors.New("amount_minor must be zero for non-purchase events")
		}
	default:
		return errors.New("type must be view, add_to_cart or purchase")
	}
	return nil
}

type ReportQuery struct {
	From         time.Time `json:"from"`
	To           time.Time `json:"to"`
	BeforeOffset int64     `json:"before_offset"`
}

func (q ReportQuery) Validate() error {
	if q.From.Before(minTime) || !q.From.Before(q.To) || !q.To.Before(maxTime) {
		return errors.New("from and to must be ordered timestamps between 1900 and 2299")
	}
	if q.From.Nanosecond()%int(time.Millisecond) != 0 || q.To.Nanosecond()%int(time.Millisecond) != 0 {
		return errors.New("from and to must use millisecond precision or coarser")
	}
	if q.BeforeOffset < 0 {
		return errors.New("before_offset must be non-negative")
	}
	return nil
}

type Report struct {
	ReportQuery
	Events       int64     `json:"events"`
	Purchases    int64     `json:"purchases"`
	RevenueMinor int64     `json:"revenue_minor"`
	CalculatedAt time.Time `json:"calculated_at"`
}
