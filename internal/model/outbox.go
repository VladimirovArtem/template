package model

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/domain/trip"
)

const TripCompleted = "trip.completed"

type OutboxEvent struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	Type        string
	Payload     json.RawMessage
	Attempts    int
}

type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func NewTripCompleted(saved trip.Trip, at time.Time) (OutboxEvent, error) {
	if saved.FinishedAt == nil {
		return OutboxEvent{}, errors.New("completed trip has no finish time")
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("generate event ID: %w", err)
	}
	payload, err := json.Marshal(TripCompletedEvent{
		EventID: id, EventType: TripCompleted, TripID: saved.ID, UserID: saved.UserID, DriverID: saved.DriverID,
		Price: saved.Price, StartedAt: saved.StartedAt.UTC(), FinishedAt: saved.FinishedAt.UTC(), OccurredAt: at.UTC(),
	})
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("encode trip completed event: %w", err)
	}
	return OutboxEvent{ID: id, AggregateID: saved.ID, Type: TripCompleted, Payload: payload}, nil
}
