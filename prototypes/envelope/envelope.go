// Package envelope holds the telemetry event envelope, version 1: the batch a
// client sends, gzip-compressed, to POST /v1/events. The types are written by
// hand until code generation from the .proto definitions arrives.
package envelope

import (
	"encoding/json"
	"time"
)

// Version is the envelope version these types describe. The ingest service
// rejects a batch that declares any other.
const Version = 1

// Batch is what a client sends in one request: the header, which applies to
// every event in it, and the events.
type Batch struct {
	Header
	Events []Event `json:"events"`
}

// Header holds a batch's fields that apply to every event in it. Device fields
// are coarse by design: tiers and network kinds, never models or carriers.
type Header struct {
	EnvelopeVersion int    `json:"envelope_version"`
	App             string `json:"app"`
	AppVersion      string `json:"app_version"`
	Build           string `json:"build"`
	// Env is prod, beta or dev.
	Env      string `json:"env"`
	Platform string `json:"platform"`
	OSMajor  int    `json:"os_major"`
	// DeviceTier is low, mid or high.
	DeviceTier string `json:"device_tier"`
	// NetworkType is wifi, cell or none.
	NetworkType string `json:"network_type"`
	// Region is the region the install chose or its store reports, never one
	// derived from an IP address. It's optional per app.
	Region string `json:"region,omitempty"`
	// Tenant is opaque; "0" is the shared consumer tenant.
	Tenant  string  `json:"tenant"`
	Subject Subject `json:"subject"`
	Consent Consent `json:"consent"`
	// SentAt is the device's clock at send, so the server can correct a wrong
	// clock.
	SentAt     time.Time `json:"sent_at"`
	SDKVersion string    `json:"sdk_version"`
}

// Subject says how a batch's events are linked to a person.
type Subject struct {
	// Mode is none, rotating, install or account.
	Mode string `json:"mode"`
	ID   string `json:"id,omitempty"`
}

// Consent is the consent state when the events were recorded.
type Consent struct {
	PolicyVersion int      `json:"policy_version"`
	Categories    []string `json:"categories"`
}

// Event is one recorded event.
type Event struct {
	// ID is a UUID version 7 made on the device; ParseEventID checks it. The
	// server de-duplicates on it, so a retried batch is safe.
	ID string `json:"id"`
	// Name is object_action in snake case, past tense.
	Name          string `json:"name"`
	SchemaVersion int    `json:"schema_version"`
	// EventTime is the device's clock when the event happened.
	EventTime time.Time `json:"event_time"`
	// Category is the consent category the event belongs to.
	Category string `json:"category"`
	// SampleRate is 1 unless the event was sampled, so counts can be
	// re-weighted. The ingest service refuses one outside 1e-200 to 1.
	SampleRate float64 `json:"sample_rate"`
	// Props are the typed fields the event's registry entry lists.
	Props json.RawMessage `json:"props,omitempty"`
}

// Result is the ingest service's answer to a batch it stored: how many of its
// events were new, and how many it had already stored.
type Result struct {
	Accepted   int `json:"accepted"`
	Duplicates int `json:"duplicates"`
}
