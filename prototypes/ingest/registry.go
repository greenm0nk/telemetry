package ingest

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// maxPropsBytes bounds an event's props as sent. It's checked before they're
// decoded: decoding and sorting a large object's keys costs far more than
// reading it. crash_reported's props, the most the registry allows, take
// under 50 bytes.
const maxPropsBytes = 1 << 10

// eventRegistry maps each registered event name to the props it may carry,
// each with the string values it may take. It stands in for the planned
// registry files until they exist, and is read-only once made, so handlers
// share it.
type eventRegistry map[string]map[string][]string

// prototypeRegistry returns the registry of the events the generator sends.
func prototypeRegistry() eventRegistry {
	noProps := map[string][]string{}
	return eventRegistry{
		"task_completed":  noProps,
		"task_missed":     noProps,
		"alert_raised":    noProps,
		"alert_dismissed": noProps,
		"crash_reported": {
			"kind":   {"crash", "hang"},
			"source": {"platform", "watchdog"},
		},
	}
}

// checkProps checks the props of the event called name against its entry,
// and returns them as they'll be stored. Props must be absent, null, an empty
// object, all three meaning none, or a flat object of at most maxPropsBytes
// whose every key the entry lists, each with a string value from the entry's
// set; an event the registry doesn't list may carry none. They're stored
// re-encoded from what was checked, so a repeated key can't slip an unchecked
// value through. Errors never repeat a value or an unknown key.
func (r eventRegistry) checkProps(name string, props json.RawMessage) (json.RawMessage, error) {
	if len(props) == 0 || string(props) == "null" {
		return nil, nil
	}
	if len(props) > maxPropsBytes {
		return nil, contentError(fmt.Sprintf("props: over %d bytes", maxPropsBytes))
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(props, &fields); err != nil {
		return nil, contentError("props: want a JSON object")
	}
	if len(fields) == 0 {
		return nil, nil
	}
	allowed := r[name]
	if len(allowed) == 0 {
		return nil, contentError("props: the registry lists none for this event")
	}
	checked := make(map[string]string, len(fields))
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		value, err := checkProp(allowed, key, fields[key])
		if err != nil {
			return nil, err
		}
		checked[key] = value
	}
	stored, err := json.Marshal(checked)
	if err != nil {
		return nil, fmt.Errorf("encode props: %w", err)
	}
	return stored, nil
}

// checkProp checks one prop against the values allowed lists for it, and
// returns its value.
func checkProp(allowed map[string][]string, key string, raw json.RawMessage) (string, error) {
	values, ok := allowed[key]
	if !ok {
		return "", contentError("props: a key the event's registry entry doesn't list")
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", contentError(fmt.Sprintf("props.%s: want a string", key))
	}
	if !slices.Contains(values, value) {
		return "", contentError(fmt.Sprintf("props.%s: want one of %s", key, strings.Join(values, ", ")))
	}
	return value, nil
}
