package generator

import "math/rand/v2"

// The events the demo app sends at launch: essential, ID-free counts only,
// plus crash and hang reports in their own diagnostics category.
const (
	taskCompleted  = "task_completed"
	taskMissed     = "task_missed"
	alertRaised    = "alert_raised"
	alertDismissed = "alert_dismissed"
	// crashReported is the crash reporter's one event; a hang is a kind of it.
	crashReported = "crash_reported"
)

// Consent categories.
const (
	essential   = "essential"
	diagnostics = "diagnostics"
)

// model is the synthetic population's make-up: how common each value is among
// installs, batches and events. Every weight is an assumption, chosen so the
// dashboards have plausible shares to show; none is measured.
type model struct {
	platforms   []weighted[platform]
	versions    []weighted[appVersion]
	deviceTiers []weighted[string]
	regions     []weighted[string]
	networks    []weighted[string]
	events      []weighted[eventType]
	// crashKinds and crashSources are crash_reported's typed props.
	crashKinds   []weighted[string]
	crashSources []weighted[string]
}

// weighted is a value and its share among the choices listed with it.
type weighted[T any] struct {
	value  T
	weight int
}

type platform struct {
	name     string
	osMajors []weighted[int]
}

type appVersion struct {
	version string
	build   string
}

type eventType struct {
	name     string
	category string
}

func newModel() model {
	return model{
		platforms: []weighted[platform]{
			{platform{"android", []weighted[int]{{13, 15}, {14, 25}, {15, 35}, {16, 25}}}, 60},
			{platform{"ios", []weighted[int]{{17, 15}, {18, 35}, {26, 50}}}, 40},
		},
		// Newer versions have more installs, as an app's adoption curve does.
		versions: []weighted[appVersion]{
			{appVersion{"1.0.0", "100"}, 10},
			{appVersion{"1.1.0", "110"}, 20},
			{appVersion{"1.2.0", "120"}, 30},
			{appVersion{"1.3.0", "130"}, 40},
		},
		deviceTiers: []weighted[string]{{"low", 30}, {"mid", 50}, {"high", 20}},
		// Countries from the phone's region setting, small ones grouped.
		regions: []weighted[string]{{"GB", 35}, {"NG", 25}, {"US", 20}, {"DE", 10}, {"other", 10}},
		// Uploads prefer Wi-Fi.
		networks: []weighted[string]{{"wifi", 80}, {"cell", 20}},
		events: []weighted[eventType]{
			{eventType{taskCompleted, essential}, 850},
			{eventType{taskMissed, essential}, 80},
			{eventType{alertRaised, essential}, 40},
			{eventType{alertDismissed, essential}, 20},
			{eventType{crashReported, diagnostics}, 10},
		},
		crashKinds: []weighted[string]{{"crash", 60}, {"hang", 40}},
		// Platform records and the app's own watchdog, never merged.
		crashSources: []weighted[string]{{"platform", 70}, {"watchdog", 30}},
	}
}

// install is one simulated install's fixed traits.
type install struct {
	platform   string
	osMajor    int
	version    appVersion
	deviceTier string
	region     string
}

// newInstalls returns n installs drawn from the model.
func (m model) newInstalls(rng *rand.Rand, n int) []install {
	installs := make([]install, n)
	for i := range installs {
		p := pick(rng, m.platforms)
		installs[i] = install{
			platform:   p.name,
			osMajor:    pick(rng, p.osMajors),
			version:    pick(rng, m.versions),
			deviceTier: pick(rng, m.deviceTiers),
			region:     pick(rng, m.regions),
		}
	}
	return installs
}

// pick returns one of choices at random, in proportion to the weights, which
// must be positive.
func pick[T any](rng *rand.Rand, choices []weighted[T]) T {
	total := 0
	for _, c := range choices {
		total += c.weight
	}
	n := rng.IntN(total)
	for _, c := range choices {
		if n < c.weight {
			return c.value
		}
		n -= c.weight
	}
	// Reached only if a weight isn't positive.
	return choices[len(choices)-1].value
}
