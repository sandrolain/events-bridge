//go:build !race

package bridge

// raceEnabled reports whether the test binary was built with -race.
const raceEnabled = false
