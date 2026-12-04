package config

import "os"

// AsyncStartupDurability defaults to volatile execution readiness. Identity,
// authentication and CoW checks still precede execution, and snapshot/export
// success still joins durable publication. Set the switch to 0 for strict
// startup durability. Unknown values fail closed to the strict policy.
func AsyncStartupDurability() bool {
	value := os.Getenv("KUASAR_ASYNC_STARTUP_DURABILITY")
	return value == "" || value == "1"
}
