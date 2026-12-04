package config

import "testing"

func TestAsyncStartupDurabilityDefaultAndOverride(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  bool
	}{{"", true}, {"1", true}, {"0", false}, {"invalid", false}} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("KUASAR_ASYNC_STARTUP_DURABILITY", tc.value)
			if got := AsyncStartupDurability(); got != tc.want {
				t.Fatalf("got %t want %t", got, tc.want)
			}
		})
	}
}
