package meshheard

import (
	"strings"
	"testing"
)

func TestValidBoot(t *testing.T) {
	for _, ok := range []string{"b", "boot-1", "B.2_x", strings.Repeat("z", MaxBoot)} {
		if !ValidBoot(ok) {
			t.Errorf("ValidBoot(%q) = false", ok)
		}
	}
	for _, bad := range []string{"", "a b", "a/b", "é", "a\n", strings.Repeat("z", MaxBoot+1)} {
		if ValidBoot(bad) {
			t.Errorf("ValidBoot(%q) = true", bad)
		}
	}
}

func TestValidReceiver(t *testing.T) {
	if !ValidReceiver(strings.Repeat("0a", 32)) {
		t.Error("a 64-hex key is valid")
	}
	for _, bad := range []string{"", strings.Repeat("0a", 31), strings.Repeat("0A", 32), strings.Repeat("0g", 32), strings.Repeat("0a", 33)} {
		if ValidReceiver(bad) {
			t.Errorf("ValidReceiver(%q) = true", bad)
		}
	}
}

// The relay posts less often than the Grid's limit allows, with room for a
// second report inside its stop.
func TestThePostIntervalClearsTheRateLimit(t *testing.T) {
	if PostInterval <= MinInterval {
		t.Fatalf("PostInterval %s must be longer than MinInterval %s", PostInterval, MinInterval)
	}
}
