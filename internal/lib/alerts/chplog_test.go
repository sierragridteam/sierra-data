package alerts

import (
	"strings"
	"testing"
)

func TestReadableCHPLog(t *testing.T) {
	in := "CHP Incident 261116ST0158 1182-Trfc Collision-No Inj Nov 16 2026 1:10PM Hwy 88 " +
		"Nov 16 2026 2:22PM [17] VA-C210 VEH OO DITCH, RDWY OPEN // 8678 [Shared] " +
		"Nov 16 2026 2:00PM [16] 61-3 CT WILL 1184 BOTH LNS, ETA 20-30 MIN " +
		"Nov 16 2026 1:59PM [15] [Appended, 13:59:15] [4] 44-R1 1185 97 " +
		"Nov 16 2026 1:59PM [14] [Notification] [CHP]-^US50 - R-2 CONTROLS " +
		"Information courtesy of CHP Last updated: 11/16/2026 2:30pm"
	want := strings.Join([]string{
		"CHP Incident 261116ST0158 1182-Trfc Collision-No Inj Nov 16 2026 1:10PM Hwy 88",
		"Log, oldest entry first; the LAST line is the newest:",
		"Nov 16 2026 1:59PM: US50 - R-2 CONTROLS",
		"Nov 16 2026 1:59PM: (CHP officer) 1185 97",
		"Nov 16 2026 2:00PM: (CHP officer) CT WILL 1184 BOTH LNS, ETA 20-30 MIN",
		"Nov 16 2026 2:22PM: (CHP officer) VEH OO DITCH, RDWY OPEN // 8678" + reopenedNote,
		"Information courtesy of CHP Last updated: 11/16/2026 2:30pm",
	}, "\n")
	if got := readableCHPLog(in); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	for _, same := range []string{
		"",
		"CHP Incident 261110MR0342 1125-Traffic Hazard Nov 10 2026 3:01PM Sr4 / Milton Rd Information courtesy of CHP",
		"Lane closure on SR 4. Sep 11 2025 9:58AM [1] not a CHP log",
	} {
		if got := readableCHPLog(same); got != same {
			t.Errorf("changed %q to %q", same, got)
		}
	}
}

func TestOnlyCallSignsAreReplaced(t *testing.T) {
	for in, want := range map[string]string{
		"20-30 FT TREE ACR BOTH LNS":    "20-30 FT TREE ACR BOTH LNS",
		"49-88 JCT CLOSED":              "49-88 JCT CLOSED",
		"HWY 88-R2 FROM PEDDLER HILL":   "HWY 88-R2 FROM PEDDLER HILL",
		"61-3 97":                       "(CHP officer) 97",
		"61-3 VEH OO DITCH, 44-R1 ENRT": "(CHP officer) VEH OO DITCH, (CHP officer) ENRT",
	} {
		got := readableCHPLog("CHP Incident 1 1125-Traffic Hazard Dec 9 2026 6:48PM [14] " + in)
		if !strings.HasSuffix(got, ": "+want) {
			t.Errorf("%q became %q, want it to end %q", in, got, want)
		}
	}
}

func TestImpactAgreesWithRoadStatus(t *testing.T) {
	for _, c := range [][3]string{
		{"closed", "light", "severe"},
		{"restricted", "severe", "moderate"},
		{"restricted", "none", "none"},
		{"open", "moderate", "light"},
		{"open", "none", "none"},
		{"open", "unknown", "unknown"},
	} {
		if got := impactFor(c[0], c[1]); got != c[2] {
			t.Errorf("impactFor(%q, %q) = %q, want %q", c[0], c[1], got, c[2])
		}
	}
}

func TestChainControlMustBeInTheLog(t *testing.T) {
	const at = " Dec 9 2026 6:48PM [14] "
	for _, c := range []struct{ log, status, want string }{
		{"POSS ON DEMAND CHAIN WILL RADIO DRVR TO CHK ON SPOT CHAINS", "active_unspecified", "none"},
		{"PER AC TOW DRIVER PUTTING CHAINS ON / ON 88", "active_unspecified", "none"},
		{"NEG CHAINS ON VEH // POSS CHNRUNER", "active_unspecified", "none"},
		{"13-R2 KRAHN VEH 1611816", "r2", "none"},
		{"DIDNT PUT CHAINS ON AT CHAIN CONTROL", "active_unspecified", "active_unspecified"},
		{"CHAINS REQUIRED ON 88", "active_unspecified", "active_unspecified"},
		{"SR 4 R-2 BIG TREES TO MT REBA", "r2", "r2"},
		{"TREE DOWN", "none", "none"},
		{"TREE DOWN NEED CHAIN SAW", "active_unspecified", "none"},
		{"HWY 88-R2 FROM PEDDLER HILL TO KIRKWOOD", "r2", "r2"},
		{"108-R2 SUGAR PINE TO MI WUK", "r2", "r2"},
		{"CHAIN RESTRICTIONS ON SR4 ABOVE ARNOLD", "active_unspecified", "active_unspecified"},
		{"CHAINS NOW REQUIRED ON 108", "active_unspecified", "active_unspecified"},
		{"CHAINS OR 4X4 ONLY PAST DORRINGTON", "active_unspecified", "active_unspecified"},
		{"NO VEHS WITHOUT CHAINS PAST CAMP CONNELL", "active_unspecified", "active_unspecified"},
		{"CT REQUIRING ALL VEHS TO PUT CHAINS ON", "active_unspecified", "active_unspecified"},
		{"CT TURNING AROUND VEHS W/O CHAINS", "active_unspecified", "active_unspecified"},
		{"CHAIN CONTOLS UP", "active_unspecified", "active_unspecified"},
		{"R 2 ON SR108", "r2", "r2"},
	} {
		sent := readableCHPLog("CHP Incident 1 1125-Traffic Hazard" + at + c.log)
		if got := chainStatusFor(sent, c.status); got != c.want {
			t.Errorf("chainStatusFor(%q, %q) = %q, want %q", c.log, c.status, got, c.want)
		}
	}
	// Only a CHP log is judged by its words.
	if got := chainStatusFor("Vehicles must carry chains", "r1"); got != "r1" {
		t.Errorf("another source's status was changed to %q", got)
	}
}

func TestReopened(t *testing.T) {
	for _, yes := range []string{
		"RDWY CLR", "(CHP officer) RDWY OPEN", "RDWY CLEAR // ^50 R2 FREDS TO MEYERS", "EB AND WB OPEN NOW",
		"1185 HAS VEH / ALL LNS OPEN", "ADV BOTH LANES ARE OPEN", "RDWY CLR/NEG 180", "VEH OFF RD RDWY CLR", "RADWY OPEN",
	} {
		if !reopened(yes) {
			t.Errorf("missed %q", yes)
		}
	}
	for _, no := range []string{
		"RDWY OPEN 5-10 MIN ETA / CT IS SCRAPING RD NOW/", "RDWY OPEN ON EAST SHOULDER", "START CORDS ONE LN OPEN",
		"CHP IS WAITING FOR RDWY TO BE CLR", "PLOW WILL TRY TO GET THE RDWY CLR", "SB TRFC STILL BLKD /NB MOVING", "EB LNS OPEN",
		"NEG RDWY CLR", "UNK IF RDWY CLR", "RDWY CLR TO ELLIS", "GATE IS WIDE OPEN", "OPEN LINE", "NEED TRLR MOVED TO OPEN IT",
		"RDWY CLR EB / WB STILL BLKD", "RDWY OPEN?",
	} {
		if reopened(no) {
			t.Errorf("wrongly took %q for a reopening", no)
		}
	}
}

func TestRoadIsNotClosedOnceItsLogSaysOpen(t *testing.T) {
	log := func(entries string) string {
		return readableCHPLog("CHP Incident 1 CLOSURE Dec 26 2026 2:24PM Us50 " + entries + "Information courtesy of CHP Last updated: x")
	}
	held, clear := "Dec 26 2026 3:01PM [12] CT HOLDING TRAFFIC ", "Dec 26 2026 4:38PM [61] RDWY CLR "
	heldAgain := "Dec 26 2026 5:38PM [70] CT HOLDING TRAFFIC BOTH WAYS "
	for _, c := range []struct{ name, log, status, chain, want string }{
		{"reopened", log(clear + held), "closed", "none", "open"},
		{"reopened, chains", log(clear + held), "closed", "r2", "restricted"},
		{"held", log(held), "closed", "none", "closed"},
		{"held again", log(heldAgain + clear + held), "closed", "none", "closed"},
		{"already restricted", log(clear + held), "restricted", "none", "restricted"},
		{"not CHP", "Road closed", "closed", "none", "closed"},
	} {
		if got := roadStatusFor(c.log, c.status, c.chain); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
}
