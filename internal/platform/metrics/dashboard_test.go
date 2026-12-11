package metrics

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

// The public dashboard and the recording rules live under deploy/.
const (
	dashboardFile = "../../../deploy/grafana/dashboards/tekel.json"
	rulesFile     = "../../../deploy/prometheus/rules.yml"
)

type panel struct {
	ID      int     `json:"id"`
	Title   string  `json:"title"`
	Panels  []panel `json:"panels"`
	GridPos struct {
		Y int `json:"y"`
		H int `json:"h"`
	} `json:"gridPos"`
	Targets []struct {
		Expr string `json:"expr"`
	} `json:"targets"`
}

func loadPanels(t *testing.T) []panel {
	t.Helper()
	raw, err := os.ReadFile(dashboardFile)
	if err != nil {
		t.Fatal(err)
	}
	var d struct{ Panels []panel }
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	var flat []panel
	var walk func([]panel)
	walk = func(ps []panel) {
		for _, p := range ps {
			flat = append(flat, p)
			walk(p.Panels)
		}
	}
	walk(d.Panels)
	return flat
}

// knownNames: every metric name defined in metrics.go, plus every recording
// rule. Both are read from their one source, so neither list is repeated here.
func knownNames(t *testing.T) map[string]bool {
	t.Helper()
	known := map[string]bool{}
	for file, pattern := range map[string]string{
		"metrics.go": `Name: +"(tekel_[a-z0-9_]+)"`,
		rulesFile:    `record: (\S+)`,
	} {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(pattern).FindAllStringSubmatch(string(raw), -1) {
			known[m[1]] = true
		}
	}
	if !known["tekel_trades_total"] || !known["tekel:trust_score:24h"] {
		t.Fatalf("name lists look wrong: %v", known)
	}
	return known
}

// TestDashboardUsesOnlyExistingMetrics: a misspelt metric leaves a panel
// empty without any error, so every name the dashboard queries must exist.
func TestDashboardUsesOnlyExistingMetrics(t *testing.T) {
	known := knownNames(t)
	name := regexp.MustCompile(`tekel[_:][a-z0-9_:]*`)
	for _, p := range loadPanels(t) {
		for _, tg := range p.Targets {
			for _, n := range name.FindAllString(tg.Expr, -1) {
				base := n
				for _, suffix := range []string{"_bucket", "_sum", "_count"} {
					base = strings.TrimSuffix(base, suffix)
				}
				if !known[n] && !known[base] {
					t.Errorf("panel %q queries %s, which Tekel does not export or record", p.Title, n)
				}
			}
		}
	}
}

func TestDashboardPanelIDsAreUnique(t *testing.T) {
	seen := map[int]string{}
	for _, p := range loadPanels(t) {
		if other, dup := seen[p.ID]; dup {
			t.Errorf("panel id %d used by %q and %q", p.ID, other, p.Title)
		}
		seen[p.ID] = p.Title
	}
}

// TestDashboardGnoSectionIsBelowTheRest: the Gno oracle panels were added
// after the CoinMarketCap demo, so they sit below every earlier panel and
// leave those where they are.
func TestDashboardGnoSectionIsBelowTheRest(t *testing.T) {
	var gno []panel
	bottom := 0
	for _, p := range loadPanels(t) {
		if strings.Contains(p.Title, "Gno") {
			gno = append(gno, p)
		} else if end := p.GridPos.Y + p.GridPos.H; end > bottom {
			bottom = end
		}
	}
	publishes := false
	for _, p := range gno {
		if p.GridPos.Y < bottom {
			t.Errorf("Gno panel %q at y=%d, above the end of the earlier panels (%d)", p.Title, p.GridPos.Y, bottom)
		}
		for _, tg := range p.Targets {
			publishes = publishes || strings.Contains(tg.Expr, "tekel_price_publish_total")
		}
	}
	if !publishes {
		t.Error("no Gno panel shows tekel_price_publish_total")
	}
}
