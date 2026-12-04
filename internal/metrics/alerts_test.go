package metrics_test

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/mananbatraa/event-order-pipeline/internal/metrics"
)

// exportedMetrics lists every metric family a service can expose.
func exportedMetrics() map[string]bool {
	exported := map[string]bool{}
	descs := make(chan *prometheus.Desc, 100)
	metrics.New().Registry.Describe(descs)
	(&metrics.DBCollector{}).Describe(descs)
	close(descs)
	nameRe := regexp.MustCompile(`fqName: "([a-z_]+)"`)
	for d := range descs {
		if m := nameRe.FindStringSubmatch(d.String()); m != nil {
			exported[m[1]] = true
		}
	}
	return exported
}

// checkMetricRefs fails for every eop_* name in text that no service
// exports (histogram suffixes allowed) and returns how many it found.
func checkMetricRefs(t *testing.T, file, text string) int {
	t.Helper()
	exported := exportedMetrics()
	used := regexp.MustCompile(`\beop_[a-z_]+`).FindAllString(text, -1)
	for _, name := range used {
		base := name
		for _, suffix := range []string{"_bucket", "_count", "_sum"} {
			base = strings.TrimSuffix(base, suffix)
		}
		if !exported[base] {
			t.Errorf("%s uses %s, which no service exports", file, name)
		}
	}
	return len(used)
}

// TestAlertRulesUseExportedMetrics catches a renamed metric silently
// breaking an alert: every eop_* series an alert reads must be exported.
func TestAlertRulesUseExportedMetrics(t *testing.T) {
	rules, err := os.ReadFile("../../deploy/prometheus/alerts.yml")
	if err != nil {
		t.Fatal(err)
	}
	if n := checkMetricRefs(t, "alerts.yml", string(rules)); n < 8 {
		t.Fatalf("only %d metric references found; is the rules file right?", n)
	}
}

// The provisioned Grafana dashboard parses, every panel queries the
// provisioned Prometheus datasource, panel ids are unique, and every query
// uses metrics the services export.
func TestGrafanaDashboard(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/grafana/dashboards/pipeline.json")
	if err != nil {
		t.Fatal(err)
	}
	var dash struct {
		UID    string `json:"uid"`
		Panels []struct {
			ID         int    `json:"id"`
			Type       string `json:"type"`
			Title      string `json:"title"`
			Datasource struct {
				UID string `json:"uid"`
			} `json:"datasource"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatalf("dashboard JSON: %v", err)
	}
	if dash.UID == "" || len(dash.Panels) < 10 {
		t.Fatalf("dashboard uid %q with %d panels", dash.UID, len(dash.Panels))
	}
	ds, err := os.ReadFile("../../deploy/grafana/provisioning/datasources/datasources.yml")
	if err != nil {
		t.Fatal(err)
	}
	ids := map[int]bool{}
	var exprs []string
	for _, p := range dash.Panels {
		if ids[p.ID] {
			t.Errorf("duplicate panel id %d", p.ID)
		}
		ids[p.ID] = true
		if p.Type == "row" {
			continue
		}
		if !strings.Contains(string(ds), "uid: "+p.Datasource.UID+"\n") {
			t.Errorf("panel %q uses datasource %q, which is not provisioned", p.Title, p.Datasource.UID)
		}
		if len(p.Targets) == 0 {
			t.Errorf("panel %q has no queries", p.Title)
		}
		for _, tg := range p.Targets {
			if !strings.Contains(tg.Expr, "eop_") {
				t.Errorf("panel %q query %q uses no pipeline metric", p.Title, tg.Expr)
			}
			exprs = append(exprs, tg.Expr)
		}
	}
	checkMetricRefs(t, "pipeline.json", strings.Join(exprs, "\n"))
}
