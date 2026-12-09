// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dashboards

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// podSeries is one pod's 10 minute counter increase for a metric.
type podSeries struct {
	pod    string
	poolID string
	inc    float64
}

// metricInputs lists, per metric, the increase each pod reports over the
// 10 minute window the queries read.
//
// Every pod runs the leader checks, so the pods of one node report the same
// won, scheduled and yielded counts. A pod forges and adopts a slot's block
// only when the KES agent signs its header, so the pods' forged and adopted
// counts are mostly disjoint; an identical header signed twice counts on both
// pods. Pods that built the same block see the same rival, so a slot battle
// counts once on each of them.
//
// Nodes: "a" and "b" run two pods, "c" runs one, "d" runs two pods and two
// pools. Pods "d-0" and "d-1" forged 110 and adopted 105 blocks for the 100
// slots pool p1 won, so some headers were signed twice and the node produced
// no more than 100 distinct blocks for p1.
var metricInputs = map[string][]podSeries{
	"dingo_metrics_leader_slot_won_total": {
		{"a-0", "", 100},
		{"a-1", "", 100},
		{"b-0", "", 100},
		{"b-1", "", 100},
		{"c-0", "", 50},
		{"d-0", "p1", 100},
		{"d-1", "p1", 100},
		{"d-0", "p2", 40},
		{"d-1", "p2", 40},
	},
	"dingo_leader_scheduled_slots_elapsed_total": {
		{"a-0", "", 120},
		{"a-1", "", 120},
		{"b-0", "", 100},
		{"b-1", "", 100},
		{"c-0", "", 50},
		{"d-0", "p1", 100},
		{"d-1", "p1", 100},
		{"d-0", "p2", 40},
		{"d-1", "p2", 40},
	},
	"cardano_node_metrics_Forge_forged_int": {
		{"a-0", "", 50},
		{"a-1", "", 40},
		{"b-0", "", 50},
		{"b-1", "", 30},
		{"c-0", "", 50},
		{"d-0", "p1", 60},
		{"d-1", "p1", 50},
		{"d-0", "p2", 20},
		{"d-1", "p2", 20},
	},
	"cardano_node_metrics_Forge_adopted_int": {
		{"a-0", "", 50},
		{"a-1", "", 40},
		{"b-0", "", 40},
		{"b-1", "", 30},
		{"c-0", "", 50},
		{"d-0", "p1", 60},
		{"d-1", "p1", 45},
		{"d-0", "p2", 10},
		{"d-1", "p2", 10},
	},
	"dingo_forge_yielded_to_own_pool_total": {
		{"a-0", "", 10}, {"a-1", "", 10},
		{"d-0", "p1", 10}, {"d-1", "p1", 10},
		{"d-0", "p2", 5}, {"d-1", "p2", 5},
	},
	"dingo_metrics_slotBattlesTotal_int": {
		{"a-0", "", 30}, {"a-1", "", 20},
		{"d-0", "p1", 10}, {"d-1", "p1", 5},
		{"d-0", "p2", 5}, {"d-1", "p2", 5},
	},
}

// battleOutcomes is the settled slot battle increase per pod and result.
// battleOutcome is one pod's settled slot battle increase for a result.
type battleOutcome struct {
	pod    string
	poolID string
	result string
	inc    float64
}

var battleOutcomes = []battleOutcome{
	{"a-0", "", "won", 20},
	{"a-1", "", "won", 10},
	{"a-0", "", "lost", 10},
	{"a-1", "", "lost", 10},
	{"d-0", "p1", "won", 5},
	{"d-1", "p1", "won", 5},
	{"d-0", "p2", "won", 5},
	{"d-0", "p1", "lost", 5},
	{"d-1", "p2", "lost", 5},
}

var credentialPods = []string{"a-0", "a-1", "b-0", "b-1", "c-0", "d-0", "d-1"}

func seriesLine(metric string, s podSeries, chain string) string {
	labels := fmt.Sprintf(
		`namespace="ns",pod=%q,cardano_network="mainnet"`, s.pod,
	)
	if chain != "" {
		labels += fmt.Sprintf(`,chain=%q`, chain)
	}
	if s.poolID != "" {
		labels += fmt.Sprintf(`,pool_id=%q`, s.poolID)
	}
	// A counter that gains a whole number per minute over the 10 minute
	// window increases by exactly 10 times that, which keeps the samples
	// free of rounding error.
	return fmt.Sprintf(
		"      - series: '%s{%s}'\n        values: '0+%gx10'\n",
		metric, labels, s.inc/10,
	)
}

// forgingHealthCases are the dashboard queries a multi-pod DingoNode
// must report once per node: the expected value per (namespace, pod) label
// set, where pod is the DingoNode the pods belong to.
type forgingHealthCase struct {
	name    string
	panelID int
	refID   string
	want    map[string]float64
}

var forgingHealthCases = []forgingHealthCase{
	{"header WON", 41, "WON", map[string]float64{`{namespace="ns", pod="a"}`: 100, `{namespace="ns", pod="b"}`: 100, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 140}},
	{"header ADP", 41, "ADP", map[string]float64{`{namespace="ns", pod="a"}`: 90, `{namespace="ns", pod="b"}`: 70, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 120}},
	{"header YLD", 41, "YLD", map[string]float64{`{namespace="ns", pod="a"}`: 10, `{namespace="ns", pod="d"}`: 15}},
	{"header UNC", 41, "UNC", map[string]float64{`{namespace="ns", pod="a"}`: 20}},
	{"outcomes adopted", 45, "A", map[string]float64{`{}`: 330}},
	{"outcomes forged not adopted", 45, "B", map[string]float64{`{}`: 30}},
	{"outcomes no block", 45, "C", map[string]float64{`{}`: 5}},
	{"outcomes yielded", 45, "D", map[string]float64{`{}`: 25}},
	{"blocks by producer", 46, "A", map[string]float64{`{namespace="ns", pod="a"}`: 90, `{namespace="ns", pod="b"}`: 70, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 120}},
	{"blocks adopted per hour", 28, "A", map[string]float64{`{namespace="ns", pod="a"}`: 90, `{namespace="ns", pod="b"}`: 70, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 120}},
	{"schedule REA", 54, "REA", map[string]float64{`{namespace="ns", pod="a"}`: 120, `{namespace="ns", pod="b"}`: 100, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 140}},
	{"schedule WON", 54, "WON", map[string]float64{`{namespace="ns", pod="a"}`: 100, `{namespace="ns", pod="b"}`: 100, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 140}},
	{"schedule FRG", 54, "FRG", map[string]float64{`{namespace="ns", pod="a"}`: 90, `{namespace="ns", pod="b"}`: 80, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 140}},
	{"schedule ADP", 54, "ADP", map[string]float64{`{namespace="ns", pod="a"}`: 90, `{namespace="ns", pod="b"}`: 70, `{namespace="ns", pod="c"}`: 50, `{namespace="ns", pod="d"}`: 120}},
	{"schedule YLD", 54, "YLD", map[string]float64{`{namespace="ns", pod="a"}`: 10, `{namespace="ns", pod="d"}`: 15}},
	{"schedule BD", 54, "BD", map[string]float64{`{namespace="ns", pod="a"}`: 30, `{namespace="ns", pod="d"}`: 15}},
	{"schedule BW", 54, "BW", map[string]float64{`{namespace="ns", pod="a"}`: 20, `{namespace="ns", pod="d"}`: 10}},
	{"schedule BL", 54, "BL", map[string]float64{`{namespace="ns", pod="a"}`: 10, `{namespace="ns", pod="d"}`: 10}},
	{"schedule REA0", 54, "REA0", map[string]float64{`{namespace="ns", pod="a"}`: 0, `{namespace="ns", pod="b"}`: 0, `{namespace="ns", pod="c"}`: 0, `{namespace="ns", pod="d"}`: 0}},
	{"schedule WON0", 54, "WON0", map[string]float64{`{namespace="ns", pod="a"}`: 0, `{namespace="ns", pod="b"}`: 0, `{namespace="ns", pod="c"}`: 0, `{namespace="ns", pod="d"}`: 0}},
	{"schedule RDY", 54, "RDY", map[string]float64{`{cardano_network="mainnet", namespace="ns", pod="a"}`: 1, `{cardano_network="mainnet", namespace="ns", pod="b"}`: 1, `{cardano_network="mainnet", namespace="ns", pod="c"}`: 1, `{cardano_network="mainnet", namespace="ns", pod="d"}`: 1}},
}

// dashboardTarget returns the expression of a panel target with the Grafana
// variables replaced by values promtool can evaluate.
func dashboardTarget(t *testing.T, panelID int, refID string) string {
	t.Helper()
	raw, err := os.ReadFile("dingo-forging-health.json")
	if err != nil {
		t.Fatalf("read dashboard: %v", err)
	}
	var dash struct {
		Panels []struct {
			ID      int `json:"id"`
			Targets []struct {
				RefID string `json:"refId"`
				Expr  string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatalf("parse dashboard: %v", err)
	}
	for _, p := range dash.Panels {
		if p.ID != panelID {
			continue
		}
		for _, tg := range p.Targets {
			if tg.RefID == refID {
				return strings.NewReplacer(
					"$network", ".*",
					"$pod", ".*",
					"$__range", "10m",
					"$__interval", "10m",
				).Replace(tg.Expr)
			}
		}
	}
	t.Fatalf("panel %d target %s not found", panelID, refID)
	return ""
}

// splitSeries returns the lines for one pod's counter. With split set the
// increase is divided between two series that differ only by a chain label,
// as when a new const label starts a new series for the same pod and pool;
// both series cover the whole window so every increase stays exact.
func splitSeries(metric string, s podSeries, split bool) string {
	if !split {
		return seriesLine(metric, s, "")
	}
	s.inc /= 2
	return seriesLine(metric, s, "") + seriesLine(metric, s, "cardano")
}

// TestForgingHealthCountsMultiPodProducerOnce evaluates the Forging Health
// queries over a producer whose pods each check the same leader slots and
// requires one count per DingoNode, not one per pod.
//
// The test shells out to promtool, which evaluates the dashboard's own
// expressions; it is skipped when promtool is not installed.
func TestForgingHealthCountsMultiPodProducerOnce(t *testing.T) {
	t.Parallel()
	runForgingHealthCases(t, false, metricInputs, battleOutcomes, credentialPods, forgingHealthCases)
}

// TestForgingHealthSumsASplitPodSeriesFirst requires the same totals when
// every pod's counters are split across two series that differ only by an
// extra label: each pod must count both segments, not only the larger one.
func TestForgingHealthSumsASplitPodSeriesFirst(t *testing.T) {
	t.Parallel()
	runForgingHealthCases(t, true, metricInputs, battleOutcomes, credentialPods, forgingHealthCases)
}

// TestForgingHealthCountsSettledBattlesUncapped requires slot battles that
// settle in the range for slots won before it to count in full: node "e" won
// 5 slots in the range while 10 battles were detected and settled won and 10
// settled lost. Both pods built each block and saw the same rival, so each
// reports every battle and the node counts it once.
func TestForgingHealthCountsSettledBattlesUncapped(t *testing.T) {
	t.Parallel()
	inputs := map[string][]podSeries{
		"dingo_metrics_leader_slot_won_total": {{"e-0", "", 5}, {"e-1", "", 5}},
		"dingo_metrics_slotBattlesTotal_int":  {{"e-0", "", 10}, {"e-1", "", 10}},
	}
	outcomes := []battleOutcome{
		{"e-0", "", "won", 10},
		{"e-1", "", "won", 10},
		{"e-0", "", "lost", 10},
		{"e-1", "", "lost", 10},
	}
	cases := []forgingHealthCase{
		{"schedule BD", 54, "BD", map[string]float64{`{namespace="ns", pod="e"}`: 10}},
		{"schedule BW", 54, "BW", map[string]float64{`{namespace="ns", pod="e"}`: 10}},
		{"schedule BL", 54, "BL", map[string]float64{`{namespace="ns", pod="e"}`: 10}},
	}
	runForgingHealthCases(t, false, inputs, outcomes, []string{"e-0", "e-1"}, cases)
}

func runForgingHealthCases(
	t *testing.T,
	split bool,
	inputs map[string][]podSeries,
	outcomes []battleOutcome,
	credentials []string,
	cases []forgingHealthCase,
) {
	t.Helper()
	promtool, err := exec.LookPath("promtool")
	if err != nil {
		t.Skip("promtool is not installed")
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			expr := dashboardTarget(t, tc.panelID, tc.refID)
			exprJSON, err := json.Marshal(expr)
			if err != nil {
				t.Fatalf("encode expr: %v", err)
			}
			var b strings.Builder
			b.WriteString("evaluation_interval: 1m\ntests:\n  - interval: 1m\n    input_series:\n")
			for metric, series := range inputs {
				for _, s := range series {
					b.WriteString(splitSeries(metric, s, split))
				}
			}
			for _, o := range outcomes {
				inc, chains := o.inc, []string{""}
				if split {
					inc, chains = inc/2, []string{"", `,chain="cardano"`}
				}
				pool := ""
				if o.poolID != "" {
					pool = fmt.Sprintf(`,pool_id=%q`, o.poolID)
				}
				for _, chain := range chains {
					fmt.Fprintf(&b,
						"      - series: 'dingo_forge_slot_battle_outcomes_total{namespace=\"ns\",pod=%q,cardano_network=\"mainnet\",result=%q%s%s}'\n        values: '0+%gx10'\n",
						o.pod, o.result, pool, chain, inc/10,
					)
				}
			}
			for _, pod := range credentials {
				fmt.Fprintf(&b,
					"      - series: 'dingo_forge_credentials_valid{namespace=\"ns\",pod=%q,cardano_network=\"mainnet\"}'\n        values: '1+0x10'\n",
					pod,
				)
			}
			fmt.Fprintf(&b, "    promql_expr_test:\n      - expr: %s\n        eval_time: 10m\n        exp_samples:\n", exprJSON)
			for labels, v := range tc.want {
				fmt.Fprintf(&b, "          - labels: '%s'\n            value: %g\n", labels, v)
			}
			file := filepath.Join(t.TempDir(), "forging_health_test.yaml")
			if err := os.WriteFile(file, []byte(b.String()), 0o600); err != nil {
				t.Fatalf("write promtool test: %v", err)
			}
			out, err := exec.Command(promtool, "test", "rules", file).CombinedOutput() //nolint:gosec // promtool is resolved from PATH on purpose
			if err != nil {
				t.Errorf("%s (panel %d target %s) does not report %v:\n%s",
					tc.name, tc.panelID, tc.refID, tc.want, out)
			}
		})
	}
}
