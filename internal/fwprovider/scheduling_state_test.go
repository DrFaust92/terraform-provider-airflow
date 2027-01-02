package fwprovider

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/terraform"
)

// fakeAirflow serves one DAG and its runs, and records what it is sent.
type fakeAirflow struct {
	*httptest.Server
	mu sync.Mutex
	// state is the DAG's scheduling state; reportState is off before 3.4.
	state       string
	reportState bool
	patches     []map[string]any
	run         map[string]any
}

func newFakeAirflow(t *testing.T, state string, reportState bool) *fakeAirflow {
	f := &fakeAirflow{state: state, reportState: reportState}
	f.Server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeAirflow) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if r.Header.Get("Authorization") != "Bearer token" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var body map[string]any
	if data, _ := io.ReadAll(r.Body); len(data) > 0 {
		if err := json.Unmarshal(data, &body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}

	var answer map[string]any
	if strings.Contains(r.URL.Path, "/dagRuns") {
		switch r.Method {
		case http.MethodPost:
			f.run = body
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
			return
		}
		answer = map[string]any{"dag_id": "d", "dag_run_id": "r", "state": "success", "conf": map[string]any{}}
		for _, k := range []string{"partition_key", "bundle_version"} {
			answer[k] = f.run[k]
		}
	} else {
		if r.Method == http.MethodPatch {
			f.patches = append(f.patches, body)
			if state, ok := body["scheduling_state"].(string); ok {
				f.state = state
			} else if body["is_paused"] == true {
				f.state = "paused"
			} else {
				f.state = "active"
			}
		}
		answer = map[string]any{"dag_id": "d", "is_paused": f.state == "paused", "fileloc": "/d.py", "file_token": "t"}
		if f.reportState {
			answer["scheduling_state"] = f.state
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(answer)
}

func (f *fakeAirflow) setState(state string) func() {
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.state, f.patches = state, nil
	}
}

// expectPatches checks the patches sent since the last call.
func (f *fakeAirflow) expectPatches(want ...map[string]any) resource.TestCheckFunc {
	return func(*terraform.State) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		got := f.patches
		f.patches = nil
		if len(got) == 0 && len(want) == 0 {
			return nil
		}
		if !reflect.DeepEqual(got, want) {
			return fmt.Errorf("patches: got %v, want %v", got, want)
		}
		return nil
	}
}

func (f *fakeAirflow) config(basePath, body string) string {
	return fmt.Sprintf(`
provider "airflow" {
  base_endpoint = %q
  base_path     = %q
  oauth2_token  = "token"
}
%s`, f.URL, basePath, body)
}

func (f *fakeAirflow) dag(attributes string) string {
	return f.config("/api/v2", fmt.Sprintf(`
resource "airflow_dag" "test" {
  dag_id = "d"
  %s
}
`, attributes))
}

func TestAirflowDag_drain(t *testing.T) {
	f := newFakeAirflow(t, "active", true)
	isPaused := func(v string) resource.TestCheckFunc {
		return resource.TestCheckResourceAttr("airflow_dag.test", "is_paused", v)
	}
	drained := f.dag("is_paused = true\n  drain = true")

	// Each step also checks that a second plan is empty.
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		Steps: []resource.TestStep{
			{
				Config: f.dag("is_paused = false"),
				Check:  f.expectPatches(map[string]any{"is_paused": false}),
			},
			{
				Config: drained,
				Check: resource.ComposeTestCheckFunc(isPaused("true"),
					f.expectPatches(map[string]any{"scheduling_state": "draining"})),
			},
			{
				PreConfig: f.setState("paused"),
				Config:    drained,
				Check:     resource.ComposeTestCheckFunc(isPaused("true"), f.expectPatches()),
			},
			{
				PreConfig: f.setState("draining"),
				Config:    f.dag("is_paused = false"),
				Check: resource.ComposeTestCheckFunc(isPaused("false"),
					f.expectPatches(map[string]any{"is_paused": false})),
			},
			{
				Config: drained,
				Check:  f.expectPatches(map[string]any{"scheduling_state": "draining"}),
			},
			{
				// Without drain, pause right away.
				Config: f.dag("is_paused = true"),
				Check:  f.expectPatches(map[string]any{"is_paused": true}),
			},
		},
	})
}

// A drain started outside Terraform survives an unrelated change.
func TestAirflowDag_leavesDrainAlone(t *testing.T) {
	f := newFakeAirflow(t, "active", true)
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		Steps: []resource.TestStep{
			{Config: f.dag("is_paused = false")},
			{
				PreConfig: f.setState("draining"),
				Config:    f.dag("is_paused = false\n  delete_dag = true"),
				Check:     f.expectPatches(),
			},
		},
	})
}

func TestAirflowDag_drainUnsupported(t *testing.T) {
	f := newFakeAirflow(t, "active", false)
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		Steps: []resource.TestStep{
			{
				Config:      f.dag("is_paused = true\n  drain = true"),
				ExpectError: regexp.MustCompile("requires Airflow 3.4"),
			},
		},
	})
	if len(f.patches) > 0 {
		t.Errorf("the DAG was changed: %v", f.patches)
	}
}

func TestAirflowDagRun_request(t *testing.T) {
	for name, tc := range map[string]struct {
		basePath, attributes string
		want                 map[string]any
		checks               map[string]string
	}{
		"Airflow 2": {"/api/v1", "", map[string]any{}, nil},
		"Airflow 3": {"/api/v2", "", map[string]any{"logical_date": nil}, nil},
		"every option": {
			"/api/v2",
			`partition_key = "2027-01-01"
  bundle_version = "abc"
  drain_dag = true`,
			map[string]any{"logical_date": nil, "partition_key": "2027-01-01", "bundle_version": "abc", "drain_dag": true},
			map[string]string{"partition_key": "2027-01-01", "bundle_version": "abc", "drain_dag": "true"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeAirflow(t, "active", true)
			checks := []resource.TestCheckFunc{func(*terraform.State) error {
				f.mu.Lock()
				defer f.mu.Unlock()
				if !reflect.DeepEqual(f.run, tc.want) {
					return fmt.Errorf("request: got %v, want %v", f.run, tc.want)
				}
				return nil
			}}
			for k, v := range tc.checks {
				checks = append(checks, resource.TestCheckResourceAttr("airflow_dag_run.test", k, v))
			}
			run := func(extra string) string {
				return f.config(tc.basePath, fmt.Sprintf(`
resource "airflow_dag_run" "test" {
  dag_id = "d"
  %s
  %s
}
`, tc.attributes, extra))
			}
			resource.UnitTest(t, resource.TestCase{
				ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
				Steps: []resource.TestStep{
					{Config: run(""), Check: resource.ComposeTestCheckFunc(checks...)},
					// An in-place update, with attributes that are still null.
					{Config: run("timeouts {\n    create = \"5m\"\n  }"), Check: resource.ComposeTestCheckFunc(checks...)},
				},
			})
		})
	}
}
