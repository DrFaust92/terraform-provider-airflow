package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/apache/airflow-client-go/airflow"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/mwaa"
	"github.com/aws/aws-sdk-go-v2/service/mwaa/document"
	"github.com/aws/aws-sdk-go-v2/service/mwaa/types"
)

// fakeMWAA records the last InvokeRestApi input and answers with out or err.
type fakeMWAA struct {
	input *mwaa.InvokeRestApiInput
	out   *mwaa.InvokeRestApiOutput
	err   error
}

func (f *fakeMWAA) InvokeRestApi(_ context.Context, params *mwaa.InvokeRestApiInput, _ ...func(*mwaa.Options)) (*mwaa.InvokeRestApiOutput, error) {
	f.input = params
	return f.out, f.err
}

func jsonOf(t *testing.T, doc document.Interface) string {
	t.Helper()
	if doc == nil {
		return ""
	}
	b, err := doc.MarshalSmithyDocument()
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func newFakeMWAAConfig(t *testing.T, fake *fakeMWAA) ProviderConfig {
	t.Helper()
	cfg, err := newMWAAProviderConfig(fake, "my-env", "/api/v2", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestMWAATransport_request(t *testing.T) {
	fake := &fakeMWAA{out: &mwaa.InvokeRestApiOutput{
		RestApiStatusCode: aws.Int32(200),
		RestApiResponse:   document.NewLazyDocument(map[string]any{"name": "a/b c", "slots": 5, "description": "d"}),
	}}
	cfg := newFakeMWAAConfig(t, fake)

	pool := airflow.NewPool()
	pool.SetName("a/b c")
	pool.SetSlots(5)
	pool.SetDescription("d")
	got, resp, err := cfg.ApiClient.PoolApi.PatchPool(cfg.AuthContext, "a/b c").UpdateMask([]string{"slots"}).Pool(*pool).Execute()
	if err != nil {
		t.Fatal(err)
	}

	in := fake.input
	if aws.ToString(in.Name) != "my-env" || in.Method != types.RestApiMethodPatch {
		t.Errorf("name, method = %q, %q, want my-env, PATCH", aws.ToString(in.Name), in.Method)
	}
	if got, want := aws.ToString(in.Path), "/pools/a%2Fb%20c"; got != want {
		t.Errorf("path = %q, want %q", got, want)
	}
	if got, want := jsonOf(t, in.QueryParameters), `{"update_mask":["slots"]}`; got != want {
		t.Errorf("query parameters = %s, want %s", got, want)
	}
	if body := jsonOf(t, in.Body); !strings.Contains(body, `"slots":5`) {
		t.Errorf("body = %s, want slots as a JSON number", body)
	}
	if resp.StatusCode != 200 || got.GetSlots() != 5 || got.GetName() != "a/b c" {
		t.Errorf("response = %d %+v", resp.StatusCode, got)
	}
}

func TestMWAATransport_largeNumbers(t *testing.T) {
	fake := &fakeMWAA{out: &mwaa.InvokeRestApiOutput{RestApiStatusCode: aws.Int32(200)}}
	transport := &mwaaTransport{api: fake, environmentName: "my-env", basePath: "/api/v2"}
	req, err := http.NewRequest(http.MethodPost, mwaaEndpoint+"/api/v2/variables", strings.NewReader(`{"n":9007199254740993,"f":0.1,"l":[1,{"m":2}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transport.RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	if got, want := jsonOf(t, fake.input.Body), `{"f":0.1,"l":[1,{"m":2}],"n":9007199254740993}`; got != want {
		t.Errorf("body = %s, want %s", got, want)
	}
}

func TestMWAATransport_airflowErrors(t *testing.T) {
	cases := map[string]struct {
		err  error
		code int
	}{
		"client": {&types.RestApiClientException{RestApiStatusCode: aws.Int32(404), RestApiResponse: document.NewLazyDocument(map[string]any{"detail": "not found"})}, 404},
		"server": {&types.RestApiServerException{RestApiStatusCode: aws.Int32(500), RestApiResponse: document.NewLazyDocument(map[string]any{"detail": "boom"})}, 500},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := newFakeMWAAConfig(t, &fakeMWAA{err: tc.err})
			_, resp, err := cfg.ApiClient.PoolApi.GetPool(cfg.AuthContext, "p").Execute()
			if err == nil || resp == nil || resp.StatusCode != tc.code {
				t.Fatalf("got %v, %v; want an error with status %d", resp, err, tc.code)
			}
			body, _ := io.ReadAll(resp.Body)
			if !strings.Contains(string(body), "detail") {
				t.Errorf("body = %s, want the Airflow error body", body)
			}
		})
	}
}

func TestMWAATransport_emptyResponse(t *testing.T) {
	fake := &fakeMWAA{out: &mwaa.InvokeRestApiOutput{RestApiStatusCode: aws.Int32(204)}}
	cfg := newFakeMWAAConfig(t, fake)
	resp, err := cfg.ApiClient.PoolApi.DeletePool(cfg.AuthContext, "p").Execute()
	if err != nil || resp.StatusCode != 204 {
		t.Fatalf("got %v, %v; want 204", resp, err)
	}
	if fake.input.Method != types.RestApiMethodDelete || fake.input.Body != nil || fake.input.QueryParameters != nil {
		t.Errorf("input = %+v, want a DELETE without body or query parameters", fake.input)
	}
}

func TestMWAATransport_awsError(t *testing.T) {
	denied := errors.New("AccessDeniedException")
	cfg := newFakeMWAAConfig(t, &fakeMWAA{err: denied})
	if _, _, err := cfg.ApiClient.PoolApi.GetPool(cfg.AuthContext, "p").Execute(); err == nil || !strings.Contains(err.Error(), "AccessDeniedException") {
		t.Fatalf("err = %v, want the AWS error", err)
	}
}

func TestMWAATransport_outsideBasePath(t *testing.T) {
	fake := &fakeMWAA{}
	cfg := newFakeMWAAConfig(t, fake)
	_, _, err := cfg.AuthManagerApiClient.RoleApi.GetRoles(cfg.AuthManagerAuthContext).Execute()
	if err == nil || !strings.Contains(err.Error(), "only serves the Airflow REST API under /api/v2") {
		t.Fatalf("err = %v, want the base path error", err)
	}
	if fake.input != nil {
		t.Error("the transport called InvokeRestApi for a path outside the base path")
	}
}

func TestNewMWAAProviderConfig_authManagerError(t *testing.T) {
	for basePath, wantError := range map[string]bool{"/api/v2": true, "/api/v1": false} {
		cfg, err := newMWAAProviderConfig(&fakeMWAA{}, "my-env", basePath, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if got := cfg.AuthManagerError != ""; got != wantError {
			t.Errorf("base_path %s: AuthManagerError set = %v, want %v", basePath, got, wantError)
		}
	}
}
