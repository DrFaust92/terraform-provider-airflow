package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/mwaa"
	"github.com/aws/aws-sdk-go-v2/service/mwaa/document"
	"github.com/aws/aws-sdk-go-v2/service/mwaa/types"
	smithydocument "github.com/aws/smithy-go/document"
)

// mwaaEndpoint is the base endpoint of the Airflow client in MWAA mode. The
// transport never dials it: every request goes through InvokeRestApi.
const mwaaEndpoint = "https://mwaa.invalid"

// mwaaAPI is the part of the MWAA client the transport uses.
type mwaaAPI interface {
	InvokeRestApi(ctx context.Context, params *mwaa.InvokeRestApiInput, optFns ...func(*mwaa.Options)) (*mwaa.InvokeRestApiOutput, error)
}

// mwaaTransport sends each Airflow API request through the MWAA
// InvokeRestApi action, which authenticates with AWS credentials instead of
// an Airflow login. InvokeRestApi only reaches the Airflow REST API under
// basePath, so the auth manager API (roles and users) is out of reach.
type mwaaTransport struct {
	api             mwaaAPI
	environmentName string
	basePath        string
}

// NewMWAAProviderConfig builds the provider configuration for an Amazon MWAA
// environment, with AWS credentials and region from the default chain. A
// non-empty region overrides the chain's region.
func NewMWAAProviderConfig(ctx context.Context, environmentName, region, basePath string, timeout time.Duration) (ProviderConfig, error) {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return ProviderConfig{}, fmt.Errorf("loading AWS configuration: %w", err)
	}
	if awsCfg.Region == "" {
		return ProviderConfig{}, errors.New("no AWS region: set mwaa_region or AWS_REGION")
	}
	return newMWAAProviderConfig(mwaa.NewFromConfig(awsCfg), environmentName, basePath, timeout)
}

func newMWAAProviderConfig(api mwaaAPI, environmentName, basePath string, timeout time.Duration) (ProviderConfig, error) {
	transport := &mwaaTransport{api: api, environmentName: environmentName, basePath: strings.TrimSuffix(basePath, "/")}
	cfg, err := NewProviderConfig(mwaaEndpoint, "", "", "", false, basePath, "", "", false, HTTPOptions{Timeout: timeout, transport: transport})
	if err != nil {
		return ProviderConfig{}, err
	}
	if cfg.AuthManagerApiClient != cfg.ApiClient {
		cfg.AuthManagerError = "MWAA InvokeRestApi does not reach the auth manager API, which serves roles and users on Airflow 3. Manage them through a provider configured with base_endpoint and oauth2_token."
	}
	return cfg, nil
}

func (t *mwaaTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	path, ok := strings.CutPrefix(req.URL.EscapedPath(), t.basePath+"/")
	if !ok {
		return nil, fmt.Errorf("MWAA InvokeRestApi only serves the Airflow REST API under %s, not %s", t.basePath, req.URL.Path)
	}

	input := &mwaa.InvokeRestApiInput{
		Name:   aws.String(t.environmentName),
		Method: types.RestApiMethod(req.Method),
		Path:   aws.String("/" + path),
	}
	if query := req.URL.Query(); len(query) > 0 {
		input.QueryParameters = document.NewLazyDocument(map[string][]string(query))
	}
	if req.Body != nil {
		body, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil {
			return nil, err
		}
		if len(bytes.TrimSpace(body)) > 0 {
			decoder := json.NewDecoder(bytes.NewReader(body))
			decoder.UseNumber()
			var value any
			if err := decoder.Decode(&value); err != nil {
				return nil, fmt.Errorf("MWAA InvokeRestApi takes a JSON request body: %w", err)
			}
			input.Body = document.NewLazyDocument(smithyNumbers(value))
		}
	}

	var (
		status   *int32
		response document.Interface
	)
	out, err := t.api.InvokeRestApi(req.Context(), input)
	var clientErr *types.RestApiClientException
	var serverErr *types.RestApiServerException
	switch {
	case err == nil:
		status, response = out.RestApiStatusCode, out.RestApiResponse
	case errors.As(err, &clientErr):
		status, response = clientErr.RestApiStatusCode, clientErr.RestApiResponse
	case errors.As(err, &serverErr):
		status, response = serverErr.RestApiStatusCode, serverErr.RestApiResponse
	default:
		return nil, err
	}
	if status == nil {
		return nil, errors.New("MWAA InvokeRestApi returned no Airflow status code")
	}

	var body []byte
	if response != nil {
		if body, err = response.MarshalSmithyDocument(); err != nil {
			return nil, err
		}
	}
	code := int(*status)
	// InvokeRestApi returns the Airflow body as a JSON document and no Airflow
	// response headers. The generated client picks its decoder from
	// Content-Type, so every response is labelled JSON. An endpoint that
	// returns another media type needs its own handling here.
	return &http.Response{
		Status:        fmt.Sprintf("%d %s", code, http.StatusText(code)),
		StatusCode:    code,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}, nil
}

// smithyNumbers turns the json.Number values of a decoded body into document
// numbers, which the document encoder writes as JSON numbers; it writes a
// json.Number as a string.
func smithyNumbers(v any) any {
	switch v := v.(type) {
	case json.Number:
		return smithydocument.Number(v)
	case map[string]any:
		for k, e := range v {
			v[k] = smithyNumbers(e)
		}
	case []any:
		for i, e := range v {
			v[i] = smithyNumbers(e)
		}
	}
	return v
}
