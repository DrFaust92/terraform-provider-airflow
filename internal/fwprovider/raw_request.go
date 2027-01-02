package fwprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/apache/airflow-client-go/airflow"
)

// isAPIV2 reports whether the client targets the Airflow 3 REST API (/api/v2).
func isAPIV2(api *airflow.APIClient) bool {
	servers := api.GetConfig().Servers
	return len(servers) > 0 && strings.HasSuffix(strings.TrimSuffix(servers[0].URL, "/"), "/api/v2")
}

// sendJSON sends body to path and decodes the answer into out. The generated
// client follows the Airflow 2 API, so fields that Airflow 3 added are sent and
// read here, with the same client and credentials.
func sendJSON(ctx context.Context, api *airflow.APIClient, method, path string, body, out any) (*http.Response, error) {
	cfg := api.GetConfig()
	base, err := cfg.ServerURLWithContext(ctx, "")
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(base + path)
	if err != nil {
		return nil, err
	}
	u.Scheme, u.Host = cfg.Scheme, cfg.Host

	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", cfg.UserAgent)
	if auth, ok := ctx.Value(airflow.ContextBasicAuth).(airflow.BasicAuth); ok {
		req.SetBasicAuth(auth.UserName, auth.Password)
	}
	if token, ok := ctx.Value(airflow.ContextAccessToken).(string); ok {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range cfg.DefaultHeader {
		req.Header.Set(k, v)
	}

	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp, err
	}
	if resp.StatusCode >= 300 {
		detail := problemDetail(data)
		if detail == "" {
			detail = resp.Status
		}
		return resp, errors.New(detail)
	}
	return resp, json.Unmarshal(data, out)
}

// decodeExtra reads fields the generated client doesn't know from a response it
// has already decoded; it leaves the body readable.
func decodeExtra(resp *http.Response, out any) error {
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	return json.Unmarshal(data, out)
}
