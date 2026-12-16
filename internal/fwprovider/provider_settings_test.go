package fwprovider

import (
	"regexp"
	"testing"

	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
)

// Invalid TLS and timeout settings fail before the provider connects.
func TestProvider_invalidSettings(t *testing.T) {
	cases := map[string]struct {
		settings string
		want     string
	}{
		"client key without certificate": {`client_key = "key"`, `client_certificate`},
		"ca_certificate is a path":       {`ca_certificate = "/etc/ssl/ca.pem"`, `Invalid PEM certificate`},
		"timeout format":                 {`timeout = "soon"`, `Invalid duration`},
		"timeout not positive":           {`timeout = "0s"`, `Invalid duration`},
		"mwaa with base_endpoint":        {`mwaa_environment_name = "env"`, `Invalid Attribute Combination`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resource.UnitTest(t, resource.TestCase{
				ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
				Steps: []resource.TestStep{
					{
						Config: `
provider "airflow" {
  base_endpoint = "http://127.0.0.1:1"
  ` + tc.settings + `
}

data "airflow_variable" "v" {
  key = "x"
}
`,
						ExpectError: regexp.MustCompile(tc.want),
					},
				},
			})
		})
	}
}

// MWAA settings resolve with their environment variables; without AWS
// credentials a valid configuration stops at the first AWS call.
func TestProvider_mwaaSettings(t *testing.T) {
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/config")
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/credentials")
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_ROLE_ARN", "")

	cases := map[string]struct {
		env      map[string]string
		settings string
		want     string
	}{
		"both from the environment":                    {map[string]string{"AIRFLOW_BASE_ENDPOINT": "http://127.0.0.1:1", "AIRFLOW_MWAA_ENVIRONMENT_NAME": "env"}, `mwaa_region = "eu-west-1"`, `Conflicting Airflow API endpoints`},
		"environment name in the configuration":        {map[string]string{"AIRFLOW_BASE_ENDPOINT": "http://127.0.0.1:1"}, `mwaa_environment_name = "env"` + "\n" + `mwaa_region = "eu-west-1"`, `credentials`},
		"endpoint in the configuration":                {map[string]string{"AIRFLOW_MWAA_ENVIRONMENT_NAME": "env"}, `base_endpoint = "http://127.0.0.1:1"`, `connection refused`},
		"no region":                                    {map[string]string{"AIRFLOW_MWAA_ENVIRONMENT_NAME": "env"}, ``, `no AWS region`},
		"region with environment from the environment": {map[string]string{"AIRFLOW_MWAA_ENVIRONMENT_NAME": "env"}, `mwaa_region = "eu-west-1"`, `credentials`},
		"region without environment":                   {nil, `base_endpoint = "http://127.0.0.1:1"` + "\n" + `mwaa_region = "eu-west-1"`, `mwaa_region needs\s+mwaa_environment_name`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AIRFLOW_BASE_ENDPOINT", "")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			resource.UnitTest(t, resource.TestCase{
				ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
				Steps: []resource.TestStep{
					{
						Config: `
provider "airflow" {
  ` + tc.settings + `
}

data "airflow_variable" "v" {
  key = "x"
}
`,
						ExpectError: regexp.MustCompile(tc.want),
					},
				},
			})
		})
	}
}
