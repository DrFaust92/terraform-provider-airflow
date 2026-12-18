package fwprovider

import (
	"regexp"
	"testing"

	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/tfversion"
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

// On Airflow 3 the role and user resources fail at plan time in MWAA mode;
// on Airflow 2 the auth manager API is the core API and they plan.
func TestProvider_mwaaAuthManager(t *testing.T) {
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/config")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/credentials")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AIRFLOW_BASE_ENDPOINT", "")

	config := func(basePath, resource string) string {
		return `
provider "airflow" {
  mwaa_environment_name = "env"
  mwaa_region           = "eu-west-1"
  base_path             = "` + basePath + `"
}
` + resource
	}
	resources := map[string]string{
		"role": `
resource "airflow_role" "r" {
  name = "r"
  action {
    action   = "can_read"
    resource = "Website"
  }
}
`,
		"user": `
resource "airflow_user" "u" {
  username   = "u"
  email      = "u@example.com"
  first_name = "u"
  last_name  = "u"
  password   = "secret"
  roles      = ["Viewer"]
}
`,
		"user roles": `
resource "airflow_user_roles" "u" {
  username = "u"
  roles    = ["Viewer"]
}
`,
	}
	for name, resourceConfig := range resources {
		t.Run(name+" on Airflow 3", func(t *testing.T) {
			resource.UnitTest(t, resource.TestCase{
				ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
				Steps: []resource.TestStep{{
					Config:      config("/api/v2", resourceConfig),
					ExpectError: regexp.MustCompile(`Auth manager API not reachable`),
				}},
			})
		})
	}
	for _, listType := range []string{"airflow_role", "airflow_user"} {
		t.Run(listType+" list on Airflow 3", func(t *testing.T) {
			resource.UnitTest(t, resource.TestCase{
				TerraformVersionChecks: []tfversion.TerraformVersionCheck{
					tfversion.SkipBelow(tfversion.Version1_14_0),
				},
				ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
				Steps: []resource.TestStep{{
					Query:       true,
					Config:      config("/api/v2", `list "`+listType+`" "l" { provider = airflow }`),
					ExpectError: regexp.MustCompile(`Auth manager API not reachable`),
				}},
			})
		})
	}
	t.Run("role on Airflow 2", func(t *testing.T) {
		resource.UnitTest(t, resource.TestCase{
			ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
			Steps: []resource.TestStep{{
				Config:             config("/api/v1", resources["role"]),
				PlanOnly:           true,
				ExpectNonEmptyPlan: true,
			}},
		})
	})
}
