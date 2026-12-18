# Terraform Provider Airflow

==========================

[![terraformregistry](https://img.shields.io/badge/terraform-registry-blueviolet)](https://registry.terraform.io/providers/drfaust92/airflow)
![build](https://github.com/drfaust92/terraform-provider-airflow/workflows/build/badge.svg)
![GitHub go.mod Go version (subdirectory of monorepo)](https://img.shields.io/github/go-mod/go-version/drfaust92/terraform-provider-airflow)

The Airflow provider is used to interact with the Airflow. The
provider needs to be configured with the proper credentials before it can be
used.

## Example Usage

```hcl
provider "airflow" {
  base_endpoint = "airflow.net"
  oauth2_token  = "token"
}

resource "airflow_variable" "default" {
  key   = "foo"
  value = "bar"
}
```

## Authentication

### Google Composer 1 Example (OAUTH2 identity token)

```terraform
data "http" "client_id" {
  url = "composer-url"
}

resource "google_service_account" "example" {
  account_id = "example"
}

data "google_service_account_access_token" "impersonated" {
  target_service_account = google_service_account.example.email
  delegates              = []
  scopes                 = ["userinfo-email", "cloud-platform"]
  lifetime               = "300s"
}

provider "google" {
  alias        = "impersonated"
  access_token = data.google_service_account_access_token.impersonated.access_token
}

data "google_service_account_id_token" "oidc" {
  provider               = google.impersonated
  target_service_account = google_service_account.example.email
  delegates              = []
  include_email          = true
  target_audience        = regex("[A-Za-z0-9-]*\\.apps\\.googleusercontent\\.com", data.http.client_id.response_body)
}

provider "airflow" {
  base_endpoint = data.http.client_id.url
  oauth2_token  = data.google_service_account_id_token.oidc.id_token
}
```

### Google Composer 2 Example (OAUTH2 access token)

Composer 2 changes how the API is accessed by the provider, you can just use the composer airflow web UI endpoint, and you can use a standard access token.

#### With service account impersionation

```terraform
resource "google_service_account" "example" {
  account_id = "example"
}

data "google_service_account_access_token" "impersonated" {
  target_service_account = google_service_account.example.email
  delegates              = []
  scopes                 = ["userinfo-email", "cloud-platform"]
  lifetime               = "300s"
}

provider "google" {
  alias        = "impersonated"
  access_token = data.google_service_account_access_token.impersonated.access_token
}

data "google_client_config" "airflow" {
  provider = google.impersonated
}

provider "airflow" {
  base_endpoint = composer-url
  oauth2_token  = data.google_client_config.airflow.access_token
}

```

#### Using the default provider & service account

```terraform
data "google_client_config" "airflow" {
  provider = google
}

provider "airflow" {
  base_endpoint = composer-url
  oauth2_token  = data.google_client_config.airflow.access_token
}
```

### AWS MWAA (Managed Workflows for Apache Airflow)

Set `mwaa_environment_name` and the provider sends every API call through the MWAA [`InvokeRestApi`](https://docs.aws.amazon.com/mwaa/latest/API/API_InvokeRestApi.html) action. AWS signs each call with credentials from the default chain (environment variables, shared config, SSO, or an instance or task role). No `base_endpoint`, token or login is needed, and it works with private web servers.

MWAA mode has only been tested on Airflow 3.

```terraform
provider "airflow" {
  mwaa_environment_name = "my-mwaa-environment"
  mwaa_region           = "us-east-1" # optional, defaults to the AWS region of the default chain
  base_path             = "/api/v2"   # Airflow 3; leave it out for Airflow 2
}
```

The AWS identity needs `airflow:InvokeRestApi` on `arn:aws:airflow:REGION:ACCOUNT_ID:role/ENVIRONMENT_NAME/AIRFLOW_ROLE`, where `AIRFLOW_ROLE` is the Airflow role the calls run as, such as `Op` or `Admin`. See the [AWS documentation](https://docs.aws.amazon.com/mwaa/latest/userguide/access-mwaa-apache-airflow-rest-api.html).

`InvokeRestApi` only reaches the Airflow REST API under `base_path`. On Airflow 3 roles and users are served by the auth manager API, so `airflow_role`, `airflow_user` and `airflow_user_roles` do not work with `mwaa_environment_name` and fail at plan time. Manage them through a second, [aliased](https://developer.hashicorp.com/terraform/language/providers/configuration#alias-multiple-provider-configurations) provider with `base_endpoint` and `oauth2_token`, as below.

#### Roles and users on MWAA with Airflow 3

`aws mwaa create-web-login-token` returns a login token that expires after 60 seconds. Airflow does not accept it as an API token: POST it to `/pluginsv2/aws_mwaa/login`, which sets a `_token` cookie with a JWT valid for 12 hours. The example below does this in an `external` data source. It needs `bash`, the AWS CLI, `curl` and `jq` where Terraform runs, and the AWS identity needs `airflow:CreateWebLoginToken`. The JWT is stored in the Terraform state, like every data source result.

```terraform
data "external" "mwaa_token" {
  program = ["bash", "-c", <<-EOT
    set -euo pipefail
    read -r host web_token < <(
      aws mwaa create-web-login-token --name my-mwaa-environment --region us-east-1 \
        --query '[WebServerHostname, WebToken]' --output text
    )
    token=$(
      curl -sS --fail -o /dev/null -c - --data-urlencode "token=$web_token" \
        "https://$host/pluginsv2/aws_mwaa/login" | awk '$6 == "_token" { print $7 }'
    )
    jq -n --arg host "$host" --arg token "$token" '{host: $host, token: $token}'
  EOT
  ]
}

provider "airflow" {
  alias         = "token"
  base_endpoint = "https://${data.external.mwaa_token.result.host}"
  oauth2_token  = data.external.mwaa_token.result.token
  base_path     = "/api/v2"
}

resource "airflow_role" "example" {
  provider = airflow.token
  name     = "example"
  action {
    action   = "can_read"
    resource = "Website"
  }
}
```

### Airflow V3 (API v2)

In Airflow v3 (API v2) you cannot use basic auth directly anymore, you have to use OAUTH2 identity token. it can be generated via a user/password for a temporary jwt via:

```bash
curl -X POST https://airflow-server.net/auth/token \
  -H "Content-Type: application/json" \
  -d '{
    "username": "user",
    "password": "password"
  }'
```

## Argument Reference

- `base_endpoint` - (Required unless `mwaa_environment_name` is set) The Airflow API endpoint.
- `oauth2_token` - (Optional) An OAUTH2 identity token used to authenticate against an Airflow server. **Conflicts with username and password**
- `username` - (Optional) The username to use for API basic authentication. **Conflicts with oauth2_token**
- `password` - (Optional) The password to use for API basic authentication. **Conflicts with oauth2_token**
- `disable_ssl_verification` - (Optional) Disable SSL verification. Default is `false`
- `base_path` - (Optional) Base path for the Airflow API. Default is `/api/v1`. pass `/api/v2` for Airflow v3 (API v2).
- `mwaa_environment_name` - (Optional) Name of an AWS MWAA environment to call through `InvokeRestApi` with AWS credentials. **Conflicts with base_endpoint, oauth2_token, username, password, session_cookie, ca_certificate, client_certificate, client_key and auth_manager_base_path**
- `mwaa_region` - (Optional) AWS region of the MWAA environment. Defaults to the AWS region of the default chain.

## Running Acceptence Tests

### Setting Up Local Environment

- See [Official docs](https://airflow.apache.org/docs/apache-airflow/stable/start/docker.html) and run `docker-compose up` spin up a local airflow cluster.
- `export AIRFLOW_BASE_ENDPOINT=http://localhost:8080`
- `export AIRFLOW_API_PASSWORD=airflow`
- `export AIRFLOW_API_USERNAME=airflow`

### Running Tests

Run `make testacc`
