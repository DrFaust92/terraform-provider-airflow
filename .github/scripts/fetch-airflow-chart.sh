#!/usr/bin/env bash
# Download the Apache Airflow Helm chart VERSION into DEST (default: .) and
# print the path of the .tgz.
#
# Tries the OCI mirror first (filled by .github/workflows/mirror-airflow-chart.yml),
# then the Apache repository with retries: older chart versions are only
# served from archive.apache.org, which often refuses connections from CI.
set -euo pipefail

version=${1:?usage: fetch-airflow-chart.sh VERSION [DEST]}
dest=${2:-.}
owner=$(tr "[:upper:]" "[:lower:]" <<<"${GITHUB_REPOSITORY_OWNER:-}")
mirror=${AIRFLOW_CHART_MIRROR:-oci://ghcr.io/$owner/charts/airflow}
chart="$dest/airflow-$version.tgz"

if helm pull "$mirror" --version "$version" --destination "$dest" >&2 && [[ -f $chart ]]; then
  echo "Fetched Airflow chart $version from $mirror" >&2
  echo "$chart"
  exit 0
fi
echo "Airflow chart $version not available from $mirror; using https://airflow.apache.org" >&2

for attempt in 1 2 3 4 5; do
  if helm pull airflow --repo https://airflow.apache.org --version "$version" --destination "$dest" >&2; then
    echo "$chart"
    exit 0
  fi
  echo "Attempt $attempt to fetch Airflow chart $version failed" >&2
  sleep $((attempt * 10))
done
echo "Could not fetch Airflow chart $version" >&2
exit 1
