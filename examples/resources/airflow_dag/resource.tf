resource "airflow_dag" "example" {
  dag_id    = "example"
  is_paused = false
}

# Let unfinished runs finish before the DAG pauses (Airflow 3.4 and later).
resource "airflow_dag" "drained" {
  dag_id    = "drained"
  is_paused = true
  drain     = true
}
