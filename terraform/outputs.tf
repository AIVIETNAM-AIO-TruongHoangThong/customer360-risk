output "project_id" {
  description = "Dokploy project ID."
  value       = dokploy_project.this.id
}

output "environment_id" {
  description = "Dokploy default environment ID."
  value       = dokploy_project.this.default_environment_id
}

output "compose_id" {
  description = "Dokploy Docker Compose stack ID."
  value       = dokploy_compose.stack.id
}

output "airflow_url" {
  description = "Public Airflow UI URL (if airflow_domain was configured)."
  value = (
    var.airflow_domain != ""
    ? "${var.https_enabled ? "https" : "http"}://${var.airflow_domain}"
    : null
  )
}

output "metabase_url" {
  description = "Public Metabase BI URL (if metabase_domain was configured)."
  value = (
    var.metabase_domain != ""
    ? "${var.https_enabled ? "https" : "http"}://${var.metabase_domain}"
    : null
  )
}
