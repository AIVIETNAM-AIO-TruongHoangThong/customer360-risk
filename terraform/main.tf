# ------------------------------------------------------------------------------
# Auto-generated cryptographically strong secrets when not explicitly supplied
# ------------------------------------------------------------------------------
resource "random_password" "postgres" {
  length  = 24
  special = false
}

resource "random_password" "etl_writer" {
  length  = 24
  special = false
}

resource "random_password" "dbt_runner" {
  length  = 24
  special = false
}

resource "random_password" "bi_readonly" {
  length  = 24
  special = false
}

resource "random_bytes" "airflow_fernet_key" {
  length = 32
}

resource "random_password" "airflow_webserver_secret" {
  length  = 32
  special = false
}

locals {
  # Convert standard base64 to URL-safe base64 required by cryptography.fernet.Fernet
  generated_fernet_key = replace(
    replace(random_bytes.airflow_fernet_key.base64, "+", "-"),
    "/",
    "_"
  )

  compose_env = {
    POSTGRES_DB                  = var.postgres_db
    POSTGRES_USER                = var.postgres_user
    POSTGRES_PASSWORD            = coalesce(var.postgres_password, random_password.postgres.result)
    ETL_WRITER_USER              = "etl_writer"
    ETL_WRITER_PASSWORD          = coalesce(var.etl_writer_password, random_password.etl_writer.result)
    DBT_RUNNER_USER              = "dbt_runner"
    DBT_RUNNER_PASSWORD          = coalesce(var.dbt_runner_password, random_password.dbt_runner.result)
    BI_READONLY_USER             = "bi_readonly"
    BI_READONLY_PASSWORD         = coalesce(var.bi_readonly_password, random_password.bi_readonly.result)
    AIRFLOW_FERNET_KEY           = coalesce(var.airflow_fernet_key, local.generated_fernet_key)
    AIRFLOW_WEBSERVER_SECRET_KEY = coalesce(var.airflow_webserver_secret_key, random_password.airflow_webserver_secret.result)
    SPARK_WORKER_MEMORY          = var.spark_worker_memory
    SPARK_WORKER_CORES           = var.spark_worker_cores
    MB_DB_DBNAME                 = "metabase_meta"
    LOG_FORMAT                   = "json"
    LOG_LEVEL                    = "INFO"
  }
}

# ------------------------------------------------------------------------------
# Dokploy Project & Compose Stack
# ------------------------------------------------------------------------------
resource "dokploy_project" "this" {
  name        = var.project_name
  description = var.project_description
}

resource "dokploy_compose" "stack" {
  name                      = "${var.project_name}-stack"
  description               = var.project_description
  environment_id            = dokploy_project.this.default_environment_id
  server_id                 = var.server_id
  compose_type              = var.compose_type
  compose_path              = var.compose_path
  create_env_file           = true
  auto_deploy               = var.git_auto_deploy
  deploy_on_change          = false # Managed explicitly by dokploy_deployment after domains are attached
  delete_volumes_on_destroy = var.delete_volumes_on_destroy

  git {
    url        = var.git_repository_url
    branch     = var.git_branch
    ssh_key_id = var.git_ssh_key_id
  }

  env = local.compose_env
}

# ------------------------------------------------------------------------------
# Conditional Traefik Domains (Docker Compose routes via internal container ports)
# ------------------------------------------------------------------------------
resource "dokploy_domain" "airflow" {
  count                = var.airflow_domain != "" ? 1 : 0
  compose_id           = dokploy_compose.stack.id
  service_name         = "airflow-webserver"
  host                 = var.airflow_domain
  port                 = 8080
  https                = var.https_enabled
  certificate_type     = var.https_enabled ? var.certificate_type : "none"
  custom_cert_resolver = var.certificate_type == "custom" ? var.custom_cert_resolver : null
  enabled              = true
}

resource "dokploy_domain" "metabase" {
  count                = var.metabase_domain != "" ? 1 : 0
  compose_id           = dokploy_compose.stack.id
  service_name         = "metabase"
  host                 = var.metabase_domain
  port                 = 3000
  https                = var.https_enabled
  certificate_type     = var.https_enabled ? var.certificate_type : "none"
  custom_cert_resolver = var.certificate_type == "custom" ? var.custom_cert_resolver : null
  enabled              = true
}

# ------------------------------------------------------------------------------
# Triggered Deployment (Dokploy requires redeploy to apply Compose Traefik labels)
# ------------------------------------------------------------------------------
resource "dokploy_deployment" "stack_deploy" {
  count      = var.trigger_deploy ? 1 : 0
  compose_id = dokploy_compose.stack.id
  timeout    = var.deploy_timeout

  triggers = {
    git_branch      = var.git_branch
    compose_path    = var.compose_path
    env_hash        = sha256(jsonencode(local.compose_env))
    airflow_domain  = var.airflow_domain
    metabase_domain = var.metabase_domain
    https_enabled   = tostring(var.https_enabled)
    cert_type       = var.certificate_type
  }

  depends_on = [
    dokploy_domain.airflow,
    dokploy_domain.metabase,
  ]
}
