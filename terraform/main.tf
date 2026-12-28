resource "random_bytes" "airflow_fernet_key" {
  length = 32
}

locals {
  generated_fernet_key = replace(
    replace(random_bytes.airflow_fernet_key.base64, "+", "-"),
    "/",
    "_"
  )

  compose_env = merge(
    {
      AIRFLOW__CORE__FERNET_KEY  = coalesce(var.airflow_fernet_key, local.generated_fernet_key)
      SEATUNNEL_IMAGE            = var.seatunnel_image
      CUSTOMER360_DATA_VOLUME    = var.customer360_data_volume
      CUSTOMER360_DOCKER_NETWORK = var.customer360_docker_network
    },
    var.host_project_dir != "" ? { HOST_PROJECT_DIR = var.host_project_dir } : {}
  )
}

# ------------------------------------------------------------------------------
# Dokploy Project & Apache SeaTunnel Compose Stack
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
