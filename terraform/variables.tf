variable "project_name" {
  description = "Dokploy project name."
  type        = string
  default     = "customer360-risk"
}

variable "project_description" {
  description = "Human-readable description for the Dokploy project."
  type        = string
  default     = "Well-Architected Customer 360 & Risk Scoring ELT Pipeline (Spark + Airflow + dbt + PostgreSQL + Metabase)"
}

variable "git_repository_url" {
  description = "Git repository URL containing the production Docker Compose stack."
  type        = string
  default     = "https://github.com/AIVIETNAM-AIO-TruongHoangThong/customer360-risk.git"
}

variable "git_branch" {
  description = "Git branch to deploy."
  type        = string
  default     = "main"
}

variable "git_ssh_key_id" {
  description = "Optional Dokploy SSH key ID when deploying from a private Git repository."
  type        = string
  default     = null
}

variable "compose_path" {
  description = "Relative path to the production Docker Compose file inside the repository."
  type        = string
  default     = "./docker-compose.yml"
}

variable "compose_type" {
  description = "Dokploy compose engine type ('docker-compose' or 'stack')."
  type        = string
  default     = "docker-compose"

  validation {
    condition     = contains(["docker-compose", "stack"], var.compose_type)
    error_message = "compose_type must be either 'docker-compose' or 'stack'."
  }
}

variable "server_id" {
  description = "Optional Dokploy remote server ID (null deploys on the primary Dokploy host)."
  type        = string
  default     = null
}

variable "airflow_domain" {
  description = "Optional hostname routed via Traefik to airflow-webserver (port 8080). Leave empty to skip domain creation."
  type        = string
  default     = ""
}

variable "metabase_domain" {
  description = "Optional hostname routed via Traefik to metabase (port 3000). Leave empty to skip domain creation."
  type        = string
  default     = ""
}

variable "https_enabled" {
  description = "Enable HTTPS via Traefik. Set to false when using free *.sslip.io HTTP-only domains."
  type        = bool
  default     = true
}

variable "certificate_type" {
  description = "TLS certificate strategy: 'letsencrypt', 'none' (required for sslip.io), or 'custom'."
  type        = string
  default     = "letsencrypt"

  validation {
    condition     = contains(["letsencrypt", "none", "custom"], var.certificate_type)
    error_message = "certificate_type must be one of: letsencrypt, none, custom."
  }
}

variable "custom_cert_resolver" {
  description = "Traefik certificate resolver name when certificate_type = 'custom'."
  type        = string
  default     = null
}

variable "postgres_db" {
  description = "Primary Data Warehouse PostgreSQL database name."
  type        = string
  default     = "customer360_dw"
}

variable "postgres_user" {
  description = "PostgreSQL superuser name (used for DB/role initialization only)."
  type        = string
  default     = "postgres"
}

variable "postgres_password" {
  description = "PostgreSQL superuser password. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "etl_writer_password" {
  description = "Password for least-privilege etl_writer role. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "dbt_runner_password" {
  description = "Password for least-privilege dbt_runner role. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "bi_readonly_password" {
  description = "Password for least-privilege bi_readonly role. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "airflow_fernet_key" {
  description = "URL-safe base64 32-byte Airflow Fernet key. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "airflow_webserver_secret_key" {
  description = "Airflow webserver session secret key. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "spark_worker_memory" {
  description = "Spark worker memory allocation."
  type        = string
  default     = "2G"
}

variable "spark_worker_cores" {
  description = "Spark worker CPU core allocation."
  type        = string
  default     = "1"
}

variable "delete_volumes_on_destroy" {
  description = "Keep false in production to protect PostgreSQL and Metabase persistent volumes."
  type        = bool
  default     = false
}

variable "git_auto_deploy" {
  description = "Enable webhook-based auto-deploy on Git pushes in Dokploy."
  type        = bool
  default     = false
}

variable "trigger_deploy" {
  description = "Automatically trigger a Dokploy compose deployment when env or domains change."
  type        = bool
  default     = true
}

variable "deploy_timeout" {
  description = "Maximum duration to wait for compose deployment completion."
  type        = string
  default     = "10m"
}
