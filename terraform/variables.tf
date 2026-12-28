variable "project_name" {
  description = "Dokploy project name for the Apache SeaTunnel architecture variant."
  type        = string
  default     = "customer360-risk-seatunnel"
}

variable "project_description" {
  description = "Human-readable description for the Dokploy project."
  type        = string
  default     = "Customer 360 & Risk Scoring ELT Pipeline (Apache SeaTunnel 3.1.0 + Airflow + dbt + PostgreSQL + Metabase)"
}

variable "git_repository_url" {
  description = "Git repository URL containing the SeaTunnel Docker Compose stack."
  type        = string
  default     = "https://github.com/AIVIETNAM-AIO-TruongHoangThong/customer360-risk.git"
}

variable "git_branch" {
  description = "Git branch to deploy."
  type        = string
  default     = "seatunnel-architecture"
}

variable "git_ssh_key_id" {
  description = "Optional Dokploy SSH key ID when deploying from a private Git repository."
  type        = string
  default     = null
}

variable "compose_path" {
  description = "Relative path to the Docker Compose file inside the repository."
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

variable "seatunnel_image" {
  description = "Apache SeaTunnel 3.1.0 image tag used by Airflow DockerOperator."
  type        = string
  default     = "customer360-seatunnel:3.1.0"
}

variable "customer360_data_volume" {
  description = "Shared named Docker volume for Airflow data generation and SeaTunnel ingestion."
  type        = string
  default     = "customer360_data"
}

variable "customer360_docker_network" {
  description = "Shared Docker network name for Postgres, Airflow, SeaTunnel, and dbt containers."
  type        = string
  default     = "customer360-network"
}

variable "host_project_dir" {
  description = "Host directory path where Dokploy clones this compose repo (used by DockerOperator to mount dbt/)."
  type        = string
  default     = ""
}

variable "airflow_fernet_key" {
  description = "URL-safe base64 32-byte Airflow Fernet key. Auto-generated securely if left null."
  type        = string
  default     = null
  sensitive   = true
}

variable "delete_volumes_on_destroy" {
  description = "Keep false in production to protect PostgreSQL, data, and Metabase persistent volumes."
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
