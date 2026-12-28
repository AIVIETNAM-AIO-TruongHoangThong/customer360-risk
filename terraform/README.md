# Terraform IaC — Customer 360 Apache SeaTunnel 3.1.0 Stack (Dokploy)

Declarative Terraform configuration using the official [`dokploy/dokploy`](https://docs.dokploy.com/docs/core/terraform) provider to provision the `seatunnel-architecture` branch (`Apache SeaTunnel 3.1.0 + Airflow DockerOperator + dbt + PostgreSQL + Metabase`).

## Quick Start

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars (optional domains, host_project_dir)

export DOKPLOY_URL="https://your-dokploy-host.com"
export DOKPLOY_API_KEY="your-dokploy-api-key"

terraform init
terraform plan
terraform apply
```

## SeaTunnel `DockerOperator` Notes on Dokploy
1. **Build the custom SeaTunnel 3.1.0 image once on your Dokploy host** (includes `connector-file-local`, `connector-jdbc`, and `postgresql-42.7.4.jar`):
   ```bash
   docker compose --profile build-only build seatunnel
   ```
   *(Or push `customer360-seatunnel:3.1.0` to GHCR and set `seatunnel_image = "ghcr.io/<user>/customer360-seatunnel:3.1.0"` in `terraform.tfvars`.)*
2. **Domain routing**:
   - **Custom domain (HTTPS)**: set `https_enabled = true`, `certificate_type = "letsencrypt"`.
   - **Free `sslip.io` domain (HTTP only)**: set `https_enabled = false`, `certificate_type = "none"`.
3. **dbt bind mount**: set `host_project_dir` to the host path where Dokploy clones this compose repository so Airflow's `DockerOperator` can bind-mount `./dbt`.
