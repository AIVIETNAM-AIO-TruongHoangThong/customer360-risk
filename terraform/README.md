# Terraform IaC — Customer 360 & Risk Scoring Stack (Dokploy)

Declarative Terraform configuration using the official [`dokploy/dokploy`](https://docs.dokploy.com/docs/core/terraform) provider to provision the `customer360-risk` project, Compose stack (`./docker-compose.yml`), environment secrets, Traefik domains (`airflow-webserver` & `metabase`), and automated redeploy triggers.

## Prerequisites

1. Terraform `>= 1.6.0` (or OpenTofu)
2. A running Dokploy instance and API key (**Dokploy Settings → Profile → API Keys**)

## Quick Start

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars (e.g., set airflow_domain / metabase_domain)

export DOKPLOY_URL="https://your-dokploy-host.com"
export DOKPLOY_API_KEY="your-dokploy-api-key"

terraform init
terraform plan
terraform apply
```

### Domain Notes (Custom Domain vs Free `sslip.io`)
- **Custom Domain (HTTPS)**: Point DNS `A` records to your server IP, set `https_enabled = true`, `certificate_type = "letsencrypt"`.
- **Free `sslip.io` Domain (HTTP only)**: Set `https_enabled = false`, `certificate_type = "none"`.
- Because Docker Compose domains are applied via Traefik Docker labels, `dokploy_deployment.stack_deploy` automatically triggers a Compose redeploy whenever domains or environment variables change.

### Importing Existing Dokploy Resources
If you already created this stack manually in Dokploy, import it cleanly instead of recreating:
```bash
terraform import dokploy_project.this <project-id>
terraform import dokploy_compose.stack <compose-id>
```
