variable "hcloud_token" {
  description = "Hetzner Cloud API token (least privilege project-scoped)"
  type        = string
  sensitive   = true
}

variable "cloudflare_api_token" {
  description = "Cloudflare API token with R2, Tunnel, and DNS Zone edit permissions"
  type        = string
  sensitive   = true
}

variable "cloudflare_account_id" {
  description = "Cloudflare Account ID owning R2 lakehouse bucket and Zero Trust Tunnel"
  type        = string
}

variable "cloudflare_zone_id" {
  description = "Cloudflare DNS Zone ID for public dashboard & read-only API hostname"
  type        = string
}

variable "domain_name" {
  description = "Root domain managed in Cloudflare DNS"
  type        = string
  default     = "example.com"
}

variable "server_type" {
  description = "Hetzner server SKU (CPX31: 4 AMD vCPU, 8 GB RAM, 160 GB NVMe ~16.50 EUR/mo incl. IPv4)"
  type        = string
  default     = "cpx31"

  validation {
    condition     = contains(["cx22", "cx32", "cpx21", "cpx31"], var.server_type)
    error_message = "Server SKU must stay within the <= 35 EUR/month FinOps guardrail (cx22, cx32, cpx21, or cpx31)."
  }
}

variable "location" {
  description = "Hetzner EU datacenter location (GDPR compliant: fsn1 Falkenstein, nbg1 Nuremberg, hel1 Helsinki)"
  type        = string
  default     = "fsn1"
}

variable "ssh_public_key" {
  description = "Ed25519 SSH public key for admin provisioning"
  type        = string
}

variable "admin_ssh_cidrs" {
  description = "Explicit admin CIDRs allowed to reach TCP/22 (never 0.0.0.0/0 in production)"
  type        = list(string)
}

variable "r2_bucket_name" {
  description = "Cloudflare R2 bucket storing Apache Iceberg Bronze & Silver Parquet/metadata"
  type        = string
  default     = "rodalies-pulse-lakehouse"
}

variable "monthly_budget_cap_eur" {
  description = "Hard monthly infrastructure cost ceiling in EUR"
  type        = number
  default     = 35.0
}
