output "server_ipv4" {
  description = "Hetzner CPX31 public IPv4 (SSH restricted via firewall)"
  value       = hcloud_server.lakehouse_node.ipv4_address
}

output "r2_s3_endpoint" {
  description = "Cloudflare R2 S3-compatible endpoint for Apache Iceberg & Flink"
  value       = "https://${var.cloudflare_account_id}.r2.cloudflarestorage.com"
}

output "public_dashboard_url" {
  description = "Public Evidence.dev analytics URL served through Cloudflare Zero Trust Tunnel"
  value       = "https://rodalies.${var.domain_name}"
}

output "public_api_url" {
  description = "Public read-only FastAPI status & Iceberg time-travel endpoint"
  value       = "https://api-rodalies.${var.domain_name}"
}
