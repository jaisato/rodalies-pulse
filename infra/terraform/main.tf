locals {
  common_labels = {
    project     = "rodalies-pulse"
    environment = "production"
    managed_by  = "terraform"
    cost_cap    = "35-eur"
  }
}

resource "random_id" "tunnel_secret" {
  byte_length = 32
}

resource "hcloud_ssh_key" "admin" {
  name       = "rodalies-pulse-admin"
  public_key = var.ssh_public_key
  labels     = local.common_labels
}

# Zero inbound public HTTP/HTTPS ports: public traffic enters exclusively via Cloudflare Tunnel.
resource "hcloud_firewall" "edge_lockdown" {
  name   = "rodalies-pulse-lockdown"
  labels = local.common_labels

  rule {
    direction   = "in"
    protocol    = "tcp"
    port        = "22"
    source_ips  = var.admin_ssh_cidrs
    description = "Restricted SSH administration"
  }

  rule {
    direction   = "in"
    protocol    = "icmp"
    source_ips  = ["0.0.0.0/0", "::/0"]
    description = "ICMP reachability diagnostics"
  }
}

resource "hcloud_server" "lakehouse_node" {
  name        = "rodalies-pulse-01"
  server_type = var.server_type
  image       = "ubuntu-24.04"
  location    = var.location
  ssh_keys    = [hcloud_ssh_key.admin.id]
  firewall_ids = [
    hcloud_firewall.edge_lockdown.id,
  ]
  labels = local.common_labels

  public_net {
    ipv4_enabled = true
    ipv6_enabled = true
  }

  user_data = <<-CLOUDINIT
    #cloud-config
    package_update: true
    packages:
      - ca-certificates
      - curl
      - docker.io
      - docker-compose-v2
      - ufw
    runcmd:
      - systemctl enable --now docker
      - ufw default deny incoming
      - ufw default allow outgoing
  CLOUDINIT
}

# Zero-egress S3-compatible object storage for Apache Iceberg Bronze & Silver tables
resource "cloudflare_r2_bucket" "lakehouse" {
  account_id = var.cloudflare_account_id
  name       = var.r2_bucket_name
  location   = "WEUR"
}

# Cloudflare Zero Trust Tunnel exposing read-only dashboard & status API without open inbound ports
resource "cloudflare_zero_trust_tunnel_cloudflared" "rodalies" {
  account_id = var.cloudflare_account_id
  name       = "rodalies-pulse-edge"
  secret     = random_id.tunnel_secret.b64_std
}

resource "cloudflare_zero_trust_tunnel_cloudflared_config" "rodalies" {
  account_id = var.cloudflare_account_id
  tunnel_id  = cloudflare_zero_trust_tunnel_cloudflared.rodalies.id

  config {
    ingress_rule {
      hostname = "rodalies.${var.domain_name}"
      service  = "http://dashboard:3000"
    }
    ingress_rule {
      hostname = "api-rodalies.${var.domain_name}"
      service  = "http://api:8000"
    }
    ingress_rule {
      service = "http_status:404"
    }
  }
}

resource "cloudflare_record" "dashboard_cname" {
  zone_id = var.cloudflare_zone_id
  name    = "rodalies"
  content = "${cloudflare_zero_trust_tunnel_cloudflared.rodalies.id}.cfargotunnel.com"
  type    = "CNAME"
  proxied = true
}

resource "cloudflare_record" "api_cname" {
  zone_id = var.cloudflare_zone_id
  name    = "api-rodalies"
  content = "${cloudflare_zero_trust_tunnel_cloudflared.rodalies.id}.cfargotunnel.com"
  type    = "CNAME"
  proxied = true
}
