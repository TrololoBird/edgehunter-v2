#!/usr/bin/env bash
# Configure the authenticated HTTPS reverse proxy after install.sh.
set -euo pipefail

IP="$(curl --proto '=https' -s4 https://api.ipify.org)"
HOST="${IP//./-}.sslip.io"
: "${EDGEHUNTER_WEB_AUTH_HASH:?Set a Caddy password hash in EDGEHUNTER_WEB_AUTH_HASH}"
EDGEHUNTER_WEB_AUTH_USER=${EDGEHUNTER_WEB_AUTH_USER:-edgehunter}
if [[ ! "$EDGEHUNTER_WEB_AUTH_USER" =~ ^[a-zA-Z0-9_-]+$ || ! "$EDGEHUNTER_WEB_AUTH_HASH" =~ ^\$2[aby]\$[0-9]{2}\$[./A-Za-z0-9]{53}$ ]]; then
  echo "Expected a simple username and a bcrypt password hash" >&2
  exit 1
fi

# Caddy from its official repository
if ! command -v caddy >/dev/null; then
  apt-get install -y debian-keyring debian-archive-keyring apt-transport-https gnupg
  curl --proto '=https' --tlsv1.2 -sSfL -o /tmp/caddy.gpg.key https://dl.cloudsmith.io/public/caddy/stable/gpg.key
  gpg --dearmor --yes -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg /tmp/caddy.gpg.key
  curl --proto '=https' --tlsv1.2 -sSfL -o /etc/apt/sources.list.d/caddy-stable.list \
    https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt
  apt-get update
  apt-get install -y caddy
fi

# HTTP/1.1 + 2 only: HTTP/3 needs UDP 443, which a VPN on the same server (amnezia-awg2) may already hold - caddy
# then failed to start at all
cat > /etc/caddy/Caddyfile <<EOF
{
	servers {
		protocols h1 h2
	}
}

$HOST {
	encode gzip
	basic_auth {
		$EDGEHUNTER_WEB_AUTH_USER $EDGEHUNTER_WEB_AUTH_HASH
	}
	reverse_proxy 127.0.0.1:8765
}
EOF

ufw allow 80/tcp      # Let's Encrypt's HTTP challenge and the redirect to HTTPS
ufw allow 443/tcp
systemctl enable caddy
systemctl restart caddy
echo "Dashboard: https://$HOST"
