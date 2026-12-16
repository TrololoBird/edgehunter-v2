#!/usr/bin/env bash
# One-time setup of the bot on a fresh Ubuntu 24.04 VPS (run as root). Idempotent: safe to run again.
#   curl -O .../install.sh   (or copy the repo first)   then:   bash deploy/install.sh
set -euo pipefail

APP=/opt/edgehunter-v2-live
USER_NAME=edgehunter   # eng-162 (audit EH-DEPLOY-001): the units run User=edgehunter

# 1. system packages, time sync (signed exchange requests need an exact clock), a 2 GB swap file
apt-get update
apt-get install -y git curl ca-certificates build-essential chrony ufw
systemctl enable --now chrony
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  grep -q /swapfile /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

# 2. a user without login rights that owns the bot
id -u "$USER_NAME" >/dev/null 2>&1 || useradd --system --create-home --shell /usr/sbin/nologin "$USER_NAME"

# 3. the code (copy the repo to $APP before running this script, or clone it here)
mkdir -p "$APP"
chown -R "$USER_NAME":"$USER_NAME" "$APP"

# 4. Python 3.14 + the venv through uv (Ubuntu's python3 is older). The interpreter goes to a shared directory:
#    uv's default is root's home, which the edgehunter user cannot read (the venv step failed with Permission denied)
export UV_PYTHON_INSTALL_DIR=/opt/uv-python
if ! command -v uv >/dev/null; then
  curl --proto '=https' --proto-redir '=https' -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="$HOME/.local/bin:$PATH"
fi
# the edgehunter user runs uv below and cannot enter root's home
[[ "$(command -v uv)" = /usr/local/bin/uv ]] || install -m 755 "$(command -v uv)" /usr/local/bin/uv
cd "$APP"
uv python install 3.14
chmod -R a+rX /opt/uv-python
sudo -u "$USER_NAME" bash -c "cd $APP && UV_PYTHON_INSTALL_DIR=/opt/uv-python /usr/local/bin/uv venv --python 3.14 .venv && .venv/bin/python -m ensurepip && .venv/bin/python -m pip install -r requirements.txt -c constraints.txt"

# 5. firewall: SSH only - the dashboard listens on 127.0.0.1 and is reached through an SSH tunnel
# The OpenSSH UFW profile permits 22/tcp, not a VPS's custom SSH port.
SSH_CONFIG=$(sshd -T)
SSH_PORTS=$(awk '$1 == "port" { print $2 }' <<< "$SSH_CONFIG")
if [[ -n ${SSH_CONNECTION:-} ]]; then
  read -r _ _ _ SESSION_SSH_PORT <<< "$SSH_CONNECTION"
  SSH_PORTS="${SSH_PORTS:+$SSH_PORTS$'\n'}${SESSION_SSH_PORT:?Missing server port in SSH_CONNECTION}"
fi
if [[ -z $SSH_PORTS ]]; then
  echo "Cannot determine SSH ports; leaving UFW unchanged." >&2
  exit 1
fi
while IFS= read -r port; do
  [[ $port =~ ^[1-9][0-9]{0,4}$ ]] && (( port <= 65535 )) || {
    echo "Invalid SSH port; leaving UFW unchanged." >&2
    exit 1
  }
done < <(sort -u <<< "$SSH_PORTS")
while IFS= read -r port; do
  ufw allow "$port/tcp"
done < <(sort -u <<< "$SSH_PORTS")
ufw --force enable

# 6. the service
if systemctl cat edgehunter-v2.service >/dev/null 2>&1; then
  systemctl disable --now edgehunter-v2.service
fi
install -o root -g root -m 755 "$APP/deploy/edgehunter-deps-check.sh" /usr/local/bin/edgehunter-deps-check.sh
install -o root -g root -m 755 "$APP/deploy/edgehunter-backup.sh" /usr/local/bin/edgehunter-backup.sh
install -o root -g root -m 755 "$APP/deploy/unit-alert.sh" /usr/local/bin/unit-alert.sh
for unit in edgehunter-engine.service edgehunter-delivery.service edgehunter-farside.service edgehunter-farside.timer edgehunter-backup.service \
            edgehunter-backup.timer edgehunter-deps.service edgehunter-deps.timer \
            edgehunter-v2-parquet-compact.service edgehunter-v2-parquet-compact.timer; do
  install -o root -g root -m 644 "$APP/deploy/$unit" "/etc/systemd/system/$unit"
done
systemctl daemon-reload
systemctl enable edgehunter-engine.service edgehunter-delivery.service
systemctl start edgehunter-engine.service
systemctl start edgehunter-delivery.service
for unit in edgehunter-engine.service edgehunter-delivery.service; do
  systemctl is-active --quiet "$unit"
done
systemctl enable edgehunter-farside.timer edgehunter-backup.timer edgehunter-deps.timer edgehunter-v2-parquet-compact.timer
echo
echo "Engine and Delivery are active. Configure optional integrations in /etc/edgehunter.env."
