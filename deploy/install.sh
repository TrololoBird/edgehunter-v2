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
  curl -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="$HOME/.local/bin:$PATH"
fi
# the edgehunter user runs uv below and cannot enter root's home
[ "$(command -v uv)" = /usr/local/bin/uv ] || install -m 755 "$(command -v uv)" /usr/local/bin/uv
cd "$APP"
uv python install 3.14
chmod -R a+rX /opt/uv-python
sudo -u "$USER_NAME" bash -c "cd $APP && UV_PYTHON_INSTALL_DIR=/opt/uv-python /usr/local/bin/uv venv --python 3.14 .venv && .venv/bin/python -m ensurepip && .venv/bin/python -m pip install -r requirements.txt -c constraints.txt"

# 5. firewall: SSH only - the dashboard listens on 127.0.0.1 and is reached through an SSH tunnel
ufw allow OpenSSH
ufw --force enable

# 6. the service
cp "$APP/deploy/edgehunter-bot.service" /etc/systemd/system/edgehunter-bot.service
install -o root -g root -m 755 "$APP/deploy/edgehunter-deps-check.sh" /usr/local/bin/edgehunter-deps-check.sh
install -o root -g root -m 755 "$APP/deploy/edgehunter-backup.sh" /usr/local/bin/edgehunter-backup.sh
install -o root -g root -m 755 "$APP/deploy/unit-alert.sh" /usr/local/bin/unit-alert.sh
for unit in edgehunter-farside.service edgehunter-farside.timer edgehunter-backup.service \
            edgehunter-backup.timer edgehunter-deps.service edgehunter-deps.timer; do
  install -o root -g root -m 644 "$APP/deploy/$unit" "/etc/systemd/system/$unit"
done
install -d -o root -g root -m 755 /etc/systemd/system/edgehunter-bot.service.d
install -o root -g root -m 644 "$APP/deploy/edgehunter-bot-v2-logging.conf" \
  /etc/systemd/system/edgehunter-bot.service.d/99-v2-log-level.conf
systemctl daemon-reload
systemctl enable edgehunter-bot
systemctl enable edgehunter-farside.timer edgehunter-backup.timer edgehunter-deps.timer
echo
echo "Done. Put config.local.toml (the BingX demo keys, [web] open_browser = false) into $APP, then:"
echo "  systemctl start edgehunter-bot && journalctl -u edgehunter-bot -f"
