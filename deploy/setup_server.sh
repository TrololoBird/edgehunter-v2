#!/usr/bin/env bash
# Everything after install.sh in one go (run as root on the VPS):   bash /opt/edgehunter-v2-live/deploy/setup_server.sh
#  - the latest code of the checked-out branch, core packages pinned by constraints.txt (the versions the bot runs with)
#  - the dashboard public over HTTPS (deploy/web_access.sh)
#  - optional integration credentials in /etc/edgehunter.env
#  - the service started (and restarted when it already ran)
set -euo pipefail
APP=/opt/edgehunter-v2-live
cd "$APP"

sudo -u edgehunter git -C "$APP" pull --ff-only
sudo -u edgehunter "$APP/.venv/bin/python" -m pip install -q -r "$APP/requirements.txt" -c "$APP/constraints.txt"

bash "$APP/deploy/web_access.sh"

# Keep the weekly dependency report in sync with the checked-out release. It
# filters out ccxt's transitive pins and upgrades that violate constraints.txt.
install -o root -g root -m 755 "$APP/deploy/edgehunter-deps-check.sh" /usr/local/bin/edgehunter-deps-check.sh
install -o root -g root -m 755 "$APP/deploy/edgehunter-backup.sh" /usr/local/bin/edgehunter-backup.sh
install -o root -g root -m 755 "$APP/deploy/unit-alert.sh" /usr/local/bin/unit-alert.sh
if systemctl cat edgehunter-v2.service >/dev/null 2>&1; then
  systemctl disable --now edgehunter-v2.service
fi
for unit in edgehunter-engine.service edgehunter-delivery.service edgehunter-farside.service edgehunter-farside.timer \
            edgehunter-backup.service edgehunter-backup.timer edgehunter-deps.service edgehunter-deps.timer \
            edgehunter-v2-parquet-compact.service edgehunter-v2-parquet-compact.timer; do
  install -o root -g root -m 644 "$APP/deploy/$unit" "/etc/systemd/system/$unit"
done
systemctl daemon-reload
systemctl enable --now edgehunter-farside.timer edgehunter-backup.timer edgehunter-deps.timer edgehunter-v2-parquet-compact.timer

chown -R edgehunter:edgehunter "$APP"
systemctl enable edgehunter-engine.service edgehunter-delivery.service
systemctl stop edgehunter-delivery.service
systemctl restart edgehunter-engine.service
systemctl start edgehunter-delivery.service
for unit in edgehunter-engine.service edgehunter-delivery.service; do
  systemctl is-active --quiet "$unit"
done
echo
echo "Log: journalctl -u edgehunter-engine -u edgehunter-delivery -f   (Ctrl+C leaves the log, the bot keeps running)"
