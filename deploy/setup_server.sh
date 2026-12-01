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
for unit in edgehunter-v2.service edgehunter-farside.service edgehunter-farside.timer \
            edgehunter-backup.service edgehunter-backup.timer edgehunter-deps.service edgehunter-deps.timer \
            edgehunter-v2-parquet-compact.service edgehunter-v2-parquet-compact.timer; do
  install -o root -g root -m 644 "$APP/deploy/$unit" "/etc/systemd/system/$unit"
done
systemctl daemon-reload
systemctl enable --now edgehunter-farside.timer edgehunter-backup.timer edgehunter-deps.timer edgehunter-v2-parquet-compact.timer

chown -R edgehunter:edgehunter "$APP"
systemctl restart edgehunter-v2
sleep 20
systemctl --no-pager --lines=15 status edgehunter-v2 || true
echo
echo "Log: journalctl -u edgehunter-v2 -f   (Ctrl+C leaves the log, the bot keeps running)"
