#!/usr/bin/env bash
set -euo pipefail

UNIT=${1:-unknown}
[ "${SERVICE_RESULT:-success}" != "success" ] || exit 0
if [ -z "${TELEGRAM_BOT_TOKEN:-}" ] && [ -r /etc/edgehunter.env ]; then
  set -a
  . /etc/edgehunter.env
  set +a
fi
[ -n "${TELEGRAM_BOT_TOKEN:-}" ] || { echo "unit-alert: TELEGRAM_BOT_TOKEN not set" >&2; exit 0; }
APP=/opt/edgehunter-v2-live
GROUP=$(grep -oP '^group_chat_id = "\K[^" ]+' "$APP/config.local.toml" || true)
TOPIC=$(grep -oP '^topic_service = \K[0-9]+' "$APP/config.local.toml" || true)
[ -n "$GROUP" ] || exit 0
TEXT="🛠 Сервер: служба $UNIT упала (${SERVICE_RESULT}, ${EXIT_CODE:-?} ${EXIT_STATUS:-}). systemd перезапустит её сам; лог: journalctl -u $UNIT -n 50"
curl -s -m 15 "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
  --data-urlencode "chat_id=$GROUP" --data-urlencode "message_thread_id=$TOPIC" --data-urlencode "text=$TEXT" >/dev/null || true
