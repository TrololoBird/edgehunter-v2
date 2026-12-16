#!/usr/bin/env bash
set -euo pipefail

UNIT=${1:-unknown}
[[ "${SERVICE_RESULT:-success}" != "success" ]] || exit 0
if [[ -r /etc/edgehunter.env ]]; then
  set -a
  . /etc/edgehunter.env
  set +a
fi
TOKEN=${EDGEHUNTER_V2_TG_TOKEN:-${TG_BOT_TOKEN:-${TELEGRAM_BOT_TOKEN:-}}}
[[ -n "$TOKEN" ]] || { echo "unit-alert: Telegram token not set" >&2; exit 0; }
APP=/opt/edgehunter-v2-live
GROUP=${EDGEHUNTER_V2_TG_CHAT_ID:-${TG_CHAT_ID:-}}
[[ -n "$GROUP" ]] || GROUP=$(grep -oP '^group_chat_id = "\K[^" ]]+' "$APP/config.local.toml" || true)
TOPIC=${EDGEHUNTER_TG_SYSTEM_TOPIC_ID:-${EDGEHUNTER_TG_TOPIC_7:-${EDGEHUNTER_TG_WATCHDOG_TOPIC_ID:-}}}
[[ -n "$TOPIC" ]] || TOPIC=$(grep -oP '^topic_demo = \K[0-9]+' "$APP/config.local.toml" || true)
[[ -n "$TOPIC" ]] || TOPIC=$(grep -oP '^topic_service = \K[0-9]+' "$APP/config.local.toml" || true)
GROUP=${GROUP:-${TELEGRAM_CHANNEL_ID:-}}
[[ -n "$GROUP" ]] || exit 0
TEXT="🛠 Сервер: служба $UNIT упала (${SERVICE_RESULT}, ${EXIT_CODE:-?} ${EXIT_STATUS:-}). systemd перезапустит её сам; лог: journalctl -u $UNIT -n 50"
CURL_ARGS=(--data-urlencode "chat_id=$GROUP" --data-urlencode "text=$TEXT")
[[ -n "$TOPIC" ]] && CURL_ARGS+=(--data-urlencode "message_thread_id=$TOPIC")
curl -s -m 15 "https://api.telegram.org/bot${TOKEN}/sendMessage" "${CURL_ARGS[@]}" >/dev/null || true
