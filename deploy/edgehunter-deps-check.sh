#!/usr/bin/env bash
# Weekly dependency report. Only direct requirements with a newer release
# that still satisfies requirements.txt are actionable; ccxt's exact
# transitive pins and development tools are intentionally omitted.
set -euo pipefail

APP=/opt/edgehunter-v2-live
cd "$APP"
OUT=$(.venv/bin/python - <<'PY'
import json
import re
import subprocess
from pathlib import Path
from packaging.specifiers import SpecifierSet

def specs(path):
    out = {}
    for raw in Path(path).read_text(encoding='utf-8').splitlines():
        line = raw.split('#', 1)[0].strip()
        m = re.match(r'^([A-Za-z0-9_.-]+)\s*(?:\[[^]]+\])?\s*(.*)$', line)
        if not m or line.startswith(('-', 'git+')):
            continue
        out[m.group(1).lower().replace('_', '-')] = m.group(2).split(';', 1)[0].strip()
    return out

direct = specs('requirements.txt')
pinned = {name for name, spec in specs('constraints.txt').items() if spec.startswith('==')}
rows = json.loads(subprocess.check_output([
    '.venv/bin/python', '-m', 'pip', 'list', '--outdated', '--format=json'], text=True))
for row in rows:
    name = row['name'].lower().replace('_', '-')
    spec = direct.get(name)
    if spec is None or name in pinned:
        continue
    try:
        if spec and row['latest_version'] not in SpecifierSet(spec):
            continue
    except Exception:
        continue
    print(f"{row['name']} {row['version']} -> {row['latest_version']}")
PY
)

CUR=$(.venv/bin/python -c "import ccxt;print(ccxt.__version__)")
NEW=$(.venv/bin/python -m pip index versions ccxt 2>/dev/null | head -1 | grep -oP "\(\K[^)]+" || true)
MSG="🛠 Зависимости: ccxt $CUR (последняя ${NEW:-неизвестно})"
if [[ -n "$NEW" ]] && [[ "$CUR" != "$NEW" ]]; then
  MSG="$MSG — требуется обновление ccxt"
fi
if [[ -n "$OUT" ]]; then
  MSG="$MSG
Обновления, совместимые с requirements.txt:
$OUT"
else
  MSG="$MSG
Нет обновлений в пределах текущих constraints.txt/requirements.txt."
fi
.venv/bin/python -m pip check
printf '%s\n' "$MSG"
[[ "${1:-}" != "--check-only" ]] || exit 0
set -a
. /etc/edgehunter.env
set +a
.venv/bin/python - "$MSG" <<'PYCODE'
import json
import sys
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from config import load_runtime_config

settings = load_runtime_config()
if not settings.telegram_token or not settings.telegram_chat_id:
    sys.exit(0)

payload = {"chat_id": settings.telegram_chat_id, "text": sys.argv[1]}
topic = settings.telegram_topic_ids.get("Демо / Сервис")
if topic is not None:
    payload["message_thread_id"] = topic
request = Request(
    f"https://api.telegram.org/bot{settings.telegram_token}/sendMessage",
    data=urlencode(payload).encode(),
)
try:
    with urlopen(request, timeout=15) as response:
        sent = json.load(response).get("ok") is True
except (OSError, ValueError):
    sent = False
if not sent:
    raise SystemExit("Telegram не подтвердил отправку отчёта о зависимостях")
PYCODE
