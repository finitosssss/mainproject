#!/bin/bash
# Пересоздаёт локальное окружение funding_checker/.venv на Python 3.12 (как в Docker).
# Запускать на Mac в Терминале: bash funding_checker/setup_venv.sh
set -e
cd "$(dirname "$0")"

PY=$(command -v python3.12 || true)
if [ -z "$PY" ]; then
  echo "Python 3.12 не найден. Установи его: brew install python@3.12 — и запусти скрипт снова."
  exit 1
fi

if [ -d .venv ]; then
  OLD=".venv-old-$(date +%Y%m%d-%H%M%S)"
  mv .venv "$OLD"
  echo "Старое окружение перенесено в $OLD (можно удалить, когда всё заработает)."
fi

"$PY" -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt
# az нужен для redeploy.sh (он вызывает .venv/bin/az)
.venv/bin/pip install azure-cli

echo
echo "Готово: $(.venv/bin/python --version) в funding_checker/.venv"
echo "В VS Code: Cmd+Shift+P → 'Python: Select Interpreter' → funding_checker/.venv/bin/python"
