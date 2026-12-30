#!/bin/sh
set -e
# options は /data/options.json を main.py が直接読む。
# SUPERVISOR_TOKEN は Supervisor が環境変数で渡す。
exec python3 /srv/app/main.py
