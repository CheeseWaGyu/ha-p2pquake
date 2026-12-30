#!/usr/bin/with-contenv bashio
# HAベースイメージでは Supervisor の環境変数 (SUPERVISOR_TOKEN) は
# with-contenv 経由でしかプロセスに入らない。#!/bin/sh だと
# トークンが渡らず HA イベント発火が認証エラーになる (wired_room で実証)。
exec python3 /srv/app/main.py
