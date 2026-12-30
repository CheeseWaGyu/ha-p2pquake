# Changelog

## 0.1.1

- run.sh を `with-contenv bashio` 経由に修正。`#!/bin/sh` では
  SUPERVISOR_TOKEN が渡らず HA イベントが発火しなかった。
  s6 環境ファイルからのトークン読み取りフォールバックも追加。

## 0.1.0

- 初版。P2P地震情報 WebSocket API 常時接続、HA イベント発火
  (p2pquake_eew / eew_detection / quake / tsunami / userquake_evaluation)、
  MQTT Discovery センサー、サンドボックスモード、history 追いつき。
