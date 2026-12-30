# ha-p2pquake

P2P地震情報 (p2pquake) の JSON API v2 WebSocket API を Home Assistant に
連携するアドオン。緊急地震速報（警報）・地震情報・津波予報を、HA イベントと
MQTT Discovery センサーへ低遅延で流す。

## ⚠ まず読んでください

P2P地震情報の仕様書（2.3.0）は、緊急地震速報（警報）について
**内容・配信品質とも無保証であり、緊急地震速報としての利用は推奨しない**
と明記している。サーバー・受信経路に冗長性はなく、障害時は配信されず、
復旧後の再送もない。本アドオンは照明・通知などの自動化の補助であり、
身を守る判断は緊急速報メールやテレビ・ラジオ等の公式警報によること。

## 設計（速報の機動力・低遅延・即効性・安定性）

- **WebSocket 常時接続1本**（`wss://api.p2pquake.net/v2/ws`）。
  仕様上の接続数制限は 2接続/IP なので、冗長化のための二重接続はしない。
  ポーリング（JSON API は約1秒遅延、/history は WebSocket 比約0.5秒遅延）
  は速報経路に使わない。
- 受信スレッドは JSON 解析・`id` による重複除去（仕様推奨）・地元判定だけ
  して即キューへ。**HA イベント発火**と **MQTT publish** は別ワーカーが
  並行処理し、EEW は優先キューで先に流れる。どちらかが詰まっても
  受信と他方は止まらない。
- HA イベントは Supervisor プロキシへの **keep-alive 接続**で発火し、
  定期 ping で温める（速報時に接続確立を挟まない）。MQTT も常時接続
  QoS 0 + TCP_NODELAY。
- 切断時は指数バックオフ+jitter で再接続。長く生きていた接続の切断
  （サンドボックスの10分強制切断など）は即再接続し、接続直後の失敗が
  続く場合だけ間引く（レート制限・接続数制限を踏まないため）。
- ping/pong と無受信監視（100秒）で半死接続を検出して張り直す。
- (再)接続後は `/v2/history` で地震情報・津波予報の**状態だけ**追いつく。
  イベントは発火しない。EEW は古い電文を再生しない。
- 依存は Python 標準ライブラリのみ（WebSocket / MQTT クライアント自前実装）。

## HA イベント

自動化のトリガーに使う（`platform: event`）。

| イベント | 内容 |
|---|---|
| `p2pquake_eew` | 緊急地震速報（警報）556。要約 + `raw`（元電文） |
| `p2pquake_eew_detection` | EEW 発表検出 554（チャイム等）。内容は含まない |
| `p2pquake_quake` | 地震情報 551 の要約（観測点全件は MQTT 側） |
| `p2pquake_tsunami` | 津波予報 552 の要約 |
| `p2pquake_userquake_evaluation` | 地震感知情報解析結果 9611（confidence 下限以上） |

`p2pquake_eew` の主なフィールド: `summary`, `hypocenter`, `magnitude`,
`serial`, `event_id`, `cancelled`, `test`, `sandbox`, `is_local`
（`home_pref` の府県予報区が含まれるか）, `local_scale_from/to`
（震度×10: 45=5弱, 50=5強, 55=6弱, 60=6強, 70=7, 99=5弱以上）,
`local_scale_label`, `local_areas`, `local_arrival_time`,
`seconds_to_arrival`（主要動到達までの秒数。HA の時計が正しい前提）。

`p2pquake_quake`: `summary`, `max_scale(_label)`, `local_scale(_label)`
（`home_pref` 内の最大震度）, `near_scale` / `near_points`
（`home_keywords` が観測点名に含まれるもの）, `domestic_tsunami(_label)`。

## MQTT センサー（mqtt_host 設定時）

Discovery で自動登録される。

- `binary_sensor.p2pquake_eew` — EEW（警報）発表中（最後の報から
  `eew_active_seconds` で OFF。属性に要約一式）
- `sensor.p2pquake_eew_local_scale` — 地元予測震度 scale_to（数値）
- `sensor.p2pquake_quake` — 最新地震情報の要約
- `sensor.p2pquake_tsunami` — 津波予報（なし/注意報/警報/大津波警報）
- `binary_sensor.p2pquake_connection` — WebSocket 接続状態
  （属性: 再接続回数、最終受信時刻、受信件数）

トピック: `p2pquake/event/eew|quake|tsunami|eew_detection` に
要約+元電文を非 retained で publish（MQTT トリガー用）。
`p2pquake/status` が availability（LWT で offline）。

MQTT ユーザーは専用にし、ACL で `p2pquake/#` と
`homeassistant/+/p2pquake/#` への publish のみに絞ることを推奨。
TLS 検証が既定で、自己署名証明書は `mqtt_tls_ca` に PEM を貼る。
平文は `mqtt_tls: false` を明示した場合のみ。

## インストール

1. 設定 → アドオン → アドオンストア → ⋮ → リポジトリに
   `https://github.com/CheeseWaGyu/ha-p2pquake` を追加
2. 「P2P地震情報 (p2pquake)」をインストールして起動
   （**Start on boot** と **Watchdog** 相当として boot: auto 設定済み）
3. まず `sandbox: true` で起動し、約30秒間隔で再生電文が
   イベント/センサーに流れることを確認する（10分で強制切断→
   自動再接続することも確認できる）。確認できたら `sandbox: false` に戻す。
   サンドボックス電文には `sandbox: true` が付くので、自動化側で
   除外しておくと誤動作しない。

## 自動化例

`examples/automations.yaml` を参照。EEW で地元予測震度5弱以上なら
照明点灯+通知、といった形。音声読み上げや就寝中の扱いは
各家庭のルールに合わせて条件を足すこと。

## 仕様メモ（公式仕様書 2.3.0, https://www.p2pquake.net/develop/json_api_v2/）

- 商用・非商用とも無償、登録不要。二次利用条件は公式ページ参照。
- レート制限: `/history` 60回/分/IP、`/jma` 10回/分/IP、
  WebSocket 2接続/IP。超過が続くとアクセス拒否がありうる。
- 同一情報が複数回配信されうるため `id` で重複除去（実装済み）。
- 処理遅延の目安: WebSocket 約70ms、JSON API 約1000ms（負荷時増加）。
- サンドボックス: `wss://api-realtime-sandbox.p2pquake.net/v2/ws`、
  2023-04-01〜2023-10-19 の電文を約30秒間隔で再生、10分で強制切断、
  無保証。
- コード: 551 地震情報 / 552 津波予報 / 554 EEW発表検出 /
  555 各地域ピア数 / 556 緊急地震速報（警報）/ 561 地震感知情報 /
  9611 地震感知情報解析結果。555/561 は死活確認のみに使う。
