"""P2P地震情報 API v2 (仕様書 2.3.0) の電文解釈と地元向け要約。

コード: 551 地震情報 / 552 津波予報 / 554 EEW発表検出 / 555 各地域ピア数 /
556 緊急地震速報(警報) / 561 地震感知情報 / 9611 地震感知情報解析結果。
震度 scale は震度×10 (45=5弱, 50=5強, 55=6弱, 60=6強, 70=7, 99=5弱以上)。
"""
from __future__ import annotations

from datetime import datetime, timezone, timedelta

JST = timezone(timedelta(hours=9))

SCALE_LABELS = {
    -1: "不明", 0: "0", 10: "1", 20: "2", 30: "3", 40: "4",
    45: "5弱", 46: "5弱以上(推定)", 50: "5強", 55: "6弱", 60: "6強",
    70: "7", 99: "5弱以上",
}

TSUNAMI_GRADES = {"MajorWarning": "大津波警報", "Warning": "津波警報",
                  "Watch": "津波注意報", "Unknown": "不明"}
_GRADE_RANK = {"Unknown": 0, "Watch": 1, "Warning": 2, "MajorWarning": 3}

QUAKE_TYPES = {
    "ScalePrompt": "震度速報", "Destination": "震源に関する情報",
    "ScaleAndDestination": "震度・震源に関する情報",
    "DetailScale": "各地の震度に関する情報", "Foreign": "遠地地震に関する情報",
    "Other": "その他の情報",
}

DOMESTIC_TSUNAMI = {
    "None": "津波の心配なし", "Unknown": "不明", "Checking": "調査中",
    "NonEffective": "若干の海面変動", "Watch": "津波注意報",
    "Warning": "津波予報",
}


def scale_label(v) -> str:
    try:
        return SCALE_LABELS.get(int(v), str(v))
    except (TypeError, ValueError):
        return "不明"


def parse_time(s) -> datetime | None:
    """仕様の時刻文字列を JST aware datetime にする。

    基本形は "2006/01/02 15:04:05.999"。EEW の originTime 等は形式が
    明記されていないため ISO 8601 形も受ける。
    """
    if not isinstance(s, str) or not s:
        return None
    txt = s.strip()
    for fmt in ("%Y/%m/%d %H:%M:%S.%f", "%Y/%m/%d %H:%M:%S",
                "%Y/%m/%d %H:%M", "%Y-%m-%d %H:%M:%S.%f",
                "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(txt, fmt).replace(tzinfo=JST)
        except ValueError:
            pass
    try:
        dt = datetime.fromisoformat(txt.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=JST)
    except ValueError:
        return None


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def enrich_eew(msg: dict, home_pref: str, now: datetime) -> dict:
    """556 緊急地震速報(警報) を要約する。地元は pref 一致で判定。"""
    eq = msg.get("earthquake") or {}
    hypo = eq.get("hypocenter") or {}
    issue = msg.get("issue") or {}
    areas = msg.get("areas") or []
    local = [a for a in areas if a.get("pref") == home_pref]
    local_from = max((_num(a.get("scaleFrom")) or -1 for a in local), default=None)
    local_to = max((_num(a.get("scaleTo")) or -1 for a in local), default=None)
    arrivals = [parse_time(a.get("arrivalTime")) for a in local]
    arrivals = [t for t in arrivals if t]
    arrival = min(arrivals) if arrivals else None
    max_to = max((_num(a.get("scaleTo")) or -1 for a in areas), default=None)
    cancelled = bool(msg.get("cancelled"))
    name = hypo.get("name") or "震源不明"
    mag = _num(hypo.get("magnitude"))
    summary = "緊急地震速報(警報)取消" if cancelled else (
        f"緊急地震速報(警報) {name}"
        + (f" M{mag}" if mag is not None and mag >= 0 else "")
        + (f" {home_pref}は震度{scale_label(local_to)}程度"
           if local_to is not None and local_to >= 0 else ""))
    return {
        "id": msg.get("id"), "code": 556, "test": bool(msg.get("test")),
        "cancelled": cancelled,
        "event_id": issue.get("eventId"), "serial": issue.get("serial"),
        "issue_time": issue.get("time"),
        "origin_time": eq.get("originTime"),
        "hypocenter": name, "magnitude": mag,
        "depth_km": _num(hypo.get("depth")),
        "latitude": _num(hypo.get("latitude")),
        "longitude": _num(hypo.get("longitude")),
        "condition": eq.get("condition"),
        "home_pref": home_pref, "is_local": bool(local),
        "local_scale_from": local_from, "local_scale_to": local_to,
        "local_scale_label": scale_label(local_to) if local_to is not None else None,
        "local_areas": [{"name": a.get("name"),
                         "scale_from": a.get("scaleFrom"),
                         "scale_to": a.get("scaleTo"),
                         "kind_code": a.get("kindCode"),
                         "arrival_time": a.get("arrivalTime")} for a in local],
        "local_arrival_time": arrival.isoformat() if arrival else None,
        "seconds_to_arrival": (round((arrival - now).total_seconds(), 1)
                               if arrival else None),
        "max_scale_to": max_to,
        "areas_count": len(areas),
        "summary": summary,
    }


def enrich_quake(msg: dict, home_pref: str, keywords: list[str]) -> dict:
    """551 地震情報。地元震度は pref 一致、近傍は addr キーワード一致。"""
    eq = msg.get("earthquake") or {}
    hypo = eq.get("hypocenter") or {}
    issue = msg.get("issue") or {}
    points = msg.get("points") or []
    local = [p for p in points if p.get("pref") == home_pref]
    near = [p for p in points
            if any(k and k in str(p.get("addr", "")) for k in keywords)]
    def max_scale(pts):
        vals = [_num(p.get("scale")) for p in pts]
        vals = [v for v in vals if v is not None]
        return max(vals) if vals else None
    local_scale, near_scale = max_scale(local), max_scale(near)
    max_s = _num(eq.get("maxScale"))
    name = hypo.get("name") or "震源不明"
    mag = _num(hypo.get("magnitude"))
    summary = (f"{name} M{mag if mag is not None and mag >= 0 else '?'} "
               f"最大震度{scale_label(max_s)}")
    if local_scale is not None:
        summary += f" / {home_pref} 震度{scale_label(local_scale)}"
    return {
        "id": msg.get("id"), "code": 551,
        "issue_type": issue.get("type"),
        "issue_type_label": QUAKE_TYPES.get(issue.get("type"), issue.get("type")),
        "issue_time": issue.get("time"), "correct": issue.get("correct"),
        "earthquake_time": eq.get("time"),
        "hypocenter": name, "magnitude": mag,
        "depth_km": _num(hypo.get("depth")),
        "latitude": _num(hypo.get("latitude")),
        "longitude": _num(hypo.get("longitude")),
        "max_scale": max_s, "max_scale_label": scale_label(max_s),
        "domestic_tsunami": eq.get("domesticTsunami"),
        "domestic_tsunami_label": DOMESTIC_TSUNAMI.get(
            eq.get("domesticTsunami"), eq.get("domesticTsunami")),
        "home_pref": home_pref,
        "local_scale": local_scale,
        "local_scale_label": (scale_label(local_scale)
                              if local_scale is not None else None),
        "near_scale": near_scale,
        "near_points": [{"addr": p.get("addr"), "pref": p.get("pref"),
                         "scale": p.get("scale")} for p in near[:20]],
        "points_count": len(points),
        "summary": summary,
    }


def enrich_tsunami(msg: dict, keywords: list[str]) -> dict:
    """552 津波予報。"""
    areas = msg.get("areas") or []
    cancelled = bool(msg.get("cancelled"))
    ranked = sorted(areas, key=lambda a: _GRADE_RANK.get(a.get("grade"), 0),
                    reverse=True)
    top = ranked[0] if ranked else {}
    grade = top.get("grade")
    local = [a for a in areas
             if any(k and k in str(a.get("name", "")) for k in keywords)]
    summary = "津波予報 解除" if cancelled or not areas else (
        f"{TSUNAMI_GRADES.get(grade, grade)} "
        + "・".join(str(a.get("name")) for a in ranked[:5]))
    return {
        "id": msg.get("id"), "code": 552, "cancelled": cancelled,
        "issue_time": (msg.get("issue") or {}).get("time"),
        "grade": grade, "grade_label": TSUNAMI_GRADES.get(grade, grade),
        "areas": [{"name": a.get("name"), "grade": a.get("grade"),
                   "immediate": a.get("immediate")} for a in areas],
        "local_areas": [a.get("name") for a in local],
        "is_local": bool(local),
        "summary": summary,
    }
