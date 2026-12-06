"""地震通知用の日本地図を描く（Pillow のみ・追加ライブラリなし）。

気象庁が発表した値の可視化に限る: 震源地マーカー、観測/予想震度の円
（都道府県または地域の代表点に、その地点の発表値を色で置く）。
独自の到達予想・震度予想は描かない。
"""
from __future__ import annotations

import io
import json
import math
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

GEOJSON_PATH = Path(__file__).parent.parent / "assets" / "japan_prefectures.geojson"
FONT_BOLD = Path(__file__).parent.parent / "fonts" / "NotoSansCJKjp-Bold.otf"
FONT_REGULAR = Path(__file__).parent.parent / "fonts" / "NotoSansCJKjp-Regular.otf"

# 本州・北海道・九州・四国が収まる範囲（沖縄・離島は範囲外。震源が外れたら端に寄せる）
LON_MIN, LON_MAX = 128.5, 146.6
LAT_MIN, LAT_MAX = 30.7, 46.1
PX_PER_DEG = 64
_COS = math.cos(math.radians(38.0))

BG_COLOR = (244, 247, 250)
LAND_FILL = (219, 230, 240)
LAND_EDGE = (148, 170, 192)

# 震度コード -> (背景色, 文字色)。震度バッジ絵文字と同じ配色
SCALE_COLORS = {
    10: ((247, 247, 247), (51, 51, 51)),
    20: ((154, 214, 245), (23, 58, 77)),
    30: ((53, 199, 89), (255, 255, 255)),
    40: ((255, 214, 10), (51, 51, 51)),
    45: ((255, 179, 64), (51, 51, 51)),
    50: ((255, 138, 0), (255, 255, 255)),
    55: ((239, 59, 45), (255, 255, 255)),
    60: ((183, 28, 28), (255, 255, 255)),
    70: ((123, 31, 162), (255, 255, 255)),
}
SCALE_LABELS = {10: "1", 20: "2", 30: "3", 40: "4", 45: "5弱", 50: "5強",
                55: "6弱", 60: "6強", 70: "7"}

MATSUMOTO = (36.238, 137.972)  # (lat, lon)
# EEW の長野県内地域は県代表点ではなく地域の代表点に描く
NAGANO_REGION_POINTS = {
    "長野県北部": (36.65, 138.18),
    "長野県中部": MATSUMOTO,
    "長野県南部": (35.51, 137.82),
}

_features_cache: list | None = None
_pref_points_cache: dict | None = None
_base_cache: Image.Image | None = None


def image_size() -> tuple[int, int]:
    w = int((LON_MAX - LON_MIN) * _COS * PX_PER_DEG)
    h = int((LAT_MAX - LAT_MIN) * PX_PER_DEG)
    return w, h


def project(lat: float, lon: float) -> tuple[float, float]:
    """緯度経度 -> 画像座標。範囲外は端に寄せる。"""
    w, h = image_size()
    x = (lon - LON_MIN) * _COS * PX_PER_DEG
    y = (LAT_MAX - lat) * PX_PER_DEG
    return min(max(x, 6), w - 6), min(max(y, 6), h - 6)


def _features() -> list:
    global _features_cache
    if _features_cache is None:
        data = json.loads(GEOJSON_PATH.read_text(encoding="utf-8"))
        _features_cache = data["features"]
    return _features_cache


def _polygons(feature) -> list:
    geom = feature["geometry"]
    if geom["type"] == "Polygon":
        return [geom["coordinates"]]
    return geom["coordinates"]


def prefecture_point(nam_ja: str) -> tuple[float, float] | None:
    """都道府県の代表点 (lat, lon)。最大のポリゴンの重心で代用する。"""
    global _pref_points_cache
    if _pref_points_cache is None:
        _pref_points_cache = {}
        for feature in _features():
            best = None
            for poly in _polygons(feature):
                ring = poly[0]
                area = (max(p[0] for p in ring) - min(p[0] for p in ring)) * \
                       (max(p[1] for p in ring) - min(p[1] for p in ring))
                if best is None or area > best[0]:
                    xs = [p[0] for p in ring]
                    ys = [p[1] for p in ring]
                    best = (area, sum(ys) / len(ys), sum(xs) / len(xs))
            if best:
                _pref_points_cache[feature["properties"]["nam_ja"]] = (best[1], best[2])
    return _pref_points_cache.get(nam_ja)


def pref_full_name(short: str) -> str:
    """EEW の短縮県名（例: 長野）-> GeoJSON の県名（例: 長野県）。"""
    if short in ("北海道",):
        return short
    if short == "東京":
        return "東京都"
    if short in ("京都", "大阪"):
        return short + "府"
    if short.endswith(("県", "府", "都", "道")):
        return short
    return short + "県"


def _base_image() -> Image.Image:
    global _base_cache
    if _base_cache is None:
        w, h = image_size()
        img = Image.new("RGB", (w, h), BG_COLOR)
        draw = ImageDraw.Draw(img)
        for feature in _features():
            for poly in _polygons(feature):
                pts = [project(lat, lon) for lon, lat in poly[0]]
                draw.polygon(pts, fill=LAND_FILL, outline=LAND_EDGE, width=1)
        _base_cache = img
    return _base_cache.copy()


def _font(size: int, bold: bool = True):
    path = FONT_BOLD if bold else FONT_REGULAR
    try:
        return ImageFont.truetype(str(path), size)
    except OSError:
        return ImageFont.load_default()


def _text_with_halo(draw: ImageDraw.ImageDraw, xy, text, font, fill):
    x, y = xy
    for dx in (-2, 0, 2):
        for dy in (-2, 0, 2):
            if dx or dy:
                draw.text((x + dx, y + dy), text, font=font, fill=(255, 255, 255))
    draw.text((x, y), text, font=font, fill=fill)


def _draw_circle(draw: ImageDraw.ImageDraw, lat: float, lon: float, scale: int) -> None:
    bg, fg = SCALE_COLORS.get(scale, SCALE_COLORS[10])
    x, y = project(lat, lon)
    r = 15 + scale * 0.5
    draw.ellipse([x - r, y - r, x + r, y + r], fill=bg + (215,),
                 outline=(255, 255, 255), width=3)
    label = SCALE_LABELS.get(scale, "")
    font = _font(int(r * (0.72 if len(label) <= 1 else 0.52)))
    box = draw.textbbox((0, 0), label, font=font)
    draw.text((x - (box[2] - box[0]) / 2 - box[0], y - (box[3] - box[1]) / 2 - box[1]),
              label, font=font, fill=fg)


def _draw_hypocenter(draw: ImageDraw.ImageDraw, lat: float, lon: float, name: str) -> None:
    x, y = project(lat, lon)
    arm = 13
    for wdt, color in ((7, (255, 255, 255)), (4, (230, 0, 18))):
        draw.line([x - arm, y - arm, x + arm, y + arm], fill=color, width=wdt)
        draw.line([x - arm, y + arm, x + arm, y - arm], fill=color, width=wdt)
    if name:
        _text_with_halo(draw, (x + arm + 6, y - 12), name, _font(24), (40, 40, 40))


def _draw_matsumoto(draw: ImageDraw.ImageDraw) -> None:
    x, y = project(*MATSUMOTO)
    draw.ellipse([x - 5, y - 5, x + 5, y + 5], fill=(30, 60, 120), outline=(255, 255, 255), width=2)
    _text_with_halo(draw, (x + 9, y - 10), "松本", _font(20), (30, 60, 120))


def render_map(hypocenter: tuple[float, float, str] | None,
               circles: list[tuple[float, float, int]]) -> bytes:
    """地図 PNG のバイト列を返す。

    hypocenter: (lat, lon, 震源地名) または None。
    circles: (lat, lon, 震度コード) の列。発表値をそのまま色と大きさにする。
    """
    img = _base_image().convert("RGBA")
    draw = ImageDraw.Draw(img, "RGBA")
    for lat, lon, scale in sorted(circles, key=lambda c: -c[2]):
        _draw_circle(draw, lat, lon, scale)
    if hypocenter:
        _draw_hypocenter(draw, hypocenter[0], hypocenter[1], hypocenter[2])
    _draw_matsumoto(draw)
    buf = io.BytesIO()
    img.convert("RGB").save(buf, format="PNG")
    return buf.getvalue()


def circles_for_quake(lat: float, lon: float, max_scale: int) -> list[tuple[float, float, int]]:
    """地震情報用: 震源位置に最大震度の円を1つ。"""
    return [(lat, lon, max_scale)]


def circles_for_eew(areas: list[dict]) -> list[tuple[float, float, int]]:
    """EEW 用: 対象地域ごとに、その地域の予想震度（scaleFrom）の円を置く。

    長野県内の地域は地域代表点、それ以外は都道府県代表点（同一県は最大値に集約）。
    """
    circles: list[tuple[float, float, int]] = []
    by_pref: dict[str, int] = {}
    for area in areas:
        name = area.get("name", "")
        scale = int(area.get("scaleFrom", 0))
        if name in NAGANO_REGION_POINTS:
            lat, lon = NAGANO_REGION_POINTS[name]
            circles.append((lat, lon, scale))
            continue
        full = pref_full_name(area.get("pref", ""))
        by_pref[full] = max(by_pref.get(full, 0), scale)
    for full, scale in by_pref.items():
        point = prefecture_point(full)
        if point:
            circles.append((point[0], point[1], scale))
    return circles
