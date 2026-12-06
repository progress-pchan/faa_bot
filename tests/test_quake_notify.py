import asyncio
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace

from cogs import quake_map
from cogs.quake_notify import (DEFAULT_NAGANO_CHANNEL_ID,
                               DEFAULT_NATIONWIDE_CHANNEL_ID, QuakeNotify,
                               debug_eew_item, debug_quake_item,
                               format_eew, format_nagano,
                               format_nationwide, format_scale_range,
                               municipality_name, nagano_max_scale,
                               parse_p2p_time, primary_area, quake_targets,
                               scale_label, targeted_nagano_areas)
from cogs.quake_notify import JST

BADGE = lambda code: f"<b{code}>"  # noqa: E731


def quake_item(max_scale=30, hypo_name="長野県南部", points=None, issue_type="ScalePrompt",
               tsunami="None", time="2026/12/06 14:40:00"):
    return {
        "code": 551,
        "issue": {"type": issue_type, "time": "2026/12/06 14:43:48", "source": "気象庁"},
        "earthquake": {
            "time": time,
            "hypocenter": {"name": hypo_name, "depth": 10, "latitude": 35.9,
                           "longitude": 138.0, "magnitude": 3.7},
            "maxScale": max_scale,
            "domesticTsunami": tsunami,
        },
        "points": points or [],
    }


def nagano_point(addr, scale, is_area=False):
    return {"pref": "長野県", "addr": addr, "scale": scale, "isArea": is_area}


def eew_item(serial="1", areas=None, cancelled=False, condition="",
             event_id="20261206173500", magnitude=5.4):
    return {
        "code": 556,
        "issue": {"eventId": event_id, "serial": serial, "time": "2026/12/06 17:34:52"},
        "earthquake": {
            "originTime": "2026/12/06 17:34:40",
            "arrivalTime": "2026/12/06 17:34:45",
            "condition": condition,
            "hypocenter": {"name": "長野県南部", "depth": 10, "latitude": 35.9,
                           "longitude": 138.0, "magnitude": magnitude},
            "maxScale": 50,
        },
        "areas": areas if areas is not None else [
            {"pref": "長野", "name": "長野県中部", "scaleFrom": 45, "scaleTo": 50,
             "kindCode": "19", "arrivalTime": "2026/12/06 17:35:20"},
            {"pref": "長野", "name": "長野県南部", "scaleFrom": 50, "scaleTo": 55,
             "kindCode": "19", "arrivalTime": "2026/12/06 17:35:12"},
        ],
        "cancelled": cancelled,
    }


class ScaleLabelTests(unittest.TestCase):
    def test_labels(self):
        self.assertEqual(scale_label(10), "1")
        self.assertEqual(scale_label(45), "5弱")
        self.assertEqual(scale_label(50), "5強")
        self.assertEqual(scale_label(70), "7")
        self.assertEqual(scale_label(0), "不明")

    def test_range(self):
        self.assertEqual(format_scale_range(45, 99), "5弱以上")
        self.assertEqual(format_scale_range(40, 45), "4〜5弱")
        self.assertEqual(format_scale_range(50, 50), "5強")


class ParseTimeTests(unittest.TestCase):
    def test_plain_and_fraction(self):
        dt = parse_p2p_time("2026/12/06 14:40:00")
        self.assertEqual((dt.hour, dt.minute), (14, 40))
        dt2 = parse_p2p_time("2026/12/06 14:40:00.292")
        self.assertEqual(dt2.microsecond, 292000)


class MunicipalityTests(unittest.TestCase):
    def test_extract(self):
        self.assertEqual(municipality_name("茅野市葛井公園"), "茅野市")
        self.assertEqual(municipality_name("南箕輪村役場"), "南箕輪村")
        self.assertEqual(municipality_name("木曽町福島"), "木曽町")
        self.assertEqual(municipality_name("飯田市高羽町"), "飯田市")
        self.assertEqual(municipality_name("塩尻市楢川保育園"), "塩尻市")


class QuakeTargetTests(unittest.TestCase):
    def test_nationwide_only(self):
        item = quake_item(max_scale=20, hypo_name="静岡県中部",
                          points=[{"pref": "静岡県", "addr": "静岡市", "scale": 20,
                                   "isArea": False}])
        self.assertEqual(quake_targets(item), (True, False))

    def test_both(self):
        item = quake_item(points=[nagano_point("茅野市葛井公園", 30)])
        self.assertEqual(quake_targets(item), (True, True))

    def test_nagano_small(self):
        item = quake_item(max_scale=10, points=[nagano_point("松本市丸の内", 10)])
        self.assertEqual(quake_targets(item), (False, True))

    def test_nagano_hypocenter_only(self):
        item = quake_item(max_scale=10, hypo_name="長野県北部", points=[])
        self.assertEqual(quake_targets(item), (False, True))

    def test_neither(self):
        item = quake_item(max_scale=10, hypo_name="静岡県中部", points=[])
        self.assertEqual(quake_targets(item), (False, False))

    def test_nagano_max_scale(self):
        item = quake_item(points=[nagano_point("茅野市葛井公園", 20),
                                  nagano_point("松本市丸の内", 30)])
        self.assertEqual(nagano_max_scale(item), 30)


class QuakeFormatTests(unittest.TestCase):
    def test_nationwide_format(self):
        item = quake_item(max_scale=30, hypo_name="静岡県中部")
        text = format_nationwide(item, BADGE)
        self.assertIn("## 震度<b30> （静岡県中部）", text)
        self.assertIn("12/6 14:40ごろ（<t:", text)
        self.assertIn("震源: 静岡県中部・深さ約10km・M3.7 / 最大震度: 3", text)
        self.assertIn("津波: この地震による津波の心配はありません", text)
        self.assertIn("-# 出典: P2P地震情報（気象庁発表）", text)

    def test_nagano_format_points(self):
        item = quake_item(points=[
            nagano_point("茅野市葛井公園", 30),
            nagano_point("茅野市湖東", 20),
            nagano_point("塩尻市楢川保育園", 20),
            nagano_point("松本市丸の内", 10),
        ])
        text = format_nagano(item, BADGE)
        self.assertTrue(text.startswith("# 震度<b30> （長野県南部）"))
        self.assertIn("主な地点: 茅野市 3、塩尻市 2、松本市 1", text)

    def test_nagano_format_areas(self):
        item = quake_item(issue_type="ScalePrompt", points=[
            nagano_point("長野県南部", 30, is_area=True),
            nagano_point("長野県中部", 20, is_area=True),
        ])
        text = format_nagano(item, BADGE)
        self.assertIn("長野県内の震度: 長野県南部 3、長野県中部 2", text)


class EewHelperTests(unittest.TestCase):
    def test_targeted_boundary(self):
        item = eew_item(areas=[
            {"pref": "長野", "name": "長野県北部", "scaleFrom": 39, "scaleTo": 45,
             "kindCode": "10", "arrivalTime": "2026/12/06 17:36:00"},
            {"pref": "長野", "name": "長野県中部", "scaleFrom": 40, "scaleTo": 45,
             "kindCode": "10", "arrivalTime": "2026/12/06 17:35:30"},
            {"pref": "岐阜", "name": "岐阜県飛騨", "scaleFrom": 50, "scaleTo": 55,
             "kindCode": "19", "arrivalTime": "2026/12/06 17:35:10"},
        ])
        targeted = targeted_nagano_areas(item)
        self.assertEqual([a["name"] for a in targeted], ["長野県中部"])

    def test_primary_prefers_chubu(self):
        areas = targeted_nagano_areas(eew_item())
        self.assertEqual(primary_area(areas)["name"], "長野県中部")


class EewFormatTests(unittest.TestCase):
    NOW = datetime(2026, 12, 6, 17, 34, 57, tzinfo=JST)

    def test_countdown_format(self):
        text = format_eew(eew_item(), self.NOW)
        self.assertIn("# 緊急地震速報 ― 震度5弱 （長野県中部）", text)
        self.assertIn("震源: 長野県南部 / M5.4 / 深さ約10km", text)
        self.assertIn("長野県中部: 予想震度 5弱〜5強・到達予想 17:35:20（あと 23 秒）", text)
        self.assertIn("長野県南部: 予想震度 5強〜6弱・到達予想 17:35:12（あと 15 秒）", text)
        self.assertIn("# 松本 ゆれ到達まで あと 23 秒", text)
        self.assertIn("第1報", text)

    def test_arrived_format(self):
        text = format_eew(eew_item(), self.NOW, arrived=True)
        self.assertIn("長野県中部の到達予想時刻 17:35:20 を過ぎました", text)
        self.assertNotIn("あと", text)

    def test_cancelled_format(self):
        text = format_eew(eew_item(), self.NOW, cancelled=True)
        self.assertIn("取り消されました", text)

    def test_provisional_hypocenter_hides_magnitude(self):
        text = format_eew(eew_item(condition="仮定震源要素", magnitude=1), self.NOW)
        self.assertIn("震源: 仮定震源要素（未確定）", text)
        self.assertNotIn("M1", text)


class FakeMessage:
    def __init__(self, content=""):
        self.content = content
        self.edits = []
        self.replies = []

    async def edit(self, content=None, **kwargs):
        self.content = content
        self.edits.append(content)
        return self

    async def reply(self, content, **kwargs):
        msg = FakeMessage(content)
        self.replies.append(msg)
        return msg


class FakeChannel:
    def __init__(self, channel_id):
        self.id = channel_id
        self.guild = SimpleNamespace(id=42, emojis=[])
        self.sent = []

    async def send(self, content, **kwargs):
        msg = FakeMessage(content)
        self.sent.append(msg)
        return msg


class FakeBot:
    def __init__(self, channels):
        self.config = {"QUAKE_CHANNEL_NATIONWIDE_ID": "100",
                       "QUAKE_CHANNEL_NAGANO_ID": "200",
                       "QUAKE_COUNTDOWN_INTERVAL": "0.05"}
        self._channels = channels

    def get_channel(self, channel_id):
        return self._channels.get(channel_id)

    async def fetch_channel(self, channel_id):
        return self._channels[channel_id]

    async def wait_until_ready(self):
        return None


class QuakeFlowTests(unittest.IsolatedAsyncioTestCase):
    def make_cog(self):
        channels = {100: FakeChannel(100), 200: FakeChannel(200)}
        cog = QuakeNotify(FakeBot(channels))
        return cog, channels

    async def test_prompt_then_detail_and_dedup(self):
        cog, channels = self.make_cog()
        item = quake_item(points=[nagano_point("茅野市葛井公園", 30)])
        await cog.handle_quake(item)
        self.assertEqual(len(channels[100].sent), 1)
        self.assertEqual(len(channels[200].sent), 1)
        await cog.handle_quake(item)  # 同じ type の再送は増えない
        self.assertEqual(len(channels[100].sent), 1)
        detail = quake_item(issue_type="DetailScale",
                            points=[nagano_point("茅野市葛井公園", 30)])
        await cog.handle_quake(detail)
        self.assertEqual(len(channels[100].sent), 1)  # 詳細は初報への返信
        self.assertEqual(len(channels[100].sent[0].replies), 1)
        self.assertEqual(len(channels[200].sent[0].replies), 1)
        await cog.handle_quake(detail)
        self.assertEqual(len(channels[100].sent[0].replies), 1)

    async def test_scale2_first_report_is_scale_and_destination(self):
        cog, channels = self.make_cog()
        item = quake_item(max_scale=20, hypo_name="静岡県中部",
                          issue_type="ScaleAndDestination", points=[])
        await cog.handle_quake(item)
        self.assertEqual(len(channels[100].sent), 1)
        self.assertEqual(len(channels[200].sent), 0)

    async def test_destination_ignored_and_everyone(self):
        cog, channels = self.make_cog()
        await cog.handle_quake(quake_item(issue_type="Destination"))
        self.assertEqual(len(channels[100].sent), 0)
        big = quake_item(max_scale=45, points=[nagano_point("松本市丸の内", 45)])
        await cog.handle_quake(big)
        self.assertTrue(channels[200].sent[0].content.startswith("@everyone"))
        self.assertFalse(channels[100].sent[0].content.startswith("@everyone"))


class EewFlowTests(unittest.IsolatedAsyncioTestCase):
    def make_cog(self):
        channels = {100: FakeChannel(100), 200: FakeChannel(200)}
        cog = QuakeNotify(FakeBot(channels))
        return cog, channels

    def future_item(self, seconds=30, **kwargs):
        now = datetime.now(JST)
        arrival = (now + timedelta(seconds=seconds)).strftime("%Y/%m/%d %H:%M:%S")
        areas = [
            {"pref": "長野", "name": "長野県中部", "scaleFrom": 45, "scaleTo": 50,
             "kindCode": "19", "arrivalTime": arrival},
        ]
        return eew_item(areas=areas, **kwargs)

    async def test_post_update_cancel(self):
        cog, channels = self.make_cog()
        await cog.handle_eew(self.future_item())
        self.assertEqual(len(channels[200].sent), 1)
        self.assertEqual(len(cog._eew_states), 1)
        await cog.handle_eew(self.future_item(serial="2"))  # 続報は新規投稿しない
        self.assertEqual(len(channels[200].sent), 1)
        state = next(iter(cog._eew_states.values()))
        self.assertEqual(state["serial"], 2)
        await cog.handle_eew(self.future_item(serial="3", cancelled=True))
        self.assertEqual(len(cog._eew_states), 0)
        self.assertIn("取り消されました", channels[200].sent[0].content)
        await cog.handle_eew(self.future_item(serial="4"))  # 終了後は再投稿しない
        self.assertEqual(len(channels[200].sent), 1)

    async def test_below_threshold_not_posted(self):
        cog, channels = self.make_cog()
        item = self.future_item()
        item["areas"][0]["scaleFrom"] = 30
        await cog.handle_eew(item)
        self.assertEqual(len(channels[200].sent), 0)

    async def test_countdown_reaches_arrival(self):
        cog, channels = self.make_cog()
        await cog.handle_eew(self.future_item(seconds=1))
        self.assertEqual(len(cog._eew_states), 1)
        for _ in range(60):
            if not cog._eew_states:
                break
            await asyncio.sleep(0.1)
        self.assertEqual(len(cog._eew_states), 0)
        self.assertIn("到達予想時刻", channels[200].sent[0].content)
        self.assertIn("過ぎました", channels[200].sent[0].content)


class DebugItemTests(unittest.TestCase):
    NOW = datetime(2026, 12, 6, 18, 0, 0, tzinfo=JST)

    def test_debug_quake_items(self):
        self.assertEqual(quake_targets(debug_quake_item("nationwide", self.NOW)),
                         (True, False))
        nationwide, nagano = quake_targets(debug_quake_item("nagano", self.NOW))
        self.assertTrue(nagano)

    def test_debug_eew_item(self):
        item = debug_eew_item(self.NOW)
        targeted = targeted_nagano_areas(item)
        self.assertEqual(len(targeted), 2)
        arrival = parse_p2p_time(primary_area(targeted)["arrivalTime"])
        self.assertEqual((arrival - self.NOW).total_seconds(), 75)
        self.assertTrue(item["issue"]["eventId"].startswith("debug-"))


class DebugFlowTests(unittest.IsolatedAsyncioTestCase):
    def make_cog(self):
        channels = {100: FakeChannel(100), 200: FakeChannel(200)}
        cog = QuakeNotify(FakeBot(channels))
        return cog, channels

    async def test_debug_nagano_only_and_prefix(self):
        cog, channels = self.make_cog()
        now = datetime.now(JST)
        await cog.handle_quake(debug_quake_item("nagano", now),
                               debug=True, only_role="nagano")
        self.assertEqual(len(channels[100].sent), 0)
        self.assertEqual(len(channels[200].sent), 1)
        self.assertTrue(channels[200].sent[0].content.startswith("【テスト送信】"))

    async def test_debug_suppresses_everyone_and_dedup_isolated(self):
        cog, channels = self.make_cog()
        big = quake_item(max_scale=45, points=[nagano_point("松本市丸の内", 45)])
        await cog.handle_quake(big, debug=True)
        self.assertFalse(channels[200].sent[0].content.startswith("@everyone"))
        await cog.handle_quake(big)  # 本番の重複排除には影響しない
        self.assertEqual(len(channels[200].sent), 2)
        self.assertTrue(channels[200].sent[1].content.startswith("@everyone"))

    async def test_debug_eew(self):
        cog, channels = self.make_cog()
        await cog.handle_eew(debug_eew_item(datetime.now(JST)), debug=True)
        self.assertEqual(len(channels[200].sent), 1)
        self.assertTrue(channels[200].sent[0].content.startswith("【テスト送信】"))
        self.assertFalse(channels[200].sent[0].content.startswith("@everyone"))
        state = next(iter(cog._eew_states.values()))
        self.assertTrue(state["debug"])
        state["task"].cancel()


class ConfigTests(unittest.TestCase):
    def test_default_channel_ids_when_env_missing(self):
        bot = SimpleNamespace(config={})
        cog = QuakeNotify(bot)
        self.assertEqual(cog.nationwide_id, DEFAULT_NATIONWIDE_CHANNEL_ID)
        self.assertEqual(cog.nagano_id, DEFAULT_NAGANO_CHANNEL_ID)
        self.assertEqual(cog.nationwide_id, 1579056501623103529)
        self.assertEqual(cog.nagano_id, 1579056525043966003)
        self.assertTrue(cog.enabled)

    def test_env_overrides_defaults(self):
        bot = SimpleNamespace(config={"QUAKE_CHANNEL_NATIONWIDE_ID": "100",
                                      "QUAKE_CHANNEL_NAGANO_ID": "200"})
        cog = QuakeNotify(bot)
        self.assertEqual(cog.nationwide_id, 100)
        self.assertEqual(cog.nagano_id, 200)


class QuakeMapTests(unittest.TestCase):
    def test_render_quake_png(self):
        data = quake_map.render_map((35.9, 138.0, "長野県南部"),
                                    quake_map.circles_for_quake(35.9, 138.0, 30))
        self.assertTrue(data.startswith(b"\x89PNG"))
        self.assertGreater(len(data), 10000)

    def test_circles_for_eew_groups_by_prefecture(self):
        areas = [
            {"pref": "熊本", "name": "熊本県熊本", "scaleFrom": 40, "scaleTo": 99},
            {"pref": "熊本", "name": "熊本県天草・芦北", "scaleFrom": 45, "scaleTo": 99},
            {"pref": "長野", "name": "長野県中部", "scaleFrom": 50, "scaleTo": 55},
        ]
        circles = quake_map.circles_for_eew(areas)
        scales = sorted(c[2] for c in circles)
        self.assertEqual(scales, [45, 50])  # 熊本は最大値に集約、長野県中部は地域点

    def test_pref_full_name(self):
        self.assertEqual(quake_map.pref_full_name("長野"), "長野県")
        self.assertEqual(quake_map.pref_full_name("東京"), "東京都")
        self.assertEqual(quake_map.pref_full_name("大阪"), "大阪府")
        self.assertEqual(quake_map.pref_full_name("北海道"), "北海道")


if __name__ == "__main__":
    unittest.main()
