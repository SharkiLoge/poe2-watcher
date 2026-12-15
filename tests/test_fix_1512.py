"""Тесты правки 15.12: группа «клипы» — 🔥 «Клип стреляет» по норме канала, ники стримеров, одна строка в дайджесте.
Запуск из папки watcher:  python -m unittest tests.test_fix_1512 -v
Сеть и Telegram не трогаются (HEAD /shorts подменён); названия — живые из RSS каналов 14–15.12.2026."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import clips as C  # noqa: E402
import watcher as W  # noqa: E402
from tests.test_fix_1112 import make_run  # noqa: E402

PE = "UC1lYyGJ84cfichYCVkkdfVw"   # PoeEnhancer
EA = "UCqFftuISNP9zT2TFkHnDNJg"   # Exiled Again


class Head:
    status_code = 200


def run_():
    r = make_run(state={"clips": {"tw_watch": {"names": ["fubgun", "Zizaran", "Ruetoo", "Alkaizerx", "Mathil1"]}}})
    r.http.head = lambda *a, **k: Head()
    return r


def video(run, cid, name, title, views, age_h, kind=None):
    return {"c": cid, "n": name, "t": title, "p": int(run.ts - age_h * 3600), "v": views, "poe2": True, "a": 0, "s": 0,
            "k": kind}


class Nicks(unittest.TestCase):
    def test_formats(self):
        r = run_()
        cases = {
            "Steelmage   good log": ["Steelmage"],                                          # POEClipZ
            "desenjoyer   Fast HC Beast Ever": ["desenjoyer"],
            "Angormus Loses Level 96 Character in Path of Exile 2 | #Angormus #PathOfExile2 #poe2": ["Angormus"],
            "Lightning Arrow Clears Game With White Bow Auto Attacks | #DarthMicrotransaction #PathOfExile2":
                ["DarthMicrotransaction"],
            "[POE 2 CLIPS] minus 10 div - xthefarmerx": ["xthefarmerx"],
            "Складик боров пищит про дпс in PoE 2 1.0 #poe2": ["Skladic"],                  # кириллица, алиас
            "Свинке Агроморфу дали Хедхантер PoE 2 1.0 #pathofexile2": ["AgroMorph"],        # падеж
            "Ruetoo hates GGG in PoE 2 1.0 #pathofexile2": ["Ruetoo"],
            "DSlily goes mad in Path of exile 2 #poe2": ["ds_lily"],
            "Alkaizer ONESHOT boss on NEW CLASS #pathofexile2": ["Alkaizerx"],
            "Fubgun 5 mirrors gamble Path of Exile 3.30 #pathofexile2": ["Fubgun"],
            "Cyclone Melts Bosses in PoE 2 1.0 #poe2": [],
            "PoE2 Players Are Finding The Most Broken Builds Already": [],
            "0.3 voice lines are great | #lesmall on #Twitch #poe2 #ARPG": ["lesmall"],
        }
        for title, want in cases.items():
            self.assertEqual(W.clip_nicks(r, title), want, title)

    def test_no_word_inside_word(self):
        r = run_()
        self.assertEqual(W.clip_nicks(r, "ОземпикБота В ШОКЕ от НОВОГО КЛАССА"), [])   # «Бота» внутри слова — нет
        self.assertEqual(W.clip_nicks(r, "Quins Cyberpunk playthrough"), [])          # «Quin» — только целым словом


class Rule(unittest.TestCase):
    def test_with_history_3x(self):
        r = run_()
        samples = [800] * 10                       # норма 800 за 6 ч
        d = video(r, PE, "PoeEnhancer", "Cyclone Melts Bosses in PoE 2 1.0 #poe2", 3600, 4.0)
        W.clip_check(r, "AcHHqev3G6o", d, samples, None, 4.0)   # ожидание за 4 ч ≈ 626 → 3× ≈ 1.9K, порог 3000
        self.assertEqual(d["a"], 1)
        self.assertEqual(len(r.urgent), 1)
        msg = r.urgent[0]
        self.assertIn("Клип стреляет", msg)
        self.assertIn("YouTube Shorts · PoeEnhancer", msg)
        self.assertIn("3.6K просмотров за 4.0 ч", msg)
        self.assertIn("быстрее нормы канала (~800 за 6 ч)", msg)
        self.assertIn("Стример: в названии нет", msg)
        self.assertIn("https://www.youtube.com/watch?v=AcHHqev3G6o", msg)
        self.assertTrue(r.was_sent("yt:AcHHqev3G6o"))
        self.assertEqual(r.state["digest"]["yt_clip|AcHHqev3G6o"]["fired"], 1)

    def test_with_history_below(self):
        r = run_()
        d = video(r, PE, "PoeEnhancer", "Складик боров пищит про дпс in PoE 2 1.0 #poe2", 1900, 6.0)
        W.clip_check(r, "Bt5m2vVGC6Q", d, [800] * 10, None, 6.0)   # 1.9K < 3000 и < 3× 800
        self.assertEqual(r.urgent, [])
        self.assertEqual(d["a"], 0)
        d = video(r, EA, "Exiled Again", "PoE2 Players Are Finding The Most Broken Builds Already", 150000, 6.0)
        W.clip_check(r, "4OiLqk79OwY", d, [70000] * 10, None, 6.0)  # 2.1× нормы — не 3×
        self.assertEqual(r.urgent, [])

    def test_bootstrap_counts_as_history(self):
        r = run_()
        d = video(r, PE, "PoeEnhancer", "Ruetoo hates GGG in PoE 2 1.0 #pathofexile2", 4000, 2.0)
        W.clip_check(r, "JWB-iQey5c0", d, [], {"v": 783, "n": 10}, 2.0)   # заготовка из 10 роликов — история есть
        self.assertEqual(len(r.urgent), 1)
        self.assertIn("Стример: <b>Ruetoo</b>", r.urgent[0])

    def test_no_history_5000_in_6h(self):
        r = run_()
        d = video(r, PE, "PoeEnhancer", "x PoE 2", 4900, 3.0)
        W.clip_check(r, "a1", d, [5, 5, 5], {"v": 10, "n": 4}, 3.0)     # < 10 роликов: нужен порог 5000
        self.assertEqual(r.urgent, [])
        d = video(r, PE, "PoeEnhancer", "x PoE 2", 5200, 3.0)
        W.clip_check(r, "a2", d, [5, 5, 5], {"v": 10, "n": 4}, 3.0)
        self.assertEqual(len(r.urgent), 1)
        self.assertIn("у канала нет истории", r.urgent[0])
        d = video(r, PE, "PoeEnhancer", "x PoE 2", 9000, 7.0)
        W.clip_check(r, "a3", d, [], None, 7.0)                           # старше 6 ч — нет
        self.assertEqual(len(r.urgent), 1)

    def test_single_streamer_channel_nick(self):
        r = run_()
        d = video(r, "UC_8Snc__m__BwwjN6kTUYiQ", "poe bota_лучшее", "ЛОВУШЕЧКА ОКАЗАЛАСЬ ВИЛКОЙ...", 12000, 2.0)
        W.clip_check(r, "1ROWHYBwX0A", d, [3300] * 10, None, 2.0)
        self.assertIn("Стример: <b>pathofexilebota</b>", r.urgent[0])

    def test_react_link_and_one_push(self):
        r = run_()
        d = video(r, PE, "PoeEnhancer", "Alkaizer ONESHOT boss on NEW CLASS #pathofexile2", 9000, 2.0,
                  kind=["react", "SRCvid12345"])
        W.clip_check(r, "69N9JqnfHVE", d, [800] * 10, None, 2.0)
        self.assertIn("Первоисточник (ссылка в описании): https://www.youtube.com/watch?v=SRCvid12345", r.urgent[0])
        self.assertIn("Стример: <b>Alkaizerx</b>", r.urgent[0])
        d["a"] = 0
        W.clip_check(r, "69N9JqnfHVE", d, [800] * 10, None, 3.0)         # второй раз — нет
        self.assertEqual(len(r.urgent), 1)


class Digest(unittest.TestCase):
    def test_one_line_and_legacy_dropped(self):
        r = run_()
        r.digest("yt_clip", "v1", "POEClipZ: Steelmage   good log", "u1", cid="UCyGYBCIwpVZYEqhJzTITTBg")
        r.digest("yt_clip", "v2", "ExileRecap: x", "u2", cid="UCNktsOS2HOn7GvmUuFVIfaQ")
        r.digest("yt_list", "v3", "POEClipZ: crouching tuna   poe 2 launch cosplay", "u3")          # накоплено до правки
        r.digest("yt_comp", "v4", "Компиляция Exiled Again", "u4")
        r.digest("yt_list", "v5", "Fubgun: Best build", "u5", title="Best build PoE 2", cid="UCPC9EGNDaVOJJyavLfVQpZg", ok=1)
        text = "\n".join(W.build_digest(r))
        self.assertIn("🎬 клипы: 2 новых, ничего не выстрелило", text)
        self.assertNotIn("crouching tuna", text)
        self.assertNotIn("Компиляция Exiled Again", text)
        self.assertIn("Fubgun: Best build", text)
        r.state["digest"]["yt_clip|v1"]["fired"] = 1
        self.assertIn("🎬 клипы: 2 новых, выстрелило 1", "\n".join(W.build_digest(r)))

    def test_stream_with_peaks_kept(self):
        r = run_()
        r.digest("yt_live", "s1", "Стрим Empyriangaming: Abyss juicing time", "u", sub=["Пик 1:02:03 — u&t=3723s"])
        r.digest("yt_live", "s2", "Стрим Empyriangaming: Day 3", "u")
        text = "\n".join(W.build_digest(r))
        self.assertIn("Abyss juicing time", text)
        self.assertNotIn("Day 3", text)


class Config(unittest.TestCase):
    def test_group(self):
        r = run_()
        g = W.clip_channels(r)
        for cid in (PE, EA, "UCx6GR83AbXiSX2gesCxSPPw", "UCyGYBCIwpVZYEqhJzTITTBg", "UCNktsOS2HOn7GvmUuFVIfaQ"):
            self.assertIn(cid, g)
        ids = [c["id"] for c in r.cfg["youtube"]["channels"]]
        self.assertEqual(len(ids), len(set(ids)), "канал в списке дважды")

    def test_poe_any(self):
        r = run_()
        bota = next(c for c in r.cfg["youtube"]["channels"] if c["id"] == "UC_8Snc__m__BwwjN6kTUYiQ")
        self.assertTrue(W.clip_poe2(r, bota, "ЛОВУШЕЧКА ОКАЗАЛАСЬ ВИЛКОЙ...", "", 0.4))
        self.assertFalse(W.clip_poe2(r, bota, "ДАЛИ ОРЕХ ЗА ПОМПУ В Path of Exile 3.30", "", 0.4))   # явный PoE 1
        poeclipz = next(c for c in r.cfg["youtube"]["channels"] if c["id"] == "UCyGYBCIwpVZYEqhJzTITTBg")
        self.assertFalse(W.clip_poe2(r, poeclipz, "Hyjal Raid today! Arcane Mage", "", 0.1))      # без флага — как было

    def test_clips_module_skips_group(self):
        r = run_()
        left = {c["id"] for c in C.yt_channels(r)}
        self.assertNotIn(PE, left)
        self.assertNotIn(EA, left)
        self.assertIn("UCPC9EGNDaVOJJyavLfVQpZg", left)   # Fubgun — не группа, clips.py следит как раньше


if __name__ == "__main__":
    unittest.main()
