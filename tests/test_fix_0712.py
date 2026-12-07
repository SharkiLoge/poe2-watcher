"""Тесты правки 07.12: дайджест без обрезки списков + разбор восхождений poe2db.
Запуск из папки watcher:  python -m unittest tests.test_fix_0712 -v
Сеть и Telegram не трогаются: страницы poe2db — сохранённые копии в tests/fixtures (снято 07.12.2026)."""
import argparse
import io
import json
import os
import re
import sys
import unittest
from contextlib import redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import watcher as W  # noqa: E402

FIX = os.path.join(HERE, "fixtures")
TG_HARD = 4096


def fixture(name):
    with open(os.path.join(FIX, name), encoding="utf-8") as f:
        return f.read()


def make_run(state=None):
    with open(os.path.join(os.path.dirname(HERE), "config.json"), encoding="utf-8") as f:
        cfg = json.load(f)
    args = argparse.Namespace(dry_run=True, no_seed=False, digest_now=True, test_message=None, only="", state=None)
    return W.Run(cfg, state if state is not None else {}, args)


class FakeResp:
    def __init__(self, text):
        self.text, self.ok, self.status_code = text, True, 200


def fake_get(pages):
    def get(source, url, **kw):
        key = url.rsplit("/", 1)[-1] or "HOME"
        if key not in pages:
            return None
        v = pages[key]
        return FakeResp(v) if isinstance(v, str) else v
    return get


# ---------------------------------------------------------------- баг 2: poe2db
class Poe2dbParse(unittest.TestCase):
    def test_ascendancy_page_live(self):
        got = W.poe2db_ascendancies(fixture("poe2db_asc_us.html"))
        classes = {h for k, h, n, c in got if k == "class"}
        asc = {h: (n, c) for k, h, n, c in got if k == "ascendancy"}
        self.assertEqual(len(classes), 12, classes)                 # «Ascendancy Classes /12»
        self.assertEqual(asc["Deadeye"], ("Deadeye", "Ranger"))
        self.assertEqual(asc["Spirit_Walker"], ("Spirit Walker", "Huntress"))
        self.assertEqual(asc["Disciple_of_Varashta"][1], "Sorceress")
        self.assertEqual(asc["Abyssal_Lich"][1], "Witch")
        self.assertEqual(asc["Gemling_Legionnaire"], ("Gemling Legionnaire", "Mercenary"))
        self.assertGreaterEqual(len(asc), 20)
        for bad in ("Elemental_Surge", "Kelaris_Malediction", "Navira%2C_the_Last_Mirage"):   # геммы — не восхождения
            self.assertNotIn(bad, asc)
        for h, (n, c) in asc.items():
            self.assertTrue(n and c, h)

    def test_old_and_mixed_markup(self):
        got = W.poe2db_ascendancies(fixture("poe2db_asc_oldformat.html"))
        self.assertEqual(got, [("class", "Ranger", "Ranger", "Ranger"),
                               ("ascendancy", "Deadeye", "Deadeye", "Ranger"),
                               ("ascendancy", "Pathfinder", "Pathfinder", "Ranger")])

    def test_version_page(self):
        got = W.poe2db_version_news(fixture("poe2db_version_us.html"))
        asc = {(n, c, h) for k, h, n, c in got if k == "ascendancy"}
        self.assertEqual(asc, {("Knight", "Duelist", "Knight"), ("Master-at-Arms", "Duelist", "Master-at-Arms"),
                               ("Assassin", "Shadow", "Assassin"), ("Infiltrator", "Shadow", "Infiltrator")})
        self.assertEqual({n for k, h, n, c in got if k == "class"}, {"Duelist", "Shadow"})

    def test_broken_pages_parse_empty(self):
        self.assertEqual(W.poe2db_ascendancies(fixture("poe2db_broken.html")), [])
        self.assertEqual(W.poe2db_version_news(fixture("poe2db_broken.html")), [])


class Poe2dbCheck(unittest.TestCase):
    PAGES = {"HOME": fixture("poe2db_home_us.html"), "Ascendancy_class": fixture("poe2db_asc_us.html"),
             "Version_1.0.0": fixture("poe2db_version_us.html")}

    def state_like_live(self):
        """Как state бота на 07.12 14:23 UTC: старый разбор, часть восхождений и геммы-«восхождения» в seen."""
        seen = {f"version:{v}": 1 for v in ("0.5.4", "0.5.5", "0.5.5e", "1.0.0")}
        for k in ("ascendancy:Deadeye", "ascendancy:Elemental_Surge", "ascendancy:Navira%2C_the_Last_Mirage",
                  "class:Shadow", "class:Duelist", "class:Monk"):
            seen[k] = 1
        return {"seen": {"poe2db": seen}}

    def run_check(self, state, pages=None):
        run = make_run(state)
        run.get = fake_get(pages or self.PAGES)
        W.time.sleep = lambda s: None
        out = io.StringIO()
        with redirect_stdout(out):
            W.check_poe2db(run)
        return run, out.getvalue()

    def asc_pushes(self, run):
        return [t for t in run.urgent if "восхождение" in t or "новый класс" in t]

    def test_new_ascendancies_pushed_with_name_class_link(self):
        run, log = self.run_check(self.state_like_live())
        pushes = self.asc_pushes(run)
        self.assertEqual(len(pushes), 4, pushes)               # Ranger и прочие старые классы — не «новые»
        joined = "\n".join(pushes)
        for name, cls in (("Knight", "Duelist"), ("Master-at-Arms", "Duelist"), ("Assassin", "Shadow"), ("Infiltrator", "Shadow")):
            self.assertIn(f"poe2db: новое восхождение — {name} (класс {cls})", joined)
        for p in pushes:
            self.assertRegex(p, r"https://poe2db\.tw/us/\S+")
        seen = run.state["seen"]["poe2db"]
        self.assertNotIn("ascendancy:Elemental_Surge", seen)    # геммы-«восхождения» убраны
        self.assertIn("ascendancy:Pathfinder", seen)
        self.assertEqual(run.state["poe2db"]["asc_parser"], 2)
        self.assertIn("разбор восхождений v2", log)
        # следующий прогон через 30 мин — повторов нет
        run.state["poe2db"]["last"] = 0
        run2, _ = self.run_check(run.state)
        self.assertEqual(self.asc_pushes(run2), [])

    def test_new_ascendancy_on_class_page_after_migration(self):
        run, _ = self.run_check(self.state_like_live())
        st = run.state
        st["poe2db"]["last"] = 0
        page = fixture("poe2db_asc_us.html").replace(
            'href="/us/Pathfinder">Pathfinder</a></figcaption></figure>',
            'href="/us/Pathfinder">Pathfinder</a></figcaption></figure>'
            '<figure><figcaption><a class="Ranger" data-hover="?s=x" href="/us/Warden">Warden</a></figcaption></figure>', 1)
        run2, _ = self.run_check(st, {**self.PAGES, "Ascendancy_class": page})
        self.assertEqual(self.asc_pushes(run2),
                         ["🧬 poe2db: новое восхождение — Warden (класс Ranger)\n<i>poe2db.tw (датамайн)</i> · https://poe2db.tw/us/Warden"])

    def test_broken_page_does_not_stop_run(self):
        pages = {**self.PAGES, "Ascendancy_class": fixture("poe2db_broken.html")}
        run, log = self.run_check(self.state_like_live(), pages)
        self.assertIn("Ascendancy_class: восхождения не найдены", log)
        self.assertEqual(len(self.asc_pushes(run)), 4)          # патчноут версии разобран всё равно
        # разбор падает с исключением — тоже лог, не исключение наружу
        orig = W.poe2db_ascendancies
        W.poe2db_ascendancies = lambda page: 1 / 0
        try:
            run, log = self.run_check(self.state_like_live())
        finally:
            W.poe2db_ascendancies = orig
        self.assertIn("Ascendancy_class: ZeroDivisionError", log)
        self.assertEqual(len(self.asc_pushes(run)), 4)
        # страница не ответила (HTTP-ошибка) — тоже дальше
        run, _ = self.run_check(self.state_like_live(), {k: v for k, v in self.PAGES.items() if k != "Version_1.0.0"})
        self.assertEqual(self.asc_pushes(run), [])


# ---------------------------------------------------------------- баг 1: дайджест
def digest_state(n_list=45, n_reddit=30, n_live=12, n_comp=6):
    d, ts = {}, 2_000_000_000
    long_url = "https://www.youtube.com/watch?v=" + "x" * 11 + "&t=123s&list=PL" + "y" * 30
    for i in range(n_list):
        d[f"yt_list|v{i}"] = {"sec": "yt_list", "ok": 1, "text": f"Канал {i}: Path of Exile 2 build guide номер {i:03d} " + "—" * 60,
                              "url": long_url + f"&n={i}", "score": 10_000 - i, "ts": ts}
    for i in range(n_reddit):
        d[f"reddit|r{i}"] = {"sec": "reddit", "text": f"Reddit пост {i:03d} про PoE 2 & <теги> " + "ж" * 80,
                             "url": f"https://www.reddit.com/r/PathOfExile2/comments/abc{i}/", "score": 900 - i, "ts": ts}
    for i in range(n_live):
        d[f"yt_live|l{i}"] = {"sec": "yt_live", "text": f"Стрим {i:03d}: длинное название стрима " + "s" * 90,
                              "url": f"https://youtu.be/live{i}", "score": 50 - i, "ts": ts,
                              "sub": [f"{h}:00:00 пик повторов {h}" for h in range(1, 9)]}
    for i in range(n_comp):
        d[f"yt_comp|c{i}"] = {"sec": "yt_comp", "text": f"Компиляция {i:03d}", "url": f"https://youtu.be/comp{i}",
                              "score": 5 - i, "ts": ts}
    return {"digest": d}


class Digest(unittest.TestCase):
    def test_all_items_delivered_and_under_limit(self):
        run = make_run(digest_state())
        parts = W.build_digest(run)
        total = 45 + 30 + 12 + 6
        self.assertGreater(len(parts), 3)
        for p in parts:
            self.assertLessEqual(W.tg_len(p), TG_HARD)
            self.assertLessEqual(W.tg_len(p), W.TG_LIMIT)
            self.assertNotIn("и ещё", p)
        text = "\n".join(parts)
        bullets = [ln for ln in text.split("\n") if ln.startswith("• ")]
        self.assertEqual(len(bullets), total)
        for i in range(45):
            self.assertEqual(text.count(f"номер {i:03d} "), 1, i)
        for i in range(30):
            self.assertEqual(text.count(f"Reddit пост {i:03d} "), 1, i)
        for i in range(12):
            self.assertEqual(text.count(f"Стрим {i:03d}:"), 1, i)
        self.assertEqual(text.count("↳"), 12 * 6)              # 6 пиков на стрим — как было
        # порядок как раньше: по разделам SECTION_TITLES, внутри — по score
        order = [int(m) for m in re.findall(r"номер (\d{3}) ", text)]
        self.assertEqual(order, sorted(order))
        self.assertLess(text.index("Reddit пост 000"), text.index("номер 000"))
        # пункт не разорван: «↳» каждого стрима — в том же сообщении, что и сам стрим
        for p in parts:
            lines = p.split("\n")
            if lines and lines[0].lstrip().startswith("↳"):
                self.fail("сообщение начинается с хвоста пункта")
        for i in range(12):
            p = next(x for x in parts if f"Стрим {i:03d}:" in x)
            self.assertIn("пик повторов 6", p.split(f"Стрим {i:03d}:", 1)[1].split("• ")[0])
        # заголовок раздела не висит в конце сообщения без пунктов
        for p in parts:
            last = [ln for ln in p.split("\n") if ln.strip()][-1]
            self.assertFalse(last.startswith("<b>") and not last.startswith("<b>Дайджест"), last)
        self.assertTrue(parts[0].startswith("📌 <b>Дайджест PoE 2"))

    def test_small_digest_one_message(self):
        run = make_run(digest_state(3, 2, 1, 1))
        parts = W.build_digest(run)
        self.assertEqual(len(parts), 1)
        self.assertNotIn("продолжение", parts[0])

    def test_empty_digest(self):
        parts = W.build_digest(make_run({"digest": {}}))
        self.assertEqual(len(parts), 1)
        self.assertIn("За день ничего заметного", parts[0])

    def test_send_digest_dry(self):
        run = make_run(digest_state())
        out = io.StringIO()
        with redirect_stdout(out):
            W.maybe_digest(run)
        sent = out.getvalue().split("----- в Telegram ушло бы -----")[1:]
        self.assertEqual(len(sent), len(W.build_digest(run)))
        self.assertTrue(all(W.tg_len(s.strip()) <= TG_HARD for s in sent))


class Split(unittest.TestCase):
    def test_long_push_split_on_names(self):
        names = [f"Уник номер {i}" for i in range(400)]
        text = f"🧬 poe2db: новые уники ({len(names)}) — " + ", ".join(names) + "\n<i>poe2db.tw</i> · https://poe2db.tw/us/X"
        parts = W.split_message(text)
        self.assertGreater(len(parts), 1)
        self.assertTrue(all(W.tg_len(p) <= W.TG_LIMIT for p in parts))
        joined = ", ".join(parts)
        for n in names:                                         # каждое имя ровно один раз, ни одно не разрезано
            self.assertEqual(len(re.findall(re.escape(n) + r"(?=,|\n|$)", joined)), 1, n)
        self.assertTrue(parts[-1].endswith("https://poe2db.tw/us/X"))

    def test_mass_urgent_split_between_pushes(self):
        run = make_run({})
        run.urgent = [f"🔥 пуш {i}: " + "т" * 300 + f"\n<i>источник</i> · https://ex.com/{i}" for i in range(40)]
        out = io.StringIO()
        with redirect_stdout(out):
            W.flush_urgent(run)
        sent = out.getvalue().split("----- в Telegram ушло бы -----")[1:]
        self.assertGreater(len(sent), 1)
        self.assertTrue(all(W.tg_len(s.strip()) <= TG_HARD for s in sent))
        for i in range(40):
            self.assertEqual(sum(f"🔥 пуш {i}:" in s for s in sent), 1)
            s = next(s for s in sent if f"🔥 пуш {i}:" in s)
            self.assertIn(f"https://ex.com/{i}", s)             # пуш не разорван между сообщениями

    def test_short_untouched(self):
        self.assertEqual(W.split_message("abc\n\ndef"), ["abc\n\ndef"])


if __name__ == "__main__":
    unittest.main()
