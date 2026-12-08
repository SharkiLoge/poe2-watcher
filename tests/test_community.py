"""Тесты правки 08.12: новая платформа pathofexile2.com/community (патчноуты 1.0.0 вышли только там).
Запуск из папки watcher:  python -m unittest tests.test_community -v
Сеть и Telegram не трогаются: ответы ленты — в коде теста (поля как у живого API 08.12.2026)."""
import argparse
import datetime as dt
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import watcher as W  # noqa: E402


def make_run(state=None, no_seed=False):
    with open(os.path.join(os.path.dirname(HERE), "config.json"), encoding="utf-8") as f:
        cfg = json.load(f)
    args = argparse.Namespace(dry_run=True, no_seed=no_seed, digest_now=False, test_message=None, only="",
                              state=None, ggg_max_age_hours=None)
    return W.Run(cfg, state if state is not None else {}, args)


class Resp:
    def __init__(self, data, status=200):
        self.status_code, self.ok, self._data = status, status == 200, data

    def json(self):
        return self._data


def post(pid, title, tag, staff=True, hours_ago=1.0, run=None):
    t = (run.t if run else W.now_utc()) - dt.timedelta(hours=hours_ago)
    return {"id": pid, "title": title, "type": "patch_notes" if tag == "patch-notes" else "text",
            "createTime": t.strftime("%Y-%m-%dT%H:%M:%S+00:00"), "locale": "en_US", "tags": [{"id": tag}],
            "author": {"name": ("Stacey_GGG#0000" if staff else "Player#1234"), "staff": staff}, "commentCount": 3}


def feed(run, by_tag):
    """run.get для ленты: by_tag[тег] — список постов, Resp или None (сбой)."""
    calls = []

    def get(source, url, params=None, **kw):
        tag = dict(params)["tags[]"]
        calls.append(dict(params))
        v = by_tag.get(tag, [])
        if v is None or isinstance(v, Resp):
            return v
        return Resp({"data": v, "meta": {}})
    run.get = get
    return calls


class Community(unittest.TestCase):
    def known(self, run):
        """Источник уже есть в state — обычный прогон, не первичное заполнение."""
        run.state["seen"]["poe2community"] = {"1": run.ts}
        run._known_sources.add("poe2community")

    def test_patch_notes_hotfix_and_announcement_pushed(self):
        run = make_run()
        self.known(run)
        calls = feed(run, {"patch-notes": [post(700, "1.0.0b Hotfix", "patch-notes", run=run),
                                           post(683, "Content Update 1.0.0 — Path of Exile 2: Full Release",
                                                "patch-notes", hours_ago=2, run=run)],
                           "announcement": [post(701, "Server Restart", "announcement", run=run)]})
        W.check_poe2_community(run)
        text = "\n".join(run.urgent)
        self.assertEqual(len(run.urgent), 3, text)
        self.assertIn("🔥 GGG: 1.0.0b Hotfix", text)
        self.assertIn("https://pathofexile2.com/community/post/683", text)
        self.assertIn("🔥 GGG: Server Restart", text)
        self.assertIn("Stacey_GGG<", text.replace("Stacey_GGG</i>", "Stacey_GGG<"))   # без «#0000»
        self.assertNotIn("#0000", text)
        p = calls[0]
        self.assertEqual((p["locale"], p["sort"]), ("en_US", "new"))
        # второй прогон — ничего нового
        run.urgent = []
        W.check_poe2_community(run)
        self.assertEqual(run.urgent, [])

    def test_players_ignored_staff_in_mixed_tags(self):
        run = make_run()
        self.known(run)
        feed(run, {"patch-notes": [post(683, "Content Update 1.0.0", "patch-notes", run=run)],
                   "console": [post(800, "poe 2 patch notes leaked", "console", staff=False, run=run),
                               post(801, "Console Certification Update", "console", run=run),
                               post(802, "Xbox Hotfix 1.0.0c", "console", run=run)],
                   "racing": [post(803, "Race season starts", "racing", run=run)]})
        W.check_poe2_community(run)
        text = "\n".join(run.urgent)
        self.assertNotIn("leaked", text)                    # игрок — никуда
        self.assertIn("Xbox Hotfix 1.0.0c", text)           # сотрудник + ключевое слово — 🔥
        self.assertNotIn("Certification", text)
        dig = {v["text"] for v in run.state["digest"].values()}
        self.assertIn("Console Certification Update (console)", dig)   # сотрудник без ключевых слов — дайджест
        self.assertIn("Race season starts (racing)", dig)

    def test_old_posts_not_pushed(self):
        run = make_run()
        self.known(run)
        feed(run, {"patch-notes": [post(600, "0.5.5h Restart", "patch-notes", hours_ago=40, run=run)]})
        W.check_poe2_community(run)
        self.assertEqual(run.urgent, [])
        self.assertIn("GGG старше 36 ч", run.dropped)

    def test_first_run_seeds_known_posts_silently(self):
        run = make_run()                                    # источника нет в state — первый прогон
        run.cfg["ggg"]["community"]["seed_known_before"] = W.iso_z(run.t - dt.timedelta(minutes=30))
        feed(run, {"patch-notes": [post(683, "Content Update 1.0.0", "patch-notes", hours_ago=1, run=run),
                                   post(690, "1.0.0b Hotfix", "patch-notes", hours_ago=0.1, run=run)]})
        W.check_poe2_community(run)
        self.assertEqual(len(run.urgent), 1, run.urgent)    # 683 — молча (Олег знает), свежий хотфикс — пуш
        self.assertIn("1.0.0b Hotfix", run.urgent[0])
        self.assertEqual(set(run.state["seen"]["poe2community"]), {"683", "690"})

    def test_no_seed_pushes_everything_fresh(self):
        run = make_run(no_seed=True)
        feed(run, {"patch-notes": [post(683, "Content Update 1.0.0", "patch-notes", run=run)]})
        W.check_poe2_community(run)
        self.assertEqual(len(run.urgent), 1)

    def test_empty_everywhere_is_error(self):
        run = make_run()
        self.known(run)
        feed(run, {})
        W.check_poe2_community(run)
        self.assertIn("poe2community", run._failed)
        self.assertIn("пуста на всех тегах", run._failed["poe2community"][1])

    def test_http_errors_everywhere_is_error(self):
        run = make_run()
        self.known(run)

        def get(source, url, **kw):                         # как Run.get при 503: пишет сбой и отдаёт None
            run.error(source, "https://pathofexile2.com/internal-api/community/posts: HTTP 503")
            return None
        run.get = get
        W.check_poe2_community(run)
        self.assertIn("poe2community", run._failed)

    def test_same_news_old_forum_after_community_not_duplicated(self):
        run = make_run()
        self.known(run)
        feed(run, {"patch-notes": [post(710, "1.0.0c Hotfix", "patch-notes", run=run)]})
        W.check_poe2_community(run)
        W.ggg_push(run, "1.0.0c  hotfix", "форум: PoE 2 патчноуты", "https://www.pathofexile.com/forum/view-thread/1")
        self.assertEqual(len(run.urgent), 1, run.urgent)
        # и наоборот: старый форум раньше — новая платформа молчит
        run2 = make_run()
        self.known(run2)
        W.ggg_push(run2, "1.0.0d Hotfix", "форум: PoE 2 патчноуты", "https://www.pathofexile.com/forum/view-thread/2")
        feed(run2, {"patch-notes": [post(711, "1.0.0d Hotfix", "patch-notes", run=run2)]})
        W.check_poe2_community(run2)
        self.assertEqual(len(run2.urgent), 1, run2.urgent)

    def test_repeated_title_on_old_forum_not_suppressed(self):
        run = make_run()
        W.ggg_push(run, "Server Maintenance", "форум", "https://www.pathofexile.com/forum/view-thread/3")
        W.ggg_push(run, "Server Maintenance", "форум", "https://www.pathofexile.com/forum/view-thread/4")
        self.assertEqual(len(run.urgent), 2)


if __name__ == "__main__":
    unittest.main()
