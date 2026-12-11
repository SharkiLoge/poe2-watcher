"""Тесты правки 11.12: pathofexile2.com на en_US и ru_RU, GitHub GGG (дерево пассивок), Discord-анонсы.
Запуск из папки watcher:  python -m unittest tests.test_fix_1112 -v
Сеть и Telegram не трогаются: ответы — в коде теста (поля как у живых API 11.12.2026)."""
import argparse
import datetime as dt
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import watcher as W  # noqa: E402

GENERIC = "https://web.poecdn.com/public/news/2026-12-07/NewForumThumb.jpg"


def make_run(state=None, no_seed=False, dry=True):
    with open(os.path.join(os.path.dirname(HERE), "config.json"), encoding="utf-8") as f:
        cfg = json.load(f)
    args = argparse.Namespace(dry_run=dry, no_seed=no_seed, digest_now=False, test_message=None, only="",
                              state=None, ggg_max_age_hours=None)
    return W.Run(cfg, state if state is not None else {}, args)


class Resp:
    def __init__(self, data=None, status=200, content=b""):
        self.status_code, self.ok, self._data, self.content = status, status == 200, data, content

    def json(self):
        if self._data is None:
            raise ValueError("no json")
        return self._data


def tstr(run, minutes_ago):
    return (run.t - dt.timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%S+00:00")


def post(run, pid, title, loc, minutes_ago, thumb, tag="announcement", staff=True):
    return {"id": pid, "title": title, "createTime": tstr(run, minutes_ago), "locale": loc, "thumbnail": thumb,
            "tags": [{"id": tag}], "relatedLanguages": [],
            "author": {"name": "Kelly_GGG#0000" if staff else "Player#1", "staff": staff}}


def community(run, by_loc):
    """run.get для ленты: by_loc[язык][тег] — список постов."""
    calls = []

    def get(source, url, params=None, **kw):
        p = dict(params)
        calls.append(p)
        return Resp({"data": by_loc.get(p["locale"], {}).get(p["tags[]"], []), "meta": {}})
    run.get = get
    return calls


def known(run, locs=("en_US",)):
    """Источник уже есть в state — обычный прогон (как у живого бота до правки: читал только en_US)."""
    run.state["seen"]["poe2community"] = {"1": run.ts}
    run._known_sources.add("poe2community")
    if locs is not None:
        run.state["seen"]["poe2community_loc"] = {loc: run.ts for loc in locs}


class Locales(unittest.TestCase):
    def test_reads_both_locales(self):
        run = make_run()
        known(run, ("en_US", "ru_RU"))
        calls = community(run, {})
        W.check_poe2_community(run)
        self.assertEqual({c["locale"] for c in calls}, {"en_US", "ru_RU"})

    def test_en_only_post_pushed(self):
        """1420 «Full Release Item Filter Information» — только en_US, общая картинка."""
        run = make_run()
        known(run, ("en_US", "ru_RU"))
        community(run, {"en_US": {"announcement": [post(run, 1420, "Full Release Item Filter Information", "en_US", 20, GENERIC)]},
                        "ru_RU": {"announcement": [post(run, 1255, "Названия предметов", "ru_RU", 60 * 30, GENERIC)]}})
        W.check_poe2_community(run)
        self.assertEqual(len(run.urgent), 1, run.urgent)
        self.assertIn("🔥 GGG: Full Release Item Filter Information", run.urgent[0])
        self.assertIn("https://pathofexile2.com/community/post/1420", run.urgent[0])
        self.assertNotIn("только", run.urgent[0])
        run.urgent = []
        W.check_poe2_community(run)                    # повтор по id — нет
        self.assertEqual(run.urgent, [])

    def test_ru_only_post_pushed(self):
        """575 «Задержка публикации списка изменений 1.0 на русском языке» — только ru_RU."""
        run = make_run()
        known(run, ("en_US", "ru_RU"))
        community(run, {"ru_RU": {"announcement": [post(run, 575, "Задержка публикации списка изменений 1.0 на русском языке",
                                                        "ru_RU", 30, GENERIC)]}})
        W.check_poe2_community(run)
        self.assertEqual(len(run.urgent), 1, run.urgent)
        self.assertIn("🔥 GGG: Задержка публикации", run.urgent[0])
        self.assertIn("только RU", run.urgent[0])

    def test_translation_same_run_one_push(self):
        """1425 (en) и 1428 (ru) — одна новость, перевод через 11 с: один пуш, английский."""
        run = make_run()
        known(run, ("en_US", "ru_RU"))
        th = "https://web.poecdn.com/public/news/2026-12-11/LaunchSoonTwitter.jpg"
        community(run, {"en_US": {"announcement": [post(run, 1425, "Path of Exile 2 Fully Releases Soon", "en_US", 10, th)]},
                        "ru_RU": {"announcement": [post(run, 1428, "Полноценный запуск уже скоро", "ru_RU", 9.8, th)]}})
        W.check_poe2_community(run)
        self.assertEqual(len(run.urgent), 1, run.urgent)
        self.assertIn("Fully Releases Soon", run.urgent[0])

    def test_translation_next_run_silent(self):
        """Оригинал прислан прогоном раньше, перевод появился позже (FAQ 1.0: ru через 22 ч) — молчим."""
        run = make_run()
        known(run, ("en_US", "ru_RU"))
        th = "https://web.poecdn.com/public/news/2026-12-07/FullReleaseFAQTwitter.jpg"
        en = post(run, 93, "Path of Exile 2: 1.0 Full Release FAQ", "en_US", 22 * 60, th)
        community(run, {"en_US": {"announcement": [en]}})
        W.check_poe2_community(run)
        self.assertEqual(len(run.urgent), 1)
        run.urgent = []
        community(run, {"en_US": {"announcement": [en]},
                        "ru_RU": {"announcement": [post(run, 583, "Path of Exile 2: ЧаВо о полной версии 1.0", "ru_RU", 1, th)]}})
        W.check_poe2_community(run)
        self.assertEqual(run.urgent, [])
        self.assertIn("583", W.json.dumps(run.state["seen"]["poe2community"]))

    def test_generic_thumb_far_apart_not_twins(self):
        """Общая картинка у двух РАЗНЫХ новостей с разницей в сутки — это не перевод, обе пушем."""
        run = make_run()
        known(run, ("en_US", "ru_RU"))
        community(run, {"en_US": {"announcement": [post(run, 1420, "Full Release Item Filter Information", "en_US", 30, GENERIC),
                                                   post(run, 1253, "Item Names in English", "en_US", 60 * 23, GENERIC)]},
                        "ru_RU": {"announcement": [post(run, 1255, "Названия предметов на английском", "ru_RU", 60 * 23 - 0.2, GENERIC),
                                                  post(run, 1500, "Новая только русская новость", "ru_RU", 5, GENERIC)]}})
        W.check_poe2_community(run)
        text = "\n".join(run.urgent)
        self.assertIn("Item Filter", text)
        self.assertIn("Item Names in English", text)
        self.assertIn("Новая только русская новость", text)
        self.assertNotIn("Названия предметов", text)     # перевод 1253 (через 11 с) — молча
        self.assertEqual(len(run.urgent), 3, text)

    def test_first_run_of_new_locale_silent(self):
        """Живой бот до правки читал только en_US: в первом прогоне ru_RU всё, что уже в ленте, — молча."""
        run = make_run()
        known(run, locs=None)                            # state без poe2community_loc — как у боевого бота
        community(run, {"en_US": {"announcement": [post(run, 1425, "Fully Releases Soon", "en_US", 600, GENERIC)]},
                        "ru_RU": {"announcement": [post(run, 575, "Задержка русского патчноута", "ru_RU", 60, GENERIC),
                                                  post(run, 1428, "Полноценный запуск скоро", "ru_RU", 599.8, GENERIC)]}})
        run.state["seen"]["poe2community"]["1425"] = run.ts
        W.check_poe2_community(run)
        self.assertEqual(run.urgent, [])
        self.assertEqual(set(run.state["seen"]["poe2community_loc"]), {"en_US", "ru_RU"})
        # следующий прогон: новый ru-пост — пушем
        run.urgent = []
        community(run, {"ru_RU": {"announcement": [post(run, 1600, "Рестарт серверов", "ru_RU", 1, GENERIC)]}})
        W.check_poe2_community(run)
        self.assertEqual(len(run.urgent), 1, run.urgent)

    def test_ru_patch_notes_empty_is_not_error(self):
        run = make_run()
        known(run, ("en_US", "ru_RU"))
        community(run, {"en_US": {"patch-notes": [post(run, 683, "Content Update 1.0.0", "en_US", 3000, GENERIC, tag="patch-notes")],
                                  "announcement": [post(run, 93, "FAQ", "en_US", 5000, GENERIC)]},
                        "ru_RU": {"announcement": [post(run, 117, "Новый вид", "ru_RU", 5000, GENERIC)]}})
        W.check_poe2_community(run)
        self.assertEqual(run._failed, {})


def atom(entries, kind="commit"):
    out = ['<?xml version="1.0" encoding="UTF-8"?><feed xmlns="http://www.w3.org/2005/Atom">']
    for e in entries:
        out.append(f'<entry><id>{e["id"]}</id><link rel="alternate" type="text/html" href="{e["link"]}"/>'
                   f'<title>{e["title"]}</title><updated>{e["updated"]}</updated><author><name>{e.get("author", "Novynn")}</name></author></entry>')
    out.append("</feed>")
    return "".join(out).encode()


def gh_feeds(run, feeds, org=None):
    calls = []

    def get(source, url, params=None, **kw):
        calls.append(url)
        if "api.github.com" in url:
            return Resp(org if org is not None else [])
        for key, body in feeds.items():
            if url.endswith(key):
                return Resp(content=atom(body))
        return Resp(content=atom([]))
    run.get = get
    return calls


def commit(run, sha, title, hours_ago):
    return {"id": f"tag:github.com,2008:Grit::Commit/{sha}", "title": title,
            "link": f"https://github.com/grindinggear/poe2-skilltree-export/commit/{sha}",
            "updated": (run.t - dt.timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")}


def release(run, tag, title, hours_ago, repo="poe2-skilltree-export"):
    return {"id": f"tag:github.com,2008:Repository/1249640943/{tag}", "title": title,
            "link": f"https://github.com/grindinggear/{repo}/releases/tag/{tag}",
            "updated": (run.t - dt.timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")}


SKILL = "poe2-skilltree-export/"
ATLAS = "atlastree-export/"


class GitHub(unittest.TestCase):
    def night(self, run):
        """Лента как ночью 11.12: старые 0.5.x уже известны, новые — коммит 1.0.0 preview, релиз 0.5.5 задним
        числом и релиз 1.0.0."""
        return {SKILL + "commits.atom": [commit(run, "73854d1", "1.0.0 preview", 0.2), commit(run, "3817b72", "0.5.5h", 21),
                                         commit(run, "bd87e65", "0.5.5", 24 * 98)],
                SKILL + "releases.atom": [release(run, "1.0.0", "Path of Exile 2: Conqueror's of Wraeclast", 0.15),
                                          release(run, "0.5.5", "Path of Exile 2: Forbidden Rites", 0.18),
                                          release(run, "0.5.2", "Path of Exile 2: Runes of Aldur", 24 * 180)],
                ATLAS + "commits.atom": [commit(run, "aaa", "3.30.0c", 0.5)],
                ATLAS + "releases.atom": [release(run, "3.30.0", "Path of Exile: Covens of Umbra", 0.5, "atlastree-export")]}

    def seeded(self, run):
        run.state["seen"]["github"] = {
            "c:grindinggear/poe2-skilltree-export:tag:github.com,2008:Grit::Commit/3817b72": run.ts,
            "c:grindinggear/poe2-skilltree-export:tag:github.com,2008:Grit::Commit/bd87e65": run.ts,
            "r:grindinggear/poe2-skilltree-export:0.5.2": run.ts}
        run._known_sources.add("github")
        run.state["github"] = {"org_checked": run.ts}

    def test_night_commit_and_release_pushed(self):
        run = make_run()
        self.seeded(run)
        gh_feeds(run, self.night(run))
        W.check_github(run)
        text = "\n".join(run.urgent)
        self.assertEqual(len(run.urgent), 2, text)
        self.assertIn("🔥 GGG: дерево пассивок обновлено — коммит «1.0.0 preview»", text)
        self.assertIn("https://github.com/grindinggear/poe2-skilltree-export/commit/73854d1", text)
        self.assertIn("Novynn", text)
        self.assertIn("релиз 1.0.0 «Path of Exile 2: Conqueror's of Wraeclast»", esc_back(text))
        self.assertIn("releases/tag/1.0.0", text)
        self.assertNotIn("Forbidden Rites", text)        # 0.5.5 задним числом — не пуш
        self.assertNotIn("3.30", text)                   # атлас PoE 1 — не пуш
        run.urgent = []
        W.check_github(run)                              # повтор — нет
        self.assertEqual(run.urgent, [])

    def test_first_run_silent(self):
        run = make_run()
        gh_feeds(run, self.night(run))
        W.check_github(run)
        self.assertEqual(run.urgent, [])
        self.assertTrue(run.state["seen"]["github"])

    def test_interval(self):
        run = make_run(dry=False)
        self.seeded(run)
        run.state["github"]["checked"] = run.ts - 300  # 5 мин назад
        calls = gh_feeds(run, self.night(run))
        W.check_github(run)
        self.assertEqual(calls, [])
        run.state["github"]["checked"] = run.ts - 600
        W.check_github(run)
        self.assertTrue(calls)

    def test_atlas_poe2_release_pushed(self):
        run = make_run()
        self.seeded(run)
        feeds = self.night(run)
        feeds[ATLAS + "releases.atom"].insert(0, release(run, "1.0.0", "Path of Exile 2: Atlas", 0.1, "atlastree-export"))
        gh_feeds(run, feeds)
        W.check_github(run)
        self.assertIn("дерево атласа PoE 2 обновлено — релиз 1.0.0", esc_back("\n".join(run.urgent)))

    def test_new_org_repo(self):
        run = make_run()
        self.seeded(run)
        run.state["github"]["org_checked"] = 0
        run.state["seen"]["github"]["repo:grindinggear/skilltree-export"] = run.ts
        org = [{"full_name": "grindinggear/poe2-atlastree-export", "html_url": "https://github.com/grindinggear/poe2-atlastree-export",
                "description": "PoE 2 atlas tree"},
               {"full_name": "grindinggear/skilltree-export"},
               {"full_name": "grindinggear/laminas-log2"}]
        calls = gh_feeds(run, self.night(run), org=org)
        W.check_github(run)
        text = "\n".join(run.urgent)
        self.assertIn("🆕 GGG: новый репозиторий на GitHub — grindinggear/poe2-atlastree-export", text)
        self.assertNotIn("laminas", text)
        self.assertTrue(any("poe2-atlastree-export/commits.atom" in c for c in calls))
        self.assertEqual(run.state["github"]["auto_repos"], ["grindinggear/poe2-atlastree-export"])

    def test_versions(self):
        self.assertGreater(W.gh_version("1.0.0"), W.gh_version("0.5.5h"))
        self.assertGreater(W.gh_version("0.5.5h"), W.gh_version("0.5.5"))
        self.assertIsNone(W.gh_version("preview"))


def esc_back(s):
    return s.replace("&#x27;", "'").replace("&amp;", "&")


class Discord(unittest.TestCase):
    def setUp(self):
        self.env = {k: os.environ.get(k) for k in ("DISCORD_BOT_TOKEN", "DISCORD_CHANNEL_ID")}

    def tearDown(self):
        for k, v in self.env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def test_no_keys_no_requests(self):
        os.environ.pop("DISCORD_BOT_TOKEN", None)
        os.environ.pop("DISCORD_CHANNEL_ID", None)
        run = make_run()
        run.get = lambda *a, **k: self.fail("запрос без ключей")
        W.check_discord(run)
        self.assertEqual((run.urgent, run._failed), ([], {}))

    def snow(self, run, minutes_ago):
        ms = int((run.ts - minutes_ago * 60) * 1000) - W.DISCORD_EPOCH_MS
        return str(ms << 22)

    def test_announcements(self):
        os.environ["DISCORD_BOT_TOKEN"], os.environ["DISCORD_CHANNEL_ID"] = "x", "555"
        run = make_run()
        run.state["seen"]["discord"] = {"1": run.ts}
        run._known_sources.add("discord")
        m1 = {"id": self.snow(run, 30), "content": "<@&123> Passive Tree .json is out! https://pathofexile2.com/news/1420",
              "author": {"username": "Path of Exile #announcements"},
              "message_reference": {"guild_id": "1", "channel_id": "2", "message_id": "3"}}
        m2 = {"id": self.snow(run, 5), "content": "", "embeds": [{"title": "Passive screen", "description": "all campaign bonuses"}],
              "author": {"username": "Path of Exile #announcements"}}
        old = {"id": self.snow(run, 60 * 48), "content": "old", "author": {"username": "x"}}
        seen = []

        def get(source, url, params=None, headers=None, **kw):
            seen.append(headers)
            if url.endswith("/channels/555"):
                return Resp({"id": "555", "guild_id": "999"})
            return Resp([m2, m1, old])
        run.get = get
        W.check_discord(run)
        text = "\n".join(run.urgent)
        self.assertEqual(len(run.urgent), 2, text)
        self.assertIn("@роль Passive Tree .json is out!", text)
        self.assertIn("https://discord.com/channels/1/2/3", text)          # копия — ссылка на оригинал
        self.assertIn(f"https://discord.com/channels/999/555/{m2['id']}", text)
        self.assertIn("Passive screen", text)
        self.assertNotIn("old", text.split("\n")[0])
        self.assertTrue(seen[0]["Authorization"].startswith("Bot "))
        self.assertTrue(seen[0]["User-Agent"].startswith("DiscordBot ("))
        run.urgent = []
        W.check_discord(run)
        self.assertEqual(run.urgent, [])


if __name__ == "__main__":
    unittest.main()
