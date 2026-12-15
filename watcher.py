#!/usr/bin/env python3
"""Divine News Radar — сторож новостей Path of Exile 2 -> Telegram.

Один прогон = проверить все источники, отправить срочные пуши, раз в день в 21:00 (Рим)
отправить дайджест, сохранить state.json. Запускается из GitHub Actions каждые 10 минут.

Локально:  python watcher.py --dry-run            (ничего не шлёт, state не пишет)
           python watcher.py --dry-run --no-seed  (всё найденное считается новым — пример на живых данных)
           python watcher.py --test-message       (тестовое сообщение в Telegram)
"""
import argparse
import datetime as dt
import html
import json
import os
import re
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import feedparser
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
UTC = dt.timezone.utc
SOURCES = ("ggg", "reddit", "youtube", "twitch", "poe2db", "vaal")

# Сколько дней помнить уже виденное (по источнику дедупа).
SEEN_TTL_DAYS = {"ggg": 400, "ggg_dev": 30, "poe2site": 400, "poe2community": 400, "poe2community_loc": 400, "github": 400, "discord": 30, "ggg_title": 14, "poe2db": 400, "vaal_tools": 400,
                 "reddit_post": 7, "reddit_urgent": 7, "yt_video": 60,
                 "yt_search_en": 10, "yt_search_ru": 10, "twitch_clip": 3, "twitch_star": 3}

SECTION_TITLES = [
    ("ggg", "🏛 GGG"),
    ("twitch_new", "🟣 Twitch — новые стримеры в PoE 2"),
    ("twitch_clips", "🎬 Twitch — клипы"),
    ("reddit", "👽 Reddit r/PathOfExile2"),
    ("yt_list", "▶️ YouTube — каналы из списка (по просмотрам)"),
    ("yt_ext", "📺 YouTube — каналы не из списка"),
    ("yt_comp", "🎞 YouTube — компиляции клипов"),
    ("yt_live", "🔴 YouTube — стримы каналов из списка"),
]


# ---------------------------------------------------------------- время
def now_utc():
    return dt.datetime.now(UTC)


def iso_z(t):
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(UTC)


def rome_time(t):
    """Европейское летнее время: с последнего воскресенья марта 01:00 UTC до последнего воскресенья октября."""
    def last_sunday(month):
        d = dt.datetime(t.year, month, 31, 1, 0, tzinfo=UTC)
        while d.weekday() != 6:
            d -= dt.timedelta(days=1)
        return d
    offset = 2 if last_sunday(3) <= t < last_sunday(10) else 1
    return t + dt.timedelta(hours=offset)


def pacific_day(t):
    # Квота YouTube сбрасывается в полночь по Тихоокеанскому времени (берём UTC-8, точность до часа не важна).
    return (t - dt.timedelta(hours=8)).strftime("%Y-%m-%d")


def fmt_num(n):
    n = int(n or 0)
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M".replace(".0M", "M")
    if n >= 1000:
        return f"{n / 1000:.1f}K".replace(".0K", "K")
    return str(n)


def esc(s):
    return html.escape(str(s), quote=False)


def load_env():
    path = os.path.join(HERE, ".env")
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            v = v.strip().strip('"').strip("'")
            if v:
                os.environ.setdefault(k.strip(), v)


def kw_regex(words):
    parts = [r"(?<![\w])" + re.escape(w).replace(r"\ ", r"[\s\-]") + r"(?![\w])" for w in words]
    return re.compile("|".join(parts), re.IGNORECASE)


# ---------------------------------------------------------------- контекст прогона
class Run:
    def __init__(self, cfg, state, args):
        self.cfg, self.state, self.args = cfg, state, args
        self.t = now_utc()
        self.ts = int(self.t.timestamp())
        self.th = cfg["thresholds"]
        self.dry = args.dry_run
        self.urgent = []          # тексты срочных пушей этого прогона
        self.http = requests.Session()
        self.http.headers["User-Agent"] = cfg.get("user_agent", "poe2-watcher/1.0 (PoE 2 news monitor)")
        self.reddit_headers = {"User-Agent": cfg["reddit"]["user_agent"]}
        st = state
        st.setdefault("seen", {})
        st.setdefault("digest", {})
        st.setdefault("outbox", [])
        st.pop("errors", None)    # до 28.11: счётчик «прогонов со сбоем» за день — заменён сериями (fails / fail_log)
        st.setdefault("fails", {})
        st.setdefault("fail_log", {})
        st.setdefault("runs", 0)
        if "sent" not in st:
            st["sent"] = seed_sent(st)
        self._failed = {}          # ключ сбоя (источник или «yt:<канал>») -> (название, причина) — за этот прогон
        self._touched = set()      # ключи, к которым в этом прогоне обращались (не упал — серия сбоев кончилась)
        self._quota_lock = threading.Lock()
        self._feeds = {}           # RSS каналов YouTube за этот прогон: общий для основного модуля и clips.py
        self._feed_lock = threading.Lock()
        self._feed_hard_fails = 0  # каналов, не ответивших и после повторов (много — YouTube лежит, не ждём)
        known_sources = set(st["seen"].keys())
        self.seeding = set() if args.no_seed else None   # None = решаем по наличию источника в state
        self._known_sources = known_sources
        self.kw_ggg = kw_regex(cfg["keywords"]["ggg_urgent"])
        self.kw_drama = kw_regex(cfg["keywords"]["drama"])
        self.kw_poe2 = kw_regex(cfg["keywords"]["poe2_title"])
        self.kw_poe1 = kw_regex(cfg["keywords"].get("poe1_only", []) or ["path of exile 1"])

    # --- дедуп
    def is_seeding(self, source):
        if self.seeding is not None:
            return False
        return source not in self._known_sources

    def mark_undated(self, source, key):
        """Как mark(), но для источников без дат (poe2db, сайт PoE 2): при --no-seed тоже молча запоминаем —
        «всё как новое» тут означало бы сотни пушей обо всём, что лежит на сайте годами."""
        bucket = self.state["seen"].setdefault(source, {})
        new = key not in bucket
        bucket[key] = self.ts
        return new and source in self._known_sources

    def poe1_only(self, text):
        """Текст явно про PoE 1 и ни слова про PoE 2."""
        return bool((poe1_marker(text) or self.kw_poe1.search(text)) and not self.kw_poe2.search(text))

    def mark(self, source, key):
        """True, если ключ новый и источник не в режиме первичного заполнения."""
        bucket = self.state["seen"].setdefault(source, {})
        new = key not in bucket
        bucket[key] = self.ts
        return new and not self.is_seeding(source)

    def was_seen(self, source, key):
        return key in self.state["seen"].get(source, {})

    # --- «одно видео — один пуш»: ключи yt:<id> / tw:<id> всего, что ушло в Telegram (или разобрано как реакция)
    def was_sent(self, key):
        return key in self.state["sent"]

    def mark_sent(self, key):
        self.state["sent"][key] = self.ts

    def yt_kind(self, vid, title, desc, promo=()):
        return yt_kind(vid, title, desc, promo)

    def yt_promo(self, entries):
        return yt_promo(entries)

    def yt_gate(self, vid, cid, name, title, kind, url):
        return yt_gate(self, vid, cid, name, title, kind, url)

    def yt_feed(self, ch):
        return yt_feed(self, ch)

    # --- вывод
    def push(self, emoji, line, source, url):
        text = f"{emoji} {esc(line)}\n<i>{esc(source)}</i> · {esc(url)}"
        self.urgent.append(text)

    def drop(self, rule, text):
        """Запомнить отсеянное фильтром — в конце прогона печатается сводка (лог Actions / dry-run)."""
        self.__dict__.setdefault("dropped", {}).setdefault(rule, []).append(text)

    def digest(self, section, key, line, url, score=0, **extra):
        """extra — поля для фильтров build_digest (title, cid, desc у YouTube)."""
        d = self.state["digest"]
        d[f"{section}|{key}"] = {"sec": section, "text": line, "url": url, "score": score, "ts": self.ts, **extra}

    def error(self, source, msg, key=None, name=None):
        """В лог — каждый сбой. В дайджест — только серия: ключ (источник или канал YouTube) падал
        ≥ FAIL_MIN_STREAK прогонов подряд (update_fail_streaks); разовые 503 / таймауты не показываем."""
        print(f"[warn] {source}: {msg}")
        key = key or source
        self._touched.add(key)
        self._failed.setdefault(key, (name or source, fail_reason(msg)))

    def get(self, source, url, **kw):
        """GET без утечки ключей в лог: при ошибке печатаем только хост и путь."""
        kw.setdefault("timeout", 20)
        safe = url.split("?")[0]
        self._touched.add(source)
        for attempt in range(2):
            try:
                r = self.http.get(url, **kw)
            except requests.RequestException as e:
                if attempt:
                    self.error(source, f"{safe}: {type(e).__name__}")
                    return None
                time.sleep(2)
                continue
            if r.status_code >= 500 and not attempt:
                time.sleep(2)
                continue
            if not r.ok:
                self.error(source, f"{safe}: HTTP {r.status_code}")
                return None
            return r
        return None


# ---------------------------------------------------------------- GGG
def poe1_marker(title):
    return bool(re.search(r"\b3\.\d{2}\b", title) or re.search(r"path of exile\s*(1\b|:)|\bpoe\s*1\b", title, re.I))


def thread_key(url):
    return re.sub(r"^https?://(www\.)?", "", url).split("#")[0].rstrip("/")


def forum_threads(page):
    """[(url, title, дата первого поста | None)] из списка тем форума pathofexile.com."""
    out = []
    for row in page.split('<td class="thread">')[1:]:
        m = re.search(r'href="(/forum/view-thread/\d+)"[^>]*>\s*([^<]{3,200}?)\s*<', row)
        if not m:
            continue
        pub = None
        d = re.search(r'class="post_date">\s*,?\s*([A-Z][a-z]{2} \d{1,2}, \d{4}, \d{1,2}:\d{2}:\d{2} [AP]M)', row)
        if d:
            try:
                pub = dt.datetime.strptime(d.group(1), "%b %d, %Y, %I:%M:%S %p").replace(tzinfo=UTC)
            except ValueError:
                pass
        out.append(("https://www.pathofexile.com" + m.group(1), html.unescape(m.group(2).strip()), pub))
    return out


def ggg_thread_game(run, url, title):
    """К какой игре относится новость GGG: 'poe2', 'poe1' или None (страницу проверить не удалось).
    RSS новостей — это форум «Announcements» PoE 1, туда же GGG кладёт общие новости обеих игр."""
    if run.kw_poe2.search(title):
        return "poe2"
    if run.poe1_only(title):
        return "poe1"
    r = run.get("ggg", url)
    if r is None:
        return None
    m = re.search(r"<title>([^<]*)", r.text)
    page_title = html.unescape(m.group(1)) if m else ""
    if page_title.startswith(("Early Access", "Path of Exile 2")):
        return "poe2"
    body = re.sub(r"<[^>]+>", " ", r.text)
    return "poe2" if run.kw_poe2.search(body) else "poe1"


def check_ggg(run):
    """Все открытые ленты GGG; каждая отдельно, чтобы сбой одной не глушил остальные."""
    for name, fn in (("ggg", check_ggg_forums), ("ggg_dev", check_ggg_dev), ("poe2site", check_poe2_site),
                     ("poe2community", check_poe2_community), ("github", check_github), ("discord", check_discord)):
        try:
            fn(run)
        except Exception as e:
            run.error(name, f"{type(e).__name__}: {str(e)[:200]}")


def ggg_max_age_h(run):
    """Темы GGG старше этого (по дате темы) — ни пуша, ни дайджеста. config.json → ggg.digest_max_age_hours
    (--ggg-max-age-hours — только для проверки на старых постах)."""
    return getattr(run.args, "ggg_max_age_hours", None) or run.cfg["ggg"].get("digest_max_age_hours", 36)


def ggg_title_key(title):
    """Название новости без регистра, пробелов и знаков: «1.0.0 — Full Release» = «1.0.0 - full release»."""
    return re.sub(r"[\W_]+", "", title.lower())


GGG_TITLE_WINDOW = 3 * 86400   # с: одна и та же новость на двух платформах выходит в пределах этого


def ggg_title_pushed(run, title, platform):
    """Эту новость GGG уже прислали из ДРУГОЙ платформы за последние 3 дня. platform: "old" — форум
    pathofexile.com / RSS / дев-трекер, "new" — pathofexile2.com/community. Внутри одной платформы
    названия не сравниваем: «Server Maintenance» каждую неделю — разные темы (их различает id)."""
    other = "new" if platform == "old" else "old"
    t = run.state["seen"].get("ggg_title", {}).get(f"{other}:{ggg_title_key(title)}")
    return t is not None and run.ts - t < GGG_TITLE_WINDOW


def ggg_push(run, title, src, url, platform="old"):
    """🔥 «GGG: <title>»; ту же новость со старого форума и с новой платформы присылаем один раз."""
    if ggg_title_pushed(run, title, platform):
        run.drop("GGG: уже прислали из другой ленты", title)
        return
    run.state["seen"].setdefault("ggg_title", {})[f"{platform}:{ggg_title_key(title)}"] = run.ts
    run.push("🔥", f"GGG: {title}", src, url)


def check_ggg_forums(run):
    cfg = run.cfg["ggg"]
    items = []   # (url, title, источник, дата, все темы срочно, надо ли выяснять игру)
    for forum in cfg["forums"]:
        r = run.get("ggg", forum["url"])
        if r is None:
            continue
        threads = forum_threads(r.text)
        if not threads:
            run.error("ggg", f"{forum['name']}: темы не найдены — разметка форума поменялась?")
        for url, title, pub in threads:
            items.append((url, title, f"форум: {forum['name']}", pub, forum.get("all_urgent", False), False))
    r = run.get("ggg", cfg["news_rss"])
    if r is not None:
        for e in feedparser.parse(r.content).entries:
            pub = None
            if e.get("published_parsed"):
                pub = dt.datetime(*e.published_parsed[:6], tzinfo=UTC)
            items.append((e.get("link", ""), html.unescape(e.get("title", "").strip()), "pathofexile.com/news", pub,
                          cfg.get("news_poe2_all_urgent", True), True))
    for url, title, src, pub, all_urgent, classify in items:
        if not url or not title:
            continue
        key = thread_key(url)
        if not run.mark("ggg", key):
            continue
        game = ggg_thread_game(run, url, title) if classify else "poe2"
        if game == "poe1":
            continue                      # только про PoE 1 — не шлём вообще, даже в дайджест
        if pub is not None and (run.t - pub).total_seconds() > ggg_max_age_h(run) * 3600:
            run.drop("GGG старше 36 ч", f"{title} ({pub:%d.%m.%Y})")
            continue                      # старая тема (анонсы прошлых месяцев) — только запомнили, никуда не шлём
        if (all_urgent and game == "poe2") or run.kw_ggg.search(title):
            ggg_push(run, title, src, url)
        else:
            tag = " (игра не определена)" if game is None else ""
            run.digest("ggg", key, f"{title}{tag}", url, score=int(pub.timestamp()) if pub else run.ts)


def check_ggg_dev(run):
    """Дев-трекер gggtracker.com (собирает посты сотрудников GGG с форума). Берём только форумы PoE 2:
    новая тема от GGG — 🔥, ответ сотрудника в теме обсуждений/фидбэка PoE 2 — 💬."""
    cfg = run.cfg["ggg"].get("dev_tracker")
    if not cfg:
        return
    r = run.get("ggg_dev", cfg["url"])
    if r is None:
        return
    try:
        acts = r.json().get("activity", [])
    except ValueError:
        run.error("ggg_dev", "ответ не JSON")
        return
    poe2_ids = set(cfg["poe2_forum_ids"])
    reply_ids = set(cfg["reply_forum_ids"])
    replies = {}
    for a in acts:
        d = a.get("data") or {}
        if a.get("type") != "forum_post" or d.get("forum_id") not in poe2_ids:
            continue
        if not run.mark("ggg_dev", str(d.get("id"))):
            continue
        try:
            t = dt.datetime.fromisoformat(d["time"]).astimezone(UTC)
        except (KeyError, ValueError):
            t = run.t
        if (run.t - t).total_seconds() > 3 * 86400:
            continue
        host = d.get("host") or "www.pathofexile.com"
        turl = f"https://{host}/forum/view-thread/{d['thread_id']}"
        title = html.unescape(d.get("thread_title", "")).strip()
        poster = d.get("poster", "GGG")
        if d.get("forum_id") not in reply_ids:
            # Форумы, где темы создаёт сама GGG (анонсы, патчноуты, пресс-релизы): новая тема — новость.
            # Ответы в них не дублируем — сами темы ловит проверка форумов.
            if run.mark("ggg", thread_key(turl)):
                ggg_push(run, title, f"дев-трекер · форум: {d.get('forum_name', '')} · {poster}", turl)
            continue
        rep = replies.setdefault(turl, {"title": title, "forum": d.get("forum_name", ""), "who": [],
                                        "url": f"https://{host}/forum/view-post/{d['id']}"})
        if poster not in rep["who"]:
            rep["who"].append(poster)
    for rep in replies.values():
        run.push("💬", f"GGG ответили в теме «{rep['title']}» — {', '.join(rep['who'])}",
                 f"дев-трекер · форум: {rep['forum']}", rep["url"])


def check_poe2_site(run):
    """pathofexile2.com — сайт-приложение; его разделы (страницы анонса, классы, лига) лежат в content.json.
    Новый раздел или блок на сайте = GGG что-то открыли (тизер, раскрытие)."""
    url = run.cfg["ggg"].get("poe2_site_content")
    if not url:
        return
    r = run.get("poe2site", url)
    if r is None:
        return
    try:
        data = r.json()
    except ValueError:
        run.error("poe2site", "ответ не JSON")
        return
    site = "https://pathofexile2.com"
    found = [(f"block:{c}", f"на сайте включён блок «{c}»", site) for c in data.get("availableContent", [])]
    la = (data.get("data") or {}).get("league-announcement") or {}
    slug = la.get("slug")
    if slug:
        label = (la.get("label") or {}).get("en_US") or slug
        found.append((f"page:{slug}", f"страница анонса «{label}»", f"{site}/{slug}"))
        for s in la.get("subRoutes", []):
            name = s if isinstance(s, str) else (s.get("path") or s.get("name") or "")
            if name:
                found.append((f"page:{slug}/{name}", f"раздел «{name}» на странице «{label}»", f"{site}/{slug}/{name}"))
    for rt in (data.get("routes") or {}).values():
        if isinstance(rt, dict) and rt.get("path"):
            name = (rt.get("title") or {}).get("en_US") or rt["path"]
            found.append((f"route:{rt['path']}", f"страница «{name}»", f"{site}/{rt['path']}"))
    if not found:
        run.error("poe2site", "в content.json нет разделов — формат поменялся?")
    for key, line, link in found:
        if run.mark_undated("poe2site", key):
            run.push("🆕", f"pathofexile2.com: {line}", "сайт PoE 2", link)


def check_poe2_community(run):
    """pathofexile2.com/community — с 07.12.2026 новости и форум PoE 2 (патчноуты 1.0.0 вышли только тут;
    старый форум и gggtracker их не видят). Лента по тегу: /internal-api/community/posts?tags[]=<тег>.
    locale=en_US обязателен: без него выдача зависит от языка клиента, и patch-notes пустой.
    sort=new — сначала новые (без sort лента идёт от старых, свежее не влезло бы в limit).
    Пост сотрудника (author.staff) в теге из urgent_tags — 🔥 (хотфиксы и рестарты тоже); в остальных тегах
    (консоль, гонки — там пишут и игроки) пост сотрудника — 🔥 по ключевым словам, иначе в дайджест.
    С 11.12 читаем все языки из locales (en_US и ru_RU): у каждого языка свои посты со своими id; бывают посты
    только на одном языке (1420 «Item Filter» — только en, 575 «задержка патчноута на русском» — только ru).
    Перевод уже присланной новости второй раз не шлём (community_twin: та же картинка, вышел рядом по времени)."""
    cfg = run.cfg["ggg"].get("community")
    if not cfg:
        return
    base = cfg["url"].rstrip("/")
    urgent_tags = set(cfg.get("urgent_tags", []))
    locales = cfg.get("locales") or ["en_US"]
    main_loc = locales[0]
    seeding = run.is_seeding("poe2community")
    known_before = parse_iso(cfg["seed_known_before"]) if cfg.get("seed_known_before") else None
    # Языки, которые бот уже читал. До 11.12 читался только en_US: если источник известен, en_US — тоже.
    loc_known = run.state["seen"].setdefault("poe2community_loc", {})
    if not loc_known and not seeding:
        loc_known[main_loc] = run.ts
    posts = {}
    for loc in locales:
        answered, nonempty, pn_empty = 0, 0, False
        for tag in cfg["tags"]:
            r = run.get("poe2community", f"{base}/posts", params=[
                ("limit", cfg.get("limit", 40)), ("offset", 0), ("sort", "new"), ("tags[]", tag), ("locale", loc)])
            if r is None:
                continue
            try:
                data = r.json().get("data")
            except ValueError:
                run.error("poe2community", f"{loc} тег {tag}: ответ не JSON")
                continue
            if not isinstance(data, list):
                run.error("poe2community", f"{loc} тег {tag}: в ответе нет списка постов — формат поменялся?")
                continue
            answered += 1
            nonempty += bool(data)
            pn_empty |= tag == "patch-notes" and not data
            for p in data:
                if isinstance(p, dict) and p.get("id") is not None:
                    posts.setdefault(str(p["id"]), (tag, p, p.get("locale") or loc))
        if answered and not nonempty:
            run.error("poe2community", f"{loc}: лента пуста на всех тегах — locale/формат поменялся?")
        elif pn_empty and loc == main_loc:   # патчноуты en есть всегда (683 и дальше): пусто — сломался запрос
            run.error("poe2community", "patch-notes пустой — locale/формат ленты поменялся?")
    new_locs = set() if seeding or run.seeding is not None else {loc for loc in locales if loc not in loc_known}
    for loc in locales:
        loc_known[loc] = run.ts
    seen_before = set(run.state["seen"].get("poe2community", {}))
    handled = set()                       # id, разобранные в этом прогоне
    # Сначала основной язык (en_US), потом остальные: оригинал раньше перевода — пушем идёт оригинал.
    order = sorted(posts.items(), key=lambda kv: (kv[1][2] != main_loc, int(kv[0]) if kv[0].isdigit() else 0))
    for pid, (tag, p, loc) in order:
        author = p.get("author") or {}
        if not author.get("staff"):
            continue
        title = html.unescape((p.get("title") or "").strip())
        if not title:
            continue
        if not run.mark("poe2community", pid) and not seeding:
            continue                      # уже видели
        handled.add(pid)
        try:
            pub = dt.datetime.fromisoformat(p["createTime"]).astimezone(UTC)
        except (KeyError, TypeError, ValueError):
            pub = run.t
        if seeding and (known_before is None or pub <= known_before):
            run.drop("pathofexile2.com/community: первый прогон, уже известно", title)
            continue                      # первый прогон: запомнили молча (пост 683 Олег уже знает)
        if loc in new_locs and pub <= run.t:
            run.drop(f"pathofexile2.com/community: первый прогон языка {loc}, уже известно", title)
            continue                      # язык читаем впервые: всё, что уже лежит в его ленте, — молча
        twin = community_twin(pid, p, loc, posts)
        if twin and (twin in seen_before or twin in handled):
            run.drop("pathofexile2.com/community: перевод уже разобранной новости", f"{title} ({loc}, пара {twin})")
            continue
        if (run.t - pub).total_seconds() > ggg_max_age_h(run) * 3600:
            run.drop("GGG старше 36 ч", f"{title} ({pub:%d.%m.%Y})")
            continue
        url = f"https://pathofexile2.com/community/post/{pid}"
        tags = [t.get("id") for t in p.get("tags") or [] if isinstance(t, dict)] or [tag]
        who = (author.get("name") or "GGG").split("#")[0]
        lang = "" if loc == main_loc else f" · только {loc.split('_')[0].upper()}"
        src = f"pathofexile2.com/community · {', '.join(tags)} · {who}{lang}"
        if urgent_tags & set(tags) or run.kw_ggg.search(title):
            ggg_push(run, title, src, url, platform="new")
        elif not ggg_title_pushed(run, title, "new"):
            run.digest("ggg", f"poe2community:{pid}", f"{title} ({', '.join(tags)}{lang.replace(' · ', ', ')})", url,
                       score=int(pub.timestamp()))


COMMUNITY_TWIN_NEAR = 15 * 60        # с: перевод с общей картинкой выходит через ~10 с (бывает 9 мин)
COMMUNITY_TWIN_FAR = 3 * 86400       # с: перевод со «своей» картинкой — до 3 дней (FAQ 1.0: en 00:33, ru 22:54)


def community_twin(pid, p, loc, posts):
    """id поста-пары на другом языке (та же новость в переводе) или None. У переводов нет ссылки друг на друга
    (relatedLanguages пустой), но картинка (thumbnail) у них одна. Общую картинку (NewForumThumb — у многих
    новостей) различаем по времени: пара — в пределах 15 мин; «свою» картинку (одна на язык) — до 3 дней."""
    th = p.get("thumbnail")
    if not th:
        return None

    def when(q):
        try:
            return dt.datetime.fromisoformat(q["createTime"]).timestamp()
        except (KeyError, TypeError, ValueError):
            return None
    t = when(p)
    same = {}                                         # язык -> посты сотрудников с этой картинкой
    for qid, (_, q, qloc) in posts.items():
        if q.get("thumbnail") == th and (q.get("author") or {}).get("staff"):
            same.setdefault(qloc, []).append((qid, q))
    best = None
    for qloc, lst in same.items():
        if qloc == loc:
            continue
        unique = len(lst) == 1 and len(same.get(loc, [])) == 1
        for qid, q in lst:
            tq = when(q)
            if t is None or tq is None:
                continue
            d = abs(t - tq)
            if d <= COMMUNITY_TWIN_NEAR or (unique and d <= COMMUNITY_TWIN_FAR):
                if best is None or d < best[0]:
                    best = (d, qid)
    return best[1] if best else None


# ---------------------------------------------------------------- GitHub GGG (экспорт дерева пассивок)
def gh_version(s):
    """«1.0.0», «0.5.5h», «3.30.0 preview 2» -> кортеж для сравнения; без цифр — None."""
    m = re.match(r"\s*v?(\d+(?:\.\d+)*)([a-z]?)", s or "", re.I)
    if not m:
        return None
    return tuple(int(x) for x in m.group(1).split(".")) + ((m.group(2) or "").lower(),)


def gh_is_poe2(run, text):
    """Для общих репозиториев (atlastree-export — пока атлас PoE 1, версии 3.x): запись про PoE 2 — если
    в тексте PoE 2 или версия 0.x / 1.x (нумерация PoE 2)."""
    return bool(run.kw_poe2.search(text) or re.match(r"\s*v?[01]\.\d", text))


def check_github(run):
    """GitHub GGG: коммиты и релизы экспорта дерева пассивок (grindinggear/poe2-skilltree-export — 11.12 дерево 1.0
    вышло только там, без новости на сайте). Atom-ленты github.com (commits.atom, releases.atom) — публичные,
    без токена и без лимита REST API (60 запросов/ч на IP раннера, который делят все пользователи Actions).
    Новые репозитории организации с «poe2» в названии (например, атлас PoE 2) — раз в org_every_hours через
    публичный REST API: пуш 🆕 и дальше следим за ним так же. Не чаще раза в every_minutes."""
    cfg = run.cfg.get("github")
    if not cfg:
        return
    gst = run.state.setdefault("github", {})
    last = gst.get("checked", 0)
    if run.ts - last < cfg.get("every_minutes", 10) * 60 - 60 and not run.dry:
        return
    gst["checked"] = run.ts
    repos = [dict(r) for r in cfg.get("repos", [])]
    names = {r["repo"].lower() for r in repos}
    org = cfg.get("org")
    if org and run.ts - gst.get("org_checked", 0) >= cfg.get("org_every_hours", 6) * 3600:
        check_github_org(run, cfg, gst, org, names | {n.lower() for n in gst.get("auto_repos", [])})
    for name in gst.get("auto_repos", []):          # найденные новые репозитории PoE 2
        if name.lower() not in names:
            repos.append({"repo": name, "label": f"обновлён репозиторий {name}", "poe2_only": False})
    max_age = cfg.get("max_age_hours", 72) * 3600
    for rp in repos:
        repo, label = rp["repo"], rp.get("label", f"обновлён репозиторий {rp['repo']}")
        poe2_only = rp.get("poe2_only", False)
        # --- коммиты
        r = run.get("github", f"https://github.com/{repo}/commits.atom")
        entries = feedparser.parse(r.content).entries if r is not None else []
        if r is not None and not entries:
            run.error("github", f"{repo}: в commits.atom нет записей — формат поменялся?")
        for e in reversed(entries):                  # от старых к новым
            key = f"c:{repo}:{e.get('id') or e.get('link')}"
            title = (e.get("title") or "").strip()
            if not run.mark("github", key):
                continue
            pub = parse_iso(e["updated"]) if e.get("updated") else run.t
            if (run.t - pub).total_seconds() > max_age:
                run.drop("GitHub GGG старше 72 ч", f"{repo}: {title}")
                continue
            if poe2_only and not gh_is_poe2(run, title):
                run.drop("GitHub GGG: не PoE 2", f"{repo}: {title}")
                continue
            who = e.get("author") or "GGG"
            run.push("🔥", f"GGG: {label} — коммит «{title}»", f"GitHub {repo} · {who}", e.get("link", ""))
        # --- релизы: пуш только если версия выше всех уже известных (0.5.5 задним числом 11.12 — не пуш)
        r = run.get("github", f"https://github.com/{repo}/releases.atom")
        if r is None:
            continue
        rels = feedparser.parse(r.content).entries
        bucket = run.state["seen"].get("github", {})
        known_max, fresh = None, []
        for e in rels:
            tag = (e.get("link") or e.get("id") or "").rstrip("/").rsplit("/", 1)[-1]
            key = f"r:{repo}:{tag}"
            ver = gh_version(tag)
            if poe2_only and not gh_is_poe2(run, f"{tag} {(e.get('title') or '')}"):
                if run.mark("github", key):                # релиз PoE 1 в общем репозитории: версии не сравниваем
                    run.drop("GitHub GGG: не PoE 2", f"{repo}: релиз {tag}")
                continue
            if key in bucket:
                if ver and (known_max is None or ver > known_max):
                    known_max = ver
            else:
                fresh.append((ver, tag, key, e))
        for ver, tag, key, e in sorted(fresh, key=lambda x: (x[0] is not None, x[0] or ())):
            title = (e.get("title") or tag).strip()
            if not run.mark("github", key):
                continue
            pub = parse_iso(e["updated"]) if e.get("updated") else run.t
            if (run.t - pub).total_seconds() > max_age:
                run.drop("GitHub GGG старше 72 ч", f"{repo}: релиз {tag}")
                continue
            if ver is not None and known_max is not None and ver <= known_max:
                run.drop("GitHub GGG: релиз старой версии", f"{repo}: {tag} «{title}»")
                continue
            if ver is not None and any(v2 is not None and v2 > ver for v2, *_ in fresh):
                run.drop("GitHub GGG: релиз старой версии", f"{repo}: {tag} «{title}»")
                continue
            name = title if tag in title else f"{tag} «{title}»"
            who = e.get("author") or "GGG"
            run.push("🔥", f"GGG: {label} — релиз {name}", f"GitHub {repo} · {who}", e.get("link", ""))
            if ver is not None and (known_max is None or ver > known_max):
                known_max = ver


def check_github_org(run, cfg, gst, org, watched):
    r = run.get("github", f"https://api.github.com/orgs/{org}/repos",
                params={"per_page": 100, "sort": "created", "direction": "desc"},
                headers={"Accept": "application/vnd.github+json"})
    if r is None:
        return
    try:
        lst = r.json()
    except ValueError:
        run.error("github", f"{org}: список репозиториев — ответ не JSON")
        return
    if not isinstance(lst, list):
        run.error("github", f"{org}: список репозиториев — формат поменялся?")
        return
    gst["org_checked"] = run.ts
    pat = re.compile(cfg.get("org_poe2_pattern", r"poe2|poe-2|path-?of-?exile-?2"), re.I)
    for x in lst:
        name = x.get("full_name") or f"{org}/{x.get('name')}"
        if not run.mark("github", f"repo:{name.lower()}"):
            continue
        if not pat.search(name) or name.lower() in watched:
            continue
        gst.setdefault("auto_repos", []).append(name)
        desc = f" — {x['description']}" if x.get("description") else ""
        run.push("🆕", f"GGG: новый репозиторий на GitHub — {name}{desc}", "GitHub GGG",
                 x.get("html_url") or f"https://github.com/{name}")


# ---------------------------------------------------------------- Discord (анонсы официального сервера)
DISCORD_EPOCH_MS = 1420070400000


def discord_text(m):
    """Текст сообщения Discord для Telegram: разметку упоминаний — в читаемый вид."""
    s = (m.get("content") or "").strip()
    if not s:
        for e in m.get("embeds") or []:
            s = "\n".join(x for x in (e.get("title"), e.get("description")) if x).strip()
            if s:
                break
    s = re.sub(r"<@&\d+>", "@роль", s)
    s = re.sub(r"<@!?\d+>", "@", s)
    s = re.sub(r"<#\d+>", "#канал", s)
    s = re.sub(r"<a?:(\w+):\d+>", r":\1:", s)
    s = re.sub(r"<t:(\d+)(?::\w)?>", lambda x: dt.datetime.fromtimestamp(int(x.group(1)), UTC).strftime("%d.%m %H:%M UTC"), s)
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s[:700] + ("…" if len(s) > 700 else "")


def check_discord(run):
    """Анонсы официального Discord PoE. Читать чужой сервер ботом нельзя (бот туда не добавлен), а «селфбот»
    на аккаунте Олега запрещён правилами Discord. Поэтому: Олег в канале объявлений PoE жмёт «Подписаться»
    и выбирает канал СВОЕГО сервера — Discord сам копирует туда каждое опубликованное объявление; наш бот
    (добавлен только на сервер Олега) читает этот канал через REST API. Ключи: DISCORD_BOT_TOKEN и
    DISCORD_CHANNEL_ID (секреты). Нет ключей — источник выключен, без сбоя."""
    token = os.environ.get("DISCORD_BOT_TOKEN")
    chan = os.environ.get("DISCORD_CHANNEL_ID") or (run.cfg.get("discord") or {}).get("channel_id")
    if not (token and chan):
        return
    api = "https://discord.com/api/v10"
    headers = {"Authorization": f"Bot {token}",
               "User-Agent": "DiscordBot (https://github.com/SharkiLoge/poe2-watcher, 1.0)"}
    dst = run.state.setdefault("discord", {})
    if dst.get("channel") != str(chan):             # id сервера — для ссылки на сообщение (один раз)
        r = run.get("discord", f"{api}/channels/{chan}", headers=headers)
        if r is None:
            return
        try:
            guild = r.json().get("guild_id")
        except ValueError:
            guild = None
        dst.update(channel=str(chan), guild=str(guild or "@me"))
    r = run.get("discord", f"{api}/channels/{chan}/messages", params={"limit": 30}, headers=headers)
    if r is None:
        return
    try:
        msgs = r.json()
    except ValueError:
        run.error("discord", "ответ не JSON")
        return
    if not isinstance(msgs, list):
        run.error("discord", "в ответе нет списка сообщений")
        return
    max_age = (run.cfg.get("discord") or {}).get("max_age_hours", 36) * 3600
    empty = 0
    for m in sorted(msgs, key=lambda x: int(x.get("id", 0))):
        mid = str(m.get("id", ""))
        if not mid or not run.mark("discord", mid):
            continue
        sent = dt.datetime.fromtimestamp(((int(mid) >> 22) + DISCORD_EPOCH_MS) / 1000, UTC)
        if (run.t - sent).total_seconds() > max_age:
            continue
        text = discord_text(m)
        if not text and m.get("attachments"):
            text = "вложение: " + ", ".join(a.get("filename", "файл") for a in m["attachments"])
        if not text:
            empty += 1
            continue
        ref = m.get("message_reference") or {}
        if ref.get("guild_id") and ref.get("channel_id") and ref.get("message_id"):   # копия: ссылка на оригинал
            url = f"https://discord.com/channels/{ref['guild_id']}/{ref['channel_id']}/{ref['message_id']}"
        else:
            url = f"https://discord.com/channels/{dst.get('guild', '@me')}/{chan}/{mid}"
        who = ((m.get("author") or {}).get("username") or "Discord").strip()
        run.push("📢", f"Discord PoE ({sent:%H:%M} UTC): {text}", f"Discord · {who}", url)
    if empty:
        run.error("discord", f"{empty} сообщ. без текста — включён ли Message Content Intent у бота?")


# ---------------------------------------------------------------- Reddit
def reddit_posts(run):
    """Список (feed, id, title, url, created_dt|None, score|None). None — Reddit недоступен в этот прогон."""
    sub = run.cfg["reddit"]["subreddit"]
    cid, secret = os.environ.get("REDDIT_CLIENT_ID"), os.environ.get("REDDIT_CLIENT_SECRET")
    posts = []
    if cid and secret:
        try:
            tok = run.http.post("https://www.reddit.com/api/v1/access_token",
                                data={"grant_type": "client_credentials"}, auth=(cid, secret), timeout=20,
                                headers=run.reddit_headers)
        except requests.RequestException as e:
            run.error("reddit", f"oauth: {type(e).__name__}")
            return None
        if not tok.ok:
            run.error("reddit", f"oauth: HTTP {tok.status_code}")
            return None
        h = {**run.reddit_headers, "Authorization": "bearer " + tok.json().get("access_token", "")}
        for feed, path in (("new", f"/r/{sub}/new?limit=100"), ("top", f"/r/{sub}/top?t=day&limit=50")):
            r = run.get("reddit", "https://oauth.reddit.com" + path, headers=h)
            if r is None:
                return None
            for c in r.json()["data"]["children"]:
                d = c["data"]
                meta = {"author": d.get("author") or "", "flair": d.get("link_flair_text") or "",
                        "author_flair": d.get("author_flair_text") or ""}
                posts.append((feed, d["name"], d["title"], "https://www.reddit.com" + d["permalink"],
                              dt.datetime.fromtimestamp(d["created_utc"], UTC), d["score"], meta))
        return posts
    for feed, path in (("new", f"/r/{sub}/new/.rss"), ("top", f"/r/{sub}/top/.rss?t=day")):
        try:
            r = run.http.get("https://www.reddit.com" + path, timeout=20, headers=run.reddit_headers)
        except requests.RequestException as e:
            run.error("reddit", f"{type(e).__name__}")
            return None
        if r.status_code != 200:
            # 429 / 403 / 404 — Reddit режет анонимный доступ; пропускаем прогон, как в брифе.
            run.error("reddit", f"rss {feed}: HTTP {r.status_code} — прогон пропущен")
            return None
        for e in feedparser.parse(r.content).entries:
            created = dt.datetime(*e.updated_parsed[:6], tzinfo=UTC) if e.get("updated_parsed") else None
            meta = {"author": re.sub(r"^/?u/", "", e.get("author", "")), "flair": "", "author_flair": ""}
            posts.append((feed, e.get("id", e.get("link")), e.get("title", ""), e.get("link", ""), created, None, meta))
    return posts


def reddit_official(run, meta):
    """Почему пост — новость без порога апвоутов: автор из GGG или флер News/Information/Announcement. Иначе ''."""
    cfg = run.cfg["reddit"]
    author = meta.get("author", "")
    if author.lower() in {a.lower() for a in cfg.get("ggg_authors", [])} \
            or re.search(r"(^|[-_])GGG($|[-_])", author, re.I) or re.search(r"\bGGG\b", meta.get("author_flair", "")):
        return f"пост GGG: u/{author}"
    flair = meta.get("flair", "").strip()
    if flair and any(f.lower() in flair.lower() for f in cfg.get("news_flairs", [])):
        return f"флер «{flair}»"
    return ""


def check_reddit(run):
    posts = reddit_posts(run)
    if not posts:
        return
    th = run.th
    for rank, (feed, pid, title, url, created, score, meta) in enumerate(posts):
        age_h = (run.t - created).total_seconds() / 3600 if created else None
        official = reddit_official(run, meta)
        if official and (age_h is None or age_h <= 48):
            if run.mark("reddit_urgent", pid):
                run.push("📣", f"Reddit: {title} ({official})", "r/PathOfExile2", url)
            continue
        drama = run.kw_drama.search(title)
        hot = False
        if score is not None and age_h is not None and age_h <= 12:
            window = th["reddit_urgent_window_hours"]
            hot = score >= th["reddit_urgent_upvotes"] and score / max(age_h, window) * window >= th["reddit_urgent_upvotes"]
        # Слова-триггеры: срочно, если пост уже в топе дня (или набрал ≥50 при OAuth); из /new — в дайджест.
        drama_urgent = drama and (feed == "top" or (score or 0) >= 50)
        if hot or drama_urgent:
            if run.mark("reddit_urgent", pid):
                why = f"{fmt_num(score)} апвоутов" if hot else f"слово «{drama.group(0)}»"
                run.push("🔥", f"Reddit: {title} ({why})", "r/PathOfExile2", url)
            continue
        run.mark("reddit_post", pid)
        if feed == "top":
            if score is not None and score < th["reddit_digest_upvotes"]:
                continue
            label = f" — {fmt_num(score)}⬆" if score is not None else ""
            run.digest("reddit", pid, f"{title}{label}", url, score=score if score is not None else 10_000 - rank)
        elif drama:
            run.digest("reddit", pid, f"{title} — слово «{drama.group(0)}»", url, score=0)


# ---------------------------------------------------------------- YouTube
def quota_take(run, cost, reserve=0):
    """Списать единицы дневной квоты YouTube (сутки — по Тихоокеанскому времени). reserve — сколько единиц под
    потолком не трогать (запасной путь RSS не должен съесть квоту свежих просмотров). Потоки — под замком."""
    with run._quota_lock:
        q = run.state.setdefault("yt", {}).setdefault("quota", {})
        day = pacific_day(run.t)
        if q.get("day") != day:
            q.clear()
            q.update(day=day, used=0)
        if q["used"] + cost > run.th["youtube_daily_quota_cap"] - reserve:
            return False
        q["used"] += cost
        return True


def yt_api(run, endpoint, params, cost):
    key = os.environ.get("YT_API_KEY")
    if not key:
        return None
    if not quota_take(run, cost):
        run.error("youtube", f"дневной лимит квоты {run.th['youtube_daily_quota_cap']} исчерпан")
        return None
    r = run.get("youtube", f"https://www.googleapis.com/youtube/v3/{endpoint}", params={**params, "key": key})
    return r.json() if r is not None else None


# Запасной путь, когда RSS YouTube не отвечает: playlistItems по плейлисту загрузок UU… (1 единица квоты на канал).
# 27.11 04:25–07:55 и 28.11 05:38–07:58 UTC RSS отдавал раннеру GitHub 503 на 20–85 из 85 каналов прогон за
# прогоном (локально в те же дни — 200): повторы по 2–8 с не помогали, новые ролики приходили с опозданием до 3,5 ч.
FEED_API_EVERY = 1150    # с: один канал через API не чаще чем через прогон (~20 мин); официальный GGG — каждый прогон
FEED_API_FRESH = 1500    # с: лента через API моложе этого — канал не «упал», хоть RSS и молчит
FEED_API_RESERVE = 800   # единиц под потолком квоты оставляем videos.list (свежие просмотры, 🚀)
FEED_API_SKIP_TITLES = {"Private video", "Deleted video"}


def yt_feed_api(run, ch):
    """Последние 15 роликов канала через Data API в виде записей feedparser. (entries, None) / (None, причина)."""
    key = os.environ.get("YT_API_KEY")
    cid = ch["id"]
    if not key or not cid.startswith("UC"):
        return None, "без API"
    if not quota_take(run, 1, FEED_API_RESERVE):
        return None, "квота на исходе"
    try:
        r = run.http.get("https://www.googleapis.com/youtube/v3/playlistItems", timeout=15,
                         params={"part": "snippet,contentDetails", "playlistId": "UU" + cid[2:], "maxResults": 15,
                                 "key": key})
    except requests.RequestException as e:
        return None, type(e).__name__
    if r.status_code != 200:
        return None, f"HTTP {r.status_code}"
    entries = []
    for it in r.json().get("items", []):
        sn, cd = it.get("snippet", {}), it.get("contentDetails", {})
        vid = cd.get("videoId") or sn.get("resourceId", {}).get("videoId")
        pub = cd.get("videoPublishedAt") or sn.get("publishedAt")
        if not vid or not pub or sn.get("title") in FEED_API_SKIP_TITLES:
            continue
        entries.append(feedparser.FeedParserDict(
            id=f"yt:video:{vid}", yt_videoid=vid, title=sn.get("title", ""), summary=sn.get("description", ""),
            link=f"https://www.youtube.com/watch?v={vid}", author=sn.get("channelTitle", ""),
            published_parsed=time.strptime(pub[:19], "%Y-%m-%dT%H:%M:%S")))
    return entries, None


def yt_feed(run, ch, track=True):
    """RSS канала: (entries, None) или (None, "HTTP 503"/имя исключения).
    27.11 04:25–07:55 UTC RSS YouTube отдавал 503 почти на все каналы, а через секунды на тот же адрес — 200.
    Поэтому: до 4 попыток с паузой 2/5/8 с, через раз — та же лента по playlist_id=UU… (другой адрес, те же ролики).
    Если за прогон уже ≥ 5 каналов не ответили и после повторов — YouTube лежит, остальным одна попытка.
    RSS так и не ответил — те же ролики через Data API (yt_feed_api), не чаще раза в ~20 мин на канал.
    track — вести серию сбоев канала (ключ «yt:<id>»); False — для разовых запросов истории чужих каналов.
    Результат кэшируется на прогон: clips.py берёт те же ленты, а не качает второй раз."""
    cid = ch["id"]
    with run._feed_lock:
        if cid in run._feeds:
            return run._feeds[cid]
    urls = [f"https://www.youtube.com/feeds/videos.xml?channel_id={cid}"]
    if cid.startswith("UC"):
        urls.append(f"https://www.youtube.com/feeds/videos.xml?playlist_id=UU{cid[2:]}")
    tries = 1 if run._feed_hard_fails >= 5 else 4
    res = (None, "—")
    for k in range(tries):
        try:
            r = run.http.get(urls[k % len(urls)], timeout=15)
            if r.status_code == 200:
                entries = feedparser.parse(r.content).entries
                res = (entries, None)
                break
            res = (None, f"HTTP {r.status_code}")
            if r.status_code == 404 and k:      # 404 по обоим адресам — канала нет / неверный ID, ждать нечего
                break
        except requests.RequestException as e:
            res = (None, type(e).__name__)
        if k + 1 < tries:
            time.sleep(2 + 3 * k)
    stale = False   # RSS молчит, но лента через API свежая (прошлый прогон) — не сбой
    if res[0] is None:
        with run._feed_lock:
            run._feed_hard_fails += 1
        rss_err = res[1]
        fb = run.state.setdefault("yt", {}).setdefault("feed_api", {})
        last = fb.get(cid, 0)
        if ch.get("official") or run.ts - last >= FEED_API_EVERY:
            entries, api_err = yt_feed_api(run, ch)
            if entries is not None:
                fb[cid] = run.ts
                res = (entries, None)
                print(f"[info] youtube_rss: {ch['name']}: RSS {rss_err} — лента через API ({len(entries)} роликов)")
            else:
                res = (None, f"RSS {rss_err}, API: {api_err}")
        else:
            stale = run.ts - last < FEED_API_FRESH
            res = (None, f"RSS {rss_err}, API был {(run.ts - last) // 60} мин назад")
    if track:
        key = "yt:" + cid
        with run._feed_lock:
            run._touched.add(key)
            if res[0] is None and not stale:
                run._failed.setdefault(key, (f"YouTube: {ch['name']}", fail_reason(res[1], channel=True)))
    with run._feed_lock:
        run._feeds[cid] = res
    return res


def fetch_channel_feed(run, ch):
    entries, err = yt_feed(run, ch)
    return ch, entries, err


def seed_sent(st):
    """Первый запуск с «одно видео — один пуш»: собрать из state то, что уже уходило в Telegram."""
    sent = {}
    cs = st.get("clips", {})
    for vid, rec in cs.get("yt", {}).items():
        if rec.get("p", 0) > 0:
            sent["yt:" + vid] = rec["p"]
    for cl, rec in cs.get("tw", {}).items():
        if rec.get("p", 0) > 0:
            sent["tw:" + cl] = rec["p"]
    for vid, d in st.get("yt", {}).get("videos", {}).items():
        if d.get("a"):                       # 🚀 основного модуля или 🔥 clips.py (он ставит a=1)
            sent.setdefault("yt:" + vid, d.get("p", 0))
    for cl, ts in st.get("seen", {}).get("twitch_clip", {}).items():
        sent.setdefault("tw:" + cl, ts)
    return sent


# ---------------------------------------------------------------- реакции и компиляции
YT_VID_RE = re.compile(r"(?:youtube\.com/(?:watch\?(?:[^\s\"'<>]*?&)?v=|shorts/|live/)|youtu\.be/)([A-Za-z0-9_-]{11})")
REACT_TITLE_RE = re.compile(r"\breact(?:s|ing|ion|ions)?\b|\bwatching\b|реакци", re.IGNORECASE)
TS_NICK_RE = re.compile(r"^[ \t]*(?:\d{1,2}:)?\d{1,2}:\d{2}[ \t]*[-–—:|]?[ \t]*@?([A-Za-z0-9_.\-]{2,30})[ \t]*$", re.MULTILINE)
NOT_NICK = {"intro", "outro", "end", "ending", "start", "credits", "conclusion", "bonus"}


def nick_like(w):
    """Похоже на ник, а не на обычное слово главы («Monk», «Warrior»): цифра, _, заглавная внутри, всё строчными."""
    return bool(re.search(r"\d|_", w) or re.search(r"[a-z][A-Z]", w) or w.islower())


REACT_CUE_RE = re.compile(r"original|interview|footage|react|video by|source|credit|оригинал|интервью|источник|реакц",
                          re.IGNORECASE)


def desc_head_links(desc, title=None):
    """Ссылки на ролики YouTube в первых 3 непустых строках описания. С title — только «ссылки на оригинал»:
    в строке ссылки, строкой выше или в названии есть original/interview/footage/react/… (у GhazzyTV «Check out the
    original interview HERE!», у Zizaran «Original video by»). Без этого слова ссылка в шапке — обычно свой или
    чужой гайд «посмотрите ещё» (Lolcohol → гайд MisoxShiru, Ruetoo, Master T), а не источник."""
    head = [ln for ln in html.unescape(desc or "").splitlines() if ln.strip()][:3]
    out = []
    for i, ln in enumerate(head):
        for v in YT_VID_RE.findall(ln):
            ctx = ln + "\n" + (head[i - 1] if i else "") + "\n" + (title or "")
            if title is None or REACT_CUE_RE.search(ctx):
                out.append(v)
    return out


def yt_promo(entries):
    """Ссылки, которые канал ставит в шапку описания у ≥ 2 роликов из RSS, — постоянная реклама своего гайда,
    а не источник реакции (Lolcohol, SnooBAE85, XTheFarmerX, Kwazi — 27.11)."""
    cnt = {}
    for e in entries or []:
        for v in set(desc_head_links(e.get("summary"))):
            cnt[v] = cnt.get(v, 0) + 1
    return {v for v, n in cnt.items() if n >= 2}


def yt_kind(vid, title, desc, promo=()):
    """["comp", None] — компиляция клипов: в описании таймкоды с ≥ 10 разными метками, из них ≥ 3 похожи на ники,
    и упомянут Twitch/стримеры (Exiled Again, POEClipZ);
    ["react", id|None] — реакция/пересказ: в первых 3 строках описания ссылка на чужой оригинал (desc_head_links, не promo)
    или в названии react/reacts/reacting/reaction/watching/реакция (тогда источник — первая ссылка в описании);
    None — обычный ролик."""
    desc = html.unescape(desc or "")
    labels = {m.group(1) for m in TS_NICK_RE.finditer(desc) if m.group(1).lower() not in NOT_NICK}
    if (len({x.lower() for x in labels}) >= 10 and sum(map(nick_like, labels)) >= 3
            and re.search(r"twitch|streamer|стример", desc, re.IGNORECASE)):
        return ["comp", None]
    links = [v for v in desc_head_links(desc, title or "") if v != vid and v not in promo]
    if links:
        return ["react", links[0]]
    if REACT_TITLE_RE.search(title or ""):
        links = [v for v in YT_VID_RE.findall(desc) if v != vid and v not in promo]
        return ["react", links[0] if links else None]
    return None


def yt_gate(run, vid, cid, name, title, kind, url):
    """Перед пушем про ролик YouTube. True — слать сам ролик. False — не слать: уже присылали, компиляция
    (строка в дайджест) или реакция (вместо неё — 🎙 источник, если его ещё не присылали и ему ≤ 3 дней)."""
    if run.was_sent("yt:" + vid):
        run.drop("повтор: ролик уже присылали", f"{name}: {title}")
        return False
    if kind and kind[0] == "comp":
        run.digest("yt_comp", vid, f"Компиляция {name}", url, score=0)
        run.drop("компиляция клипов → дайджест", f"{name}: {title}")
        run.mark_sent("yt:" + vid)
        return False
    if not (kind and kind[0] == "react"):
        return True
    src = kind[1]
    if not src:
        run.drop("реакция без ссылки на источник — не шлю", f"{name}: {title}")
        run.mark_sent("yt:" + vid)
        return False
    if run.was_sent("yt:" + src):
        run.drop("реакция: источник уже присылали", f"{name}: {title} → {src}")
        run.mark_sent("yt:" + vid)
        return False
    data = yt_api(run, "videos", {"part": "snippet", "id": src}, 1)
    items = (data or {}).get("items", [])
    if data is None:
        run.drop("реакция: YouTube API не ответил — источник не проверить, не шлю", f"{name}: {title} → {src}")
        return False                      # не помечаем: следующий прогон попробует ещё раз
    if not items:
        run.drop("реакция: источник удалён/скрыт — не шлю", f"{name}: {title} → {src}")
        run.mark_sent("yt:" + vid)
        return False
    sn = items[0]["snippet"]
    if sn.get("channelId") == cid and not REACT_TITLE_RE.search(title or ""):
        return True                       # ссылка на свой же ролик («часть 1 тут») — не реакция
    run.mark_sent("yt:" + vid)
    age_h = (run.t - parse_iso(sn["publishedAt"])).total_seconds() / 3600
    if age_h > 72:
        run.drop("реакция: источнику больше 3 дней — не шлю", f"{name}: {title} → {sn.get('title')} ({age_h / 24:.1f} дн.)")
        return False
    src_url = f"https://www.youtube.com/watch?v={src}"
    run.urgent.append(f"🎙 Источник (нашёл через реакцию {esc(name)}): {esc(html.unescape(sn.get('title', '')))} · {esc(src_url)}")
    run.mark_sent("yt:" + src)
    print(f"[react] {name}: «{title}» → источник {src} «{sn.get('title')}» ({sn.get('channelTitle')}, {age_h:.0f} ч)")
    return False


def en_ru_title(title):
    """Все буквы названия — латиница ASCII или кириллица (тайский, корейский, китайский, латиница с диакритикой — нет)."""
    return all(ch.isascii() or "Ѐ" <= ch <= "ӿ" for ch in title if ch.isalpha())


def yt_list_ok(run, title, desc, share):
    """Ролик канала из списка — в дайджест: не PoE 1 и по названию/описанию/каналу про PoE 2."""
    return not run.poe1_only(title) and is_poe2_video(run, title, desc, share)


def yt_ext_ok(run, title):
    """Ролик канала не из списка (поиск) — в дайджест и 📺: не PoE 1, название на английском или русском."""
    return not run.poe1_only(title) and en_ru_title(title)


def is_poe2_video(run, title, desc, channel_poe2_share):
    text = f"{title}\n{desc or ''}"
    if run.kw_poe2.search(text) or re.search(r"\b0\.\d\.\d+[a-z]?\b", title):
        return True
    if re.search(r"\b3\.\d{2}\b", title) or re.search(r"\bpoe\s*1\b|path of exile 1\b", text, re.I):
        return False
    return channel_poe2_share >= 0.5


# ---------------------------------------------------------------- группа «клипы» (FIX_BOT_1512, Олег 15.12)
# Каналы-нарезчики (config youtube.channels, "group": "clips") первыми выкладывают моменты стримеров. Сигнал —
# 🔥 «Клип стреляет»: ролик набирает быстрее нормы своего канала (норма — та же, что у 🚀). Обычные ролики группы
# в дайджест не идут: одна строка «🎬 клипы: N новых, …». clips.py эти каналы не проверяет — правило одно.
CLIP_TAG_STOP = re.compile(r"^(?:path\s*of\s*exile\w*|poe\w*|twitch|shorts?|gaming|arpg|gggames|pathfoexile)$", re.I)


def clip_group(run):
    return run.cfg["youtube"].get("clip_group") or {}


def clip_channels(run):
    """{id: имя} каналов группы «клипы»."""
    return {c["id"]: c["name"] for c in run.cfg["youtube"]["channels"] if c.get("group") == "clips"}


def clip_poe2(run, ch, title, desc, share):
    """Ролик канала группы — про PoE 2. "poe_any": true — нарезки стримера, который играет только в PoE (бота, Мадара):
    в их названиях игру обычно не пишут («ЛОВУШЕЧКА ОКАЗАЛАСЬ ВИЛКОЙ»), поэтому всё, кроме явного PoE 1, — PoE 2."""
    return yt_list_ok(run, title, desc, share) or bool(ch.get("poe_any") and not run.poe1_only(title))


def clip_nicks(run, title):
    """Ники стримеров в названии клипа — в пуш отдельной строкой (Claude сразу ищет первоисточник).
    Форматы каналов: POEClipZ «Ник   название», ExileRecap «… | #Ник #PathOfExile2», «[POE 2 CLIPS] … - ник», @ник;
    плюс известные ники: config clip_group.streamers («Ник|алиас», кириллица — по началу слова) и топ PoE 2 на Twitch."""
    t = html.unescape(title or "")
    found = []                                     # (позиция в названии, ник)

    def add(pos, nick):
        nick = nick.strip(" -|:#@")
        if len(nick) >= 3 and not CLIP_TAG_STOP.match(nick) and all(nick.lower() != n.lower() for _, n in found):
            found.append((pos, nick))
    m = re.match(r"^\s*([^\s|#\[][^|#]{1,28}?)\s{2,}\S", t)
    if m:
        add(0, m.group(1))
    m = re.search(r"\|\s*#(\w+)", t)
    if m:
        add(m.start(1), m.group(1))
    m = re.search(r"\[poe ?2 clips\].* - (\S+)\s*$", t, re.I)
    if m:
        add(m.start(1), m.group(1))
    for m in re.finditer(r"@(\w{3,})", t):
        add(m.start(1), m.group(1))
    known = [s.split("|") for s in clip_group(run).get("streamers", [])]
    known += [[n] for n in run.state.get("clips", {}).get("tw_watch", {}).get("names", []) if n.isascii()]
    for names in known:
        for alias in names:
            if len(alias) < 3:
                continue
            tail = r"(?![a-z0-9])" if alias.isascii() else r"\w*"
            m = re.search(r"(?<!\w)" + re.escape(alias).replace(r"\ ", r"[\s_]?") + tail, t, re.I)
            if m:
                add(m.start(), names[0])
                break
    return [n for _, n in sorted(found)]


def clip_is_short(run, vid):
    """/shorts/<id> отвечает 200 только шортсам (без ключа и квоты). None — не узнали."""
    try:
        return run.http.head(f"https://www.youtube.com/shorts/{vid}", allow_redirects=False, timeout=15).status_code == 200
    except requests.RequestException:
        return None


def clip_check(run, vid, d, samples, b, age_h):
    """Ролик канала группы «клипы»: 🔥 «Клип стреляет», если просмотры ≥ multiplier × нормы канала на этот возраст
    (норма — медиана, как у 🚀) и ≥ min_views; у канала без истории (< history_videos роликов в норме) —
    ≥ no_history_views за первые no_history_hours ч. Один ролик — один пуш."""
    g, th = clip_group(run), run.th
    nh = th["youtube_norm_hours"]
    if age_h * 60 < th["youtube_speed_min_age_minutes"]:
        return
    hist = len(samples) >= g["history_videos"] or (b or {}).get("n", 0) >= g["history_videos"]
    if hist:
        norm = statistics.median(samples) if len(samples) >= 3 else b["v"]
        expected = norm * (age_h / nh) ** (0.6 if age_h <= nh else 0.35)
        if d["v"] < g["min_views"] or d["v"] < g["multiplier"] * expected:
            return
        why = f"в {d['v'] / max(expected, 1):.0f}× быстрее нормы канала (~{fmt_num(norm)} за {nh} ч)"
    else:
        if age_h > g["no_history_hours"] or d["v"] < g["no_history_views"]:
            return
        why = (f"у канала нет истории (меньше {g['history_videos']} роликов): ≥ {fmt_num(g['no_history_views'])} "
               f"за {g['no_history_hours']} ч")
    d["a"] = 1
    if run.was_sent("yt:" + vid):
        run.drop("🔥 Клип стреляет: ролик уже присылали", f"{d['n']}: {d['t']}")
        return
    run.mark_sent("yt:" + vid)
    url = f"https://www.youtube.com/watch?v={vid}"
    short = clip_is_short(run, vid)
    plat = "YouTube Shorts" if short else "YouTube" if short is False else "YouTube (шортс?)"
    nicks = clip_nicks(run, d["t"])
    own = next((c.get("streamer") for c in run.cfg["youtube"]["channels"] if c["id"] == d["c"]), None)
    if own and all(own.lower() != n.lower() for n in nicks):
        nicks.insert(0, own)              # канал нарезок одного стримера: ник — сам стример канала
    lines = [f"🔥 <b>Клип стреляет</b> · {esc(plat)} · {esc(d['n'])}",
             f"«{esc(d['t'])}»",
             f"{fmt_num(d['v'])} просмотров за {age_h:.1f} ч · {esc(why)}",
             f"Стример: <b>{esc(', '.join(nicks))}</b>" if nicks else "Стример: в названии нет — смотри ролик"]
    k = d.get("k")
    if k and k[0] == "react" and k[1]:
        lines.append(f"Первоисточник (ссылка в описании): https://www.youtube.com/watch?v={k[1]}")
    lines.append(f"<i>YouTube · группа «клипы»</i> · {esc(url)}")
    run.urgent.append("\n".join(lines))
    dk = f"yt_clip|{vid}"
    if dk not in run.state["digest"]:
        run.digest("yt_clip", vid, f"{d['n']}: {d['t']}", url, score=d["v"], cid=d["c"])
    run.state["digest"][dk]["fired"] = 1
    print(f"[clips-group] 🔥 {d['n']}: «{d['t']}» {d['v']} за {age_h:.1f} ч — {why}; ники: {nicks}")


def check_youtube(run):
    th, yt = run.th, run.state.setdefault("yt", {})
    videos = yt.setdefault("videos", {})
    norms = yt.setdefault("norms", {})
    boot = yt.setdefault("boot", {})
    # Ролики с liveStreamingDetails (идущий стрим, запись стрима, премьера): id -> когда узнали. Их просмотры включают
    # зрителей эфира — с обычными роликами несравнимы: ни 🚀, ни норма канала (ни здесь, ни в clips.py), только
    # строка «Стрим …» в дайджест. Помним 30 дней — столько живут ролики в RSS, из которого строится норма-заготовка.
    live = yt.setdefault("live", {})
    for k in [k for k, ts in live.items() if run.ts - ts > 30 * 86400]:
        del live[k]
    peaks = yt.setdefault("peaks", {})   # записи стримов из «🔴 стримы»: пики heatmap после конца эфира (live_peaks)
    chans = run.cfg["youtube"]["channels"]
    clip_ids = clip_channels(run)        # группа «клипы»: своё правило 🔥 и одна строка в дайджесте
    with ThreadPoolExecutor(max_workers=4) as ex:       # 8 потоков = лишний повод для 503 от RSS
        results = list(ex.map(lambda c: fetch_channel_feed(run, c), chans))
    fails = [f"{c['name']} ({err})" for c, entries, err in results if entries is None]
    if fails:   # в дайджест идёт не эта сводка, а серия по каждому каналу (yt_feed → update_fail_streaks)
        print(f"[warn] youtube_rss: {len(fails)} из {len(chans)} каналов без ленты: {', '.join(fails[:5])}")
    max_age_h = th["youtube_speed_max_age_hours"]
    for ch, entries, _ in results:
        if not entries:
            continue
        cid = ch["id"]
        promo = yt_promo(entries)
        share = sum(1 for e in entries if run.kw_poe2.search(e.get("title", "") + " " + e.get("summary", ""))) / len(entries)
        yt.setdefault("share", {})[cid] = round(share, 2)   # для фильтра уже накопленного в дайджесте
        # Норма-заготовка, пока не накопились реальные замеры за 6 ч: доля от медианы просмотров роликов старше 3 дней.
        b = boot.get(cid)
        if not b or run.ts - b.get("ts", 0) > 7 * 86400 or "n" not in b:   # n — из скольких роликов (группа «клипы»)
            old = []
            for e in entries:
                if e.get("yt_videoid") in live:
                    continue                  # запись стрима / премьера — просмотры эфира, норму не портит
                if e.get("published_parsed") and e.get("media_statistics"):
                    pub = dt.datetime(*e.published_parsed[:6], tzinfo=UTC)
                    if (run.t - pub).days >= 3:
                        old.append(int(e["media_statistics"].get("views", 0)))
            if len(old) >= 3:
                boot[cid] = {"v": int(statistics.median(old[: th["youtube_norm_videos"]]) * th["youtube_norm_bootstrap_fraction"]),
                             "ts": run.ts, "n": len(old[: th["youtube_norm_videos"]])}
        for e in entries:
            vid = e.get("yt_videoid")
            if not vid or not e.get("published_parsed"):
                continue
            title = e.get("title", "")
            pub = dt.datetime(*e.published_parsed[:6], tzinfo=UTC)
            age_h = (run.t - pub).total_seconds() / 3600
            views = int((e.get("media_statistics") or {}).get("views", 0))
            url = f"https://www.youtube.com/watch?v={vid}"
            if run.mark("yt_video", vid):
                if ch.get("official"):
                    # Официальный канал GGG: любой новый ролик не только про PoE 1 — сразу пуш.
                    # Решаем по названию: ролики PoE 1 GGG подписывает явно («Path of Exile 1: …», лига PoE 1),
                    # а доклады ExileCon про обе игры в описании упоминают PoE 1 — их не теряем.
                    if age_h < 72 and not run.poe1_only(title) and not run.was_sent("yt:" + vid):
                        run.push("🔥", f"GGG на YouTube: {title}", "YouTube Path of Exile", url)
                        run.mark_sent("yt:" + vid)
                elif cid in clip_ids and age_h < 48:
                    # группа «клипы»: в дайджест только счётчик («🎬 клипы: N новых, …»), сам ролик — пушем, если выстрелит
                    if clip_poe2(run, ch, title, e.get("summary"), share):
                        run.digest("yt_clip", vid, f"{ch['name']}: {title}", url, score=views, cid=cid)
                    else:
                        run.drop("YouTube группа «клипы»: PoE 1 / не про PoE 2", f"{ch['name']}: {title}")
                elif age_h < 48 and re.search(r"path of exile|\bpoe|пое|wraeclast|exile", title + " " + e.get("summary", ""), re.I):
                    if yt_list_ok(run, title, e.get("summary"), share):
                        run.digest("yt_list", vid, f"{ch['name']}: {title}", url, score=views, title=title, cid=cid, ok=1)
                    else:
                        run.drop("YouTube из списка: PoE 1 / не про PoE 2", f"{ch['name']}: {title}")
            if age_h <= max_age_h and vid not in videos:
                videos[vid] = {"c": cid, "n": ch["name"], "t": title, "p": int(pub.timestamp()), "v": views,
                               "poe2": (clip_poe2(run, ch, title, e.get("summary"), share) if cid in clip_ids
                                        else is_poe2_video(run, title, e.get("summary"), share)), "a": 0, "s": 0}
            elif vid in videos:
                videos[vid]["v"] = max(videos[vid]["v"], views)
            if vid in videos:
                videos[vid]["k"] = yt_kind(vid, title, e.get("summary"), promo)   # реакция / компиляция — по описанию
                if cid in clip_ids:       # и ролики, запомненные до 15.12 (флаг "poe_any" появился позже)
                    videos[vid]["poe2"] = clip_poe2(run, ch, title, e.get("summary"), share)
    # Свежие просмотры — videos.list (1 единица квоты на 50 роликов при любом наборе part, поэтому
    # liveStreamingDetails берём тем же вызовом). Без ключа остаются цифры из RSS, и стрим от ролика не отличить.
    ids = [v for v, d in videos.items() if run.ts - d["p"] <= max_age_h * 3600 + 3600]
    for i in range(0, len(ids), 50):
        data = yt_api(run, "videos", {"part": "statistics,liveStreamingDetails", "id": ",".join(ids[i:i + 50]),
                                      "maxResults": 50}, 1)
        for it in (data or {}).get("items", []):
            d = videos[it["id"]]
            d["v"] = int(it.get("statistics", {}).get("viewCount", 0))
            dk = f"yt_list|{it['id']}"
            if "liveStreamingDetails" in it and not d.get("live"):
                d["live"] = 1
                live[it["id"]] = run.ts
                had = run.state["digest"].pop(dk, None)
                if d["c"] in clip_ids:
                    run.state["digest"].pop(f"yt_clip|{it['id']}", None)   # группа «клипы»: стрим — не клип, не считаем
                elif had or (d["poe2"] and not run.poe1_only(d["t"])):
                    d["lq"] = 1                   # стрим в «🔴 стримы» — за ним следит live_peaks
                    run.digest("yt_live", it["id"], f"Стрим {d['n']}: {d['t']}",
                               f"https://www.youtube.com/watch?v={it['id']}", score=d["v"])
                if not d["a"]:
                    run.drop("запись стрима / премьера — не 🚀/🔥" + ("" if d["c"] in clip_ids else ", строка в дайджест"),
                             f"{d['n']}: {d['t']}")
            lsd = it.get("liveStreamingDetails")
            if lsd is not None and (d.get("lq") or it["id"] in peaks or (d["poe2"] and not run.poe1_only(d["t"]))):
                pk = peaks.setdefault(it["id"], {"c": d["c"], "n": d["n"], "t": d["t"], "reg": run.ts})
                if lsd.get("actualEndTime") and not pk.get("end"):
                    pk["end"] = int(parse_iso(lsd["actualEndTime"]).timestamp())   # из того же ответа API
            if dk in run.state["digest"]:
                run.state["digest"][dk]["score"] = d["v"]
            elif f"yt_live|{it['id']}" in run.state["digest"]:
                run.state["digest"][f"yt_live|{it['id']}"]["score"] = d["v"]
    nh = th["youtube_norm_hours"]
    for vid, d in list(videos.items()):
        age_h = (run.ts - d["p"]) / 3600
        if age_h > max_age_h + 2:
            del videos[vid]
            continue
        if d.get("live") or vid in live:
            continue                      # стрим / запись стрима / премьера: ни замера нормы, ни 🚀
        samples = norms.get(d["c"], [])
        if not d["s"] and age_h >= nh:
            d["s"] = 1
            if age_h <= nh + 2 and d["v"] > 0:
                samples = (samples + [int(d["v"] * (nh / age_h) ** 0.6)])[-th["youtube_norm_videos"]:]
                norms[d["c"]] = samples
        if d["c"] in clip_ids:            # группа «клипы»: вместо 🚀 — 🔥 «Клип стреляет» (своё правило)
            if not d["a"] and d["poe2"]:
                clip_check(run, vid, d, samples, boot.get(d["c"]), age_h)
            continue
        norm = statistics.median(samples) if len(samples) >= 3 else (boot.get(d["c"]) or {}).get("v")
        if not norm or d["a"] or not d["poe2"]:
            continue
        if age_h * 60 < th["youtube_speed_min_age_minutes"]:
            continue
        expected = norm * (age_h / nh) ** (0.6 if age_h <= nh else 0.35)
        if d["v"] >= th["youtube_speed_min_views"] and d["v"] >= th["youtube_speed_multiplier"] * expected:
            if not run.yt_gate(vid, d["c"], d["n"], d["t"], d.get("k"), f"https://www.youtube.com/watch?v={vid}"):
                if run.was_sent("yt:" + vid):
                    d["a"] = 1            # разобран (повтор / компиляция / реакция); иначе API не ответил — проверим снова
                continue
            d["a"] = 1
            run.mark_sent("yt:" + vid)
            k = d["v"] / max(expected, 1)
            run.push("🚀", f"YouTube в {k:.0f}× быстрее нормы: {d['n']} — «{d['t']}»: {fmt_num(d['v'])} просмотров "
                           f"за {age_h:.1f} ч (норма канала ~{fmt_num(norm)} за {nh} ч)",
                     "YouTube", f"https://www.youtube.com/watch?v={vid}")
    live_peaks(run)
    youtube_search(run)


# ---------------------------------------------------------------- пики интереса в записях стримов
# Клипы, вырезанные из трансляции YouTube (youtube.com/clip/…), YouTube Data API не отдаёт. Замена — heatmap
# «Most replayed» записи. Берём его из youtubei/v1/next — тот же запрос, что делает веб-плеер при открытии ролика
# (без ключа и без квоты Data API): frameworkUpdates.entityBatchUpdate.mutations[].payload.macroMarkersListEntity
# .markersList (markerType MARKER_TYPE_HEATMAP, 100 маркеров: startMillis, durationMillis, intensityScoreNormalized 0..1).
# Там же главы (chapterRenderer, в т. ч. автоглавы YouTube) и описание (attributedDescription.content).
# HTML страницы /watch не годится: 28.11 у IcQD8IF8Kcw heatmap в HTML не было, а в /next — был.
# Конец эфира (actualEndTime) приходит в уже идущем videos.list.
# Калибровка 28.11: heatmap есть у 2 из 130 роликов каналов-стримеров списка и у 0 из 49 записей стримов
# (в т. ч. 5–10-часовые записи на 47–117K просмотров) — YouTube строит его только популярным роликам.
# Поэтому пик из heatmap — редкость; основной улов модуля — таймкоды автора (описание, главы).
LIVE_PEAKS_DEFAULT = {
    "first_after_hours": 2,     # первая проверка — через 2 ч после конца эфира (раньше heatmap обычно нет)
    "every_hours": 2.5,         # дальше — раз в 2,5 ч
    "window_hours": 48,         # следим 48 ч после конца эфира
    "max_pages_per_run": 6,     # не больше запросов /next за прогон (ответ ~0,5 МБ)
    "skip_edge_markers": 1,     # первый и последний маркер не в счёт: «начало эфира» и «конец» пересматривают всегда
    "digest_ratio": 2.5,        # пик в дайджест: маркер ≥ 2,5× медианы и в топ-3 по ролику
    "digest_top": 3,
    "push_ratio": 4.0,          # 🎯 пуш: самый сильный пик ≥ 4× медианы (один пуш на стрим)
    "keywords": ["drop", "mirror", "mageblood", "headhunter", "insane", "crazy", "jackpot", "world first", "record",
                 "rip", "дроп", "зеркал", "безум"],
}
YT_NEXT_URL = "https://www.youtube.com/youtubei/v1/next?prettyPrint=false"
YT_NEXT_CLIENT = {"clientName": "WEB", "clientVersion": "2.20251120.01.00", "hl": "en", "gl": "US"}
YT_WEB_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
TS_RE = re.compile(r"(?<![\d:])(?:(\d{1,2}):)?(\d{1,2}):(\d{2})(?![\d:])")


def iter_dicts(o):
    stack = [o]
    while stack:
        x = stack.pop()
        if isinstance(x, dict):
            yield x
            stack.extend(x.values())
        elif isinstance(x, list):
            stack.extend(x)


def yt_moments(data):
    """Из ответа youtubei/v1/next: (heatmap [(сек, интенсивность)], описание, главы [(сек, название)])."""
    heat, chapters, desc = [], [], ""
    for o in iter_dicts(data):
        ad = o.get("attributedDescription")
        if isinstance(ad, dict) and len(ad.get("content") or "") > len(desc):
            desc = ad["content"]
        mle = o.get("macroMarkersListEntity")
        ml = mle.get("markersList") if isinstance(mle, dict) else None
        if isinstance(ml, dict) and ml.get("markerType") == "MARKER_TYPE_HEATMAP" and not heat:
            heat = sorted((int(m["startMillis"]) // 1000, float(m.get("intensityScoreNormalized", 0)))
                          for m in ml.get("markers", []) if "startMillis" in m)
        cr = o.get("chapterRenderer")
        if isinstance(cr, dict) and cr.get("timeRangeStartMillis") is not None:
            chapters.append((int(cr["timeRangeStartMillis"]) // 1000, (cr.get("title") or {}).get("simpleText", "")))
    return heat, desc, sorted(set(chapters))


def heat_peaks(heat, lp):
    """Пики heatmap: [(сек, во сколько раз выше медианы)], сильнейший первым. Пик — локальный максимум
    (не ниже соседей), не крайний маркер, в топ-N по ролику, ≥ digest_ratio × медианы; пики не ближе 3 маркеров."""
    e = max(lp["skip_edge_markers"], 1)
    if len(heat) < 20:
        return []
    s = [v for _, v in heat]
    med = statistics.median(s)
    if med <= 0:
        return []
    cand = [i for i in range(e, len(s) - e) if s[i] >= s[i - 1] and s[i] >= s[i + 1]]
    cand.sort(key=lambda i: -s[i])
    out = []
    for i in cand:
        if len(out) >= lp["digest_top"]:
            break
        if all(abs(i - j) >= 3 for j, _ in out):
            out.append((i, s[i] / med))
    return [(heat[i][0], r) for i, r in out if r >= lp["digest_ratio"]]


def kw_stamps(desc, chapters, lp):
    """Таймкоды автора (описание и главы) со словами из keywords: [(сек, текст)]."""
    kw = kw_regex(lp["keywords"])
    out = {}
    for ln in (desc or "").splitlines():
        m = TS_RE.search(ln)
        if m and kw.search(ln):
            sec = int(m.group(1) or 0) * 3600 + int(m.group(2)) * 60 + int(m.group(3))
            txt = (ln[:m.start()] + ln[m.end():]).strip(" -–—:|\t")
            out.setdefault(sec, txt[:80])
    for sec, title in chapters:
        if kw.search(title or ""):
            out.setdefault(sec, title[:80])
    return sorted(out.items())


def hms(sec):
    return f"{sec // 3600:02d}:{sec % 3600 // 60:02d}:{sec % 60:02d}"


def live_peaks(run):
    """Записи стримов из «🔴 стримы»: после конца эфира раз в 2,5 ч в течение 48 ч — youtubei/v1/next (без квоты),
    пики heatmap и таймкоды автора строками под стримом в дайджесте; очень сильный пик — один пуш 🎯 на стрим.
    Пороги — config.json → youtube.live_peaks (поверх LIVE_PEAKS_DEFAULT).
    Нет heatmap / запрос не ответил — молча (это не сбой источника, в дайджест не идёт)."""
    lp = {**LIVE_PEAKS_DEFAULT, **run.cfg["youtube"].get("live_peaks", {})}
    peaks = run.state.setdefault("yt", {}).setdefault("peaks", {})
    for vid in [v for v, pk in peaks.items()
                if (run.ts - pk["end"] > (lp["window_hours"] + 24) * 3600 if pk.get("end")
                    else run.ts - pk["reg"] > 7 * 86400)]:
        del peaks[vid]                    # конец окна + сутки; без конца эфира — неделя с регистрации
    due = [(pk.get("chk", 0), vid) for vid, pk in peaks.items()
           if pk.get("end") and lp["first_after_hours"] * 3600 <= run.ts - pk["end"] <= lp["window_hours"] * 3600
           and run.ts - pk.get("chk", 0) >= lp["every_hours"] * 3600 - 300]
    for _, vid in sorted(due)[: lp["max_pages_per_run"]]:
        pk = peaks[vid]
        pk["chk"] = run.ts
        url = f"https://www.youtube.com/watch?v={vid}"
        try:
            r = run.http.post(YT_NEXT_URL, json={"context": {"client": YT_NEXT_CLIENT}, "videoId": vid},
                              headers={"User-Agent": YT_WEB_UA}, timeout=20)
            heat, desc, chapters = yt_moments(r.json()) if r.status_code == 200 else ([], "", [])
        except (requests.RequestException, ValueError) as e:
            print(f"[peaks] {pk['n']} {vid}: {type(e).__name__} — пропуск")
            continue
        found = heat_peaks(heat, lp)
        stamps = kw_stamps(desc, chapters, lp)
        print(f"[peaks] {pk['n']} {vid}: heatmap {len(heat)}, пиков {len(found)}"
              + (f" (сильнейший {found[0][1]:.1f}× медианы в {hms(found[0][0])})" if found else "")
              + f", таймкодов автора {len(stamps)}")
        step = (heat[1][0] - heat[0][0]) if len(heat) > 1 else 60
        items = [(sec, f"Пик {hms(sec)} — {url}&t={sec}s") for sec, _ in found]
        items += [(sec, f"Таймкод автора {hms(sec)} «{txt}» — {url}&t={sec}s") for sec, txt in stamps]
        if items:
            dk = f"yt_live|{vid}"
            ent = run.state["digest"].get(dk)
            created = ent is None
            if created:                   # строку стрима уже отправили с прошлым дайджестом — новая, только с новым
                run.digest("yt_live", vid, f"Стрим {pk['n']}: {pk['t']}", url, score=0, excl=list(pk.get("g", [])))
                ent = run.state["digest"][dk]
            excl = ent.get("excl", [])    # секунды, уже ушедшие с прошлым дайджестом (± 2 маркера — тот же момент)
            ent["sub"] = [txt for sec, txt in items if all(abs(sec - x) > 2 * step for x in excl)]
            pk["g"] = sorted(set(pk.get("g", [])) | {sec for sec, _ in items})
            if created and not ent["sub"]:
                del run.state["digest"][dk]   # нового нет — стрим второй раз не показываем
        if found and found[0][1] >= lp["push_ratio"] and not pk.get("pushed"):
            pk["pushed"] = run.ts
            sec, ratio = found[0]
            run.push("🎯", f"Момент на стриме {pk['n']}: «{pk['t']}» — пик {hms(sec)} ({ratio:.1f}× медианы)",
                     "YouTube · Most replayed", f"{url}&t={sec}s")


YT_POE_ANY_RE = re.compile(r"path\s*of\s*exile|\bpoe\s*[12²]?\b|\bpoe[12]\b|\bпое\s*2?\b", re.IGNORECASE)


def yt_channel_poe_history(run, cid, vid):
    """Есть ли среди последних роликов канала (RSS, до 15 шт., без квоты) другой ролик с PoE / Path of Exile
    в названии. True — есть (канал не «впервые»), False — нет, None — RSS не ответил."""
    entries, err = yt_feed(run, {"id": cid, "name": cid}, track=False)
    if entries is None:
        print(f"[warn] youtube_rss: история канала {cid}: {err}")
        return None
    return any(YT_POE_ANY_RE.search(e.get("title", "")) for e in entries[:15] if e.get("yt_videoid") != vid)


def youtube_search(run):
    th, yt = run.th, run.state.setdefault("yt", {})
    if not os.environ.get("YT_API_KEY"):
        return
    srch = yt.setdefault("search", {"last": 0, "idx": 0})
    if run.ts - srch["last"] < th["youtube_search_every_minutes"] * 60 - 90:
        return
    queries = run.cfg["youtube"]["search_queries"]
    q = queries[srch["idx"] % len(queries)]
    srch["idx"] += 1
    srch["last"] = run.ts
    after = iso_z(run.t - dt.timedelta(minutes=th["youtube_search_window_minutes"]))
    data = yt_api(run, "search", {"part": "snippet", "q": q["q"], "type": "video", "order": "date",
                                  "publishedAfter": after, "maxResults": 50, "relevanceLanguage": q["lang"]}, 100)
    if not data:
        return
    list_ids = {c["id"] for c in run.cfg["youtube"]["channels"]}
    ext = yt.setdefault("ext", {})          # канал -> {"subs", "ts", "name"}
    poe_ch = yt.setdefault("ext_poe", {})   # каналы не из списка, уже выпускавшие ролик по PoE 2
    hits = []
    for it in data.get("items", []):
        sn, vid = it.get("snippet", {}), it.get("id", {}).get("videoId")
        if not vid or sn.get("channelId") in list_ids:
            continue
        if not run.kw_poe2.search(html.unescape(sn.get("title", ""))):
            continue                      # PoE 2 только в описании/тегах (WoW, Diablo…) — не наш ролик
        if not yt_ext_ok(run, html.unescape(sn.get("title", ""))):
            run.drop("YouTube не из списка: PoE 1 / не en-ru", html.unescape(sn.get("channelTitle", "") + ": " + sn.get("title", "")))
            continue                      # PoE 1 или название не на английском/русском — ни 📺, ни дайджест
        hits.append((vid, sn))
    need = sorted({sn["channelId"] for _, sn in hits
                   if sn["channelId"] not in ext or run.ts - ext[sn["channelId"]]["ts"] > 14 * 86400})
    for i in range(0, len(need), 50):
        cd = yt_api(run, "channels", {"part": "statistics", "id": ",".join(need[i:i + 50])}, 1)
        for c in (cd or {}).get("items", []):
            st = c.get("statistics", {})
            subs = 0 if st.get("hiddenSubscriberCount") else int(st.get("subscriberCount", 0))
            ext[c["id"]] = {"subs": subs, "ts": run.ts}
    source = f"yt_search_{q['lang']}"
    for vid, sn in hits:
        cid = sn["channelId"]
        subs = ext.get(cid, {}).get("subs", 0)
        title = html.unescape(sn.get("title", ""))
        name = html.unescape(sn.get("channelTitle", ""))
        url = f"https://www.youtube.com/watch?v={vid}"
        first_time = cid not in poe_ch
        poe_ch[cid] = run.ts
        if not run.mark(source, vid):
            continue
        unsure = ""
        if first_time and subs >= th["youtube_big_channel_subscribers"]:
            # «Впервые» = бот его раньше не видел. Проверяем по RSS канала (бесплатно): уже снимал PoE — не впервые.
            played = yt_channel_poe_history(run, cid, vid)
            if played:
                first_time = False
                run.drop("📺 не впервые: в RSS канала уже есть PoE", f"{name}: {title}")
            elif played is None:
                unsure = " (историю канала проверить не удалось)"
        if (first_time and subs >= th["youtube_big_channel_subscribers"]
                and run.yt_gate(vid, cid, name, title, yt_kind(vid, title, sn.get("description")), url)):
            run.mark_sent("yt:" + vid)
            run.push("📺", f"Крупный канал впервые про PoE 2: {name} ({fmt_num(subs)} подписчиков) — «{title}»{unsure}",
                     "YouTube", url)
        elif subs >= th["youtube_digest_external_min_subscribers"]:
            run.digest("yt_ext", vid, f"{name} ({fmt_num(subs)} подп.): {title}", url, score=subs, title=title, ok=1)


# ---------------------------------------------------------------- Twitch
POE_VOD_RE = re.compile(r"(?<![\w])(poe\s?2?|path\s+of\s+exile)(?![\w])", re.IGNORECASE)


def twitch_poe_history(run, h, api, uid, gids):
    """Играл ли канал раньше в PoE / PoE 2.
    True — есть клипы из PoE/PoE 2 за год или VOD с PoE в названии; False — следов нет;
    None — проверить не удалось (API не ответил)."""
    params = {"broadcaster_id": uid, "first": 100,
              "started_at": iso_z(run.t - dt.timedelta(days=365)), "ended_at": iso_z(run.t)}
    for _ in range(3):                      # до 300 самых популярных клипов за год
        try:
            r = run.http.get(api + "clips", headers=h, params=params, timeout=20)
        except requests.RequestException:
            return None
        if not r.ok:
            return None
        js = r.json()
        if any(c.get("game_id") in gids for c in js.get("data", [])):
            return True
        cur = (js.get("pagination") or {}).get("cursor")
        if not cur:
            break
        params["after"] = cur
    try:
        r = run.http.get(api + "videos", headers=h, timeout=20,
                         params={"user_id": uid, "type": "archive", "first": 100})
    except requests.RequestException:
        return None
    if not r.ok:
        return None
    return any(POE_VOD_RE.search(v.get("title", "")) for v in r.json().get("data", []))


def check_twitch(run):
    cid, secret = os.environ.get("TWITCH_CLIENT_ID"), os.environ.get("TWITCH_CLIENT_SECRET")
    if not (cid and secret):
        return
    th, tw = run.th, run.state.setdefault("twitch", {})
    try:
        tok = run.http.post("https://id.twitch.tv/oauth2/token", timeout=20,
                            data={"client_id": cid, "client_secret": secret, "grant_type": "client_credentials"})
    except requests.RequestException as e:
        run.error("twitch", f"token: {type(e).__name__}")
        return
    if not tok.ok:
        run.error("twitch", f"token: HTTP {tok.status_code}")
        return
    h = {"Client-Id": cid, "Authorization": "Bearer " + tok.json()["access_token"]}
    api = "https://api.twitch.tv/helix/"
    if not tw.get("game_id"):
        r = run.get("twitch", api + "games", headers=h, params={"name": run.cfg["twitch"]["game_name"]})
        data = (r.json().get("data") if r is not None else None) or []
        if not data:
            run.error("twitch", "игра не найдена")
            return
        tw["game_id"] = data[0]["id"]
    gid = tw["game_id"]
    if not tw.get("poe1_game_id"):
        r = run.get("twitch", api + "games", headers=h, params={"name": run.cfg["twitch"].get("poe1_game_name", "Path of Exile")})
        data = (r.json().get("data") if r is not None else None) or []
        if data:
            tw["poe1_game_id"] = data[0]["id"]
    poe_gids = {gid} | ({tw["poe1_game_id"]} if tw.get("poe1_game_id") else set())
    seeding = "history" not in tw and not run.args.no_seed
    hist = tw.setdefault("history", {})     # login -> [первый раз, последний раз, макс. зрителей]
    known = {s.lower() for s in run.cfg["twitch"]["known_streamers"]}
    stars = [s.lower() for s in run.cfg["twitch"]["stars"]]

    # Звёзды: прямой запрос по никам — пуш, если сейчас в категории PoE 2 (раз на трансляцию).
    star_live = set()
    star_seen = run.state["seen"].setdefault("twitch_star", {})   # без первичного заполнения: звезда в PoE 2 — всегда пуш
    if stars:
        r = run.get("twitch", api + "streams", headers=h, params=[("user_login", s) for s in stars[:100]])
        for s in (r.json().get("data", []) if r is not None else []):
            if s.get("game_id") == gid:
                login = s["user_login"].lower()
                star_live.add(login)
                if s["id"] not in star_seen:
                    run.push("⭐", f"Звезда зашла в PoE 2: {s['user_name']} — {fmt_num(s['viewer_count'])} зрителей, «{s.get('title', '')[:80]}»",
                             "Twitch", f"https://twitch.tv/{login}")
                star_seen[s["id"]] = run.ts

    r = run.get("twitch", api + "streams", headers=h, params={"game_id": gid, "first": 100})
    streams = r.json().get("data", []) if r is not None else []
    followers_ok = True
    for s in streams:
        login, viewers = s["user_login"].lower(), int(s["viewer_count"])
        rec = hist.get(login)
        if rec:
            rec[1], rec[2] = run.ts, max(rec[2], viewers)
            # Крупный по фолловерам канал зашёл с малым числом зрителей — ждём до 12 ч, пока наберёт порог.
            if len(rec) >= 5 and run.ts <= rec[3] and viewers >= th["twitch_new_streamer_followers_min_viewers"]:
                run.push("⚡", f"Впервые стримит PoE 2: {s['user_name']} — {fmt_num(viewers)} зрителей, {fmt_num(rec[4])} фолловеров",
                         "Twitch", f"https://twitch.tv/{login}")
                del rec[3:]
            elif len(rec) >= 5 and run.ts > rec[3]:
                del rec[3:]
            continue
        hist[login] = [run.ts, run.ts, viewers]
        if seeding or login in known or login in star_live:
            continue
        followers = None
        if followers_ok:
            try:
                fr = run.http.get(api + "channels/followers", headers=h, params={"broadcaster_id": s["user_id"]}, timeout=20)
            except requests.RequestException:
                fr = None
            if fr is not None and fr.ok:
                followers = fr.json().get("total")
            else:
                followers_ok = False
                run.error("twitch", f"followers: HTTP {getattr(fr, 'status_code', '—')} — проверяю только зрителей")
        fol_txt = f", {fmt_num(followers)} фолловеров" if followers is not None else ""
        big = (followers or 0) >= th["twitch_new_streamer_followers"]
        min_v = th["twitch_new_streamer_followers_min_viewers"]
        # «Впервые» = бот его раньше не видел. Для тех, о ком сообщим, проверяем: не играл ли канал
        # в PoE / PoE 2 до запуска бота (клипы за год, названия VOD). Играл — молчим.
        unsure = ""
        if big or viewers >= th["twitch_digest_new_streamer_viewers"]:
            played = twitch_poe_history(run, h, api, s["user_id"], poe_gids)
            if played:
                continue
            if played is None:
                unsure = " (историю канала проверить не удалось)"
        if viewers >= th["twitch_new_streamer_viewers"] or (big and viewers >= min_v):
            run.push("⚡", f"Впервые стримит PoE 2: {s['user_name']} — {fmt_num(viewers)} зрителей{fol_txt}{unsure}",
                     "Twitch", f"https://twitch.tv/{login}")
        elif big:
            hist[login] += [run.ts + 12 * 3600, followers]
        if not (viewers >= th["twitch_new_streamer_viewers"] or (big and viewers >= min_v)) \
                and viewers >= th["twitch_digest_new_streamer_viewers"]:
            run.digest("twitch_new", login, f"{s['user_name']} — {fmt_num(viewers)} зрителей{fol_txt}",
                       f"https://twitch.tv/{login}", score=viewers)
    for login in [k for k, v in hist.items() if run.ts - v[1] > 365 * 86400]:
        del hist[login]

    win = th["twitch_clip_window_hours"]
    r = run.get("twitch", api + "clips", headers=h,
                params={"game_id": gid, "first": 100, "started_at": iso_z(run.t - dt.timedelta(hours=win)), "ended_at": iso_z(run.t)})
    for c in (r.json().get("data", []) if r is not None else []):
        views = int(c.get("view_count", 0))
        if views >= th["twitch_clip_urgent_views"]:
            if run.mark("twitch_clip", c["id"]):
                run.push("🔥", f"Клип Twitch {fmt_num(views)} просмотров за {win} ч: {c['broadcaster_name']} — «{c['title']}»",
                         "Twitch", c["url"])
        elif views >= th["twitch_clip_digest_views"]:
            run.digest("twitch_clips", c["id"], f"{c['broadcaster_name']} — «{c['title']}» — {fmt_num(views)} просмотров",
                       c["url"], score=views)


# ---------------------------------------------------------------- poe2db.tw (датамайн)
POE2DB_KINDS = {"UniqueItem": ("unique", "уники"), "GemItem": ("gem", "скиллы/геммы")}
POE2DB_ITEM_CLASS = re.compile(r"\b(UniqueItems?|GemItem|gemitem|whiteitem|\w+Item)\b")


def poe2db_links(page):
    """[(вид, href, название)] предметов на странице poe2db. Классы ссылок разные:
    'UniqueItem', 'UniqueItems UniqueItem', 'GemItem', 'gemitem', 'whiteitem SoulCore', 'CurrencyItem'…"""
    out = []
    for attrs, inner in re.findall(r"<a\b([^>]*)>(.*?)</a>", page, re.S):
        cls = re.search(r'class="([^"]*)"', attrs)
        href = re.search(r'href="(?:/us/)?([^"#?/]+)"', attrs)
        if not (cls and href) or not POE2DB_ITEM_CLASS.search(cls.group(1)):
            continue
        name = html.unescape(re.sub(r"<[^>]+>", "", inner)).strip()
        if not 2 <= len(name) <= 80:
            continue
        c = cls.group(1)
        kind = "unique" if "Unique" in c else "gem" if "gem" in c.lower() else "item"
        out.append((kind, href.group(1), name))
    return out


POE2DB_A = re.compile(r"<a\b([^>]*)>(.*?)</a>", re.S)
POE2DB_LANGS = "us|cn|tw|kr|ru|jp|fr|de|th|pt|es"


def a_attr(attrs, name):
    """Значение атрибута тега в любых кавычках и в любом порядке атрибутов (poe2db пишет и href="…", и href='…')."""
    m = re.search(rf'\b{name}\s*=\s*(["\'])(.*?)\1', attrs, re.S)
    return html.unescape(m.group(2)) if m else None


def poe2db_href(href):
    """'/us/Spirit_Walker' | 'Knight' | 'https://poe2db.tw/us/X#y' → 'Spirit_Walker' / 'Knight' / 'X'; иное — None."""
    if not href:
        return None
    h = re.sub(rf"^(?:https?://poe2db\.tw)?/(?:{POE2DB_LANGS})/", "", href.split("#")[0].split("?")[0]).strip("/")
    return h if h and "/" not in h and ":" not in h else None


def poe2db_text(s):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", s))).strip()


def poe2db_ascendancies(page):
    """Страница Ascendancy_class → [(вид, href, название, класс)], вид 'class' | 'ascendancy'.
    Берём подписи <figcaption><a class="<Класс>" href="/us/<страница>">Название</a></figcaption> во вкладке
    AscendancyClasses: у класса href = его class (Ranger → /us/Ranger), у восхождения — другой (Ranger → /us/Deadeye).
    data-hover не смотрим: poe2db сменил его формат (была ссылка …Poe_Data_Ascendancy_hover…, теперь ?s=<токен>),
    из-за этого до 07.12 почти все восхождения отсеивались, а геммы с этой страницы шли как «восхождения»."""
    m = re.search(r'id="AscendancyClasses"(.*?)(?:id="Ascendancypassives"|$)', page, re.S)
    pane = m.group(1) if m else page
    raw = []
    for cap in re.findall(r"<figcaption\b[^>]*>(.*?)</figcaption>", pane, re.S):
        a = POE2DB_A.search(cap)
        if not a:
            continue
        cls, href, name = a_attr(a.group(1), "class"), poe2db_href(a_attr(a.group(1), "href")), poe2db_text(a.group(2))
        cls = (cls or "").split()[0] if cls and cls.split() else ""
        if not (re.fullmatch(r"[A-Z][A-Za-z]+", cls) and href and 2 <= len(name) <= 60):
            continue
        raw.append((cls, href, name))
    class_name = {cls: name for cls, href, name in raw if href == cls}
    out, seen = [], set()
    for cls, href, name in raw:
        kind = "class" if href == cls else "ascendancy"
        if (kind, href) in seen:
            continue
        seen.add((kind, href))
        out.append((kind, href, name, class_name.get(cls, cls.replace("_", " "))))
    return out


def poe2db_split_names(s):
    """'the Knight and the Master-at-Arms' / 'the A, the B and the C' → ['Knight', 'Master-at-Arms'] / [A, B, C]."""
    s = re.sub(r"\.$", "", s.strip())
    parts = re.split(r",\s*(?:and\s+)?|\s+and\s+", s)
    return [re.sub(r"^(?:the|a|an)\s+", "", x.strip(), flags=re.I) for x in parts if x.strip()]


def poe2db_version_news(page):
    """Патчноут версии (Version_X, английский) → [(вид, href, название, класс)] новых классов и восхождений:
    «Added a new playable class: the <a href="/us/Shadow">Shadow</a>.»
    «Added two new Ascendancy Classes for the <a …>Duelist</a>: the <a href='Knight'>Knight</a> and the …»
    Восхождения 1.0 сначала появляются только здесь — на Ascendancy_class их ещё нет."""
    out = []
    for li in re.findall(r"<li\b[^>]*>(.*?)</li>", page, re.S):
        txt = poe2db_text(li)
        links = {}
        for attrs, inner in POE2DB_A.findall(li):
            h = poe2db_href(a_attr(attrs, "href"))
            if h:
                links.setdefault(poe2db_text(inner), h)
        m = re.match(r"Added (?:a|an|one|two|three|four|\d+) new Ascendancy Class(?:es)? (?:for|to) the (.+?)\s*:\s*(.+)$",
                     txt, re.I)
        if m:
            cls = m.group(1).strip()
            for name in poe2db_split_names(m.group(2)):
                if 2 <= len(name) <= 60:
                    out.append(("ascendancy", links.get(name) or name.replace(" ", "_"), name, cls))
            continue
        m = re.match(r"Added (?:a|an|one|two|\d+) new playable class(?:es)?\s*:\s*(.+)$", txt, re.I)
        if m:
            for name in poe2db_split_names(m.group(1)):
                if 2 <= len(name) <= 60:
                    out.append(("class", links.get(name) or name.replace(" ", "_"), name, name))
    return out


def version_key(v):
    return tuple((0, int(x)) if x.isdigit() else (1, x) for x in re.findall(r"\d+|[A-Za-z]+", v))


def check_poe2db(run):
    """poe2db.tw — данные из файлов клиента. Не чаще раза в every_minutes (по умолчанию 30 мин):
    - главная: список версий данных игры (Version_X) и страницы новой лиги (<Лига>_uniques/_gems/_items);
    - страницы лиги: новые уники, геммы, предметы;
    - Ascendancy_class и патчноут самой новой версии: новые классы и восхождения (название, класс, ссылка).
    Каждая страница разбирается отдельно: сломанная — строка в лог/сбои, остальные идут дальше."""
    cfg = run.cfg.get("poe2db") or {}
    if not cfg.get("enabled", True):
        return
    st = run.state.setdefault("poe2db", {})
    if run.ts - st.get("last", 0) < cfg.get("every_minutes", 30) * 60 - 90:
        return
    st["last"] = run.ts
    base = cfg.get("base", "https://poe2db.tw/us/")
    r = run.get("poe2db", base)
    if r is None:
        return
    home = r.text
    found = []      # (ключ, группа, название, ссылка)
    asc_found = {}  # (вид, href) → (название, класс, ссылка)

    def guarded(label, fn):
        try:
            fn()
        except Exception as e:      # разметка поменялась так, что разбор упал: лог + сбой, прогон идёт дальше
            run.error("poe2db", f"{label}: {type(e).__name__}: {str(e)[:150]}")

    versions = sorted(set(re.findall(rf'href="(?:/(?:{POE2DB_LANGS})/)?Version_([0-9][0-9A-Za-z.]*)"', home)),
                      key=version_key)
    if not versions:
        run.error("poe2db", "на главной нет списка версий — разметка поменялась?")
    for v in versions:
        found.append((f"version:{v}", "version", f"Version {v}", f"{base}Version_{v}"))
    pages = sorted(set(re.findall(r'href="(?:/us/)?([A-Za-z0-9_\'-]+_(?:uniques|gems|items))"', home)))
    for p in pages:
        found.append((f"page:{p}", "page", p.replace("_", " "), base + p))
        time.sleep(1)
        r = run.get("poe2db", base + p)
        if r is None:
            continue

        def league_page(p=p, text=r.text):
            got = poe2db_links(text)
            if not got:
                run.error("poe2db", f"{p}: предметы не найдены — разметка поменялась?")
            for kind, href, name in got:
                found.append((f"{kind}:{href}", f"{kind}|{p}", name, base + href))
        guarded(p, league_page)

    time.sleep(1)
    r = run.get("poe2db", base + "Ascendancy_class")
    asc_page = []
    if r is not None:
        def asc_class_page(text=r.text):
            asc_page.extend(poe2db_ascendancies(text))
            if not any(k == "ascendancy" for k, *_ in asc_page):
                run.error("poe2db", "Ascendancy_class: восхождения не найдены — разметка поменялась?")
            for kind, href, name, cls in asc_page:
                asc_found[(kind, href)] = (name, cls, base + href)
        guarded("Ascendancy_class", asc_class_page)
    if versions:
        newest = versions[-1]
        vurl = f"{base}Version_{newest}"
        time.sleep(1)
        r = run.get("poe2db", vurl)
        if r is not None:
            def version_page(text=r.text):
                for kind, href, name, cls in poe2db_version_news(text):
                    # ссылка на свою страницу — когда она уже есть в Ascendancy_class, иначе на патчноут
                    asc_found.setdefault((kind, href), (name, cls, vurl))
            guarded(f"Version_{newest}", version_page)

    # 07.12: переход на разбор по подписям. Старый фильтр по data-hover пропускал лишь часть восхождений
    # (и геммы с этой страницы как «восхождения»), поэтому всё, что сейчас лежит на Ascendancy_class, — не новое:
    # запоминаем молча один раз, «восхождения»-геммы из state убираем. Патчноут версии сюда не входит.
    if st.get("asc_parser") != 2 and asc_page:
        bucket = run.state["seen"].setdefault("poe2db", {})
        page_keys = {f"{kind}:{href}" for kind, href, *_ in asc_page}
        stale = [k for k in bucket if k.startswith("ascendancy:") and k not in page_keys]
        for k in stale:
            del bucket[k]
        for k in page_keys:
            bucket.setdefault(k, run.ts)
        st["asc_parser"] = 2
        print(f"[poe2db] разбор восхождений v2: молча запомнено {len(page_keys)} классов/восхождений, "
              f"убрано {len(stale)} ошибочных ключей (геммы как восхождения)")

    new, seen_keys = [], set()
    for key, group, name, link in found:
        if key in seen_keys:
            continue
        seen_keys.add(key)
        if run.mark_undated("poe2db", key):
            new.append((group, name, link))
    new_asc = [(kind, name, cls, link) for (kind, href), (name, cls, link) in asc_found.items()
               if run.mark_undated("poe2db", f"{kind}:{href}")]
    if "poe2db" not in run._known_sources:
        print(f"[poe2db] первый запуск: молча запомнено {len(seen_keys) + len(asc_found)} объектов "
              f"({len(versions)} версий, {len(pages)} страниц лиги, уники/геммы/предметы, классы и восхождения)")
    for kind, name, cls, link in new_asc:
        if kind == "class":
            run.push("🧬", f"poe2db: новый класс — {name}", "poe2db.tw (датамайн)", link)
        else:
            run.push("🧬", f"poe2db: новое восхождение — {name} (класс {cls})", "poe2db.tw (датамайн)", link)
    groups = {}
    for group, name, link in new:
        groups.setdefault(group, []).append((name, link))
    labels = {"version": "новая версия данных игры", "page": "новая страница лиги"}
    for group, lst in groups.items():
        if group in labels:
            for name, link in lst:
                if group == "page" and any(g.endswith("|" + link[len(base):]) for g in groups):
                    continue              # о новой странице лиги скажет пуш с её содержимым
                run.push("🧬", f"poe2db: {labels[group]} — {name}", "poe2db.tw (датамайн)", link)
            continue
        kind, page = group.split("|", 1)
        what = next((v[1] for v in POE2DB_KINDS.values() if v[0] == kind), "предметы")
        names = ", ".join(n for n, _ in lst)          # все имена; длинный пуш tg_send делит на части
        link = lst[0][1] if len(lst) == 1 else base + page
        run.push("🧬", f"poe2db: новые {what} ({len(lst)}) — {names}", f"poe2db.tw · {page.replace('_', ' ')}", link)


# ---------------------------------------------------------------- vaal.tools (фан-сайт: раскрытое к 1.0)
VAAL_SUB_RE = re.compile(r'<a href="(?:https://vaal\.tools)?(/release-1-0/([a-z0-9-]+)/)"[^>]*>([^<]{2,120})</a>')


def vaal_parse(page):
    """{категория: [(ключ, название)]} + {slug: (ссылка, название)}.
    Блок: <span class="ri-block-title">Gems</span>; записи — <a|button data-entry="…" class="ri-name…">;
    подзаголовки <li class="ri-class">Changed / After 1.0 (Unconfirmed)</li> помечают записи после них;
    в Sources записей нет — там ссылки на видео/посты (ключ — ссылка)."""
    cats = {}
    for block in re.split(r'<span class="ri-block-title"[^>]*>', page)[1:]:
        cat = html.unescape(block[:block.index("<")]).strip()
        block = block.split("</section>", 1)[0]     # после последнего блока идут карточки классов — не берём
        items, mark = [], ""
        for li_attrs, li in re.findall(r"<ul\b|<li\b([^>]*)>(.*?)</li>", block, re.S):
            if not li_attrs and not li:             # новый ряд (Skills → Supports): пометка не переносится
                mark = ""
                continue
            if "ri-break" in li_attrs:
                mark = ""
                continue
            if 'class="ri-class' in li_attrs:  # подзаголовок: класс предмета, «Changed», «After 1.0 (Unconfirmed)»
                head = html.unescape(re.sub(r"<[^>]+>", "", li)).strip()
                mark = (" (изменено)" if head.startswith("Changed") else
                        " (после 1.0, не подтверждено)" if head.startswith("After 1.0") else "")
                continue
            m = re.search(r'data-entry="([^"]+)"[^>]*class="ri-name[^"]*"[^>]*>(.*?)</(?:a|button)>', li, re.S)
            if m:
                items.append((m.group(1), html.unescape(re.sub(r"<[^>]+>", "", m.group(2))).strip() + mark))
            elif cat == "Sources":
                a = re.search(r'<a href="(https?://[^"]+)"[^>]*>(.*?)</a>', li, re.S)
                if a:
                    items.append(("src:" + html.unescape(a.group(1)), html.unescape(re.sub(r"<[^>]+>", "", a.group(2))).strip()))
        if items:
            cats[cat] = items
    subs = {slug: (href, html.unescape(name).strip()) for href, slug, name in VAAL_SUB_RE.findall(page)}
    return cats, subs


def check_vaal(run):
    """vaal.tools/release-1-0/ — одна страница, не чаще раза в every_minutes. Первый прогон молча запоминает всё."""
    cfg = run.cfg.get("vaal_tools") or {}
    if not cfg.get("enabled", True):
        return
    st = run.state.setdefault("vaal", {})
    if run.ts - st.get("last", 0) < cfg.get("every_minutes", 30) * 60 - 90:
        return
    st["last"] = run.ts
    url = cfg.get("url", "https://vaal.tools/release-1-0/")
    r = run.get("vaal_tools", url)
    if r is None:
        return
    cats, subs = vaal_parse(r.text)
    total = sum(len(v) for v in cats.values())
    if total < 20:                       # сейчас ~340 записей; пусто/мало — разметка поменялась
        run.error("vaal_tools", f"разобрано {total} записей — разметка поменялась?")
        return
    first = "vaal_tools" not in run._known_sources
    base = re.match(r"https?://[^/]+", url).group(0)
    for slug, (href, name) in sorted(subs.items()):
        if run.mark_undated("vaal_tools", "page:" + slug):
            run.push("🧩", f"vaal.tools 1.0: новая страница — {name}", "vaal.tools (фан-сайт, не GGG)", base + href)
    for cat, items in cats.items():
        new = [name for key, name in items if run.mark_undated("vaal_tools", f"{cat}:{key}")]
        if new:
            names = ", ".join(new)                    # все имена; длинный пуш tg_send делит на части
            run.push("🧩", f"vaal.tools 1.0: новое — {cat} ({len(new)}): {names}", "vaal.tools (фан-сайт, не GGG)", url)
    if first:
        print(f"[vaal] первый запуск: молча запомнено {total} записей в {len(cats)} категориях и {len(subs)} подстраниц")


# ---------------------------------------------------------------- Telegram
TG_LIMIT = 3900          # Telegram: ≤ 4096 символов в сообщении; запас на разбор HTML-сущностей


def tg_len(s):
    """Длина так, как её считает Telegram (UTF-16: эмодзи — 2)."""
    return len(s.encode("utf-16-le")) // 2


def split_message(text, limit=TG_LIMIT, seps=("\n\n", "\n", ", ")):
    """Текст → части ≤ limit. Режем по самой крупной границе, что подходит: между пушами (пустая строка),
    между строками, между именами в списке («, »); посреди строки — только если иначе никак."""
    if tg_len(text) <= limit:
        return [text]
    if not seps:
        out, cur = [], ""
        for ch in text:
            if cur and tg_len(cur) + tg_len(ch) > limit:
                out.append(cur)
                cur = ""
            cur += ch
        return out + ([cur] if cur else [])
    sep, out, cur = seps[0], [], None
    for piece in text.split(sep):
        for sub in split_message(piece, limit, seps[1:]):
            cand = sub if cur is None else cur + sep + sub
            if tg_len(cand) <= limit:
                cur = cand
            else:
                if cur is not None:
                    out.append(cur)
                cur = sub
    if cur is not None and cur.strip():
        out.append(cur)
    return out


def tg_send(run, text, preview=True):
    """Одно сообщение; длиннее лимита — несколько подряд (split_message). True — ушли все части."""
    parts = split_message(text)
    if len(parts) > 1:
        return all([tg_send(run, part, preview) for part in parts])
    if run.dry:
        print("\n----- в Telegram ушло бы -----\n" + text)
        return True
    token, chat = os.environ.get("TG_TOKEN"), os.environ.get("TG_CHAT_ID")
    if not (token and chat):
        print("[warn] TG_TOKEN / TG_CHAT_ID не заданы — сообщение не отправлено")
        return False
    for attempt in range(3):
        try:
            r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage", timeout=20,
                              json={"chat_id": chat, "text": text, "parse_mode": "HTML",
                                    "disable_web_page_preview": not preview})
        except requests.RequestException as e:
            print(f"[warn] telegram: {type(e).__name__}")
            time.sleep(3)
            continue
        if r.status_code == 429:
            time.sleep(min(int(r.json().get("parameters", {}).get("retry_after", 5)), 30))
            continue
        if not r.ok:
            print(f"[warn] telegram: HTTP {r.status_code} {r.text[:200]}")
            return False
        time.sleep(1.1)
        return True
    return False


def pack_blocks(head, blocks, limit=TG_LIMIT):
    """Дайджест → сообщения ≤ limit. head — строки шапки; blocks — [(заголовок раздела | None, строки пункта, первый в разделе)].
    Пункт (со своими «↳» строками) целиком в одном сообщении; заголовок раздела не отрывается от первого пункта;
    раздел, перешедший в следующее сообщение, начинается с «<заголовок> (продолжение)». Ничего не выкидывается."""
    msgs, cur = [], list(head)

    def size(lines):
        return tg_len("\n".join(lines))

    for title, item, first in blocks:
        add = (["", title] if first and title else []) + item
        if cur and size(cur + add) > limit:
            msgs.append("\n".join(cur))
            cur = ([title] if first else [f"{title} <i>(продолжение)</i>"]) if title else []
            add = item
        if size(cur + add) > limit:          # один пункт длиннее лимита (не бывает: текст пункта ≤ 150 симв.)
            msgs.extend(split_message("\n".join(cur + add), limit))
            cur = []
            continue
        cur += add
    if cur and "\n".join(cur).strip():
        msgs.append("\n".join(cur))
    return msgs


def digest_drop_reason(run, v):
    """Почему запись дайджеста не показывать (None — показать). Те же правила, что при сборе, —
    чтобы ушло и то, что накопилось в state до правки."""
    if v["sec"] in ("yt_list", "yt_comp", "yt_live"):
        cl = clip_channels(run)
        if v.get("cid") in cl or any(v["text"].startswith(p) for n in cl.values()
                                     for p in (f"{n}: ", f"Компиляция {n}", f"Стрим {n}: ")):
            if not (v["sec"] == "yt_live" and v.get("sub")):     # пики/таймкоды в записи стрима — оставляем
                return "группа «клипы»: обычные ролики — одной строкой"
    if v["sec"] == "ggg":
        if v["score"] < run.ts - ggg_max_age_h(run) * 3600:
            return "GGG старше 36 ч"
        return None
    if v["sec"] == "yt_ext":                 # и у записей с ok=1: правило «PoE 2 в названии» появилось позже
        title = v.get("title") or v["text"].split("подп.): ", 1)[-1]
        if not run.kw_poe2.search(title):
            return "YouTube не из списка: нет PoE 2 в названии"
        if run.poe1_only(title):
            return "YouTube не из списка: PoE 1"
        return None if en_ru_title(title) else "YouTube не из списка: не en/ru"
    if v["sec"] != "yt_list" or v.get("ok"):
        return None
    text = v["text"]
    title, cid = v.get("title"), v.get("cid")
    if title is None:
        title = text
        for ch in run.cfg["youtube"]["channels"]:
            if text.startswith(ch["name"] + ": "):
                title, cid = text[len(ch["name"]) + 2:], ch["id"]
                break
    if run.poe1_only(title):
        return "YouTube из списка: PoE 1"
    share = run.state.get("yt", {}).get("share", {}).get(cid, 0)
    return None if is_poe2_video(run, title, "", share) else "YouTube из списка: канал в основном не про PoE 2"


# ---------------------------------------------------------------- сбои источников: серии
FAIL_MIN_STREAK = 3          # прогонов подряд — тогда сбой в дайджест; разовые 503 / таймауты не показываем
FAIL_IDLE_END = 2 * 3600     # с: ключ не падал столько (и к нему не обращались) — серия кончилась
FAIL_GROUP = 5               # больше стольких каналов YouTube с одной причиной — одной строкой


def fail_reason(msg, channel=False):
    """Причина сбоя по-русски для дайджеста."""
    codes = [int(c) for c in re.findall(r"HTTP (\d{3})", msg)]
    c = codes[0] if codes else None
    if channel and c == 404:
        return "канал не найден (404): удалён или неверный ID"
    if c == 404:
        return "адрес не найден (404)"
    if c == 429:
        return "YouTube ограничивает запросы (429)" if channel else "ограничивает запросы (429)"
    if c in (401, 403):
        return f"отказ в доступе ({c})"
    if c and c >= 500:
        return f"YouTube не отвечает ({c})" if channel else f"сервер не отвечает ({c})"
    if c:
        return f"ошибка HTTP {c}"
    if "Timeout" in msg:
        return "нет ответа (таймаут)"
    if "ConnectionError" in msg or "SSLError" in msg:
        return "нет соединения"
    if "квота" in msg:
        return msg
    return msg[:120]


def update_fail_streaks(run):
    """Серии сбоев: state["fails"][ключ] = {n, since, last, name, why} — n прогонов подряд с ошибкой.
    Ключ, к которому обращались и он не упал (или молчит FAIL_IDLE_END), — серия кончилась; если она была
    ≥ FAIL_MIN_STREAK, строкой в fail_log дня (дайджест покажет «не отвечал N прогонов, ЧЧ:ММ–ЧЧ:ММ»)."""
    fs, log = run.state["fails"], run.state["fail_log"]
    for key, (name, why) in run._failed.items():
        f = fs.setdefault(key, {"n": 0, "since": run.ts})
        f.update(n=f["n"] + 1, last=run.ts, name=name, why=why)
    day = rome_time(run.t).strftime("%Y-%m-%d")
    for key in list(fs):
        if key in run._failed:
            continue
        if key in run._touched or run.ts - fs[key]["last"] > FAIL_IDLE_END:
            f = fs.pop(key)
            if f["n"] >= FAIL_MIN_STREAK:
                log.setdefault(day, []).append({"key": key, "name": f["name"], "why": f["why"], "n": f["n"],
                                                "since": f["since"], "until": f["last"]})
                print(f"[ok] сбой кончился: {f['name']} — {f['why']}, {f['n']} {runs_word(f['n'])}")
    long_now = [f"{f['name']} ×{f['n']}" for f in fs.values() if f["n"] >= FAIL_MIN_STREAK]
    if long_now:
        print(f"[warn] сбои ≥ {FAIL_MIN_STREAK} прогонов подряд: {', '.join(long_now[:8])}")


def plural(n, one, few, many):
    if n % 10 == 1 and n % 100 != 11:
        return one
    if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        return few
    return many


def runs_word(n, upto=False):
    """«3 прогона»; upto — родительный после «до»: «до 3 прогонов», «до 21 прогона»."""
    return plural(n, "прогона", "прогонов", "прогонов") if upto else plural(n, "прогон", "прогона", "прогонов")


FAIL_NAMES = {"ggg": "GGG: форум и новости", "ggg_dev": "GGG: dev-трекер", "poe2site": "сайт PoE 2",
              "poe2community": "GGG: новости и форум pathofexile2.com/community", "reddit": "Reddit",
              "github": "GitHub GGG (дерево пассивок)", "discord": "Discord PoE (анонсы)",
              "youtube": "YouTube API", "twitch": "Twitch", "poe2db": "poe2db", "vaal_tools": "vaal.tools", "vaal": "vaal.tools",
              "clips": "модуль клипов", "clips_twitch": "клипы Twitch", "clips_youtube": "клипы YouTube"}


def fail_lines(run, rome):
    """Строки блока сбоев дайджеста: идущие серии ≥ FAIL_MIN_STREAK и кончившиеся сегодня (по Риму)."""
    def hm(ts, with_day=False):
        t = rome_time(dt.datetime.fromtimestamp(ts, UTC))
        return f"{t:%d.%m %H:%M}" if with_day and t.date() != rome.date() else f"{t:%H:%M}"
    no_reddit = not (os.environ.get("REDDIT_CLIENT_ID") and os.environ.get("REDDIT_CLIENT_SECRET"))
    items = [dict(f, key=k, now=True) for k, f in run.state["fails"].items() if f["n"] >= FAIL_MIN_STREAK]
    items += [dict(f, now=False) for f in run.state["fail_log"].get(rome.strftime("%Y-%m-%d"), [])]
    # без ключей Reddit режет анонимный доступ всегда — это не сбой
    items = [f for f in items if not (no_reddit and f["key"] == "reddit")]
    out, groups = [], {}
    for f in items:
        if f["key"].startswith("yt:"):
            groups.setdefault((f["now"], f["why"]), []).append(f)
        else:
            out.append(dict(f, name=FAIL_NAMES.get(f["key"], f["name"])))
    for (now, why), fs in groups.items():
        if len(fs) > FAIL_GROUP:
            names = [f["name"].removeprefix("YouTube: ") for f in sorted(fs, key=lambda f: -f["n"])]
            out.append({"name": f"YouTube: {len(fs)} {plural(len(fs), 'канал', 'канала', 'каналов')} ({', '.join(names[:4])}…)",
                        "why": why, "now": now,
                        "n": max(f["n"] for f in fs), "since": min(f["since"] for f in fs),
                        "until": max(f.get("until", f.get("last", 0)) for f in fs), "upto": True})
        else:
            out += fs
    lines = []
    for f in sorted(out, key=lambda f: (not f["now"], f["name"])):
        n = f"до {f['n']} {runs_word(f['n'], upto=True)}" if f.get("upto") else f"{f['n']} {runs_word(f['n'])}"
        if f["now"]:
            lines.append(f"{f['name']} — {f['why']}: {n} подряд, с {hm(f['since'], True)}")
        else:
            lines.append(f"{f['name']} — {f['why']}: {n} подряд, {hm(f['since'], True)}–{hm(f['until'])}, сейчас работает")
    return lines


def build_digest(run):
    d = run.state["digest"]
    rome = rome_time(run.t)
    head = [f"📌 <b>Дайджест PoE 2 — {rome:%d.%m}</b>"]
    blocks = []
    n = 0
    dropped = {}
    for v in d.values():
        why = digest_drop_reason(run, v)
        if why:
            dropped.setdefault(why, []).append(v["text"])
    run.digest_dropped = dropped
    for why, texts in dropped.items():
        print(f"[digest] отсеяно ({why}): {len(texts)} — " + " | ".join(t[:70] for t in texts[:5]))
    for sec, title in SECTION_TITLES:
        items = sorted((v for v in d.values() if v["sec"] == sec and not digest_drop_reason(run, v)),
                       key=lambda v: -v["score"])
        for i, v in enumerate(items):       # все пункты: не влезает в одно сообщение — pack_blocks делит
            if sec == "yt_comp":           # «Компиляция <канал>: <ссылка>» — одной строкой
                item = [f"• {esc(v['text'][:150])}: {esc(v['url'])}"]
            elif sec == "yt_live":         # «Стрим <канал>: <название> <ссылка>» — одной строкой
                item = [f"• {esc(v['text'][:150])} {esc(v['url'])}"]
                item += [f"   ↳ {esc(s)}" for s in v.get("sub", [])[:6]]   # пики heatmap / таймкоды автора
            else:
                item = [f"• <a href=\"{esc(v['url'])}\">{esc(v['text'][:150])}</a>"]
            blocks.append((f"<b>{esc(title)}</b>", item, i == 0))
            n += 1
    clips = [v for v in d.values() if v["sec"] == "yt_clip"]
    if clips:                          # группа «клипы» (FIX_BOT_1512): обычные ролики — одной строкой
        fired = sum(1 for v in clips if v.get("fired"))
        line = f"🎬 клипы: {len(clips)} {plural(len(clips), 'новый', 'новых', 'новых')}, " + (
            f"выстрелило {fired} (пуш 🔥 «Клип стреляет» уже был)" if fired else "ничего не выстрелило")
        blocks.append((None, ["", esc(line)], False))
        n += 1
    if not n:
        blocks.append((None, ["", "За день ничего заметного. Сторож работает."], False))
    fl = fail_lines(run, rome)
    for i, x in enumerate(fl):
        blocks.append(("⚠️ <i>Сбои источников (≥ 3 прогонов подряд):</i>", [f"<i>• {esc(x)}</i>"], i == 0))
    return pack_blocks(head, blocks)


def maybe_digest(run):
    rome = rome_time(run.t)
    day = rome.strftime("%Y-%m-%d")
    if run.state["runs"] == 0 and not run.args.digest_now:
        run.state["last_digest"] = day if rome.hour >= run.th["digest_hour_rome"] else run.state.get("last_digest")
        return
    due = rome.hour >= run.th["digest_hour_rome"] and run.state.get("last_digest") != day
    if not (due or run.args.digest_now):
        return
    parts = build_digest(run)
    sent = [tg_send(run, part, preview=False) for part in parts]
    if run.dry:
        return
    if not any(sent):                 # Telegram недоступен целиком — попробуем весь дайджест в следующем прогоне
        return
    # ушло хотя бы что-то: не ушедшие части — в outbox (повтор в следующем прогоне), уже ушедшие не дублируем
    run.state["outbox"] += [{"text": p, "preview": False} for p, ok in zip(parts, sent) if not ok]
    run.state["digest"] = {}
    run.state["last_digest"] = day


def flush_urgent(run):
    queue = run.state["outbox"] + run.urgent
    if len(run.urgent) > 8:   # что-то массовое — одним сообщением, а не очередью пушей
        queue = run.state["outbox"] + ["🔥 <b>Сразу несколько событий</b>\n\n" + "\n\n".join(run.urgent)]
    left = []
    for m in queue:                   # в outbox — текст пуша или {"text", "preview"} (непрошедшая часть дайджеста)
        text, preview = (m["text"], m.get("preview", True)) if isinstance(m, dict) else (m, True)
        for part in split_message(text):
            if not tg_send(run, part, preview=preview):
                left.append({"text": part, "preview": preview} if not preview else part)
    run.state["outbox"] = [] if run.dry else left[-30:]


# ---------------------------------------------------------------- state
def prune(run):
    st = run.state
    for src, bucket in st["seen"].items():
        ttl = SEEN_TTL_DAYS.get(src, 60) * 86400
        for k in [k for k, v in bucket.items() if run.ts - v > ttl]:
            del bucket[k]
    for k in [k for k, v in st["digest"].items() if run.ts - v["ts"] > 3 * 86400]:
        del st["digest"][k]
    for k in [k for k, v in st["sent"].items() if run.ts - v > 14 * 86400]:
        del st["sent"][k]
    for day in sorted(st["fail_log"])[:-3]:
        del st["fail_log"][day]
    fb = st.get("yt", {}).get("feed_api", {})
    for k in [k for k, v in fb.items() if run.ts - v > 2 * 86400]:
        del fb[k]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="ничего не отправлять, печатать сообщения")
    ap.add_argument("--no-seed", action="store_true", help="не заполнять state молча: всё найденное считать новым")
    ap.add_argument("--digest-now", action="store_true", help="собрать дайджест сейчас, не дожидаясь 21:00")
    ap.add_argument("--test-message", nargs="?", const="Divine News Radar на связи ✅", default=None, metavar="ТЕКСТ",
                    help="отправить тестовое сообщение (можно свой текст) и выйти")
    ap.add_argument("--only", default=",".join(SOURCES), help="источники через запятую: " + ",".join(SOURCES))
    ap.add_argument("--state", default=None, help="путь к state.json (по умолчанию рядом со скриптом)")
    ap.add_argument("--ggg-max-age-hours", type=float, default=None, metavar="Ч",
                    help="для проверки: GGG-новости старше этого не слать (вместо digest_max_age_hours)")
    args = ap.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    load_env()
    cfg = json.load(open(os.path.join(HERE, "config.json"), encoding="utf-8"))
    state_path = args.state or os.path.join(HERE, "state.json")
    state = {}
    if os.path.exists(state_path) and not (args.dry_run and args.no_seed and not args.state):
        with open(state_path, encoding="utf-8") as f:
            state = json.load(f)
    run = Run(cfg, state, args)

    if args.test_message:
        ok = tg_send(run, esc(args.test_message))
        print("отправлено" if ok else "НЕ отправлено")
        sys.exit(0 if ok else 1)

    only = {s.strip() for s in args.only.split(",")}
    for name, fn in (("ggg", check_ggg), ("reddit", check_reddit), ("youtube", check_youtube), ("twitch", check_twitch),
                     ("poe2db", check_poe2db), ("vaal", check_vaal)):
        if name not in only:
            continue
        t0 = time.time()
        try:
            fn(run)
        except Exception as e:  # один упавший источник не должен ронять остальные
            run.error(name, f"{type(e).__name__}: {str(e)[:200]}")
        print(f"[ok] {name}: {time.time() - t0:.1f} с")
    # Модуль «🔥 Клип» (clips.py) — после остальных источников, чтобы не дублировать их пуши про тот же клип.
    if only >= set(SOURCES) or "clips" in only:
        import clips
        t0 = time.time()
        try:
            clips.check_clips(run)
        except Exception as e:
            run.error("clips", f"{type(e).__name__}: {str(e)[:200]}")
        print(f"[ok] clips: {time.time() - t0:.1f} с")
    flush_urgent(run)
    update_fail_streaks(run)
    maybe_digest(run)
    prune(run)
    for rule, texts in getattr(run, "dropped", {}).items():
        print(f"[filter] отсеяно ({rule}): {len(texts)} — " + " | ".join(t[:70] for t in texts[:5]))
    state["runs"] = state.get("runs", 0) + 1
    state["last_run"] = iso_z(run.t)
    q = state.get("yt", {}).get("quota", {})
    print(f"[ok] срочных: {len(run.urgent)}, в дайджесте: {len(state['digest'])}, квота YouTube сегодня: {q.get('used', 0)}")
    if not args.dry_run or args.state:
        tmp = state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, state_path)


if __name__ == "__main__":
    main()
