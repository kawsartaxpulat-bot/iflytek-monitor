#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
iflytek_monitor.py —— 科大讯飞(002230) 实时动态抓取 / 监控

设计原则(为什么这么分)：
    "动态"对一家上市公司而言有三层含义, 每层来源不同、抓法也不同：

    1) 法定信息披露(公告/动态)  —— 来源: 巨潮资讯网 cninfo.com.cn
       这是交易所指定的官方披露平台, 提供干净的 JSON 接口。
       最权威、最适合"实时监控", 没有 JS 渲染问题。  => 本程序的核心数据源。

    2) 官网新闻动态            —— 来源: www.iflytek.com
       官网是单页应用(SPA), HTML 里没有正文, 内容由前端 JS 异步加载。
       requests 拿到的只是空壳, 必须用无头浏览器(Playwright)渲染后再解析 DOM。

    3) 第三方/行情快讯          —— 如东方财富、同花顺等
       结构各异, 这里给出可扩展的抽象接口, 不内置(避免依赖易变的私有接口)。

    => 不同来源用不同技术: API(requests) vs SPA(Playwright) vs HTML(bs4)。
       三者通过统一的 Source 抽象 + NewsItem 数据模型 + 去重存储 串起来。

依赖:
    必需:  pip install requests beautifulsoup4
    可选:  pip install playwright  &&  playwright install chromium   (官网新闻才需要)

用法:
    python iflytek_monitor.py --once                 # 跑一次, 打印新条目
    python iflytek_monitor.py --watch --interval 300 # 每 5 分钟轮询一次
    python iflytek_monitor.py --once --sources cninfo # 只抓官方公告
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import random
import sqlite3
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import requests

# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #

STOCK_CODE = "002230"          # 科大讯飞 深交所代码
STOCK_NAME = "科大讯飞"
DB_PATH = Path("iflytek_seen.sqlite3")   # 去重持久化
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("iflytek")


# --------------------------------------------------------------------------- #
# 统一数据模型
# --------------------------------------------------------------------------- #

@dataclass(frozen=True)
class NewsItem:
    """一条动态。所有来源都归一化成这个结构, 下游(去重/通知)就不必关心来源差异。"""
    source: str          # 来源标识, 如 "cninfo" / "iflytek_web"
    title: str
    url: str
    published: str       # ISO 8601 字符串, 无法确定时填抓取时刻
    summary: str = ""
    category: str = ""

    @property
    def uid(self) -> str:
        """稳定唯一键: 用 source+url+title 哈希。URL 变动较小, title 兜底。"""
        raw = f"{self.source}|{self.url}|{self.title}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]

    def __str__(self) -> str:
        when = self.published[:16].replace("T", " ")
        tag = f"[{self.category}] " if self.category else ""
        return f"[{self.source}] {when}  {tag}{self.title}\n          {self.url}"


# --------------------------------------------------------------------------- #
# 限速 HTTP 客户端 —— 做一个"有礼貌的爬虫"
#   1. 每次请求之间留最小间隔 + 随机抖动, 避免给对方服务器压力 / 被风控
#   2. 失败自动重试(指数退避)
# --------------------------------------------------------------------------- #

class PoliteSession:
    def __init__(self, min_interval: float = 2.0, max_retries: int = 3):
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": USER_AGENT})
        self.min_interval = min_interval
        self.max_retries = max_retries
        self._last = 0.0

    def _throttle(self) -> None:
        wait = self.min_interval - (time.monotonic() - self._last)
        if wait > 0:
            time.sleep(wait + random.uniform(0, 0.5))  # 抖动

    def request(self, method: str, url: str, **kw) -> requests.Response:
        kw.setdefault("timeout", 15)
        for attempt in range(1, self.max_retries + 1):
            self._throttle()
            try:
                resp = self.s.request(method, url, **kw)
                self._last = time.monotonic()
                resp.raise_for_status()
                return resp
            except requests.RequestException as e:
                backoff = 2 ** attempt
                log.warning("请求失败(%d/%d) %s -> %s, %ss 后重试",
                            attempt, self.max_retries, url, e, backoff)
                if attempt == self.max_retries:
                    raise
                time.sleep(backoff)
        raise RuntimeError("unreachable")


# --------------------------------------------------------------------------- #
# 来源抽象
# --------------------------------------------------------------------------- #

class Source(ABC):
    name: str = "base"

    @abstractmethod
    def fetch(self) -> Iterable[NewsItem]:
        """返回当前可见的动态列表(未去重)。异常应在内部消化, 不要中断整轮监控。"""
        ...


# --------------------------------------------------------------------------- #
# 来源 1: 巨潮资讯网 —— 官方公告(核心, JSON 接口, 最可靠)
# --------------------------------------------------------------------------- #

class CninfoSource(Source):
    """
    巨潮资讯网公告查询。流程:
      a) 用 topSearch 接口把股票代码解析成 orgId(平台内部机构号)
      b) 用 hisAnnouncement/query 接口按 (code, orgId) 拉公告列表
    返回字段含标题、PDF 附件路径、发布时间(毫秒时间戳)。
    """
    name = "cninfo"
    SEARCH_URL = "http://www.cninfo.com.cn/new/information/topSearch/query"
    QUERY_URL = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
    STATIC = "http://static.cninfo.com.cn/"

    def __init__(self, session: PoliteSession, code: str = STOCK_CODE, page_size: int = 30):
        self.http = session
        self.code = code
        self.page_size = page_size
        self._org_id: str | None = None

    def _resolve_org_id(self) -> str:
        if self._org_id:
            return self._org_id
        resp = self.http.request(
            "POST", self.SEARCH_URL,
            data={"keyWord": self.code, "maxNum": "10"},
            headers={"X-Requested-With": "XMLHttpRequest"},
        )
        for row in resp.json():
            if str(row.get("code")) == self.code:
                self._org_id = row["orgId"]
                log.info("cninfo 解析 orgId: %s -> %s", self.code, self._org_id)
                return self._org_id
        raise RuntimeError(f"未能解析 {self.code} 的 orgId")

    def fetch(self) -> list[NewsItem]:
        try:
            org_id = self._resolve_org_id()
            # column=szse 深市; 创业板/科创板请相应改 plate/column
            payload = {
                "stock": f"{self.code},{org_id}",
                "tabName": "fulltext",
                "pageSize": str(self.page_size),
                "pageNum": "1",
                "column": "szse",
                "category": "",          # 留空=全部类型; 可填 category_ndbg_szsh 等细分
                "plate": "sz",
                "seDate": "",
                "searchkey": "",
                "secid": "",
                "sortName": "time",
                "sortType": "desc",
                "isHLtitle": "true",
            }
            resp = self.http.request(
                "POST", self.QUERY_URL, data=payload,
                headers={"X-Requested-With": "XMLHttpRequest"},
            )
            data = resp.json()
        except Exception as e:
            log.error("cninfo 抓取失败: %s", e)
            return []

        items: list[NewsItem] = []
        for a in (data.get("announcements") or []):
            ts = a.get("announcementTime")
            published = (
                datetime.fromtimestamp(ts / 1000, tz=timezone.utc).isoformat()
                if ts else _now_iso()
            )
            title = _strip_tags(a.get("announcementTitle", "")).strip()
            url = self.STATIC + a.get("adjunctUrl", "")
            items.append(NewsItem(
                source=self.name, title=title, url=url,
                published=published, category="公告",
            ))
        log.info("cninfo 拉到 %d 条公告", len(items))
        return items


# --------------------------------------------------------------------------- #
# 来源 2: 科大讯飞官网新闻 —— SPA, 用 Playwright 渲染后启发式提取
# --------------------------------------------------------------------------- #
#
# 重要工程判断(先读这段再用):
#   官网 www.iflytek.com 是单页应用(SPA), 正文由前端 JS 异步注入,
#   静态 requests 拿到的是空壳。处理 SPA 有两条路, 优先级如下:
#
#   【首选】抓它背后的 JSON 接口。SPA 的内容一定来自某个 XHR/fetch 请求。
#       打开页面 → F12 开发者工具 → Network → Fetch/XHR → 刷新, 找到返回
#       新闻列表 JSON 的那个请求, 直接用 requests 打它即可。又快又稳、是结构化
#       数据, 不受 DOM 改版影响。找到后建议照 CninfoSource 的写法新增一个
#       纯 requests 源, 比渲染 DOM 优雅得多。
#
#   【兜底】渲染 DOM 再提取(本类做的事)。当接口被加密/加签/风控时才用。
#       这里不硬编码 CSS 选择器(SPA 改版选择器就废), 而是渲染后抓取页面里
#       所有 <a>, 再用"链接形态 + 标题长度"启发式过滤出新闻条目。
#       自带 --debug-render: 把渲染后的 HTML 和截图存盘, 方便你核对/调参。

def extract_news_candidates(
    links: list[tuple[str, str]],   # (href, text) 列表
    base_url: str,
    url_keywords: tuple[str, ...] = ("news", "detail", "article", "content", "/cn/"),
    min_title_len: int = 8,         # 中文标题一般 >= 8 字; 过滤掉导航/按钮
    nav_blacklist: tuple[str, ...] = ("更多", "首页", "下一页", "上一页", "登录", "返回"),
) -> list[NewsItem]:
    """纯函数: 从 (href,text) 列表里启发式挑出新闻条目。可独立单元测试。"""
    import re
    from urllib.parse import urljoin

    out: list[NewsItem] = []
    seen: set[str] = set()
    for href, text in links:
        text = (text or "").strip()
        if not href or not text:
            continue
        if len(text) < min_title_len or any(b in text for b in nav_blacklist):
            continue
        looks_like_news = (
            any(k in href.lower() for k in url_keywords)
            or re.search(r"/\d{3,}", href)        # 形如 /2749 的详情页 id
            or re.search(r"\d{4,}\.html?$", href)
        )
        if not looks_like_news:
            continue
        full = urljoin(base_url, href)
        if full in seen:
            continue
        seen.add(full)
        out.append(NewsItem(
            source="iflytek_web", title=text, url=full,
            published=_now_iso(), category="官网新闻",
        ))
    return out


class IflytekWebSource(Source):
    name = "iflytek_web"
    # 官网未公开固定新闻列表页 URL; 先用首页, 用 --debug-render 找到真实新闻页后改这里
    DEFAULT_URL = "https://www.iflytek.com/cn/"

    def __init__(self, url: str | None = None, headless: bool = True,
                 debug_render: bool = False):
        self.url = url or self.DEFAULT_URL
        self.headless = headless
        self.debug_render = debug_render

    def fetch(self) -> list[NewsItem]:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            log.warning("未安装 playwright, 跳过官网新闻源。"
                        "安装: pip install playwright && playwright install --with-deps chromium")
            return []

        try:
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=self.headless)
                page = browser.new_page(user_agent=USER_AGENT)
                page.goto(self.url, wait_until="networkidle", timeout=30000)
                page.wait_for_timeout(2000)  # 给异步内容一点缓冲

                if self.debug_render:
                    Path("iflytek_render.html").write_text(page.content(), encoding="utf-8")
                    page.screenshot(path="iflytek_render.png", full_page=True)
                    log.info("已存盘 iflytek_render.html / .png, 用浏览器/编辑器核对结构")

                links = page.eval_on_selector_all(
                    "a",
                    "els => els.map(e => [e.getAttribute('href'), e.innerText])",
                )
                browser.close()
        except Exception as e:
            log.error("iflytek_web 抓取失败: %s", e)
            return []

        items = extract_news_candidates(
            [(h, t) for h, t in links if h], base_url=self.url,
        )
        log.info("iflytek_web 启发式提取 %d 条 (debug_render=%s)", len(items), self.debug_render)
        return items


# --------------------------------------------------------------------------- #
# 去重存储 —— 用 SQLite 持久化已见 uid, 重启后不会重复推送
# --------------------------------------------------------------------------- #

class SeenStore:
    def __init__(self, path: Path = DB_PATH):
        self.conn = sqlite3.connect(str(path))
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS seen ("
            "uid TEXT PRIMARY KEY, source TEXT, title TEXT, url TEXT, "
            "published TEXT, first_seen TEXT)"
        )
        self.conn.commit()

    def filter_new(self, items: Iterable[NewsItem]) -> list[NewsItem]:
        fresh = []
        for it in items:
            cur = self.conn.execute("SELECT 1 FROM seen WHERE uid=?", (it.uid,))
            if cur.fetchone() is None:
                fresh.append(it)
        return fresh

    def mark_seen(self, items: Iterable[NewsItem]) -> None:
        now = _now_iso()
        self.conn.executemany(
            "INSERT OR IGNORE INTO seen VALUES (?,?,?,?,?,?)",
            [(it.uid, it.source, it.title, it.url, it.published, now) for it in items],
        )
        self.conn.commit()


# --------------------------------------------------------------------------- #
# 通知器 —— 可插拔。默认打印到控制台, 留了 Webhook 钩子(钉钉/飞书/企业微信通用)
# --------------------------------------------------------------------------- #

class Notifier(ABC):
    @abstractmethod
    def notify(self, items: list[NewsItem]) -> None: ...


class ConsoleNotifier(Notifier):
    def notify(self, items: list[NewsItem]) -> None:
        for it in items:
            print("🔔 " + str(it))


class WebhookNotifier(Notifier):
    """把新动态 POST 到一个 webhook(自行适配钉钉/飞书/企业微信的消息体格式)。"""
    def __init__(self, session: PoliteSession, url: str):
        self.http, self.url = session, url

    def notify(self, items: list[NewsItem]) -> None:
        if not items:
            return
        text = "\n".join(f"• {it.title}\n  {it.url}" for it in items)
        body = {"msgtype": "text", "text": {"content": f"【{STOCK_NAME}新动态】\n{text}"}}
        try:
            self.http.request("POST", self.url, json=body)
        except Exception as e:
            log.error("webhook 推送失败: %s", e)


# --------------------------------------------------------------------------- #
# 监控器 —— 把来源、去重、通知组合起来
# --------------------------------------------------------------------------- #

class Monitor:
    def __init__(self, sources: list[Source], store: SeenStore, notifiers: list[Notifier]):
        self.sources, self.store, self.notifiers = sources, store, notifiers

    def run_once(self) -> list[NewsItem]:
        collected: list[NewsItem] = []
        for src in self.sources:
            collected.extend(src.fetch())
        new_items = self.store.filter_new(collected)
        new_items.sort(key=lambda x: x.published, reverse=True)
        if new_items:
            log.info("发现 %d 条新动态", len(new_items))
            for n in self.notifiers:
                n.notify(new_items)
            self.store.mark_seen(new_items)
        else:
            log.info("无新动态")
        return new_items

    def watch(self, interval: int) -> None:
        log.info("开始监控, 间隔 %ds (Ctrl+C 退出)", interval)
        try:
            while True:
                self.run_once()
                time.sleep(interval + random.uniform(0, interval * 0.1))  # 抖动
        except KeyboardInterrupt:
            log.info("已停止")


# --------------------------------------------------------------------------- #
# 工具函数
# --------------------------------------------------------------------------- #

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _strip_tags(s: str) -> str:
    """cninfo 标题里可能带 <em> 高亮标签, 去掉。"""
    import re
    return re.sub(r"<[^>]+>", "", s)


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #

def build_sources(names: list[str], session: PoliteSession,
                  news_url: str | None = None, debug_render: bool = False) -> list[Source]:
    registry = {
        "cninfo": lambda: CninfoSource(session),
        "iflytek_web": lambda: IflytekWebSource(url=news_url, debug_render=debug_render),
    }
    return [registry[n]() for n in names if n in registry]


def main() -> None:
    ap = argparse.ArgumentParser(description="科大讯飞(002230)动态监控")
    ap.add_argument("--once", action="store_true", help="只抓一次")
    ap.add_argument("--watch", action="store_true", help="持续轮询")
    ap.add_argument("--interval", type=int, default=300, help="轮询间隔(秒)")
    ap.add_argument("--sources", default="cninfo,iflytek_web",
                    help="逗号分隔: cninfo,iflytek_web")
    ap.add_argument("--news-url", default=None,
                    help="官网新闻页 URL(找到真实新闻页后传入), 默认用首页")
    ap.add_argument("--debug-render", action="store_true",
                    help="官网源: 渲染后保存 HTML+截图, 用于核对结构/调选择器")
    ap.add_argument("--webhook", default="", help="可选: 新动态推送到该 webhook URL")
    args = ap.parse_args()

    session = PoliteSession(min_interval=2.0)
    sources = build_sources(args.sources.split(","), session,
                            news_url=args.news_url, debug_render=args.debug_render)
    if not sources:
        ap.error("没有有效数据源")

    notifiers: list[Notifier] = [ConsoleNotifier()]
    if args.webhook:
        notifiers.append(WebhookNotifier(session, args.webhook))

    monitor = Monitor(sources, SeenStore(), notifiers)

    if args.watch:
        monitor.watch(args.interval)
    else:
        monitor.run_once()


if __name__ == "__main__":
    main()
