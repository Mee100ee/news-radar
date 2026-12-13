#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
新闻雷达 · 云端版
抓取 18 个源 → 豆包归纳摘要 → 生成手机端静态页

用法：
  python cloud_news.py            # 抓取并生成 public/index.html
  python cloud_news.py --no-llm   # 不调模型，只用本地抽句（省费用 / 无 key 时）

环境变量：
  ARK_API_KEY   火山方舟 API Key
  ARK_MODEL     推理接入点 ID（ep-...）或模型名，如 doubao-seed-1.6-flash
  ARK_BASE      可选，默认 https://ark.cn-beijing.volces.com/api/v3
  MAX_LLM       本轮最多调用多少次模型，默认 60
  OUT_DIR       输出目录，默认 public
纯标准库，无第三方依赖。
"""

import hashlib
import html
import json
import os
import re
import ssl
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import xml.etree.ElementTree as ET

TZ = timezone(timedelta(hours=8))
FETCH_TIMEOUT = 20
OUT_DIR = os.environ.get("OUT_DIR", "public")
CACHE_FILE = os.environ.get("CACHE_FILE", "cache.json")
KEEP_HOURS = 36          # 页面上只保留最近这么多小时的资讯
MAX_ITEMS = 400          # 最多展示多少条
MAX_LLM = int(os.environ.get("MAX_LLM") or 60)

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36")

CATEGORIES = ["全部", "热榜", "时政", "国际", "财经", "科技", "社会", "体育"]

SOURCES = [
    {"name": "微博热搜", "cat": "热榜", "type": "hot", "url": "https://60s.viki.moe/v2/weibo"},
    {"name": "知乎热榜", "cat": "热榜", "type": "hot", "url": "https://60s.viki.moe/v2/zhihu"},
    {"name": "今日头条", "cat": "热榜", "type": "hot", "url": "https://60s.viki.moe/v2/toutiao"},
    {"name": "中新网·滚动", "cat": "时政", "type": "rss", "url": "https://www.chinanews.com.cn/rss/scroll-news.xml"},
    {"name": "中新网·国内", "cat": "时政", "type": "rss", "url": "https://www.chinanews.com.cn/rss/china.xml"},
    {"name": "中新网·国际", "cat": "国际", "type": "rss", "url": "https://www.chinanews.com.cn/rss/world.xml"},
    {"name": "华尔街见闻", "cat": "财经", "type": "rss", "url": "https://dedicated.wallstreetcn.com/rss.xml"},
    {"name": "界面新闻", "cat": "财经", "type": "rss", "url": "https://a.jiemian.com/index.php?m=article&a=rss"},
    {"name": "中新网·财经", "cat": "财经", "type": "rss", "url": "https://www.chinanews.com.cn/rss/finance.xml"},
    {"name": "经济观察网", "cat": "财经", "type": "rss", "url": "http://www.eeo.com.cn/rss.xml"},
    {"name": "IT之家", "cat": "科技", "type": "rss", "url": "https://www.ithome.com/rss/"},
    {"name": "36氪快讯", "cat": "科技", "type": "rss", "url": "https://www.36kr.com/feed-newsflash"},
    {"name": "钛媒体", "cat": "科技", "type": "rss", "url": "https://www.tmtpost.com/rss.xml"},
    {"name": "爱范儿", "cat": "科技", "type": "rss", "url": "https://www.ifanr.com/feed"},
    {"name": "Solidot", "cat": "科技", "type": "rss", "url": "https://www.solidot.org/index.rss"},
    {"name": "少数派", "cat": "科技", "type": "rss", "url": "https://sspai.com/feed"},
    {"name": "中新网·社会", "cat": "社会", "type": "rss", "url": "https://www.chinanews.com.cn/rss/society.xml"},
    {"name": "中新网·体育", "cat": "体育", "type": "rss", "url": "https://www.chinanews.com.cn/rss/sports.xml"},
]

TAG_RE = re.compile(r"<[^>]+>")
LEAD_RE = re.compile(
    r"^(（[^）]{0,24}）|\([^)]{0,24}\))?"
    r"(中新社|中新网|新华社|央视新闻|人民网|经济日报|界面新闻|第一财经|华尔街见闻)?"
    r"[^。！？]{0,24}?(电|讯)\s*（[^）]{0,24}）?\s*[，,：:]?")


# ---------------------------------------------------------------- 抓取

def http_get(url, timeout=FETCH_TIMEOUT, retries=2):
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml, application/json, */*",
        "Accept-Language": "zh-CN,zh;q=0.9",
    })
    last = None
    for _ in range(retries):
        for ctx in (ssl.create_default_context(), ssl._create_unverified_context()):
            try:
                with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                    return resp.read()
            except urllib.error.HTTPError as exc:
                last = exc
                break
            except Exception as exc:
                last = exc
                continue
        time.sleep(0.5)
    raise last


def clean_text(raw):
    if not raw:
        return ""
    txt = TAG_RE.sub(" ", raw)
    txt = html.unescape(txt)
    return re.sub(r"\s+", " ", txt).strip()


def make_id(source, url, title):
    key = (url or "") + "|" + (title or "")
    return hashlib.md5((source + key).encode("utf-8", "ignore")).hexdigest()[:12]


def parse_dt(text):
    if not text:
        return None
    text = text.strip()
    try:
        dt = parsedate_to_datetime(text)
        if dt:
            return dt.astimezone(TZ) if dt.tzinfo else dt.replace(tzinfo=TZ)
    except Exception:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S",
                "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M", "%Y年%m月%d日 %H:%M"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=TZ)
        except Exception:
            pass
    m = re.search(r"(\d{4})[-/年](\d{1,2})[-/月](\d{1,2})日?(?:\s+(\d{1,2}):(\d{2}))?", text)
    if m:
        y, mo, d, hh, mm = m.groups()
        try:
            return datetime(int(y), int(mo), int(d), int(hh or 0), int(mm or 0), tzinfo=TZ)
        except Exception:
            return None
    return None


def _local_name(tag):
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _xml_root(raw):
    try:
        return ET.fromstring(raw)
    except Exception:
        pass
    for enc in ("utf-8", "gb18030"):
        try:
            text = raw.decode(enc, "ignore")
            text = re.sub(r"^\s*<\?xml[^>]*\?>", "", text, count=1)
            return ET.fromstring(text)
        except Exception:
            continue
    raise ValueError("not parseable")


def parse_rss(src, raw):
    root = _xml_root(raw)
    out = []
    for node in [n for n in root.iter() if _local_name(n.tag) in ("item", "entry")]:
        title = link = desc = ""
        pub = None
        for child in node:
            name = _local_name(child.tag)
            if name == "title":
                title = clean_text(child.text or "")
            elif name == "link":
                if child.text and child.text.strip():
                    link = child.text.strip()
                elif child.attrib.get("href"):
                    link = child.attrib["href"].strip()
            elif name in ("description", "summary", "content"):
                if not desc:
                    desc = clean_text(child.text or "")
            elif name in ("pubDate", "published", "updated", "date"):
                if pub is None:
                    pub = parse_dt(child.text or "")
        if not title:
            continue
        out.append({
            "id": make_id(src["name"], link, title),
            "title": title,
            "url": link,
            "summary": desc[:600],
            "source": src["name"],
            "cat": src["cat"],
            "ts": pub.timestamp() if pub else 0.0,
        })
    return out


def parse_hot(src, raw):
    data = json.loads(raw.decode("utf-8", "ignore"))
    rows = data.get("data") or []
    if isinstance(rows, dict):
        rows = rows.get("list") or []
    out, now = [], time.time()
    for idx, row in enumerate(rows[:30]):
        if not isinstance(row, dict):
            continue
        title = clean_text(row.get("title") or row.get("name") or "")
        if not title:
            continue
        link = row.get("link") or row.get("url") or row.get("mobile_url") or ""
        hot = row.get("hot_value_desc") or row.get("hot") or row.get("hot_value") or ""
        desc = clean_text(row.get("detail") or row.get("desc") or "")
        out.append({
            "id": make_id(src["name"], link, title),
            "title": title,
            "url": link,
            "summary": desc[:600],
            "hot": str(hot),
            "source": src["name"],
            "cat": src["cat"],
            "ts": now - 420 - idx,
        })
    return out


def fetch_source(src):
    raw = http_get(src["url"])
    return parse_hot(src, raw) if src["type"] == "hot" else parse_rss(src, raw)


def fetch_all():
    items, errors = {}, []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(fetch_source, s): s for s in SOURCES}
        for fut in as_completed(futures):
            src = futures[fut]
            try:
                for it in fut.result():
                    items.setdefault(it["id"], it)
            except Exception as exc:
                errors.append("%s: %s" % (src["name"], exc))
    return list(items.values()), errors


# ---------------------------------------------------------------- 摘要

def extractive_summary(text, limit=70):
    txt = (text or "").strip()
    if not txt or len(txt) < 25:
        return ""
    txt = LEAD_RE.sub("", txt)
    parts = re.split(r"(?<=[。！？!?])", txt)
    out = ""
    for seg in parts:
        seg = seg.strip()
        if not seg:
            continue
        if out and len(out) + len(seg) > limit:
            break
        out += seg
        if len(out) >= limit * 0.6:
            break
    return out.strip("，,、 ")[:limit]


def llm_summary(key, model, base, title, text):
    if not key or not model or len(text or "") < 25:
        return ""
    payload = {
        "model": model,
        "temperature": 0.3,
        "max_tokens": 200,
        "messages": [
            {"role": "system",
             "content": "你是中文新闻编辑。只输出一句摘要，不超过45个字，"
                        "讲清核心事实即可：不要重复标题、不要加引号、不要评价、不要分点。"},
            {"role": "user",
             "content": "标题：%s\n正文：%s" % (title, text[:1200])},
        ],
    }
    req = urllib.request.Request(
        base.rstrip("/") + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json",
                 "Authorization": "Bearer " + key},
        method="POST")
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            data = json.loads(resp.read().decode("utf-8", "ignore"))
        return (data["choices"][0]["message"]["content"] or "").strip().strip("“”\"'")[:120]
    except Exception as exc:
        print("  ! 摘要失败：%s" % exc)
        return ""


# ---------------------------------------------------------------- 页面

CSS = """
*{box-sizing:border-box}html,body{max-width:100%;overflow-x:hidden}
body{margin:0;padding:14px 12px 48px;background:#f4f5f7;color:#16181d;
font:15px/1.6 -apple-system,'PingFang SC','Microsoft YaHei',sans-serif}
.wrap{max-width:680px;margin:0 auto}
h1{font-size:18px;margin:4px 0 2px}
.sub{color:#8b909b;font-size:12px;margin-bottom:12px}
.chips{display:flex;gap:6px;overflow-x:auto;padding-bottom:8px;margin-bottom:8px;
-webkit-overflow-scrolling:touch}
.chips::-webkit-scrollbar{display:none}
.chip{flex:0 0 auto;padding:5px 12px;border-radius:999px;background:#fff;color:#5c6270;
font-size:13px;border:1px solid #e6e8ee;white-space:nowrap}
.chip.on{background:#3d6bfa;color:#fff;border-color:#3d6bfa}
#q{width:100%;padding:10px 12px;border-radius:10px;border:1px solid #e6e8ee;
background:#fff;font-size:14px;margin-bottom:10px;outline:none}
.card{background:#fff;border-radius:12px;padding:12px 14px;margin-bottom:8px;
box-shadow:0 1px 2px rgba(0,0,0,.04);overflow-wrap:anywhere;word-break:break-word}
.m{color:#8b909b;font-size:12px;margin-bottom:4px}
.m b{color:#3d6bfa;font-weight:600}
.t{color:#16181d;text-decoration:none;font-weight:600;display:block;font-size:15px}
.s{color:#5c6270;font-size:13px;margin-top:5px}
.empty{color:#8b909b;text-align:center;padding:40px 0;font-size:13px}
.foot{color:#a6abb6;font-size:11px;text-align:center;margin-top:22px;line-height:1.9}
"""

JS = """
var cat='全部';
function apply(){
  var q=(document.getElementById('q').value||'').trim();
  var n=0;
  document.querySelectorAll('.card').forEach(function(el){
    var okCat=(cat==='全部'||el.dataset.cat===cat);
    var okQ=!q||el.dataset.txt.indexOf(q)>=0;
    var show=okCat&&okQ; el.style.display=show?'':'none'; if(show)n++;
  });
  document.getElementById('empty').style.display=n?'none':'block';
}
function pick(el){document.querySelectorAll('.chip').forEach(function(c){c.classList.remove('on')});
  el.classList.add('on');cat=el.dataset.cat;apply();}
document.addEventListener('DOMContentLoaded',function(){
  document.getElementById('q').addEventListener('input',apply);
  setInterval(function(){ if(document.visibilityState==='visible') location.reload(); },300000);
  apply();
});
"""


def build_html(items, updated, failed):
    cards = []
    for it in items:
        title = html.escape(it["title"])
        url = it.get("url") or ""
        when = it.get("time_text") or ""
        if not when and it.get("ts"):
            when = datetime.fromtimestamp(it["ts"], TZ).strftime("%m-%d %H:%M")
        summary = it.get("sum") or extractive_summary(it.get("summary") or "")
        link = ('<a class="t" href="%s" target="_blank" rel="noopener noreferrer">%s</a>'
                % (html.escape(url, quote=True), title)) if url else ('<span class="t">%s</span>' % title)
        meta = "<b>%s</b> · %s" % (html.escape(it["source"]), html.escape(when))
        txt = (it["title"] + " " + summary).replace('"', "＂")
        cards.append(
            '<div class="card" data-cat="%s" data-txt="%s">'
            '<div class="m">%s</div>%s%s</div>' % (
                html.escape(it["cat"]), html.escape(txt),
                meta, link,
                ('<div class="s">%s</div>' % html.escape(summary)) if summary else ""))

    chips = "".join(
        '<div class="chip%s" data-cat="%s" onclick="pick(this)">%s</div>'
        % (" on" if c == "全部" else "", c, c) for c in CATEGORIES)

    parts = [
        "<!DOCTYPE html><html lang='zh-CN'><head><meta charset='utf-8'>",
        "<meta name='viewport' content='width=device-width,initial-scale=1,viewport-fit=cover'>",
        "<meta name='theme-color' content='#3d6bfa'>",
        "<title>新闻雷达</title><style>%s</style></head><body><div class='wrap'>" % CSS,
        "<h1>📡 新闻雷达</h1>",
        "<div class='sub'>更新于 %s ｜ 共 %d 条 ｜ 每 15 分钟自动更新</div>" % (updated, len(items)),
        "<div class='chips'>%s</div>" % chips,
        "<input id='q' placeholder='搜索标题或关键词'>",
        "<div id='list'>%s</div>" % "".join(cards),
        "<div id='empty' class='empty' style='display:none'>没有匹配的资讯</div>",
        "<div class='foot'>数据来源：%s<br>由 GitHub Actions 定时抓取 · 摘要由豆包归纳</div>"
        % html.escape("、".join(sorted({s["name"] for s in SOURCES}))),
    ]
    if failed:
        parts.append("<div class='foot'>本次失败源：%s</div>" % html.escape("、".join(failed)))
    parts.append("<script>%s</script></div></body></html>" % JS)
    return "".join(parts)


# ---------------------------------------------------------------- 主流程

def main():
    no_llm = "--no-llm" in sys.argv
    key = os.environ.get("ARK_API_KEY", "").strip()
    model = os.environ.get("ARK_MODEL", "").strip()
    base = os.environ.get("ARK_BASE", "https://ark.cn-beijing.volces.com/api/v3").strip()

    t0 = time.time()
    print("抓取 %d 个源…" % len(SOURCES))
    items, errors = fetch_all()
    print("拿到 %d 条，失败 %d 个源" % (len(items), len(errors)))
    for e in errors:
        print("  -", e)

    # 只保留最近 KEEP_HOURS 小时的
    cutoff = time.time() - KEEP_HOURS * 3600
    items = [it for it in items if it.get("ts", 0) >= cutoff]
    items.sort(key=lambda x: x.get("ts", 0), reverse=True)
    items = items[:MAX_ITEMS]

    cache = {}
    if os.path.exists(CACHE_FILE):
        try:
            with open(CACHE_FILE, "r", encoding="utf-8") as fh:
                cache = json.load(fh)
        except Exception:
            cache = {}

    for it in items:
        if cache.get(it["id"]):
            it["sum"] = cache[it["id"]]
        else:
            s = extractive_summary(it.get("summary") or "")
            if s:
                it["sum"] = s

    # 没总结过的挑出来交给模型（新的优先）
    if key and model and not no_llm:
        todo = [it for it in items if it["id"] not in cache and len(it.get("summary") or "") >= 40]
        todo = todo[:MAX_LLM]
        print("需要模型总结 %d 条" % len(todo))
        done = 0
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {pool.submit(llm_summary, key, model, base,
                                   it["title"], it["summary"]): it for it in todo}
            for fut in as_completed(futures):
                it = futures[fut]
                s = fut.result()
                if s:
                    it["sum"] = s
                    cache[it["id"]] = s
                    done += 1
        print("模型总结成功 %d 条" % done)

    # 缓存只留页面上还在的
    alive = {it["id"] for it in items}
    cache = {k: v for k, v in cache.items() if k in alive}

    os.makedirs(OUT_DIR, exist_ok=True)
    now = datetime.now(TZ)
    page = build_html(items, now.strftime("%m-%d %H:%M"), errors)
    with open(os.path.join(OUT_DIR, "index.html"), "w", encoding="utf-8") as fh:
        fh.write(page)
    with open(os.path.join(OUT_DIR, "data.json"), "w", encoding="utf-8") as fh:
        json.dump({"updated": now.strftime("%Y-%m-%d %H:%M:%S"),
                   "items": items}, fh, ensure_ascii=False)
    with open(CACHE_FILE, "w", encoding="utf-8") as fh:
        json.dump(cache, fh, ensure_ascii=False)
    print("生成 %s/index.html（%d 条，%.1fs）" % (OUT_DIR, len(items), time.time() - t0))


if __name__ == "__main__":
    main()