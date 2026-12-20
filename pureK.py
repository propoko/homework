# -*- coding: utf-8 -*-
"""PureK · 无广告采集聚合（Python 版，供只支持 py 源的客户端使用）。

逻辑与 pureK.jar（com.github.catvod.spider.PureK）保持一致：
  * 3 个已逐段 OCR 验证无广告的采集源：久久 / 成长 / 巨量；
  * 首页分类栏首位是「推荐」（豆瓣热门剧集 + 热门电影，按片名在 3 个源里搜索匹配，可一直下滑加载）；
  * 精简后的 20 个分类，各源本地 type_id 不一致，用 CAT_IDS 固化表 + 缺失回退查分类表；
  * 国产剧 / 国产电影 内容过滤（宁可错杀防短剧、国产电影按地区筛）+ 后台 Feed 续拉；
  * 详情页按源顺序（久久 > 成长 > 巨量）汇总同名资源，只保留 m3u8/mp4/flv 直链线路；
  * 所有请求并发 + 截止时间兜底（首页最多 4 秒、分类首页 4 秒、后续页 3 秒），超过截止就返回已有结果。

适配的宿主契约（MBox 内嵌 CPython / drpy 系 py 源约定）：
    from base.spider import Spider
    class Spider(Spider):
        homeContent(filter) / categoryContent(tid, pg, filter, extend) /
        detailContent(ids) / searchContent(key, quick[, pg]) / playerContent(flag, id, vipFlags) /
        isVideoFormat(url)
各方法返回 dict（宿主负责转 JSON 文本），未知异常一律吞掉并给空结构，不向宿主抛裸异常。

使用方式（二选一）：
  1) 客户端支持「py 源订阅地址」：直接填 pureK.py 的网址即可（文件名即站点名）；
  2) 客户端读 JSON 配置：用 pureK-py.json（sites[].api 指向 pureK.py 的网址）。
"""

import gzip
import json
import re
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

try:
    import requests as _requests
except Exception:          # 宿主没有 requests 时退回 urllib（行为一致：失败一律返回 None）
    _requests = None

try:
    from base.spider import Spider as _BaseSpider
except Exception:          # 没有 base 包时给一个最小基类，保证类定义不报错

    class _BaseSpider(object):
        def __init__(self, *args, **kwargs):
            self.skey = kwargs.get("skey", "") or ""
            self.server = kwargs.get("server", "") or ""
            self.extend = ""

        def init(self, extend=""):
            self.extend = extend or ""


# ----------------------------------------------------------------------------
# 常量
# ----------------------------------------------------------------------------

UA = "okhttp/3.15"
UA_WEB = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
HTTP_TIMEOUT = 12.0        # 单次请求连接/读取超时（秒），对应 Java 的 TIMEOUT = 12000ms
MERGE_DEADLINE = 6.0       # 多源合并最长等待（秒）
CACHE_TTL = 15 * 60.0      # 缓存有效期（秒）
MAX_PER_PAGE = 100

# 源清单：名称 / 接口 / 是否支持搜索。顺序即播放页线路顺序。
SRC = (
    ("久久", "https://caiji.jjzyapi.com/api.php/provide/vod/", "1"),
    ("成长", "https://api.changzhang.tv/api.php/provide/vod/", "1"),
    ("巨量", "https://api.juliang.live/api/provide/vod", "1"),
)

# 精简后的 20 个分类，顺序即首页分类栏顺序。每行第一个是显示名，后面是该分类在各源里可能的叫法。
CATS = (
    ("国产剧", "国产剧", "内地剧", "大陆剧"),
    ("国产电影", "剧情片"),
    ("动作片", "动作片"),
    ("喜剧片", "喜剧片"),
    ("爱情片", "爱情片"),
    ("科幻片", "科幻片"),
    ("恐怖片", "恐怖片"),
    ("战争片", "战争片"),
    ("悬疑片", "悬疑片"),
    ("欧美剧", "欧美剧"),
    ("韩剧", "韩剧", "韩国剧"),
    ("日剧", "日剧", "日本剧"),
    ("香港剧", "香港剧", "港澳剧"),
    ("台湾剧", "台湾剧"),
    ("马泰剧", "马泰剧", "泰剧", "泰国剧"),
    ("中国动漫", "中国动漫", "国产动漫"),
    ("日本动漫", "日本动漫", "日韩动漫"),
    ("大陆综艺", "大陆综艺"),
    ("日韩综艺", "日韩综艺"),
    ("记录片", "记录片", "纪录片"),
)

# 20 个分类 × 3 个源的本地 type_id（列顺序与 SRC 一致，"-" 表示该源没有此分类）。
CAT_IDS = (
    ("13", "201", "201"),    # 国产剧
    ("11", "106", "106"),    # 国产电影
    ("6", "101", "101"),     # 动作片
    ("7", "102", "102"),     # 喜剧片
    ("8", "105", "103"),     # 爱情片
    ("9", "103", "104"),     # 科幻片
    ("10", "104", "105"),    # 恐怖片
    ("12", "107", "112"),    # 战争片
    ("-", "-", "107"),       # 悬疑片
    ("16", "202", "206"),    # 欧美剧
    ("15", "204", "204"),    # 韩剧
    ("22", "206", "205"),    # 日剧
    ("14", "203", "202"),    # 香港剧
    ("21", "205", "203"),    # 台湾剧
    ("24", "208", "207"),    # 马泰剧
    ("29", "401", "301"),    # 中国动漫
    ("30", "402", "302"),    # 日本动漫
    ("25", "301", "401"),    # 大陆综艺
    ("27", "303", "404"),    # 日韩综艺
    ("20", "6", "115"),      # 记录片
)

# 国产剧/国产电影的内容过滤：3 个源全部参与（均已逐段 OCR 实测无广告）。
SRC_STRICT = (0, 1, 2)
# 国产电影 = 8 个电影题材桶（剧情/动作/喜剧/爱情/科幻/恐怖/战争/悬疑）+ 地区筛选，单桶供给太少。
ROWS_MOVIE = (1, 2, 3, 4, 5, 6, 7, 8)

# 短剧强特征词（只在片名/简介前 100 字里找）。
SHORT_KW = ("赘婿", "入赘", "打脸", "战神", "镇魔", "弃少", "龙王", "退婚", "闪婚", "首富", "总裁", "逆袭")

# 推荐（豆瓣热门）参数
REC_PER_KIND = 12
# 单个榜单片段里收集搜索结果的等待上限（秒）
REC_WAIT = 7.5
# 等别的线程正在构建同一页推荐时的等待上限（秒）。
# AVBox 桌面端单次调用上限 20 秒（超时会杀掉 Python 进程），这里留足余量：
# 等到上限仍没就绪就先回空页（不缓存、pagecount=9999），绝不在同一调用里再重复构建一遍。
REC_HANDOFF_WAIT = 12.0
# 豆瓣榜单请求超时（秒）
DOUBAN_TIMEOUT = 6.0

# Feed（流式分类数据）参数
FEED_MAX_ITEMS = 600
FEED_MAX_PAGE = 40
FEED_TTL = 10 * 60.0
FEED_KEEP = 2

# ----------------------------------------------------------------------------
# 全局状态（与 Java 版静态字段对应；宿主重建 Spider 实例后可继续复用）
# ----------------------------------------------------------------------------

_STATE_LOCK = threading.RLock()

_CACHE = {}          # key -> 文本
_CACHE_AT = {}       # key -> 写入时间

_CLS = {}            # 源下标 -> {分类名: 本地 type_id}

_FEEDS = {}          # tid -> Feed
_FEEDS_LOCK = threading.RLock()
_SERVED = {}         # tid -> 已发出条数（Feed 过期重建后接着发）
_SERVED_LOCK = threading.RLock()

_REC_LOCK = threading.RLock()
_REC_COND = threading.Condition(_REC_LOCK)
_REC_BUILDING = set()   # 正在后台构建的推荐页码
_REC_SHOWN = set()      # 推荐已出过的归一化片名
_REC_SHOWN_IDS = set()  # 推荐已出过的 vod_id（源下标-vod_id）

# ----------------------------------------------------------------------------
# 基础工具
# ----------------------------------------------------------------------------


def _s(v):
    """安全转字符串（None -> ""，数字 -> 字符串）。"""
    if v is None:
        return ""
    if isinstance(v, str):
        return v
    return str(v)


def _q(s):
    return urllib.parse.quote(_s(s), safe="")


def _api(base, query):
    return base + ("&" if "?" in base else "?") + query


def _strip_bom(s):
    if s and s[0] == "\ufeff":
        return s[1:]
    return s


def _get_text(url, headers=None, timeout=HTTP_TIMEOUT):
    """GET 文本；非 200、网络异常、超时一律返回 None。"""
    if _requests is not None:
        try:
            r = _requests.get(url, headers=headers, timeout=timeout)
            if r.status_code != 200:
                return None
            return _strip_bom(r.text)
        except Exception:
            return None
    # urllib 兜底（requests 不可用时）
    try:
        req = urllib.request.Request(url, headers=headers or {})
        resp = urllib.request.urlopen(req, timeout=timeout)
        try:
            code = getattr(resp, "status", None) or resp.getcode()
            if code != 200:
                return None
            raw = resp.read()
            enc = (resp.headers.get("Content-Encoding") or "").lower()
            if "gzip" in enc:
                raw = gzip.decompress(raw)
            return _strip_bom(raw.decode("utf-8", "ignore"))
        finally:
            try:
                resp.close()
            except Exception:
                pass
    except Exception:
        return None


def _fetch(idx, query):
    """请求某个源，返回 dict；失败/非 JSON 返回 None。"""
    s = _get_text(_api(SRC[idx][1], query), {"User-Agent": UA}, HTTP_TIMEOUT)
    if not s:
        return None
    try:
        d = json.loads(s)
    except Exception:
        return None
    return d if isinstance(d, dict) else None


def _pick(d, key, default=None):
    if not isinstance(d, dict):
        return default
    v = d.get(key)
    return default if v is None else v


def _shutdown(ex):
    """不等后台线程跑完就返回（单次请求自带超时，线程会自行结束）。"""
    if ex is None:
        return
    try:
        ex.shutdown(wait=False, cancel_futures=True)
    except TypeError:
        try:
            ex.shutdown(wait=False)
        except Exception:
            pass
    except Exception:
        pass


def _cache_get(k):
    with _STATE_LOCK:
        t = _CACHE_AT.get(k)
        if t is None:
            return None
        if time.time() - t > CACHE_TTL:
            _CACHE.pop(k, None)
            _CACHE_AT.pop(k, None)
            return None
        return _CACHE.get(k)


def _cache_put(k, v):
    with _STATE_LOCK:
        _CACHE[k] = v
        _CACHE_AT[k] = time.time()
        if len(_CACHE) > 300:
            _CACHE.clear()
            _CACHE_AT.clear()


# 归一化：去标点、剥离「第X季」与清晰度/语言/版本后缀，转小写；用于跨源去重与片名匹配。
_PUNCT = " \t\r\n\u3000·•・:：-—_()（）[]【】,，.。!！?？'\"“”‘’/\\《》「」『』；;～~＋+"
_PUNCT += "\u200b\u200c\u200d\ufeff"
_PUNCT_SET = set(_PUNCT)
_TAILS = ("特别版", "粤语", "国语", "普通话", "中字", "高清", "蓝光", "4K", "HD", "完整版", "合集", "电影版")
_SEASON_RE = re.compile(r".*第[一二三四五六七八九十0-9]+季$")


def norm(s):
    if not s:
        return ""
    r = "".join(ch for ch in _s(s) if ch not in _PUNCT_SET)
    changed = True
    while changed and r:
        changed = False
        if len(r) > 5 and _SEASON_RE.match(r):
            idx = r.rfind("第")
            if idx >= 0:
                r = r[:idx]
                changed = True
                continue
        for tail in _TAILS:
            if len(r) > len(tail) + 1 and r.endswith(tail):
                r = r[:-len(tail)]
                changed = True
    return r.lower()


def _first_of(d):
    if not isinstance(d, dict):
        return None
    a = d.get("list")
    if not isinstance(a, list) or not a:
        return None
    v = a[0]
    return v if isinstance(v, dict) else None


def _brief(idx, v):
    return {
        "vod_id": "%d-%s" % (idx, _s(v.get("vod_id"))),
        "vod_name": _s(v.get("vod_name")),
        "vod_pic": _s(v.get("vod_pic")),
        "vod_remarks": _s(v.get("vod_remarks")),
        "vod_area": _s(v.get("vod_area")),
    }


def _merge_lists(all_d):
    """合并多源列表：按片名去重，保留靠前优先级的源。"""
    out = []
    seen = set()
    for i, d in enumerate(all_d):
        if not isinstance(d, dict):
            continue
        a = d.get("list")
        if not isinstance(a, list):
            continue
        for v in a:
            if not isinstance(v, dict):
                continue
            k = norm(v.get("vod_name"))
            if not k or k in seen:
                continue
            seen.add(k)
            out.append(_brief(i, v))
            if len(out) >= MAX_PER_PAGE:
                return out
    return out


def _add_group(vod, src_name, froms, urls):
    """把一条详情里的播放线路按「只保留 m3u8/mp4/flv 直链」拆成多组线路名与地址。"""
    pu = _s(vod.get("vod_play_url"))
    if not pu:
        return
    keep = []
    for blk in pu.split("$$$"):
        p = blk.find("$")
        if p < 0 or p + 1 >= len(blk):
            continue
        first = blk[p + 1:]
        h = first.find("#")
        if h > 0:
            first = first[:h]
        low = first.lower()
        q = low.find("?")
        if q > 0:
            low = low[:q]
        if not low.startswith("http"):
            continue
        if not (low.endswith(".m3u8") or low.endswith(".mp4") or low.endswith(".flv")):
            continue
        keep.append(blk)
    if not keep:
        return
    if len(keep) == 1:
        froms.append(src_name)
        urls.append(keep[0])
    else:
        for i, blk in enumerate(keep):
            froms.append(src_name + str(i + 1))
            urls.append(blk)


def _pick_by_name(d, key):
    """从搜索结果里挑同名（归一化相等，或前后缀差 8 字以内）的条目。"""
    if not isinstance(d, dict):
        return None
    a = d.get("list")
    if not isinstance(a, list):
        return None
    for v in a:
        if isinstance(v, dict) and norm(v.get("vod_name")) == key:
            return v
    for v in a:
        if not isinstance(v, dict):
            continue
        nk = norm(v.get("vod_name"))
        if not nk:
            continue
        if (nk.startswith(key) or key.startswith(nk)) and abs(len(nk) - len(key)) <= 8:
            return v
    return None


# ----------------------------------------------------------------------------
# 分类表与内容过滤
# ----------------------------------------------------------------------------


def _cat_row_of(tid):
    for i, row in enumerate(CATS):
        if row[0] == tid:
            return i
    return -1


def _synonyms(tid):
    for row in CATS:
        if row[0] == tid:
            return row[1:]
    return (tid,)


def _classes_of(idx):
    """某个源的 分类名 -> type_id；成功后永久缓存。"""
    with _STATE_LOCK:
        m = _CLS.get(idx)
        if m is not None:
            return m
    m = {}
    try:
        d = _fetch(idx, "ac=list")
        c = d.get("class") if isinstance(d, dict) else None
        if isinstance(c, list):
            for o in c:
                if not isinstance(o, dict):
                    continue
                n = _s(o.get("type_name"))
                t = _s(o.get("type_id"))
                if n and t and n not in m:
                    m[n] = t
    except Exception:
        pass
    if m:   # 取失败(空表)不缓存，下次还能重试
        with _STATE_LOCK:
            _CLS[idx] = m
    return m


def _is_cn_area(v):
    a = _s(v.get("vod_area"))
    if not a:
        return False
    return ("中国" in a or "大陆" in a or "内地" in a or "香港" in a
            or "台湾" in a or "澳门" in a or "华语" in a)


def _tagged_short(v):
    c = _s(v.get("vod_class")) + "," + _s(v.get("vod_tag"))
    return ("短剧" in c) or ("短片" in c) or ("微短" in c)


def _is_short_drama(v):
    """「宁可错杀」模式：任一命中即判为短剧（标签 / 导演空 / 豆瓣ID与发行日期皆空 / 片名带，！/ 强特征词）。"""
    if _tagged_short(v):
        return True
    if not _s(v.get("vod_director")).strip():
        return True
    db = _s(v.get("vod_douban_id")).strip()
    pub = _s(v.get("vod_pubdate")).strip()
    if (not db or db == "0") and not pub:
        return True
    name = _s(v.get("vod_name"))
    if "，" in name or "！" in name:
        return True
    intro = _s(v.get("vod_content"))
    if len(intro) > 100:
        intro = intro[:100]
    for kw in SHORT_KW:
        if kw in name or kw in intro:
            return True
    return False


def _pass_filter(tid, v):
    if tid == "国产电影":
        c = _s(v.get("vod_class")) + "," + _s(v.get("vod_tag"))
        if "短剧" in c or "微短" in c:
            return False
        return _is_cn_area(v)
    if tid == "国产剧":
        return not _is_short_drama(v)
    return True


def _sources_of(tid):
    if tid == "国产剧" or tid == "国产电影":
        return SRC_STRICT
    return None   # None = 全部源


def _rows_of(tid):
    if tid == "国产电影":
        return ROWS_MOVIE
    r = _cat_row_of(tid)
    return (r,) if r >= 0 else ()


# ----------------------------------------------------------------------------
# 首页 / 分类：按 源×页 并发取数，凑满 target 立即返回
# ----------------------------------------------------------------------------


def _merge_fast(tid, syn, pg_start, pg_count, ns, target, wait_ms):
    """两段式：先并行把各源本地分类 id 解析好，再按 源×页 提交取数任务；凑满 target 即返回。"""
    begun = time.time()
    n = min(ns, len(SRC))
    ids = [None] * n

    # 第一段：解析本地分类 id（绝大多数走 CAT_IDS，不产生请求）
    if tid is not None:
        row = _cat_row_of(tid)
        pending = []
        ex1 = None
        for i in range(n):
            if row >= 0 and i < len(CAT_IDS[row]) and CAT_IDS[row][i] != "-":
                ids[i] = CAT_IDS[row][i]
                continue
            if ex1 is None:
                ex1 = ThreadPoolExecutor(max_workers=max(1, n))
            pending.append((i, ex1.submit(_classes_of, i)))
        if pending:
            cdead = begun + 2.0
            try:
                for i, fut in pending:
                    left = cdead - time.time()
                    if left <= 0:
                        break
                    try:
                        m = fut.result(timeout=left)
                    except Exception:
                        continue
                    for name in syn or ():
                        local = m.get(name)
                        if local:
                            ids[i] = local
                            break
            finally:
                _shutdown(ex1)

    # 第二段：按 源×页 并发取数
    jobs = []
    for i in range(n):
        if tid is not None and not ids[i]:
            continue
        for p in range(pg_count):
            jobs.append((i, pg_start + p))
    if not jobs:
        return []

    ex = ThreadPoolExecutor(max_workers=min(len(jobs), 24))
    try:
        fmap = {}
        for i, pid in jobs:
            if tid is None:
                q = "ac=detail&pg=" + _q(pid)
            else:
                q = "ac=detail&t=" + _q(ids[i]) + "&pg=" + _q(pid)
            fmap[ex.submit(_fetch, i, q)] = (i, pid)
        pending = set(fmap.keys())
        buckets = {}
        seen = set()
        got = 0
        deadline = begun + wait_ms / 1000.0
        while pending and got < target:
            left = deadline - time.time()
            if left <= 0:
                break
            done, pending = wait(pending, timeout=left, return_when=FIRST_COMPLETED)
            if not done:
                break
            for fut in done:
                idx, pid = fmap[fut]
                try:
                    d = fut.result()
                except Exception:
                    continue
                if not isinstance(d, dict):
                    continue
                arr = d.get("list")
                if not isinstance(arr, list):
                    continue
                bucket = []
                for v in arr:
                    if got >= target:
                        break
                    if not isinstance(v, dict):
                        continue
                    k = norm(v.get("vod_name"))
                    if not k or k in seen:
                        continue
                    seen.add(k)
                    bucket.append(_brief(idx, v))
                    got += 1
                if bucket:
                    buckets.setdefault(pid * 100 + idx, []).extend(bucket)
        out = []
        for key in sorted(buckets):
            out.extend(buckets[key])
        return out
    finally:
        _shutdown(ex)


# ----------------------------------------------------------------------------
# 流式分类数据（Feed）：返回第一页后不罢手，后台继续拉后续页
# ----------------------------------------------------------------------------


class _Feed(object):
    def __init__(self, tid):
        self.tid = tid
        self.items = []
        self.seen = set()
        self.next_page = 1
        self.empty_rounds = 0
        self.fail_rounds = 0
        self.served = 0          # 已经发给客户端的条数，翻页从这里接着发
        self.started = False
        self.done = False
        self.at = time.time()
        self.cond = threading.Condition()


def _feed_of(tid):
    with _FEEDS_LOCK:
        f = _FEEDS.get(tid)
        if f is not None and time.time() - f.at < FEED_TTL:
            return f
        if f is not None:
            _FEEDS.pop(tid, None)
        if len(_FEEDS) >= FEED_KEEP:
            oldest = None
            t0 = float("inf")
            for k, v in _FEEDS.items():
                if v.at < t0:
                    t0 = v.at
                    oldest = k
            if oldest is not None:
                _FEEDS.pop(oldest, None)
        f = _Feed(tid)
        _FEEDS[tid] = f
        if not f.started:
            f.started = True
            threading.Thread(target=_run_feed, args=(f,), daemon=True, name="purek-feed").start()
        return f


def _run_feed(f):
    """后台一直往下拉，直到连续两页没新内容、达到上限或源已翻到底。"""
    try:
        while True:
            with f.cond:
                if f.done:
                    return
            added, ok = _fetch_feed_batch(f)
            if ok == 0:
                time.sleep(1.0)
            with f.cond:
                f.at = time.time()
                if ok == 0:
                    # 全部源都没响应 = 网络/限流问题，不算「翻到底」
                    f.fail_rounds += 1
                else:
                    f.fail_rounds = 0
                    if added == 0:
                        f.empty_rounds += 1
                    else:
                        f.empty_rounds = 0
                f.next_page += 1
                if (f.fail_rounds >= 6 or f.empty_rounds >= 2
                        or len(f.items) >= FEED_MAX_ITEMS or f.next_page > FEED_MAX_PAGE):
                    f.done = True
                f.cond.notify_all()
                if f.done:
                    return
    except Exception:
        with f.cond:
            f.done = True
            f.cond.notify_all()


def _fetch_feed_batch(f):
    """取某一页源数据（各源并发），过滤去重后追加进 feed，返回 (新增条数, 成功源数)。"""
    page_no = f.next_page
    rows = _rows_of(f.tid)
    srcs = _sources_of(f.tid)
    src_count = len(SRC) if srcs is None else len(srcs)
    jobs = []
    for si in range(src_count):
        i = si if srcs is None else srcs[si]
        for row in rows:
            if row < 0 or row >= len(CAT_IDS) or i >= len(CAT_IDS[row]):
                continue
            local = CAT_IDS[row][i]
            if not local or local == "-":
                continue
            jobs.append((i, local))
    added = 0
    ok = 0
    if not jobs:
        return added, ok
    ex = ThreadPoolExecutor(max_workers=min(len(jobs), 24))
    try:
        fmap = {}
        for i, local in jobs:
            q = "ac=detail&t=" + _q(local) + "&pg=" + str(page_no)
            fmap[ex.submit(_fetch, i, q)] = i
        pending = set(fmap.keys())
        deadline = time.time() + 8.0
        while pending:
            left = deadline - time.time()
            if left <= 0:
                break
            done, pending = wait(pending, timeout=left, return_when=FIRST_COMPLETED)
            if not done:
                break
            for fut in done:
                idx = fmap[fut]
                try:
                    d = fut.result()
                except Exception:
                    continue
                if not isinstance(d, dict):
                    continue
                arr = d.get("list")
                if not isinstance(arr, list):
                    continue
                ok += 1
                for v in arr:
                    if not isinstance(v, dict):
                        continue
                    k = norm(v.get("vod_name"))
                    if not k:
                        continue
                    with f.cond:
                        if k in f.seen:
                            continue
                        if not _pass_filter(f.tid, v):
                            continue
                        f.seen.add(k)
                        f.items.append(_brief(idx, v))
                        added += 1
    finally:
        _shutdown(ex)
    return added, ok


# ----------------------------------------------------------------------------
# 推荐（豆瓣热门）
# ----------------------------------------------------------------------------


def _douban_hot(kind, start):
    """豆瓣「热门」榜单，从第 start 条起取 REC_PER_KIND 条。"""
    u = ("https://movie.douban.com/j/search_subjects?type=" + kind
         + "&tag=" + _q("热门") + "&sort=recommend&page_limit=" + str(REC_PER_KIND)
         + "&page_start=" + str(start))
    s = _get_text(u, {
        "User-Agent": UA_WEB,
        "Accept-Language": "zh-CN,zh;q=0.9",
        "Accept": "application/json,text/plain,*/*",
        "Referer": "https://movie.douban.com/tv/",
    }, DOUBAN_TIMEOUT)
    if not s:
        return None
    try:
        d = json.loads(s)
    except Exception:
        return None
    a = d.get("subjects") if isinstance(d, dict) else None
    return a if isinstance(a, list) else None


def _douban_pair(start):
    """并发取同一段榜单的 剧集 + 电影（串行会多花一倍超时预算，拖慢整页构建）。"""
    out = [None, None]

    def run(slot, kind):
        try:
            out[slot] = _douban_hot(kind, start)
        except Exception:
            out[slot] = None

    t1 = threading.Thread(target=run, args=(0, "tv"), daemon=True, name="purek-douban-tv")
    t2 = threading.Thread(target=run, args=(1, "movie"), daemon=True, name="purek-douban-mv")
    t1.start()
    t2.start()
    t1.join(DOUBAN_TIMEOUT + 1.5)
    t2.join(DOUBAN_TIMEOUT + 1.5)
    return out[0], out[1]


def _json(obj):
    return json.dumps(obj, ensure_ascii=False)


def _build_recommend_page(page):
    """组装「推荐」第 page 页：豆瓣热门剧集 12 + 热门电影 12，逐条按片名在 3 个源里搜索匹配。"""
    base_start = (page - 1) * REC_PER_KIND
    with _REC_COND:
        if page == 1:   # 新一轮推荐从第 1 页开始，重置去重集合
            _REC_SHOWN.clear()
            _REC_SHOWN_IDS.clear()
    lst = []
    exhausted = False
    for extra in range(4):
        start = base_start + extra * REC_PER_KIND
        tv, mv = _douban_pair(start)
        slice_exhausted = ((tv is None or len(tv) < REC_PER_KIND)
                           and (mv is None or len(mv) < REC_PER_KIND))
        titles = []
        rates = []
        for arr in (tv, mv):
            if not arr:
                continue
            for i in range(min(len(arr), REC_PER_KIND)):
                o = arr[i]
                if not isinstance(o, dict):
                    continue
                t = _s(o.get("title"))
                k = norm(t)
                if not k:
                    continue
                with _REC_COND:
                    if k in _REC_SHOWN:
                        continue
                    _REC_SHOWN.add(k)
                titles.append(t)
                rates.append(_s(o.get("rate")))

        total = len(titles)
        submitted = 0
        processed = 0
        if total > 0:
            jobs = []
            for ti, title in enumerate(titles):
                # 搜索词去掉空格：采集站 LIKE 匹配遇到空格会查不到（库里存的是无空格片名）
                wd = title.replace(" ", "").strip()
                for si in range(len(SRC)):
                    if SRC[si][2] != "1":
                        continue
                    jobs.append((ti, si, wd))
            submitted = len(jobs)
            found = [None] * total
            found_src = [99] * total
            ex = ThreadPoolExecutor(max_workers=min(max(1, len(jobs)), 36))
            try:
                fmap = {}
                for ti, si, wd in jobs:
                    fmap[ex.submit(_fetch, si, "ac=detail&wd=" + _q(wd))] = (ti, si)
                pending = set(fmap.keys())
                deadline = time.time() + REC_WAIT
                while pending:
                    left = deadline - time.time()
                    if left <= 0:
                        break
                    done, pending = wait(pending, timeout=left, return_when=FIRST_COMPLETED)
                    if not done:
                        break
                    for fut in done:
                        ti, si = fmap[fut]
                        try:
                            d = fut.result()
                        except Exception:
                            continue
                        processed += 1
                        v = _pick_by_name(d, norm(titles[ti]))
                        if not v:
                            continue
                        if ".m3u8" not in _s(v.get("vod_play_url")).lower():
                            continue
                        if found[ti] is None or si < found_src[ti]:
                            found[ti] = v
                            found_src[ti] = si
            finally:
                _shutdown(ex)
            for ti in range(total):
                v = found[ti]
                if not v:
                    continue
                vid = "%d-%s" % (found_src[ti], _s(v.get("vod_id")))
                with _REC_COND:
                    if vid in _REC_SHOWN_IDS:
                        continue
                    _REC_SHOWN_IDS.add(vid)
                o = _brief(found_src[ti], v)
                rate = (rates[ti] or "").strip()
                rem = o.get("vod_remarks", "")
                if rate:
                    o["vod_remarks"] = "豆瓣" + rate + ("｜" + rem if rem else "")
                lst.append(o)

        if slice_exhausted:
            exhausted = True
            break
        if lst:
            break   # 本页已有内容；空页则继续取下一段榜单补满
        # 空页：只有全部搜索任务都已返回（确实没内容可匹配）才继续消耗下一段榜单；
        # 若是超时等待（多半是源站限流），就此收手，避免白白吃掉后面的榜单
        if processed < submitted:
            break
    return {
        "page": page,
        "pagecount": (page if exhausted else 9999),
        "limit": len(lst),
        "total": len(lst),
        "list": lst,
    }


def _prefetch_recommend_page(page):
    """后台预构建某一页推荐（首页预热 page=1；每返回一页会预取下一页）。"""
    if page < 1:
        return
    key = "rec:%d" % page
    if _cache_get(key) is not None:
        return
    with _REC_COND:
        if page in _REC_BUILDING:
            return
        _REC_BUILDING.add(page)

    def run():
        try:
            if _cache_get(key) is None:
                _cache_put(key, _json(_build_recommend_page(page)))
        except Exception:
            pass
        finally:
            with _REC_COND:
                _REC_BUILDING.discard(page)
                _REC_COND.notify_all()

    threading.Thread(target=run, daemon=True, name="purek-rec").start()


def _category_recommend(page):
    key = "rec:%d" % page
    cached = _cache_get(key)
    waited_out = False
    if cached is None:
        i_am_builder = False
        with _REC_COND:
            if page not in _REC_BUILDING:
                _REC_BUILDING.add(page)
                i_am_builder = True
            else:
                dl = time.time() + REC_HANDOFF_WAIT
                while page in _REC_BUILDING:
                    left = dl - time.time()
                    if left <= 0:
                        waited_out = True
                        break
                    _REC_COND.wait(min(left, 0.3))
        cached = _cache_get(key)
        if cached is None and not waited_out:
            # 要么我是构建者，要么前一次构建刚结束却没留下缓存（空页/失败）：自己同步构建一次
            if not i_am_builder:
                with _REC_COND:
                    _REC_BUILDING.add(page)
                    i_am_builder = True
            try:
                res = _build_recommend_page(page)
                cache_it = True
                if len(res.get("list") or []) == 0 and int(res.get("pagecount", page)) > page:
                    # 空页且未到底（多半是源站限流超时）不缓存，下次翻到这里还能重试
                    cache_it = False
                cached = _json(res)
                if cache_it:
                    _cache_put(key, cached)
            except Exception:
                cached = None
            finally:
                if i_am_builder:
                    with _REC_COND:
                        _REC_BUILDING.discard(page)
                        _REC_COND.notify_all()
        # 等到上限对方还在构建（源站慢/限流）：cached 仍是 None，直接回下面的临时空页，
        # 既不重复构建一遍（会翻倍耗时、超出客户端单次调用上限），也不缓存空结果。
    out = None
    if cached is not None:
        try:
            out = json.loads(cached)
        except Exception:
            out = None
    if not isinstance(out, dict):
        out = {"page": page, "pagecount": 9999, "limit": 0, "total": 0, "list": []}
    # 还有下一页就立刻后台预取，用户滑到底时通常已就绪
    try:
        if not waited_out and int(out.get("pagecount", page)) > page:
            _prefetch_recommend_page(page + 1)
    except Exception:
        pass
    return out


# ----------------------------------------------------------------------------
# 蜘蛛类
# ----------------------------------------------------------------------------


class Spider(_BaseSpider):

    def __init__(self, *args, **kwargs):
        try:
            super(Spider, self).__init__(*args, **kwargs)
        except Exception:
            pass

    def init(self, extend=""):
        try:
            super(Spider, self).init(extend)
        except Exception:
            self.extend = extend or ""
        return None

    # ------------------------------------------------------------ 首页

    def homeContent(self, filter=False):
        # 首页「推荐」区（AVBox 桌面端首页顶部焦点位 + 「推荐」分区的数据来源）直接给豆瓣热门第 1 页：
        # 热门剧集 12 + 热门电影 12，按片名在 3 个源里匹配、命中才输出（与「推荐」分类同一份数据）。
        items = []
        try:
            rec = _category_recommend(1)
            lst = rec.get("list") if isinstance(rec, dict) else None
            if isinstance(lst, list):
                items = lst
        except Exception:
            items = []
        if not items:
            # 豆瓣拿不到（被限流/网络不通）时兜底回三源最新更新，首页不至于空着
            try:
                items = _merge_fast(None, None, 1, 3, 7, 100, 4000)
            except Exception:
                items = []
        cls = [{"type_id": "推荐", "type_name": "推荐"}]
        for row in CATS:
            cls.append({"type_id": row[0], "type_name": row[0]})
        return {"class": cls, "list": items}

    # ------------------------------------------------------------ 分类

    def categoryContent(self, tid, pg="1", filter=False, extend=None):
        try:
            page = int(pg)
        except Exception:
            page = 1
        if page < 1:
            page = 1
        tid = _s(tid)
        if tid == "推荐":
            return _category_recommend(page)

        limit = 100
        f = _feed_of(tid)
        with f.cond:
            # 第 1 页从头开始；后续页从「已发出条数」接着切，避免第一页没发满就出现断层
            if page == 1:
                f.served = 0
                with _SERVED_LOCK:
                    _SERVED[tid] = 0
            elif not f.items and f.served == 0:
                # Feed 因 10 分钟过期被重建：续上过期前发到的位置，避免把看过的第一屏再发一次
                with _SERVED_LOCK:
                    sv = _SERVED.get(tid)
                    if sv is not None:
                        f.served = sv
            start = f.served
            need = start + limit
            deadline = time.time() + (4.0 if page == 1 else 3.0)
            while len(f.items) < need and not f.done:
                left = deadline - time.time()
                if left <= 0:
                    break
                f.cond.wait(min(left, 0.2))
            total = len(f.items)
            done = f.done
            lst = f.items[start:start + limit]
            f.served = start + len(lst)
            with _SERVED_LOCK:
                _SERVED[tid] = f.served
        return {
            "page": page,
            "pagecount": (max(1, (total + limit - 1) // limit) if done else 9999),
            "limit": len(lst),
            "total": total,
            "list": lst,
        }

    # ------------------------------------------------------------ 详情

    def detailContent(self, ids):
        try:
            raw = _s(ids[0]) if ids else ""
            sep = raw.find("-")
            if sep <= 0:
                return {"list": []}
            idx = int(raw[:sep])
            if idx < 0 or idx >= len(SRC):
                return {"list": []}
            vid = raw[sep + 1:]
            ck = "d:" + raw
            cached = _cache_get(ck)
            if cached is not None:
                try:
                    obj = json.loads(cached)
                    if isinstance(obj, dict):
                        return obj
                except Exception:
                    pass

            base = _fetch(idx, "ac=detail&ids=" + _q(vid))
            vod = _first_of(base)
            if not vod:
                return {"list": []}
            title = _s(vod.get("vod_name"))
            key = norm(title)
            kw = key if key else title

            hits = [None] * len(SRC)
            hits[idx] = vod
            others = [i for i in range(len(SRC)) if i != idx and SRC[i][2] == "1"]
            if others:
                ex = ThreadPoolExecutor(max_workers=len(others))
                try:
                    fmap = {}
                    for i in others:
                        fmap[ex.submit(_fetch, i, "ac=detail&wd=" + _q(kw))] = i
                    pending = set(fmap.keys())
                    deadline = time.time() + MERGE_DEADLINE
                    while pending:
                        left = deadline - time.time()
                        if left <= 0:
                            break
                        done, pending = wait(pending, timeout=left, return_when=FIRST_COMPLETED)
                        if not done:
                            break
                        for fut in done:
                            si = fmap[fut]
                            try:
                                d = fut.result()
                            except Exception:
                                continue
                            pick = _pick_by_name(d, key)
                            if pick and _s(pick.get("vod_play_url")):
                                hits[si] = pick
                finally:
                    _shutdown(ex)

            froms = []
            urls = []
            for i in range(len(hits)):
                if hits[i] is None:
                    continue
                _add_group(hits[i], SRC[i][0], froms, urls)
            if not froms:
                return {"list": []}

            o = {
                "vod_id": raw,
                "vod_name": title,
                "vod_pic": _s(vod.get("vod_pic")),
                "type_name": _s(vod.get("type_name")),
                "vod_year": _s(vod.get("vod_year")),
                "vod_area": _s(vod.get("vod_area")),
                "vod_remarks": _s(vod.get("vod_remarks")) + "｜" + str(len(froms)) + "线",
                "vod_actor": _s(vod.get("vod_actor")),
                "vod_director": _s(vod.get("vod_director")),
                "vod_content": _s(vod.get("vod_content")),
                "vod_play_from": "$$$".join(froms),
                "vod_play_url": "$$$".join(urls),
            }
            root = {"list": [o]}
            _cache_put(ck, _json(root))
            return root
        except Exception:
            return {"list": []}

    # ------------------------------------------------------------ 搜索

    def _fetch_all(self, query, limit=0):
        out = [None] * len(SRC)
        n = len(SRC) if limit <= 0 or limit > len(SRC) else limit
        ex = ThreadPoolExecutor(max_workers=max(1, n))
        try:
            futs = [ex.submit(_fetch, i, query) for i in range(n)]
            deadline = time.time() + MERGE_DEADLINE
            for i, fut in enumerate(futs):
                left = deadline - time.time()
                if left <= 0:
                    break
                try:
                    out[i] = fut.result(timeout=left)
                except Exception:
                    out[i] = None
            return out
        finally:
            _shutdown(ex)

    def searchContent(self, key, quick=False, pg="1"):
        try:
            all_d = self._fetch_all("ac=detail&wd=" + _q(key), len(SRC))
            lst = _merge_lists(all_d)
            return {"page": 1, "pagecount": 1, "limit": len(lst), "total": len(lst), "list": lst}
        except Exception:
            return {"page": 1, "pagecount": 1, "limit": 0, "total": 0, "list": []}

    # ------------------------------------------------------------ 播放

    def playerContent(self, flag="", id="", vipFlags=None):
        return {"parse": 0, "playUrl": "", "url": _s(id), "header": ""}

    def isVideoFormat(self, url):
        u = _s(url).lower()
        return (".m3u8" in u) or (".mp4" in u)
