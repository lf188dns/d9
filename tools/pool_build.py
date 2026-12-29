#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
d9 云端 m3u8 池生成器（无人值守）
- 池文件格式（与客户端 AggAll 严格一致）：
    T|剧名
    P|封面
    站主机|1|第1集$<b64>#第2集$<b64>...      # 只写探活通过的线路
  b64 = urlsafe_base64("剧名\\x01集号\\x01地址") 去掉尾部 '='
- 三种模式：
    --names 剧名1 剧名2   # 指定剧
    --ntfy               # 消费 ntfy 上报（POOL\\t剧名 / IDX\\t剧名）
    --warm N             # 从队列里取 N 部预热（队列由 --scan 生成）
    --scan               # 扫 30 站列表，把剧名塞进 pool/queue.txt
"""
import os, sys, json, time, base64, hashlib, urllib.parse, urllib.request, argparse
from concurrent.futures import ThreadPoolExecutor, as_completed

UA = "okhttp/3.12.13"
STATIONS = json.load(open(os.path.join(os.path.dirname(__file__), "stations.json"), encoding="utf-8"))
TIAN_HOST = "http://v.rbotv.cn"
TIAN_SALT = "7gp0bnd2sr85ydii2j32pcypscoc4w6c7g5spl"
_here = os.path.abspath(os.path.dirname(__file__))
ROOT = os.environ.get("POOL_ROOT") or (os.path.abspath(os.path.join(_here, "..")) if os.path.basename(_here) == "tools" else _here)
POOL = os.path.join(ROOT, "pool")
NTFY = "https://ntfy.sh/dytv-q-8f3a2c"


def norm(s):
    return "".join(ch for ch in (s or "").lower() if ch.isalnum() or "\u4e00" <= ch <= "\u9fff")


def key(name):
    return hashlib.md5(norm(name).encode("utf-8")).hexdigest()[:12]


def b64(s):
    return base64.urlsafe_b64encode(s.encode("utf-8")).decode().rstrip("=")


def http(url, data=None, headers=None, timeout=9, method=None):
    h = {"User-Agent": UA}
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            if raw[:2] == b"\x1f\x8b":
                import gzip
                raw = gzip.decompress(raw)
            return raw.decode("utf-8", "ignore")
    except Exception:
        return None


def md5hex(s):
    return hashlib.md5(s.encode("utf-8")).hexdigest()


def tian_post(path, params):
    ts = str(int(time.time()))
    body = (params + "&timestamp=" + ts + "&sign=" + md5hex(TIAN_SALT + ts)).encode()
    txt = http(TIAN_HOST + path, data=body, headers={"Connection": "close"}, timeout=9)
    if not txt:
        return None
    try:
        j = json.loads(txt)
        return j.get("data") if isinstance(j.get("data"), dict) else j
    except Exception:
        return None


def search_station(base, kw):
    q = base + "?ac=videolist&wd=" + urllib.parse.quote(kw)
    txt = http(q, timeout=9)
    if not txt:
        return []
    try:
        return json.loads(txt).get("list") or []
    except Exception:
        return []


def detail_station(base, ids):
    txt = http(base + "?ac=detail&ids=" + ids, timeout=12)
    if not txt:
        return []
    try:
        return json.loads(txt).get("list") or []
    except Exception:
        return []


def fetch_range(url, nbytes=4096, timeout=2.0):
    txt = http(url, headers={"Range": "bytes=0-%d" % (nbytes - 1)}, timeout=timeout)
    return txt


def resolve(base, rel):
    return urllib.parse.urljoin(base, rel)


def probe(url):
    """1=可播 0=死 -1=非直链"""
    if not url or "://" not in url:
        return 0
    if "m3u8" not in url.lower():
        return -1
    txt = fetch_range(url)
    if not txt or "#EXTM3U" not in txt:
        return 0
    seg = None
    for line in txt.splitlines():
        t = line.strip()
        if t and not t.startswith("#"):
            seg = resolve(url, t)
            break
    if not seg:
        return 0
    if "m3u8" in seg.lower():
        t2 = fetch_range(seg)
        if not t2 or "#EXTM3U" not in t2:
            return 0
        s2 = None
        for line in t2.splitlines():
            t = line.strip()
            if t and not t.startswith("#"):
                s2 = resolve(seg, t)
                break
        if not s2:
            return 0
        seg = s2
    body = http(seg, headers={"Range": "bytes=0-1023"}, timeout=1.6)
    return 1 if body is not None else 0


def fp(url):
    p = urllib.parse.urlsplit(url)
    d = p.path.rsplit("/", 1)[0] if "/" in p.path else ""
    return p.netloc + d


def collect(name, st_rows):
    """把各站返回合成线路：[(host, first_url, eps_str)]"""
    lines, exact, seen_fp = [], set(), {}
    for base, rows in st_rows.items():
        host = urllib.parse.urlsplit(base).netloc
        for r in rows:
            nm = r.get("vod_name") or ""
            nn = norm(nm)
            if nn != name and not (nn.startswith(name) or name.startswith(nn) or name in nn):
                continue
            froms = (r.get("vod_play_from") or "").split("$$$")
            urls = (r.get("vod_play_url") or "").split("$$$")
            for gi, grp in enumerate(urls):
                eps = []
                first = None
                for ep in grp.split("#"):
                    if "$" in ep:
                        lab, u = ep.split("$", 1)
                    else:
                        lab, u = "第%d集" % (len(eps) + 1), ep
                    u = u.strip()
                    if "://" not in u:
                        continue
                    eps.append((lab, u))
                    if first is None:
                        first = u
                if not eps or not first or first in exact:
                    continue
                exact.add(first)
                k = fp(first)
                if k in seen_fp:
                    o = seen_fp[k]
                    if host not in o[0]:
                        o[0] = o[0] + "+" + host
                    continue
                seen_fp[k] = [host, first, eps]
    for k, v in seen_fp.items():
        lines.append(v)
    return lines


def build_one(name, verbose=True):
    name_n = norm(name)
    st_rows = {}
    # 1) 30 站搜索 + 详情
    with ThreadPoolExecutor(max_workers=24) as ex:
        futs = {ex.submit(search_station, b, name_n): b for b in STATIONS}
        raw = {}
        for f in as_completed(futs):
            b = futs[f]
            try:
                rows = f.result()
            except Exception:
                rows = []
            if rows:
                raw[b] = rows
    if raw:
        with ThreadPoolExecutor(max_workers=24) as ex:
            futs = {}
            for b, rows in raw.items():
                ids = ",".join([str(r.get("vod_id")) for r in rows if str(r.get("vod_id", "")).strip()][:40])
                if ids:
                    futs[ex.submit(detail_station, b, ids)] = b
            for f in as_completed(futs):
                b = futs[f]
                try:
                    st_rows[b] = f.result()
                except Exception:
                    pass
    # 2) 热播站
    try:
        d = tian_post("/v3/home/search", "keyword=" + urllib.parse.quote(name_n) + "&limit=24&page=1")
        for it in (d or {}).get("list") or []:
            vid = str(it.get("vod_id") or "")
            if not vid:
                continue
            dd = tian_post("/v3/home/vod_details", "vod_id=" + urllib.parse.quote(vid)) or {}
            pl = dd.get("vod_play_list") or []
            row = {"vod_name": dd.get("vod_name") or it.get("vod_name"), "vod_id": vid,
                   "vod_pic": dd.get("vod_pic") or it.get("vod_pic") or "",
                   "vod_play_from": "$$$".join([l.get("name") or "线路" for l in pl]),
                   "vod_play_url": "$$$".join(["#".join(["%s$%s" % (u.get("name") or "第%d集" % (i + 1), u.get("url"))
                                                          for i, u in enumerate([x for x in (l.get("urls") or []) if str(x.get("url", "")).startswith("http")])])
                                               for l in pl])}
            if row["vod_play_url"]:
                st_rows[TIAN_HOST] = [row]
    except Exception:
        pass

    lines = collect(name_n, st_rows)
    if not lines:
        return None
    # 3) 探活
    verdict = {}
    with ThreadPoolExecutor(max_workers=24) as ex:
        futs = {ex.submit(probe, l[1]): l[1] for l in lines}
        for f in as_completed(futs):
            u = futs[f]
            try:
                verdict[u] = f.result()
            except Exception:
                verdict[u] = 0
    good = [l for l in lines if verdict.get(l[1]) == 1]
    if not good:
        return None
    good.sort(key=lambda l: -len(l[2]))
    out = ["T|" + name, "W|" + str(int(time.time()))]
    pic = ""
    for rows in st_rows.values():
        for r in rows:
            if r.get("vod_pic"):
                pic = r["vod_pic"]
                break
        if pic:
            break
    if pic:
        out.append("P|" + pic)
    for host, first, eps in good:
        body = "#".join(["%s$%s" % (lab, b64(name_n + "\x01" + str(i + 1) + "\x01" + u)) for i, (lab, u) in enumerate(eps)])
        out.append("%s|1|%s" % (host, body))
    if verbose:
        print("  [%s] 线路 %d 条（探活通过）" % (name, len(good)))
    return "\n".join(out) + "\n"


def save(name, text):
    os.makedirs(POOL, exist_ok=True)
    p = os.path.join(POOL, key(name) + ".txt")
    if text is None:
        return False
    old = None
    if os.path.exists(p):
        old = open(p, encoding="utf-8").read()
    if old == text:
        return False
    open(p, "w", encoding="utf-8").write(text)
    return True


def ntfy_names(minutes=60):
    txt = http(NTFY + "/json?poll=1&since=%dm" % minutes, timeout=12)
    names = []
    for line in (txt or "").splitlines():
        try:
            j = json.loads(line)
        except Exception:
            continue
        msg = (j.get("message") or "").strip()
        if not msg:
            continue
        if msg.startswith("POOL\t"):
            names.append(msg[5:].strip())
        elif msg.startswith("IDX\t"):
            names.append(msg[4:].strip())
    return [n for n in dict.fromkeys(names) if norm(n)]


def scan(page_max=12):
    """扫 30 站列表，把剧名写进队列（只增不删）"""
    qp = os.path.join(POOL, "queue.txt")
    names = set()
    if os.path.exists(qp):
        names = set(x.strip() for x in open(qp, encoding="utf-8") if x.strip())
    with ThreadPoolExecutor(max_workers=16) as ex:
        def one(args):
            base, page = args
            rows = search_station(base + "?ac=videolist&pg=%d" % page if "?" in base else base, "") if False else None
            txt = http(base + "?ac=videolist&pg=" + str(page), timeout=10)
            if not txt:
                return []
            try:
                return json.loads(txt).get("list") or []
            except Exception:
                return []
        tasks = [(b, p) for b in STATIONS for p in range(1, page_max + 1)]
        for f in as_completed([ex.submit(one, t) for t in tasks]):
            try:
                for r in f.result():
                    nm = (r.get("vod_name") or "").strip()
                    if nm:
                        names.add(nm)
            except Exception:
                pass
    os.makedirs(POOL, exist_ok=True)
    open(qp, "w", encoding="utf-8").write("\n".join(sorted(names)) + "\n")
    print("队列共 %d 部" % len(names))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--names", nargs="*", default=[])
    ap.add_argument("--ntfy", action="store_true")
    ap.add_argument("--warm", type=int, default=0)
    ap.add_argument("--scan", action="store_true")
    ap.add_argument("--days", type=int, default=0, help="池文件超过 N 天则重建")
    a = ap.parse_args()
    if a.scan:
        scan()
        return
    names = list(a.names)
    if a.ntfy:
        names += ntfy_names()
    if a.warm:
        qp = os.path.join(POOL, "queue.txt")
        if os.path.exists(qp):
            q = [x.strip() for x in open(qp, encoding="utf-8") if x.strip()]
            names += q[: a.warm]
    if a.days:
        import glob
        cut = time.time() - a.days * 86400
        for p in glob.glob(os.path.join(POOL, "*.txt")):
            if p.endswith("queue.txt"):
                continue
            if os.path.getmtime(p) < cut:
                for line in open(p, encoding="utf-8"):
                    if line.startswith("T|"):
                        names.append(line[2:].strip())
                        break
    names = [n for n in dict.fromkeys(names) if norm(n)]
    print("本次处理 %d 部" % len(names))
    changed = 0
    for n in names:
        try:
            t = build_one(n)
            if save(n, t):
                changed += 1
        except Exception as e:
            print("  失败", n, e)
    print("写入/更新 %d 个池文件" % changed)


if __name__ == "__main__":
    main()
