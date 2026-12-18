"""Declarative paper-source registry and same-origin JSON HTTP driver."""
import json
import re
from datetime import date, datetime, timedelta
from html.parser import HTMLParser
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


DOMAINS = {
    "arxiv": ("arxiv.org", "export.arxiv.org", "www.arxiv.org"),
    "crossref": ("crossref.org", "www.crossref.org", "api.crossref.org"),
    "europepmc": ("europepmc.org", "www.europepmc.org"),
}
BUILTINS = {name: {"driver": name} for name in DOMAINS}
NAME = re.compile(r"[A-Za-z0-9_-]{1,48}")
PATH = re.compile(r"[\w-]+(?:\.[\w-]+)*")
REQUIRED = {"id", "title", "date", "url"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def get_json(url, limit):
    req = Request(url, headers={"Accept": "application/json", "User-Agent": "PaperWatch/1"})
    with build_opener(NoRedirect).open(req, timeout=20) as response:
        body = response.read(limit + 1)
    if len(body) > limit:
        raise ValueError("论文源响应过大")
    return json.loads(body)


def site_origin(url):
    parts = urlsplit(url)
    if (not parts.hostname or parts.username is not None or parts.password is not None
            or parts.scheme not in ("http", "https") or "\\" in url or any(c.isspace() for c in url)):
        raise ValueError("请输入有效的 HTTP(S) 站点 URL")
    port = parts.port
    host = parts.hostname
    if parts.scheme == "http" and host not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("远程论文源需要 HTTPS；本机样例可用 HTTP")
    if ":" in host:
        host = f"[{host}]"
    authority = host if port in (None, {"http": 80, "https": 443}[parts.scheme]) else f"{host}:{port}"
    return f"{parts.scheme}://{authority}"


def prepare(url, manifest=None):
    origin = site_origin(url)
    if manifest is None:
        for name, hosts in DOMAINS.items():
            if origin in ("https://" + host for host in hosts):
                return BUILTINS[name].copy()
        if origin == "https://www.ebi.ac.uk" and urlsplit(url).path.startswith("/europepmc/"):
            return BUILTINS["europepmc"].copy()
        try:
            manifest = get_json(origin + "/.well-known/paperwatch.json", 16384)
        except (HTTPError, URLError, OSError, ValueError) as exc:
            raise ValueError(f"无法读取站点接口说明，请用 --manifest 指定本地 JSON（{exc}）") from exc
    if not isinstance(manifest, dict) or manifest.get("version") != 1 or manifest.get("driver") != "json-http":
        raise ValueError("清单须使用 version=1、driver=json-http")
    endpoint = manifest.get("endpoint", "")
    if not isinstance(endpoint, str) or not endpoint.startswith("/") or endpoint.startswith("//"):
        raise ValueError("endpoint 须为本站的绝对路径")
    address = origin + endpoint
    if site_origin(address) != origin or urlsplit(address).query or urlsplit(address).fragment:
        raise ValueError("endpoint 须为同源路径，查询参数由 query_params 指定")
    params, fields = manifest.get("query_params"), manifest.get("fields")
    if (not isinstance(params, dict) or set(params) != {"topic", "start", "end"}
            or not all(isinstance(v, str) and re.fullmatch(r"[\w.-]+", v) for v in params.values())
            or len(set(params.values())) != 3):
        raise ValueError("query_params 需要三个不同的参数名，对应 topic、start、end")
    if (not isinstance(fields, dict) or not REQUIRED <= fields.keys() <= REQUIRED | {"abstract","doi"}
            or not all(isinstance(v, str) and PATH.fullmatch(v) for v in fields.values())):
        raise ValueError("fields 须映射 id、title、date、url，可选 abstract、doi")
    items = manifest.get("items")
    if not isinstance(items, str) or (items and not PATH.fullmatch(items)):
        raise ValueError("items 须为点分字段路径；根数组用空字符串")
    fmt = manifest.get("date_format", "%Y-%m-%d")
    try:
        example = datetime(2026, 12, 17)
        if datetime.strptime(example.strftime(fmt), fmt).date() != example.date():
            raise ValueError
    except (ValueError, TypeError) as exc:
        raise ValueError("date_format 必须能解析完整年月日") from exc
    return dict(driver="json-http", origin=origin, endpoint=endpoint, items=items,
                fields=fields, query_params=params, date_format=fmt, version=1)


def register(db, name, spec):
    if not NAME.fullmatch(name):
        raise ValueError("论文源名无效")
    row = db.execute("SELECT version,spec FROM sources WHERE name=? ORDER BY version DESC LIMIT 1",
                     (name,)).fetchone()
    if name in BUILTINS and row is None and spec != BUILTINS[name]:
        raise ValueError("该名称已用于内置论文源驱动，请选择其他源名")
    encoded = json.dumps(spec, ensure_ascii=False, sort_keys=True)
    if row and row["spec"] == encoded:
        return f"{name}@{row['version']}"
    version = row["version"] + 1 if row else 1
    with db:
        db.execute("INSERT INTO sources VALUES(?,?,?)", (name, version, encoded))
    return f"{name}@{version}"


def resolve(db, name, version=None):
    row = db.execute("""SELECT version,spec FROM sources WHERE name=? AND (? IS NULL OR version=?)
                        ORDER BY version DESC LIMIT 1""", (name, version, version)).fetchone()
    if not row:
        # Older jobs pinned built-in version 1 before registrations were persisted.
        if version == 1 and name in BUILTINS:
            return 1, BUILTINS[name]
        raise ValueError(f"未注册的论文源或版本：{name}。请先用 source add 注册")
    return row["version"], json.loads(row["spec"])


def at(value, path, default=None):
    for key in path.split(".") if path else ():
        if not isinstance(value, dict) or key not in value:
            return default
        value = value[key]
    return value


def fetch_json(config, day, spec):
    end = date.fromisoformat(day)
    start = end - timedelta(days=config["days"] - 1)
    values = dict(topic=config["topic"], start=start.isoformat(), end=end.isoformat())
    query = urlencode({param: values[key] for key, param in spec["query_params"].items()})
    endpoint = spec["origin"] + spec["endpoint"]
    rows = at(get_json(endpoint + "?" + query, 4*1024*1024), spec["items"])
    if not isinstance(rows, list):
        raise ValueError("items 路径没有指向论文列表")
    papers = []
    for row in rows[:50]:
        p = {key: at(row, path) for key, path in spec["fields"].items()}
        if isinstance(p["id"], int):
            p["id"] = str(p["id"])
        if any(not isinstance(p[key], str) or not p[key].strip() for key in REQUIRED):
            raise ValueError("论文缺少有效的标识、标题、日期或链接")
        published = datetime.strptime(p["date"], spec["date_format"]).date()
        if not start <= published <= end:
            continue
        if p.get("doi") is not None and not isinstance(p["doi"], str):
            raise ValueError("DOI 字段应为文本")
        doi = (p.get("doi") or "").strip().lower().removeprefix("https://doi.org/")
        url = urljoin(endpoint, p["url"])
        if urlsplit(url).scheme not in ("http", "https") or not urlsplit(url).hostname:
            raise ValueError("论文链接需要 HTTP(S) URL")
        abstract = p.get("abstract") or ""
        if not isinstance(abstract, str):
            raise ValueError("摘要字段应为文本")
        papers.append(dict(id=p["id"], title=p["title"], date=published.isoformat(), abstract=abstract,
                           key="doi:" + doi if doi else config["source"] + ":" + p["id"], url=url))
    return papers


class AbstractText(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, text):
        self.parts.append(text)

    def handle_starttag(self, tag, attrs):
        if tag.split(":")[-1] in {"p", "title", "sec", "br", "h4"}:
            self.parts.append(" ")

    def handle_endtag(self, tag):
        self.handle_starttag(tag, ())


def plain_text(markup):
    parser = AbstractText()
    parser.feed(markup or "")
    parser.close()
    return " ".join("".join(parser.parts).split())


def fetch_crossref(topic, start, end):
    query = urlencode({"query.title": topic, "rows": 50,
                       "filter": f"type:journal-article,from-pub-date:{start},until-pub-date:{end}",
                       "select": "DOI,title,published,abstract,URL"})
    response = get_json("https://api.crossref.org/works?" + query, 4 * 1024 * 1024)
    papers = []
    for row in response["message"]["items"]:
        parts = row.get("published", {}).get("date-parts", [[]])[0]
        doi = (row.get("DOI") or "").strip().lower()
        title = plain_text(next(iter(row.get("title") or []), ""))
        if len(parts) != 3 or not doi or not title:
            continue
        published = date(*parts)
        if start <= published <= end:
            papers.append(dict(id=doi, key="doi:" + doi, title=title, date=published.isoformat(),
                               abstract=plain_text(row.get("abstract")), url="https://doi.org/" + doi))
    return papers


def fetch_europepmc(topic, start, end):
    query = urlencode({"query": f'TITLE_ABS:"{topic}" AND FIRST_PDATE:[{start} TO {end}]',
                       "format": "json", "resultType": "core", "pageSize": 50})
    response = get_json("https://www.ebi.ac.uk/europepmc/webservices/rest/search?" + query, 8 * 1024 * 1024)
    papers = []
    for row in response["resultList"]["result"]:
        source, pid = row.get("source"), row.get("id")
        published = row.get("firstPublicationDate") or ""
        title = plain_text(row.get("title"))
        if not (source and pid and title and start.isoformat() <= published <= end.isoformat()):
            continue
        doi = (row.get("doi") or "").strip().lower()
        ref = f"{source}/{pid}"
        papers.append(dict(id=ref, key="doi:" + doi if doi else "europepmc:" + ref, title=title,
                           date=published, abstract=plain_text(row.get("abstractText")),
                           url="https://europepmc.org/article/" + ref))
    return papers
