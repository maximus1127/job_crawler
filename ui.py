#!/usr/bin/env python3
"""
ui - a local web front end for the job crawler.

  python ui.py            then open http://localhost:8765

Everything runs on your machine. It reads deepwatch.db directly, saves your
triage decisions back to it, and launches ccquery.py / deepwatch.py for you so
you never have to remember a flag. Nothing is exposed to the network, and no
data leaves the box unless you switch the AI to Cloud (Claude), which sends
page text to Anthropic.

Stdlib only - no framework, no build step, no npm.
"""
import json, os, re, subprocess, sys, threading, time, webbrowser
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ccquery as cq
import deepwatch as dw

ROOT = os.path.dirname(os.path.abspath(__file__))
PORT = int(os.environ.get("JOBUI_PORT", "8765"))
DB = os.path.join(ROOT, "deepwatch.db")
PROFILE = os.path.join(ROOT, "profile.json")
BLOCKLIST = os.path.join(ROOT, "blocklist.json")
# Which AI reads pages, and the Anthropic API key if cloud is used. Gitignored:
# it holds a credential. The key never goes back to the browser in full.
SETTINGS = os.path.join(ROOT, "settings.json")
CLOUD_MODELS = [
    ("claude-opus-5-5",   "Claude Opus 5.5",   "most accurate"),
    ("claude-sonnet-5-5", "Claude Sonnet 5.5", "balanced"),
    ("claude-haiku-5-5",  "Claude Haiku 5.5",  "cheapest and fastest"),
]
STATUSES = ("new", "interesting", "applied", "dismissed", "broken")

# Phrases that mean the page exists but isn't a real careers page - expired
# domains, holding pages, registrar parking. A 200 from one of these is worse
# than a 404, because nothing upstream flags it.
PARKED = [
    "domain is for sale", "buy this domain", "this domain may be for sale",
    "domain for sale", "parked domain", "under construction", "coming soon",
    "site not found", "account suspended", "default web page",
    "future home of", "godaddy", "sedo.com", "hugedomains", "namecheap parking",
    "the page you are looking for", "website is temporarily unavailable",
]


# --------------------------------------------------------------- job runner
class Runner:
    """One child process at a time, with its output kept for the UI to tail."""

    def __init__(self):
        self.proc = None
        self.lines = deque(maxlen=800)
        self.label = ""
        self.started = None
        self.lock = threading.Lock()

    @property
    def running(self):
        return self.proc is not None and self.proc.poll() is None

    def start(self, label, argv, env=None):
        """`env` is for secrets: they go to the child through its environment,
        never argv, because argv is echoed into the log the UI displays."""
        with self.lock:
            if self.running:
                return False, "a job is already running"
            self.lines.clear()
            self.label = label
            self.started = time.time()
            self.lines.append(f"$ {' '.join(argv[1:])}\n")
            try:
                self.proc = subprocess.Popen(
                    argv, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                    errors="replace", bufsize=1,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            except Exception as e:
                return False, f"{type(e).__name__}: {e}"
            threading.Thread(target=self._pump, daemon=True).start()
            return True, "started"

    def _pump(self):
        for line in self.proc.stdout:
            self.lines.append(line)
        self.proc.wait()
        self.lines.append(f"\n[finished, exit code {self.proc.returncode}]\n")

    def stop(self):
        with self.lock:
            if self.running:
                self.proc.terminate()
                return True
            return False

    def state(self):
        return {
            "running": self.running,
            "label": self.label,
            "elapsed": int(time.time() - self.started) if self.started else 0,
            "log": "".join(self.lines),
            "exit": None if self.running or self.proc is None else self.proc.returncode,
        }


RUNNER = Runner()


# --------------------------------------------------------------- data access
def db():
    return dw.open_db(DB)


def read_blocklist():
    if not os.path.exists(BLOCKLIST):
        return {"domains": [], "locations": []}
    with open(BLOCKLIST, encoding="utf-8") as fh:
        b = json.load(fh)
    return {"domains": list(b.get("domains", [])),
            "locations": list(b.get("locations", []))}


def write_blocklist(b):
    clean = lambda xs: sorted({str(x).strip().lower() for x in xs if str(x).strip()})
    out = {"domains": clean(b.get("domains", [])),
           "locations": clean(b.get("locations", []))}
    with open(BLOCKLIST, "w", encoding="utf-8") as fh:
        json.dump(out, fh, indent=2)
    return out


def is_blocked(row, rules):
    return (dw.blocked_domain(row["domain"], rules["domains"])
            or dw.blocked_location(row.get("location"), rules["locations"]))


def postings(status=None, match_only=True, since="", q="", blocked=False):
    con = db()
    sql = ["SELECT p.*, g.careers_url AS page_url, g.gate_terms, g.pages AS pagecount",
           "FROM postings p LEFT JOIN pages g ON g.domain = p.domain WHERE 1=1"]
    args = []
    if match_only:
        sql.append("AND p.matches_profile = 1")
    if status == "new":
        sql.append("AND (p.status IS NULL OR p.status = 'new')")
    elif status in STATUSES:
        sql.append("AND p.status = ?"); args.append(status)
    if since:
        sql.append("AND p.first_seen >= ?"); args.append(since)
    if q:
        sql.append("AND (p.title LIKE ? OR p.domain LIKE ? OR p.match_reason LIKE ?)")
        args += [f"%{q}%"] * 3
    sql.append("ORDER BY p.matches_profile DESC, p.first_seen DESC")
    rows = [dict(r) for r in con.execute(" ".join(sql), args)]
    for r in rows:
        r["status"] = r.get("status") or "new"
        try:
            r["stack"] = json.loads(r.get("stack") or "[]")
        except Exception:
            r["stack"] = []
    con.close()
    # Blocked rows stay in the store - hiding is reversible, deleting isn't.
    rules = dw.load_blocklist(BLOCKLIST)
    if rules["domains"] or rules["locations"]:
        rows = [r for r in rows if is_blocked(r, rules) == blocked]
    elif blocked:
        rows = []
    return rows


def stats():
    con = db()
    one = lambda s, *a: con.execute(s, a).fetchone()[0]
    out = {
        "domains": one("SELECT count(*) FROM pages"),
        "extracted": one("SELECT count(*) FROM pages WHERE llm_at IS NOT NULL"),
        "gated": one("SELECT count(*) FROM pages WHERE gate = 'skip'"),
        "postings": one("SELECT count(*) FROM postings"),
        "matches": one("SELECT count(*) FROM postings WHERE matches_profile = 1"),
        "last_run": one("SELECT max(last_checked) FROM pages") or "",
    }
    # Per-status counts are computed in Python, not SQL, because blocked rows
    # must not be counted - and "blocked" is a suffix/substring rule the query
    # planner can't express. At a few thousand rows this is free.
    rules = dw.load_blocklist(BLOCKLIST)
    rows = [dict(r) for r in con.execute(
        "SELECT domain, location, status FROM postings WHERE matches_profile=1")]
    con.close()
    visible = [r for r in rows if not is_blocked(r, rules)]
    out["blocked"] = len(rows) - len(visible)
    out["matches"] = len(visible)
    out["new"] = sum(1 for r in visible if not r["status"] or r["status"] == "new")
    for s in ("interesting", "applied", "dismissed", "broken"):
        out[s] = sum(1 for r in visible if r["status"] == s)
    return out


def set_status(key, status, note=None):
    con = db()
    con.execute("UPDATE postings SET status=?, status_at=?, note=COALESCE(?, note) "
                "WHERE key=?", (status, dw.now(), note, key))
    con.commit(); con.close()


def gated_pages(limit=500):
    con = db()
    rows = [dict(r) for r in con.execute(
        "SELECT domain, careers_url, gate, gate_terms, last_checked FROM pages "
        "WHERE gate IS NOT NULL ORDER BY gate, domain LIMIT ?", (limit,))]
    con.close()
    return rows


def list_sources():
    """CSV files that look like they came out of ccquery."""
    out = []
    for f in sorted(os.listdir(ROOT)):
        # ccquery writes domains.partNNN.csv chunks next to its output; they're
        # intermediate and only clutter the picker.
        if re.search(r"\.part\d+\.csv$", f, re.I):
            continue
        if f.lower().endswith(".csv"):
            try:
                with open(os.path.join(ROOT, f), encoding="utf-8") as fh:
                    head = fh.readline()
                    n = sum(1 for _ in fh)
                if head.split(",")[0].strip().lower() == "domain":
                    out.append({"file": f, "rows": n})
            except Exception:
                pass
    return out


def check_url(url):
    """Live-test one link. Distinguishes dead (4xx/5xx/timeout) from alive-but-
    worthless (parked, empty, redirected off the careers page)."""
    import urllib.request, urllib.error
    if not url or not url.startswith("http"):
        return {"state": "bad", "detail": "no usable URL recorded"}
    req = urllib.request.Request(url, headers={"User-Agent": dw.UA})
    try:
        with urllib.request.urlopen(req, timeout=12) as r:
            text = dw.strip_html(r.read(300_000).decode("utf-8", "replace"))
            low = text.lower()
            hit = next((p for p in PARKED if p in low[:2500]), None)
            if hit:
                return {"state": "parked", "code": r.status,
                        "detail": f"looks like a holding page ({hit!r})"}
            if len(text) < 200:
                return {"state": "empty", "code": r.status,
                        "detail": f"only {len(text)} chars of text"}
            moved = r.url.rstrip("/") != url.rstrip("/")
            return {"state": "ok", "code": r.status,
                    "detail": (f"redirected to {r.url}" if moved
                               else f"{len(text)} chars of text"),
                    "final": r.url}
    except urllib.error.HTTPError as e:
        return {"state": "dead", "code": e.code, "detail": f"HTTP {e.code} {e.reason}"}
    except Exception as e:
        return {"state": "dead", "code": 0, "detail": type(e).__name__}


def recheck(keys):
    con = db()
    qs = ",".join("?" * len(keys))
    rows = {r["key"]: (r["url"] or r["careers_url"] or "")
            for r in con.execute(
                f"SELECT p.key, p.url, g.careers_url FROM postings p "
                f"LEFT JOIN pages g ON g.domain=p.domain WHERE p.key IN ({qs})",
                keys)}
    con.close()
    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(check_url, u): k for k, u in rows.items()}
        for f in as_completed(futs):
            try:
                out[futs[f]] = f.result()
            except Exception as e:
                out[futs[f]] = {"state": "dead", "detail": type(e).__name__}
    return out


# Measured: the 15-file stride pull returned 26,977 companies, so ~1,800 per
# parquet file. Used only to show an estimate before you commit to a long job.
PER_FILE = 1800
CRAWL_SIZES = [
    (15,  "Quick sample"),
    (50,  "Medium"),
    (120, "Large"),
    (300, "The whole crawl"),
]
_crawls_cache = []


def list_crawls():
    """Live list of Common Crawl releases. Cache only on SUCCESS - caching the
    offline fallback would pin the picker to one stale crawl for the life of
    the process."""
    global _crawls_cache
    if _crawls_cache:
        return _crawls_cache
    try:
        data = json.loads(cq.fetch(cq.COLLINFO))[:14]
        _crawls_cache = [{"id": c["id"], "name": c.get("name", "")} for c in data]
        return _crawls_cache
    except Exception as e:
        return [{"id": "CC-MAIN-2026-25",
                 "name": f"(couldn't reach Common Crawl: {type(e).__name__})"}]


def read_profile():
    path = PROFILE if os.path.exists(PROFILE) else os.path.join(
        ROOT, "profile.example.json")
    with open(path, encoding="utf-8") as fh:
        return {"path": os.path.basename(path), "text": fh.read()}


# --------------------------------------------------------------- AI settings
def read_settings():
    s = {"ai": "local", "cloud_model": dw.DEFAULT_MODEL, "api_key": ""}
    try:
        with open(SETTINGS, encoding="utf-8") as fh:
            s.update(json.load(fh))
    except (OSError, ValueError):
        pass
    if s["ai"] not in ("local", "cloud"):
        s["ai"] = "local"
    if s["cloud_model"] not in {m for m, _, _ in CLOUD_MODELS}:
        s["cloud_model"] = dw.DEFAULT_MODEL
    return s


def write_settings(s):
    with open(SETTINGS, "w", encoding="utf-8") as fh:
        json.dump({k: s[k] for k in ("ai", "cloud_model", "api_key")}, fh, indent=2)
    try:
        os.chmod(SETTINGS, 0o600)           # owner-only where the OS honours it
    except OSError:
        pass


def api_key(s):
    """The key a scan would use: one saved here wins over the environment."""
    if s.get("api_key"):
        return s["api_key"], "saved"
    if os.environ.get("ANTHROPIC_API_KEY"):
        return os.environ["ANTHROPIC_API_KEY"], "environment"
    return "", None


def ai_state():
    import importlib.util
    s = read_settings()
    key, src = api_key(s)
    return {
        "mode": s["ai"], "model": s["cloud_model"],
        "models": [{"id": m, "label": label, "note": note,
                    "price_in": dw.PRICES[m][0], "price_out": dw.PRICES[m][1]}
                   for m, label, note in CLOUD_MODELS],
        "has_key": bool(key), "key_source": src,
        "key_hint": ("…" + key[-4:]) if len(key) > 8 else "",
        "sdk": importlib.util.find_spec("anthropic") is not None,
        "local_model": dw.DEFAULT_OLLAMA_MODEL,
    }


def check_key(key, model):
    """Ask Anthropic whether the key works and can use `model`. Costs nothing:
    the Models API doesn't run inference. Returns (ok, warning-or-error)."""
    import anthropic
    client = anthropic.Anthropic(api_key=key, max_retries=1, timeout=20)
    try:
        client.models.retrieve(model)
        return True, ""
    except anthropic.AuthenticationError:
        return False, ("Anthropic rejected this key. Copy it again from "
                       "platform.claude.com → API keys.")
    except (anthropic.PermissionDeniedError, anthropic.NotFoundError):
        return True, (f"Key saved, but it can't use {model}. Pick another "
                      f"model, or check the key's workspace settings.")
    except anthropic.APIConnectionError:
        return True, "Key saved, but couldn't reach Anthropic to check it."
    except anthropic.APIStatusError as e:
        return True, f"Key saved, but the check failed ({e.status_code})."


def update_ai(b):
    s = read_settings()
    if b.get("mode") in ("local", "cloud"):
        s["ai"] = b["mode"]
    if b.get("model") in {m for m, _, _ in CLOUD_MODELS}:
        s["cloud_model"] = b["model"]
    warning = ""
    if b.get("forget_key"):
        s["api_key"] = ""
    key = str(b.get("api_key") or "").strip()
    if key:
        if not re.fullmatch(r"[A-Za-z0-9_\-]{20,300}", key):
            return 400, {"error": "That doesn't look like an API key. They "
                                  "start with sk-ant- and have no spaces."}
        ok, warning = check_key(key, s["cloud_model"])
        if not ok:
            return 400, {"error": warning}
        s["api_key"] = key
    write_settings(s)
    return 200, dict(ai_state(), warning=warning)


# --------------------------------------------------------------- http
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass                                    # keep the console clean

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    # ---------------------------------------------------------- GET
    def do_GET(self):
        u = urlparse(self.path)
        qs = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            if u.path in ("/", "/index.html"):
                return self._file("index.html", "text/html; charset=utf-8")
            if u.path == "/api/postings":
                return self._send(200, postings(
                    status=qs.get("status"),
                    match_only=qs.get("match", "1") == "1",
                    since=qs.get("since", ""), q=qs.get("q", ""),
                    blocked=qs.get("blocked") == "1"))
            if u.path == "/api/blocklist":
                return self._send(200, read_blocklist())
            if u.path == "/api/stats":
                return self._send(200, stats())
            if u.path == "/api/gated":
                return self._send(200, gated_pages())
            if u.path == "/api/sources":
                return self._send(200, list_sources())
            if u.path == "/api/crawls":
                return self._send(200, {"crawls": list_crawls(),
                                        "sizes": CRAWL_SIZES,
                                        "per_file": PER_FILE})
            if u.path == "/api/profile":
                return self._send(200, read_profile())
            if u.path == "/api/run":
                return self._send(200, RUNNER.state())
            if u.path == "/api/health":
                return self._send(200, health())
            if u.path == "/api/ai":
                return self._send(200, ai_state())
            self._send(404, {"error": "not found"})
        except Exception as e:
            self._send(500, {"error": f"{type(e).__name__}: {e}"})

    # ---------------------------------------------------------- POST
    def _same_origin(self):
        """Only this page may change things. Any website open in the same
        browser can send requests to localhost; demanding a JSON content type
        forces the browser to ask permission first (which this server never
        grants), and the Host check defeats DNS rebinding. That matters now an
        API key lives here: otherwise a hostile page could start a paid scan."""
        host = (self.headers.get("Host") or "").rsplit(":", 1)[0]
        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip()
        return host in ("localhost", "127.0.0.1") and ctype == "application/json"

    def do_POST(self):
        u = urlparse(self.path)
        if not self._same_origin():
            return self._send(403, {"error": "forbidden"})
        try:
            b = self._body()
            if u.path == "/api/ai":
                return self._send(*update_ai(b))
            if u.path == "/api/status":
                if b.get("status") not in STATUSES:
                    return self._send(400, {"error": "bad status"})
                set_status(b["key"], b["status"], b.get("note"))
                return self._send(200, {"ok": True})
            if u.path == "/api/profile":
                json.loads(b["text"])           # reject invalid JSON up front
                with open(PROFILE, "w", encoding="utf-8") as fh:
                    fh.write(b["text"])
                return self._send(200, {"ok": True, "path": "profile.json"})
            if u.path == "/api/blocklist":
                return self._send(200, write_blocklist(b))
            if u.path == "/api/block":
                # one-click "never show me this company again"
                rules = read_blocklist()
                kind = "locations" if b.get("kind") == "location" else "domains"
                val = (b.get("value") or "").strip().lower()
                if not val:
                    return self._send(400, {"error": "nothing to block"})
                rules[kind] = list(rules[kind]) + [val]
                return self._send(200, write_blocklist(rules))
            if u.path == "/api/recheck":
                keys = [k for k in (b.get("keys") or []) if isinstance(k, str)][:60]
                if not keys:
                    return self._send(400, {"error": "no keys"})
                return self._send(200, recheck(keys))
            if u.path == "/api/run":
                ok, msg = self._start(b)
                return self._send(200 if ok else 409, {"ok": ok, "message": msg})
            if u.path == "/api/run/stop":
                return self._send(200, {"ok": RUNNER.stop()})
            self._send(404, {"error": "not found"})
        except json.JSONDecodeError as e:
            self._send(400, {"error": f"invalid JSON: {e}"})
        except Exception as e:
            self._send(500, {"error": f"{type(e).__name__}: {e}"})

    def _start(self, b):
        # -u so the child doesn't block-buffer stdout into the pipe. Without it
        # the live log sits empty for minutes and looks hung.
        py = [sys.executable, "-u"]
        if b.get("job") == "crawl":
            crawl = (b.get("crawl") or "").strip()
            if not crawl:
                return False, "pick a crawl"
            files = max(1, min(int(b.get("files", 15)), 300))
            out = (b.get("out") or "domains.csv").strip()
            if not re.fullmatch(r"[A-Za-z0-9._-]+\.csv", out):
                return False, "output name must be a plain .csv filename"
            # Stride so a partial selection samples the WHOLE crawl. The index
            # is key-ordered, so the first N files are one alphabetical sliver:
            # taking files 0..14 gave us 2,350 companies of which every .com
            # began with "go".
            argv = py + ["ccquery.py", "--crawl", crawl, "-o", out,
                         "--limit-files", str(files),
                         "--stride", str(max(1, 300 // files)),
                         "--chunk-size", "5"]
            return RUNNER.start(f"company list: {crawl}, {files} files", argv)

        src = b.get("source") or "sample.csv"
        if not os.path.exists(os.path.join(ROOT, src)):
            return False, f"{src} not found"
        argv = py + ["deepwatch.py", "run", src, "--db", "deepwatch.db",
                     "-o", "hits.jsonl", "--gate", b.get("gate", "tech")]
        # Default is to resume - skip whatever was checked in the last week.
        # "0" is the escape hatch for "I widened my profile", since a skipped
        # page is never re-read against the new one; "never" goes straight to
        # companies the store has never seen. Whitelisted, not passed through:
        # this ends up in an argv.
        again = str(b.get("recheck_after") or "").strip().lower()
        if again in ("0", "never"):
            argv += ["--recheck-after", again]
        if os.path.exists(PROFILE):
            argv += ["--profile", "profile.json"]
        env = None
        if b.get("tier_d", True):
            # The backend comes from saved settings, not the request, so what
            # runs is always what the AI panel shows.
            s = read_settings()
            if s["ai"] == "cloud":
                key, _ = api_key(s)
                if not key:
                    return False, ("Cloud AI is selected but there's no API key. "
                                   "Paste one in the AI panel above, or switch "
                                   "to Local.")
                argv += ["--tier-d", "--backend", "claude",
                         "--model", s["cloud_model"]]
                env = dict(os.environ, ANTHROPIC_API_KEY=key)
            else:
                argv += ["--tier-d", "--backend", "ollama"]
            if b.get("max_llm_calls"):
                argv += ["--max-llm-calls", str(int(b["max_llm_calls"]))]
        if b.get("max_pages"):
            argv += ["--max-pages", str(int(b["max_pages"]))]
        if b.get("workers"):
            argv += ["-w", str(int(b["workers"]))]
        return RUNNER.start(f"scan {src}", argv, env)

    def _file(self, name, ctype):
        path = os.path.join(ROOT, name)
        if not os.path.exists(path):
            return self._send(404, "missing " + name, "text/plain")
        with open(path, "rb") as fh:
            self._send(200, fh.read(), ctype)


def health():
    """Everything a fresh machine could be missing, in one place. Checked up
    front so a missing dependency shows as a sentence, not a traceback buried
    in the run log twenty minutes later."""
    import importlib.util
    import urllib.request
    out = {
        "python": sys.version.split()[0],
        "duckdb": importlib.util.find_spec("duckdb") is not None,
        "anthropic": importlib.util.find_spec("anthropic") is not None,
        "profile": os.path.exists(PROFILE),
        "db": os.path.exists(DB),
        "lists": [s["file"] for s in list_sources()],
        "model": dw.DEFAULT_OLLAMA_MODEL,
    }
    try:
        with urllib.request.urlopen("http://localhost:11434/api/tags", timeout=3) as r:
            models = [m["name"] for m in json.loads(r.read()).get("models", [])]
        out["ollama"], out["models"] = True, models
        out["model_ok"] = dw.DEFAULT_OLLAMA_MODEL in models
    except Exception:
        out["ollama"], out["models"], out["model_ok"] = False, [], False

    out["ai"] = ai = ai_state()
    problems = []
    if ai["mode"] == "cloud":
        # Ollama is irrelevant here - the whole point of cloud mode is a
        # machine that can't run it.
        if not ai["sdk"]:
            problems.append({"what": "the anthropic package isn't installed",
                             "why": "Cloud AI needs it to talk to Claude.",
                             "fix": "python -m pip install anthropic"})
        elif not ai["has_key"]:
            problems.append({"what": "Cloud AI has no API key",
                             "why": "Claude reads the pages, and needs your key "
                                    "to do it.",
                             "fix": "Run a scan tab → paste your key"})
    elif not out["ollama"]:
        problems.append({"what": "Ollama isn't running",
                         "why": "The local AI needs it. Or switch to Cloud AI "
                                "on the Run a scan tab.",
                         "fix": "Install from ollama.com, then run:  ollama serve"})
    elif not out["model_ok"]:
        problems.append({"what": f"the {out['model']} model isn't downloaded",
                         "why": "This is the model that reads careers pages. Or "
                                "switch to Cloud AI on the Run a scan tab.",
                         "fix": f"ollama pull {out['model']}"})
    if not out["duckdb"]:
        problems.append({"what": "the duckdb package isn't installed",
                         "why": "Only needed to build company lists from Common "
                                "Crawl. Scanning an existing list works without it.",
                         "fix": "python -m pip install duckdb"})
    if not out["profile"]:
        problems.append({"what": "you haven't made a profile yet",
                         "why": "Without it the tool doesn't know what job you want.",
                         "fix": "Open the 'What I want' tab and save one."})
    elif not out["lists"]:
        problems.append({"what": "there are no company lists yet",
                         "why": "Nothing to scan.",
                         "fix": "Run a scan tab -> Find more companies."})
    out["problems"] = problems
    out["ready"] = not problems
    return out


def main():
    if not os.path.exists(DB):
        db().close()                            # create an empty store up front
    url = f"http://localhost:{PORT}/"
    print(f"job crawler UI  ->  {url}")
    print("   ctrl-c to stop")
    try:
        webbrowser.open(url)
    except Exception:
        pass
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
