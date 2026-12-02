#!/usr/bin/env python3
"""
deepwatch - pull job postings off careers pages that aren't on any ATS.

This is the tier atswatch.py can't reach: WordPress careers pages, hand-rolled
listings, anything with no public JSON board behind it. Four extraction tiers,
tried cheapest-first, stopping at the first that yields postings:

  A  WP REST API      one GET, clean JSON       ~free
  B  JobPosting JSON-LD in page HTML            ~free
  C  sitemap jobs section (+lastmod for diffs)  ~free
  D  raw text -> hand to an LLM                 costs money, use last

Input is ccquery.py's CSV (domain,careers_url,pages) or a plain one-per-line
domain list - autodetected. Feed it the CSV: the careers_url column is the page
ccquery already located, and using it beats re-guessing the path.

Tier D costs money, so runs are stateful. Every page is fingerprinted by its
extracted text into an SQLite store; on the next run an unchanged page skips the
LLM entirely. That is what makes tier D affordable across a big domain list, and
it is also what lets the tool answer the only question that matters for a job
hunt: what is NEW since last time.

  python deepwatch.py probe example.com               # single domain, verbose
  python deepwatch.py probe example.com --careers-url https://example.com/join-us
  python deepwatch.py run domains.csv -o hits.jsonl   # free tiers only
  python deepwatch.py run domains.csv --max-pages 20  # drop aggregators
  python deepwatch.py run domains.csv --tier-d --max-llm-calls 200
  python deepwatch.py report --since 2026-08-01       # what turned up lately

Tier D runs locally through ollama by default - free, no API key, but seconds
per page rather than milliseconds. --backend claude swaps in the API when you
want a sweep finished today and are willing to pay for it. Either way it needs
a --profile JSON of {stack, roles, notes} describing what you want shown.

Be a good citizen: this honours robots.txt, rate-limits per host, and sends an
honest UA. Turning any of that off will get you blocked and deserves to.
"""
import csv, json, os, re, sqlite3, sys, threading, time, argparse, hashlib
import urllib.request, urllib.error, urllib.parse, urllib.robotparser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

UA = "deepwatch/1.0 (personal job search; +contact: you@example.com)"
HDRS = {"User-Agent": UA, "Accept": "*/*"}
TIMEOUT = 15
PER_HOST_DELAY = 1.0
MAX_PAGE_CHARS = 8000        # careers-page text handed to tier D

# WHAT YOU ARE LOOKING FOR DOES NOT LIVE HERE. It lives in profile.json, which
# you write once - through the "What I want" tab in the UI, or by copying
# profile.example.json. Nothing in this file assumes any particular industry.
#
#   keywords    specific skills/tools/certifications. One hit is a strong signal.
#   roles       job titles you would actually take.
#   vocabulary  broad words from your field. Two hits opens the page filter.
#               Falls back to roles + keywords if you leave it out.
#   notes       free text read by the model - say what to REJECT.
#
# Deliberately empty: a populated default would silently run somebody else's job
# search on your machine, and you would have no way to tell.
PROFILE_FILE = "profile.json"
DEFAULT_PROFILE = {"keywords": [], "roles": [], "vocabulary": [], "notes": ""}

# $ per million tokens: (input, output, cache read). Cache writes bill at 1.25x
# input. Used only for the spend estimate printed after a run (and the UI's
# up-front guess), so a stale row costs accuracy, not money.
PRICES = {
    "claude-opus-5-5":   (4.00, 20.00, 0.20),
    "claude-sonnet-5-5": (2.00, 10.00, 0.10),
    "claude-haiku-5-5":  (0.10,  0.50, 0.01),
    "claude-opus-5":     (5.00, 25.00, 0.50),
    "claude-sonnet-5":   (2.00, 10.00, 0.20),
    "claude-haiku-4-5":  (1.00,  5.00, 0.10),
}
DEFAULT_MODEL = "claude-opus-5-5"
# Models that accept server-side refusal fallbacks: if a safety classifier
# declines a page, the API re-runs it on a fallback model inside the same call
# instead of returning nothing. Haiku has no server-side fallback.
FALLBACK_MODELS = {"claude-opus-5-5", "claude-sonnet-5-5"}
DEFAULT_OLLAMA_MODEL = "gemma4:e4b"
OLLAMA_URL = "http://localhost:11434/api/chat"
# A local model is one process on one GPU: firing 16 concurrent requests at it
# just builds a queue. Page fetching stays at -w; only LLM calls are gated.
LLM_CONCURRENCY = {"ollama": 2, "claude": 8}

# Tier A: every WP jobs plugin registers a public post type. Order matters -
# most common first, bail on first hit.
WP_PATHS = [
    "/wp-json/wp/v2/job-listings?per_page=100",     # WP Job Manager (current)
    "/wp-json/wp/v2/job_listing?per_page=100",      # WP Job Manager (legacy CPT)
    "/wp-json/wpjm_public/v1/jobs",                 # wpjm public API plugin
    "/wp-json/wp/v2/jobs?per_page=100",             # Simple Job Board & friends
    "/wp-json/wp/v2/careers?per_page=100",
    "/wp-json/wp/v2/vacancies?per_page=100",
    "/wp-json/wp/v2/positions?per_page=100",
]
# If none hit, ask WP what post types it actually has - one request, then retry.
WP_TYPES = "/wp-json/wp/v2/types"

CAREERS_PATHS = ["/careers", "/careers/", "/jobs", "/jobs/", "/join-us",
                 "/work-with-us", "/open-positions", "/employment", "/vacancies"]

SITEMAP_PATHS = ["/sitemap_index.xml", "/sitemap.xml", "/wp-sitemap.xml"]

# urlopen's timeout is per socket operation, not a deadline: a host that
# answers slowly enough - a WAF stalling an unknown client, say - takes ~29s to
# return a 404 on a 15s TIMEOUT, and probe() makes up to a dozen requests. One
# domain could hold a worker for minutes, and with 16 workers on a list where
# such hosts are common the whole scan drops to a crawl with nothing to show for
# it. So each domain gets a total budget, tracked per thread and enforced inside
# get(): fetches shrink to whatever is left, and once it is gone they fail fast
# and the remaining tiers are skipped rather than tried.
PROBE_BUDGET = 60            # seconds of fetching per domain
TIER_A_SHARE = 0.25          # ...of which the WordPress long shot may spend

_budget = threading.local()


def budget_left(default=None):
    end = getattr(_budget, "end", None)
    return default if end is None else end - time.time()


_last_hit = {}
# host -> RobotFileParser, or False when robots.txt was absent/unreachable.
# Shared across worker threads; a duplicate fetch on a race is harmless.
_robots = {}


def get(url, raw=True, timeout=TIMEOUT):
    left = budget_left()
    if left is not None:
        if left <= 0:
            raise TimeoutError(f"probe budget spent before {url}")
        timeout = min(timeout, left)
    host = urllib.parse.urlparse(url).netloc
    wait = PER_HOST_DELAY - (time.time() - _last_hit.get(host, 0))
    if wait > 0:
        time.sleep(wait)
    _last_hit[host] = time.time()
    req = urllib.request.Request(url, headers=HDRS)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read(3_000_000).decode("utf-8", "replace")
    return body if raw else json.loads(body)


def allowed(url):
    """robots.txt check for a full URL, cached per host.

    Previously this built a fresh parser and refetched robots.txt on every
    candidate path - up to 9 fetches of the same file per domain, none of them
    going through get(), so PER_HOST_DELAY never applied to them.
    """
    parts = urllib.parse.urlparse(url)
    host = parts.netloc
    rp = _robots.get(host)
    if rp is None:
        rp = urllib.robotparser.RobotFileParser()
        rp.set_url(f"{parts.scheme or 'https'}://{host}/robots.txt")
        try:
            # Deliberately not rp.read(): that calls urlopen with no timeout at
            # all, so a host which accepts the connection and then never answers
            # parks the worker thread for good. Enough of those over a long list
            # and every worker is blocked - the run stays alive, prints nothing
            # further, and never finishes.
            rq = urllib.request.Request(rp.url, headers=HDRS)
            with urllib.request.urlopen(
                    rq, timeout=max(1, min(TIMEOUT, budget_left(TIMEOUT)))) as r:
                rp.parse(r.read(500_000).decode("utf-8", "replace").splitlines())
        except urllib.error.HTTPError as e:
            # 401/403 on robots.txt means "no crawlers", which is the same
            # conclusion rp.read() draws. Any other status: no rules to obey.
            if e.code in (401, 403):
                rp.disallow_all = True
            else:
                rp = False
        except Exception:
            rp = False        # absent / unreachable -> proceed
        _robots[host] = rp
    if rp is False:
        return True
    try:
        return rp.can_fetch(UA, url)
    except Exception:
        return True


def recheck_window(v):
    """--recheck-after: days, or 'never' for "anything the store has already
    seen stays put". The second is what you want mid-list: it goes straight to
    companies you have never checked instead of refreshing old ones first."""
    if str(v).strip().lower() == "never":
        return float("inf")
    days = float(v)
    if days < 0:
        raise argparse.ArgumentTypeError("days cannot be negative")
    return days


def norm_domain(d):
    """The form the DB stores: lowercase, no scheme, no trailing slash. probe()
    and the resume filter have to agree on this, or a restart matches nothing
    and walks the whole list again."""
    d = (d or "").strip().lower()
    return d.replace("https://", "").replace("http://", "").strip("/")


def load_targets(path):
    """Read ccquery.py's CSV (domain,careers_url,pages) or a plain one-per-line
    domain list. Returns dicts so careers_url survives into probe().

    Carrying careers_url through is the point: ccquery already located the
    exact page. Re-deriving it from CAREERS_PATHS below misses ~35% of them,
    because ccquery searches 15 path prefixes and this file lists 9.
    """
    with open(path, encoding="utf-8", newline="") as fh:
        head = fh.readline()
        fh.seek(0)
        if "," in head and head.split(",")[0].strip().lower() == "domain":
            targets = []
            for r in csv.DictReader(fh):
                d = (r.get("domain") or "").strip()
                if not d:
                    continue
                try:
                    pages = int(r.get("pages") or 0) or None
                except ValueError:
                    pages = None
                targets.append({"domain": d,
                                "careers_url": (r.get("careers_url") or "").strip(),
                                "pages": pages})
            return targets
        return [{"domain": ln.strip(), "careers_url": "", "pages": None}
                for ln in fh if ln.strip() and not ln.startswith("#")]


# Set once by main() so probe(), which has no opts, can still filter against the
# user's profile rather than the module defaults.
ACTIVE_PROFILE = None


def relevant(text, profile=None):
    """Cheap keyword filter for tier A/B postings that carry body text.

    With nothing configured this keeps everything rather than dropping
    everything - showing you too much is recoverable, silently discarding real
    postings because no profile was loaded is not.
    """
    p = profile or ACTIVE_PROFILE or DEFAULT_PROFILE
    if not p["keywords"] and not p["roles"]:
        return True
    t = text.lower()
    hits_kw = any(k.lower() in t for k in p["keywords"]) if p["keywords"] else True
    hits_role = any(r.lower() in t for r in p["roles"]) if p["roles"] else True
    return hits_kw and hits_role


def strip_html(h):
    h = re.sub(r"<(script|style|nav|footer|header)[^>]*>.*?</\1>", " ", h,
               flags=re.S | re.I)
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", h)).strip()


# ------------------------------------------------------------------ tier A
def tier_a(domain):
    out = []
    for p in WP_PATHS:
        try:
            data = get(f"https://{domain}{p}", raw=False)
        except Exception:
            continue
        rows = data if isinstance(data, list) else list(data.values()) if isinstance(data, dict) else []
        for r in rows:
            if not isinstance(r, dict):
                continue
            title = (r.get("title") or {}).get("rendered") if isinstance(r.get("title"), dict) else r.get("title") or r.get("post_title") or ""
            body = (r.get("content") or {}).get("rendered") if isinstance(r.get("content"), dict) else r.get("content") or ""
            link = r.get("link") or r.get("permalink") or ""
            if title:
                out.append({"title": strip_html(str(title)), "url": link,
                            "text": strip_html(str(body))[:4000], "tier": "A"})
        if out:
            return out
    # nothing matched a known path - ask what post types exist
    try:
        types = get(f"https://{domain}{WP_TYPES}", raw=False)
        cands = [k for k in types
                 if re.search(r"job|career|vacan|position|opening", k, re.I)]
        for k in cands:
            rest = types[k].get("rest_base", k)
            try:
                data = get(f"https://{domain}/wp-json/wp/v2/{rest}?per_page=100", raw=False)
            except Exception:
                continue
            for r in data if isinstance(data, list) else []:
                title = (r.get("title") or {}).get("rendered", "")
                out.append({"title": strip_html(title), "url": r.get("link", ""),
                            "text": strip_html((r.get("content") or {}).get("rendered", ""))[:4000],
                            "tier": "A*"})
    except Exception:
        pass
    return out


# ------------------------------------------------------------------ tier B
JSONLD = re.compile(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
                    re.S | re.I)


def walk_jsonld(node, acc):
    if isinstance(node, list):
        for n in node:
            walk_jsonld(n, acc)
    elif isinstance(node, dict):
        if node.get("@type") == "JobPosting" or "JobPosting" in str(node.get("@type", "")):
            acc.append(node)
        for v in node.values():
            walk_jsonld(v, acc)


def tier_b(html_cache):
    # Keyed by absolute URL, not path: ccquery routinely finds careers pages on
    # a subdomain (jobs.example.com), which a path-relative key can't express.
    out = []
    for page_url, html in html_cache.items():
        found = []
        for m in JSONLD.finditer(html):
            try:
                walk_jsonld(json.loads(m.group(1)), found)
            except Exception:
                continue
        for j in found:
            out.append({
                "title": j.get("title", ""),
                "url": j.get("url") or page_url,
                "text": strip_html(str(j.get("description", "")))[:4000],
                "posted": j.get("datePosted", ""),
                "employment_type": j.get("employmentType", ""),
                "tier": "B"})
    return out


# ------------------------------------------------------------------ tier C
def tier_c(domain):
    """Sitemaps give you posting URLs AND lastmod - free change detection."""
    for sp in SITEMAP_PATHS:
        try:
            xml = get(f"https://{domain}{sp}")
        except Exception:
            continue
        subs = re.findall(r"<loc>\s*([^<]+?)\s*</loc>", xml)
        jobmaps = [s for s in subs
                   if re.search(r"job|career|vacan|position", s, re.I)]
        urls = []
        for jm in jobmaps[:3]:
            try:
                sub = get(jm)
            except Exception:
                continue
            for m in re.finditer(r"<url>(.*?)</url>", sub, re.S):
                blk = m.group(1)
                loc = re.search(r"<loc>\s*([^<]+?)\s*</loc>", blk)
                lm = re.search(r"<lastmod>\s*([^<]+?)\s*</lastmod>", blk)
                if loc:
                    urls.append({"title": "", "url": loc.group(1),
                                 "text": "", "lastmod": lm.group(1) if lm else "",
                                 "tier": "C"})
        if urls:
            return urls
    return []


# ------------------------------------------------------------------ state
# The store exists to stop us paying an LLM twice for a page that hasn't
# changed. That is what makes tier D affordable at 100k domains, so the
# fingerprint has to be stable: hash the extracted TEXT, not the raw HTML,
# which churns on every request (CSRF tokens, timestamps, ad slots).
SCHEMA = """
CREATE TABLE IF NOT EXISTS pages (
  domain       TEXT PRIMARY KEY,
  careers_url  TEXT,
  pages        INTEGER,
  fingerprint  TEXT,
  tier         TEXT,
  first_seen   TEXT,
  last_checked TEXT,
  last_changed TEXT,
  llm_at       TEXT,
  llm_model    TEXT
);
CREATE TABLE IF NOT EXISTS postings (
  key             TEXT PRIMARY KEY,
  domain          TEXT NOT NULL,
  title           TEXT,
  url             TEXT,
  location        TEXT,
  employment_type TEXT,
  stack           TEXT,
  matches_profile INTEGER,
  match_reason    TEXT,
  tier            TEXT,
  first_seen      TEXT,
  last_seen       TEXT
);
CREATE INDEX IF NOT EXISTS postings_domain     ON postings(domain);
CREATE INDEX IF NOT EXISTS postings_first_seen ON postings(first_seen);
"""


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def open_db(path):
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    con.executescript(SCHEMA)
    # CREATE TABLE IF NOT EXISTS won't add columns to a store made by an older
    # version, so widen it explicitly. Cheap and idempotent.
    have = {r["name"] for r in con.execute("PRAGMA table_info(pages)")}
    for col in ("gate", "gate_terms"):
        if col not in have:
            con.execute(f"ALTER TABLE pages ADD COLUMN {col} TEXT")
    # Triage state, set from the UI. NULL means "not looked at yet".
    have = {r["name"] for r in con.execute("PRAGMA table_info(postings)")}
    for col in ("status", "status_at", "note"):
        if col not in have:
            con.execute(f"ALTER TABLE postings ADD COLUMN {col} TEXT")
    con.commit()
    return con


def load_state(con):
    """domain -> (fingerprint, llm_at). Read once up front so worker threads can
    decide whether to spend an LLM call without touching the DB."""
    return {r["domain"]: (r["fingerprint"], r["llm_at"])
            for r in con.execute("SELECT domain, fingerprint, llm_at FROM pages")}


def fingerprint(res):
    """What we compare between runs. Page text when we have it, otherwise the
    set of (title, url) the free tiers produced."""
    if res.get("page_text"):
        return hashlib.sha1(res["page_text"].encode("utf-8")).hexdigest()
    if res["postings"]:
        sig = json.dumps(sorted((scalar(p.get("title")), scalar(p.get("url")))
                                for p in res["postings"]))
        return hashlib.sha1(sig.encode("utf-8")).hexdigest()
    return None


def scalar(v):
    """JSON-LD is not a tidy schema. employmentType is a string on one site and
    ["FULL_TIME"] on the next; location is sometimes a nested object. sqlite
    refuses to bind a list, and it did it inside record() on the main thread -
    so one badly-shaped posting killed the entire run, thousands of domains in,
    and everything after it went unscanned. Flatten instead."""
    if v is None:
        return ""
    if isinstance(v, str):
        return v
    if isinstance(v, (list, tuple, set)):
        return ", ".join(x for x in (scalar(i) for i in v) if x)
    if isinstance(v, dict):
        for k in ("name", "title", "value", "@value"):
            if k in v:
                return scalar(v[k])
        return json.dumps(v, ensure_ascii=False)[:200]
    return str(v)


def posting_key(domain, p):
    raw = f"{domain}|{scalar(p.get('title'))}|{scalar(p.get('url'))}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()


def record(con, res):
    """Persist one probe result. Returns the postings not seen before."""
    ts, dom = now(), res["domain"]
    fp = res.get("fingerprint")
    prev = con.execute("SELECT fingerprint, first_seen FROM pages WHERE domain=?",
                       (dom,)).fetchone()
    first_seen = prev["first_seen"] if prev else ts
    changed = ts if (not prev or prev["fingerprint"] != fp) else None
    con.execute("""
        INSERT INTO pages (domain, careers_url, pages, fingerprint, tier,
                           first_seen, last_checked, last_changed, llm_at,
                           llm_model, gate, gate_terms)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(domain) DO UPDATE SET
          careers_url=excluded.careers_url, pages=excluded.pages,
          fingerprint=excluded.fingerprint, tier=excluded.tier,
          last_checked=excluded.last_checked,
          last_changed=COALESCE(excluded.last_changed, pages.last_changed),
          llm_at=COALESCE(excluded.llm_at, pages.llm_at),
          llm_model=COALESCE(excluded.llm_model, pages.llm_model),
          gate=COALESCE(excluded.gate, pages.gate),
          gate_terms=COALESCE(excluded.gate_terms, pages.gate_terms)
    """, (dom, res.get("careers_url"), res.get("pages"), fp,
          res.get("tier"), first_seen, ts, changed,
          res.get("llm_at"), res.get("llm_model"),
          res.get("gate"), ",".join(res.get("gate_terms") or []) or None))

    fresh = []
    for p in res["postings"]:
        key = posting_key(dom, p)
        seen = con.execute("SELECT 1 FROM postings WHERE key=?", (key,)).fetchone()
        if seen:
            con.execute("UPDATE postings SET last_seen=? WHERE key=?", (ts, key))
            continue
        con.execute("""INSERT INTO postings (key, domain, title, url, location,
                       employment_type, stack, matches_profile, match_reason,
                       tier, first_seen, last_seen)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (key, dom, scalar(p.get("title")), scalar(p.get("url")),
                     scalar(p.get("location")),
                     scalar(p.get("employment_type")),
                     json.dumps(p.get("stack", [])),
                     1 if p.get("matches_profile") else 0,
                     scalar(p.get("match_reason")), scalar(p.get("tier")),
                     ts, ts))
        fresh.append(dict(p, domain=dom))
    con.commit()
    return fresh


# ------------------------------------------------------------------ tier D
LLM_SYSTEM = """\
You extract job postings from the text of a company careers page.

The text is machine-extracted from HTML, so it is noisy: navigation, cookie
banners, and footers are mixed in with the real content. Ignore them.

Return one entry per distinct open role the page actually advertises.
- If the page only invites speculative applications ("we're always hiring",
  "send us your CV") without naming a role, return no postings.
- Never invent a role that is not on the page. An empty list is a correct and
  useful answer; a plausible guess is not.
- Do not return the company's products, services, or team-member bios.

For each posting, judge whether it fits the candidate profile below and say why
in one short sentence. Be strict: it fits only if the page gives positive
evidence, not merely the absence of a contradiction. Leave a field as an empty
string, or stack as an empty list, when the page does not say.

Candidate profile
-----------------
"""

EXTRACT_SCHEMA = {
    "type": "object",
    "properties": {
        "postings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "title":           {"type": "string"},
                    "location":        {"type": "string"},
                    "employment_type": {"type": "string"},
                    "stack": {"type": "array", "items": {"type": "string"}},
                    "matches_profile": {"type": "boolean"},
                    "match_reason":    {"type": "string"},
                },
                "required": ["title", "location", "employment_type", "stack",
                             "matches_profile", "match_reason"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["postings"],
    "additionalProperties": False,
}


# ------------------------------------------------------------------ the gate
# Inference is the expensive step, so decide BEFORE paying for it whether a page
# could plausibly carry a role you want. Measured on 35 real careers pages from
# sample.csv: zero mentioned any stack term, because a Common Crawl careers-page
# sweep is mostly florists, law offices and golf clubs. Gating there is the
# difference between a month of GPU time and an afternoon.
#
# Terms are matched on word boundaries, NOT as substrings. Substring matching
# looks fine until "it" matches every "it is" on the page and the gate passes
# everything.
#
# There is deliberately no built-in word list here. An earlier version kept a
# software one as a fallback, which meant a nurse or an accountant silently
# gated on 'kubernetes' and got an empty result set with no explanation. The
# vocabulary comes from your profile or it is derived from your own roles and
# keywords - never from a list somebody else wrote.


def term_regex(terms):
    """One alternation over all terms. Lookarounds rather than \\b because terms
    like 'ph.d', 'r.n.' and 'c++' end in punctuation, where \\b misbehaves."""
    parts = sorted({re.escape(t.strip().lower()) for t in terms if t.strip()},
                   key=len, reverse=True)
    if not parts:
        # An empty alternation matches the empty string at every position, which
        # would silently turn the gate into "pass everything". Match nothing.
        return re.compile(r"(?!)")
    return re.compile(r"(?<![a-z0-9])(?:" + "|".join(parts) + r")(?![a-z0-9])")


GATE_ALIASES = {"tech": "field", "stack": "keywords"}


def gate_vocabulary(profile):
    """The broad word list the 'field' gate uses. Explicit if the profile gives
    one, otherwise derived from what the user already told us."""
    if profile.get("vocabulary"):
        return list(profile["vocabulary"]), "profile"
    return list(profile["roles"]) + list(profile["keywords"]), "derived"


def build_gate(profile, mode):
    """text -> (decision, matched terms). Decision is 'pass' or 'skip'."""
    mode = GATE_ALIASES.get(mode, mode)
    key_rx = term_regex(profile["keywords"])
    vocab, _ = gate_vocabulary(profile)
    vocab_rx = term_regex(vocab)

    def gate(text):
        low = text.lower()
        keys = sorted(set(key_rx.findall(low)))
        if mode == "off":
            return "pass", keys
        if keys:                        # names your keywords - always worth a look
            return "pass", keys
        if mode == "keywords":
            return "skip", []
        words = sorted(set(vocab_rx.findall(low)))
        # Two distinct field words, not one: a single incidental "engineer"
        # shows up on plumbing and civil-engineering pages too.
        return ("pass", words) if len(words) >= 2 else ("skip", words)

    return gate


# ------------------------------------------------------------------ blocklist
# Companies you never want to see again. Domain rules are applied BEFORE
# fetching, so blocking a domain saves the fetch and the inference on every
# future run. Location rules can only be applied after extraction (that's when
# the location is known), so they filter what you're shown rather than saving
# any work.
def load_blocklist(path=None):
    p = path or os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "blocklist.json")
    if not os.path.exists(p):
        return {"domains": [], "locations": []}
    try:
        with open(p, encoding="utf-8") as fh:
            b = json.load(fh)
    except Exception as e:
        print(f"  warning: ignoring unreadable {os.path.basename(p)} ({e})",
              file=sys.stderr)
        return {"domains": [], "locations": []}
    clean = lambda xs: [str(x).strip().lower() for x in xs if str(x).strip()]
    return {"domains": clean(b.get("domains", [])),
            "locations": clean(b.get("locations", []))}


def blocked_domain(domain, rules):
    """'acme.com' blocks that host and its subdomains. '.pk' blocks the TLD."""
    d = (domain or "").lower().strip()
    for r in rules:
        if r.startswith("."):
            if d.endswith(r):
                return True
        elif d == r or d.endswith("." + r):
            return True
    return False


def blocked_location(location, rules):
    low = (location or "").lower()
    return any(r in low for r in rules) if low else False


def load_profile(path):
    """Normalises a profile. 'stack' is accepted as an alias for 'keywords' so
    existing profiles keep working - but 'keywords' is the name the docs and UI
    use, because 'stack' means nothing outside software."""
    raw = {}
    if path:
        with open(path, encoding="utf-8") as fh:
            raw = json.load(fh)
        # A real profile must NOT inherit the example's keywords. Otherwise a
        # half-filled file silently runs somebody else's job search.
        base = {"keywords": [], "roles": [], "vocabulary": [], "notes": ""}
    else:
        base = dict(DEFAULT_PROFILE)
    p = {**base, **{k: v for k, v in raw.items() if not k.startswith("_")}}
    if raw.get("stack") and not raw.get("keywords"):
        p["keywords"] = raw["stack"]
    for k in ("keywords", "roles", "vocabulary"):
        p[k] = [str(x).strip() for x in (p.get(k) or []) if str(x).strip()]
    p["notes"] = str(p.get("notes") or "")
    if not p["keywords"] and not p["roles"]:
        sys.exit(
            f"{os.path.basename(path) if path else 'No profile'} has no keywords "
            f"and no roles, so there is nothing to search for.\n"
            f"  Describe the job you want first - either in the 'What I want' tab\n"
            f"  of the UI (python ui.py), or by copying profile.example.json to\n"
            f"  {PROFILE_FILE} and editing it.")
    return p


def resolve_profile(path):
    """--profile if given, else profile.json beside the script. Refuses to run
    without one: there are no built-in keywords to fall back on, by design."""
    if path:
        if not os.path.exists(path):
            sys.exit(f"no such profile: {path}")
        return path
    here = os.path.join(os.path.dirname(os.path.abspath(__file__)), PROFILE_FILE)
    if os.path.exists(here):
        return here
    sys.exit(
        f"{PROFILE_FILE} not found, and there is no built-in default - the tool\n"
        f"  does not ship anybody else's job search.\n"
        f"  Create one in the 'What I want' tab of the UI (python ui.py), or:\n"
        f"      copy profile.example.json {PROFILE_FILE}\n"
        f"  then edit it and run this again.")


def system_prompt(profile):
    """Stable across every domain in a run - that is the point. It sits ahead of
    the page text so one cache_control breakpoint covers it, and every call
    after the first bills the prefix at cache-read rates."""
    return (LLM_SYSTEM
            + f"Skills, tools and specialisms wanted: "
              f"{', '.join(profile['keywords']) or 'not stated'}\n"
            + f"Kinds of role wanted: "
              f"{', '.join(profile['roles']) or 'not stated'}\n"
            + f"Other preferences: {profile['notes'] or 'none stated'}\n")


class Spend:
    """Thread-safe call budget + token tally. The budget is the hard stop; the
    tally is what tells you whether a full run is affordable."""

    def __init__(self, max_calls=None, local=False):
        self.max_calls = max_calls
        self.local = local           # local inference has no per-token price
        self.lock = threading.Lock()
        self.calls = self.cached = self.errors = self.gated = 0
        self.first_error = None
        self.halted = None
        self.tokens = {"input": 0, "output": 0, "cache_read": 0, "cache_write": 0}
        self.seconds = 0.0

    def claim(self):
        with self.lock:
            if self.halted:
                return False
            if self.max_calls is not None and self.calls >= self.max_calls:
                return False
            self.calls += 1
            return True

    def note_error(self, exc):
        """Bad credentials or a revoked key will fail every remaining call, so
        stop rather than grinding through the whole list producing nothing."""
        with self.lock:
            self.errors += 1
            if self.first_error is None:
                self.first_error = f"{type(exc).__name__}: {exc}"[:200]
            if type(exc).__name__ in ("AuthenticationError", "PermissionDeniedError",
                                      "NotFoundError"):
                self.halted = self.first_error

    def add(self, inp=0, out=0, cache_read=0, cache_write=0, secs=0.0):
        with self.lock:
            self.tokens["input"] += inp
            self.tokens["output"] += out
            self.tokens["cache_read"] += cache_read
            self.tokens["cache_write"] += cache_write
            self.seconds += secs

    def estimate(self, model):
        if self.local:
            return 0.0
        inp, out, cread = PRICES.get(model, PRICES[DEFAULT_MODEL])
        t = self.tokens
        return (t["input"] * inp + t["cache_read"] * cread
                + t["cache_write"] * inp * 1.25 + t["output"] * out) / 1e6


def user_turn(text):
    return f"<careers_page>\n{text}\n</careers_page>"


def tier_d_claude(text, opts):
    req = dict(
        model=opts["model"],
        max_tokens=16000,
        system=[{"type": "text", "text": opts["system"],
                 "cache_control": {"type": "ephemeral"}}],
        output_config={"effort": opts["effort"], "format": {
            "type": "json_schema", "schema": EXTRACT_SCHEMA}},
        messages=[{"role": "user", "content": user_turn(text)}],
    )
    if opts["model"] in FALLBACK_MODELS:
        # "default" routes by refusal category, so there's no model list to
        # keep current. Any fallback block in the content is skipped below.
        resp = opts["client"].beta.messages.create(
            betas=["server-side-fallback-2026-07-01"], fallbacks="default", **req)
    else:
        resp = opts["client"].messages.create(**req)
    u = resp.usage
    opts["spend"].add(u.input_tokens or 0, u.output_tokens or 0,
                      u.cache_read_input_tokens or 0,
                      u.cache_creation_input_tokens or 0)
    if resp.stop_reason in ("refusal", "max_tokens"):
        return ""                       # truncated JSON would not parse anyway
    return next((b.text for b in resp.content if b.type == "text"), "")


def tier_d_ollama(text, opts):
    """Local inference. Deliberately does NOT go through get(): that applies
    PER_HOST_DELAY, which would throttle localhost to one call a second."""
    body = json.dumps({
        "model": opts["model"],
        "stream": False,
        "format": EXTRACT_SCHEMA,       # ollama constrains decoding to the schema
        "options": {"temperature": 0, "num_ctx": opts["num_ctx"]},
        "messages": [
            {"role": "system", "content": opts["system"]},
            {"role": "user", "content": user_turn(text)},
        ],
    }).encode("utf-8")
    req = urllib.request.Request(opts["ollama_url"], data=body,
                                 headers={"Content-Type": "application/json"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=opts["llm_timeout"]) as r:
        out = json.loads(r.read().decode("utf-8"))
    opts["spend"].add(out.get("prompt_eval_count", 0), out.get("eval_count", 0),
                      secs=time.time() - t0)
    if out.get("done_reason") == "length":
        return ""                       # hit num_predict; JSON will be truncated
    return out["message"]["content"]


def preflight_ollama(url, model):
    """Server up and model pulled? Both fail per-request otherwise, which on a
    long run means thousands of identical errors instead of one."""
    tags = urllib.parse.urljoin(url, "/api/tags")
    try:
        with urllib.request.urlopen(tags, timeout=10) as r:
            have = [m["name"] for m in json.loads(r.read()).get("models", [])]
    except Exception as e:
        sys.exit(f"can't reach ollama at {url} ({type(e).__name__}).\n"
                 f"  Start it with `ollama serve`, or pass --ollama-url.\n"
                 f"  Use --backend claude to use the API instead.")
    if model not in have:
        sys.exit(f"ollama has no model {model!r}.\n"
                 f"  Installed: {', '.join(have) or '(none)'}\n"
                 f"  Pull it with `ollama pull {model}`, or pass --model.")


BACKENDS = {"claude": tier_d_claude, "ollama": tier_d_ollama}


def tier_d(text, opts):
    """Hand the page text to a model and get back structured postings."""
    body = BACKENDS[opts["backend"]](text, opts)
    if not body.strip():
        return []
    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        # Schema-constrained decoding makes this rare, but a truncated or
        # empty generation still has to fail as "no postings", not a crash.
        return []
    return [{**p, "tier": "D"} for p in data.get("postings", [])
            if isinstance(p, dict) and p.get("title")]


# ------------------------------------------------------------------ driver
def probe(target, verbose=False):
    if isinstance(target, str):                    # bare domain still works
        target = {"domain": target, "careers_url": "", "pages": None}
    domain = norm_domain(target["domain"])
    if not domain:
        return None
    # Tier A is a long shot - most sites are not WordPress with a jobs plugin -
    # so cap it well short of the whole budget. Spending it all there would mean
    # never fetching the careers URL ccquery already found, which is the one
    # request most likely to work.
    _budget.end = time.time() + PROBE_BUDGET * TIER_A_SHARE
    known = (target.get("careers_url") or "").strip()
    res = {"domain": domain, "careers_url": known, "pages": target.get("pages"),
           "postings": [], "page_url": None, "page_text": None, "tier": None}

    hits = tier_a(domain)
    _budget.end = time.time() + PROBE_BUDGET * (1 - TIER_A_SHARE)
    if verbose:
        print(f"  tier A: {len(hits)} rows")

    html_cache = {}
    if not hits:
        # The URL ccquery found first, then the guessed paths as fallback.
        candidates = ([known] if known else []) + \
                     [f"https://{domain}{p}" for p in CAREERS_PATHS]
        for url in candidates:
            if not allowed(url):
                continue
            try:
                html_cache[url] = get(url)
                break
            except Exception:
                continue
        if verbose and known:
            src = "ccquery" if known in html_cache else "fallback/none"
            print(f"  careers page: {src}")
        hits = tier_b(html_cache)
        if verbose:
            print(f"  tier B: {len(hits)} rows")

    if not hits:
        hits = tier_c(domain)
        if verbose:
            print(f"  tier C: {len(hits)} rows")

    # Always keep the page text, not just when tier D is enabled: it is what
    # the fingerprint hashes, so change detection works on free-tier runs too.
    if html_cache:
        res["page_url"], raw = next(iter(html_cache.items()))
        res["page_text"] = strip_html(raw)[:MAX_PAGE_CHARS]
        if verbose and not hits:
            print(f"  page text: {len(res['page_text'])} chars (tier D candidate)")

    # A posting with no title is not a posting. Tier C harvests URLs out of a
    # jobs sitemap and knows nothing else about them, so it used to emit one
    # untitled row per URL - on a 7k-domain run that was 31k rows of noise
    # against 744 real ones. Keep tier C for change detection; stop it
    # manufacturing postings it cannot describe.
    #
    # Postings carrying body text get substring-filtered. Tier D does its own
    # judging and sets matches_profile - do not second-guess it here.
    res["postings"] = [h for h in hits
                       if (h.get("title") or "").strip()
                       and (not h.get("text")
                            or relevant(h["title"] + " " + h["text"]))]
    if hits:
        res["tier"] = hits[0]["tier"]
    _budget.end = None
    return res


def process(target, opts):
    """probe() + the tier-D decision. Runs in a worker thread; every DB write
    happens on the main thread in record()."""
    res = probe(target)
    if res is None:
        return None
    res["fingerprint"] = fingerprint(res)
    res["llm_status"] = "skipped"

    if not opts["tier_d"] or res["postings"] or not res["page_text"]:
        return res

    prev_fp, prev_llm = opts["cache"].get(res["domain"], (None, None))
    if prev_llm and prev_fp == res["fingerprint"]:
        res["llm_status"] = "cached"      # unchanged since we last paid for it
        opts["spend"].cached += 1
        return res

    # Cheapest check last-but-one: a page that can't plausibly carry the work
    # you want never reaches the model, and never touches the budget.
    res["gate"], res["gate_terms"] = opts["gate"](res["page_text"])
    if res["gate"] == "skip":
        res["llm_status"] = "gated"
        opts["spend"].gated += 1
        return res

    if not opts["spend"].claim():
        res["llm_status"] = "halted" if opts["spend"].halted else "budget"
        return res
    try:
        with opts["llm_gate"]:          # page fetching stays wide; inference does not
            res["postings"] = tier_d(res["page_text"], opts)
        res["tier"] = "D"
        res["llm_at"], res["llm_model"] = now(), opts["model"]
        res["llm_status"] = "extracted"
    except Exception as e:
        opts["spend"].note_error(e)
        res["llm_status"] = f"error: {type(e).__name__}"
    return res


def main():
    p = argparse.ArgumentParser()
    s = p.add_subparsers(dest="cmd", required=True)
    a = s.add_parser("probe"); a.add_argument("domain")
    a.add_argument("--careers-url", default="",
                   help="skip path guessing and use this URL (as ccquery found it)")
    b = s.add_parser("run")
    b.add_argument("file", help="ccquery CSV or a plain domain list")
    b.add_argument("-o", default="hits.jsonl")
    b.add_argument("-w", type=int, default=16)
    b.add_argument("--tier-d", action="store_true",
                   help="hand pages the free tiers couldn't read to an LLM (costs money)")
    b.add_argument("--max-pages", type=int,
                   help="skip domains above this page count - high counts are "
                        "job aggregators, not employers")
    b.add_argument("--db", default="deepwatch.db",
                   help="state store; unchanged pages skip the LLM entirely")
    b.add_argument("--recheck-after", type=recheck_window, default=7,
                   metavar="DAYS",
                   help="leave a domain alone if the store checked it within "
                        "this many days (default 7); 0 fetches the whole list "
                        "again, 'never' skips everything already in the store. "
                        "This is what makes a stopped run resume rather than "
                        "replay the pages it already did")
    b.add_argument("--profile", help="JSON file of stack/roles/notes for tier D")
    b.add_argument("--blocklist", help="JSON file of {domains, locations} to skip "
                                       "(default: blocklist.json if present)")
    b.add_argument("--backend", default="ollama", choices=["ollama", "claude"],
                   help="ollama = local, free, slow; claude = API, paid, fast")
    b.add_argument("--gate", default="field",
                   choices=["field", "keywords", "off", "tech", "stack"],
                   help="which pages reach the model. field = a profile keyword "
                        "or 2+ words from your field's vocabulary; keywords = "
                        "profile keywords only (strictest); off = every page "
                        "(slowest). 'tech'/'stack' are the old names for "
                        "field/keywords")
    b.add_argument("--model", help=f"default: {DEFAULT_OLLAMA_MODEL} (ollama) "
                                   f"or {DEFAULT_MODEL} (claude)")
    b.add_argument("--effort", default="low",
                   choices=["low", "medium", "high", "xhigh", "max"],
                   help="claude backend only")
    b.add_argument("--ollama-url", default=OLLAMA_URL)
    b.add_argument("--num-ctx", type=int, default=8192,
                   help="ollama context window; must hold the page plus prompt")
    b.add_argument("--llm-timeout", type=int, default=600)
    b.add_argument("--probe-budget", type=int, default=PROBE_BUDGET,
                   metavar="SECS",
                   help=f"seconds of fetching one domain may take before the "
                        f"rest of its tiers are skipped (default {PROBE_BUDGET})")
    b.add_argument("--llm-concurrency", type=int,
                   help="parallel inference calls (default 2 local, 8 API)")
    b.add_argument("--max-llm-calls", type=int,
                   help="hard cap on LLM calls this run - the spend ceiling")
    c = s.add_parser("report", help="new postings recorded in the store")
    c.add_argument("--db", default="deepwatch.db")
    c.add_argument("--since", default="", help="ISO date, e.g. 2026-08-01")
    c.add_argument("--all", action="store_true", help="include non-matching")
    c.add_argument("--gated", action="store_true",
                   help="instead, show what the gate dropped, so you can tune it")
    args = p.parse_args()

    if args.cmd == "probe":
        r = probe({"domain": args.domain, "careers_url": args.careers_url,
                   "pages": None}, verbose=True)
        print(json.dumps(r, indent=2)[:4000])
        return

    if args.cmd == "report" and args.gated:
        con = open_db(args.db)
        rows = con.execute("SELECT domain, careers_url, gate, gate_terms FROM pages "
                           "WHERE gate IS NOT NULL ORDER BY gate, domain").fetchall()
        kept = [r for r in rows if r["gate"] == "pass"]
        for r in rows:
            mark = "keep" if r["gate"] == "pass" else "DROP"
            print(f"  {mark}  {r['domain']:<30} {r['gate_terms'] or '-'}")
        print(f"\n{len(kept)}/{len(rows)} pages passed the gate. A DROP with "
              f"terms you care about\nmeans the gate is too strict - loosen it "
              f"with --gate off, or add the term\nto your profile's stack list.")
        con.close()
        return

    if args.cmd == "report":
        con = open_db(args.db)
        sql = "SELECT * FROM postings WHERE first_seen >= ?"
        if not args.all:
            sql += " AND matches_profile=1"
        rows = con.execute(sql + " ORDER BY first_seen DESC",
                           (args.since or "",)).fetchall()
        for r in rows:
            print(f"{r['first_seen'][:10]}  {r['domain']:<28} {r['title'][:52]}")
            if r["match_reason"]:
                print(f"{'':12}  {r['match_reason'][:88]}")
        print(f"\n{len(rows)} postings"
              f"{'' if args.all else ' matching your profile'}"
              f"{' since ' + args.since if args.since else ''}")
        con.close()
        return

    globals()["PROBE_BUDGET"] = args.probe_budget
    doms = load_targets(args.file)
    if args.max_pages:
        before = len(doms)
        doms = [d for d in doms
                if d["pages"] is None or d["pages"] <= args.max_pages]
        print(f"  {before - len(doms)} domains skipped over --max-pages "
              f"{args.max_pages}", file=sys.stderr)
    block = load_blocklist(args.blocklist)
    if block["domains"]:
        before = len(doms)
        doms = [d for d in doms
                if not blocked_domain(d["domain"], block["domains"])]
        print(f"  {before - len(doms)} domains on the blocklist skipped",
              file=sys.stderr)

    con = open_db(args.db)

    # Resume. The store already skips the LLM for an unchanged page, but the
    # fetch in front of it - robots.txt, up to nine path guesses, sitemaps, all
    # rate-limited to one request a second per host - is most of the wall clock
    # on a list this size, and it was being paid again from row one on every
    # restart. A stopped run then looked like a stuck one: hours of work and no
    # new postings, because record() had already seen every one of them.
    window = settled = None
    if args.recheck_after > 0:
        if args.recheck_after == float("inf"):
            rows = con.execute("SELECT domain FROM pages")
            window = settled = "already in the store"
        else:
            cutoff = (datetime.now(timezone.utc) - timedelta(
                days=args.recheck_after)).isoformat(timespec="seconds")
            rows = con.execute(
                "SELECT domain FROM pages WHERE last_checked >= ?", (cutoff,))
            window = settled = f"checked within the last {args.recheck_after:g} day(s)"
        fresh = {r["domain"] for r in rows}
        if fresh:
            before = len(doms)
            doms = [d for d in doms if norm_domain(d["domain"]) not in fresh]
            print(f"  {before - len(doms)} domains {window} skipped - "
                  f"resuming where the last run stopped ({len(doms)} left). "
                  f"--recheck-after 0 re-reads them.", file=sys.stderr)
    if not doms:
        con.close()
        print(f"Every domain in this list was {settled}, so there is "
              "nothing to do." if settled else
              "This list has nothing left in it once the filters are applied.")
        print("Scan a bigger list, or pass --recheck-after 0 to read them "
              "all again.")
        return

    local = args.backend == "ollama"
    model = args.model or (DEFAULT_OLLAMA_MODEL if local else DEFAULT_MODEL)
    gate = args.llm_concurrency or LLM_CONCURRENCY[args.backend]
    spend = Spend(args.max_llm_calls, local=local)
    opts = {"tier_d": args.tier_d, "cache": load_state(con), "spend": spend,
            "backend": args.backend, "model": model, "effort": args.effort,
            "client": None, "system": None, "ollama_url": args.ollama_url,
            "num_ctx": args.num_ctx, "llm_timeout": args.llm_timeout,
            "llm_gate": threading.Semaphore(gate)}

    # Loaded even without --tier-d: tiers A/B filter on it too, and running with
    # no profile at all would quietly keep every posting on the web.
    profile = load_profile(resolve_profile(args.profile))
    globals()["ACTIVE_PROFILE"] = profile
    if args.tier_d:
        opts["system"] = system_prompt(profile)
        opts["gate"] = build_gate(profile, args.gate)
        vocab, src = gate_vocabulary(profile)
        if src != "profile" and args.gate in ("field", "tech"):
            print(f"  note: no 'vocabulary' in your profile, so the page filter "
                  f"is using {src} terms\n        ({len(vocab)} words). Add a "
                  f"'vocabulary' list to tune what gets read.", file=sys.stderr)
        # Fail here, not 5000 domains in.
        if local:
            preflight_ollama(args.ollama_url, model)
        else:
            import anthropic
            # Extra retries: a new API account has a low requests-per-minute
            # limit, and 8 parallel calls can brush against it. A 429 that
            # outlasts the retries leaves the page unextracted for next run.
            opts["client"] = anthropic.Anthropic(max_retries=6)
            # The SDK resolves credentials lazily at request time, so without
            # this the whole run completes "successfully" extracting nothing.
            if not (opts["client"].api_key or opts["client"].auth_token):
                sys.exit("--backend claude needs an Anthropic API key and none "
                         "was found.\n  Paste one in the UI (Run a scan -> AI "
                         "that reads the pages), or set ANTHROPIC_API_KEY.\n"
                         "  Use --backend ollama to run locally instead.")
            if model not in PRICES:
                print(f"  note: no price on file for {model}; the spend "
                      f"estimate will use {DEFAULT_MODEL} rates", file=sys.stderr)
        print(f"  tier D: {args.backend}/{model}, {gate} concurrent",
              file=sys.stderr)

    n = new_total = new_match = 0
    last_tick = time.time()
    # Append, not truncate: a resumed run only probes the domains it has left,
    # and "w" would throw away everything the interrupted run wrote.
    with open(args.o, "a", encoding="utf-8") as fh, \
            ThreadPoolExecutor(max_workers=args.w) as ex:
        futs = {ex.submit(process, d, opts): d["domain"] for d in doms}
        for i, f in enumerate(as_completed(futs), 1):
            try:
                r = f.result()
            except Exception:
                continue
            if not r:
                continue
            fresh = record(con, r)          # DB writes stay on this thread
            new_total += len(fresh)
            for p in fresh:
                if p.get("matches_profile"):
                    new_match += 1
                    print(f"  NEW  {p['domain']:<26} {p.get('title','')[:48]}",
                          file=sys.stderr)
            if r["postings"] or r["page_text"]:
                fh.write(json.dumps({k: v for k, v in r.items()
                                     if k != "page_text"}) + "\n")
                n += 1
            # Time-based, not every-Nth: a count-based tick goes quiet for
            # minutes on a big list, which reads as a hung process in the UI.
            if time.time() - last_tick >= 3:
                last_tick = time.time()
                print(f"  {i}/{len(doms)} probed, {n} with content, "
                      f"{spend.calls} extracted, {spend.gated} skipped",
                      file=sys.stderr)

    con.close()
    print(f"{n} domains with content -> {args.o}")
    print(f"{new_total} new postings ({new_match} match your profile) -> {args.db}")
    if args.tier_d:
        t = spend.tokens
        print(f"LLM: {spend.calls} calls, {spend.gated} gated out, "
              f"{spend.cached} skipped as unchanged"
              + (f", {spend.errors} FAILED" if spend.errors else "")
              + (f", capped at {args.max_llm_calls}"
                 if args.max_llm_calls and spend.calls >= args.max_llm_calls else ""))
        if spend.gated:
            # Deliberately not a percentage: on a re-run most pages are cached,
            # and a "kept 0%" reads as a broken gate rather than a quiet one.
            print(f"     --gate {args.gate} dropped {spend.gated} page(s) before "
                  f"inference. Audit: deepwatch.py report --gated")
        if spend.halted:
            print(f"\n!! tier D stopped after the first unrecoverable error:\n"
                  f"   {spend.halted}\n"
                  f"   Check your Anthropic API key (Run a scan tab in the UI, or\n"
                  f"   ANTHROPIC_API_KEY) and that it can use {model}, then re-run -\n"
                  f"   pages already extracted are in the store and won't be paid for "
                  f"twice.", file=sys.stderr)
        elif spend.errors:
            print(f"     first error: {spend.first_error}", file=sys.stderr)
        if local:
            secs = spend.seconds / max(spend.calls, 1)
            print(f"     tokens in={t['input']} out={t['output']}")
            print(f"     {secs:.1f}s per page on {model} - the cost here is time, "
                  f"not money")
            # Gated pages are done, not pending - don't bill them as backlog.
            remaining = len(doms) - spend.calls - spend.cached - spend.gated
            if remaining > 0:
                print(f"     {remaining} pages still unextracted: roughly "
                      f"{remaining * secs / 3600 / gate:.1f}h at this rate")
        else:
            print(f"     tokens in={t['input']} cache_read={t['cache_read']} "
                  f"cache_write={t['cache_write']} out={t['output']}")
            print(f"     estimated ${spend.estimate(model):.2f} on {model}")
        if (not local and spend.calls > spend.errors
                and not t["cache_read"] and not t["cache_write"]):
            # Prefixes under the model's minimum (512 tokens on opus-5) are not
            # cached and say nothing about it - you just quietly pay full price.
            print("     note: prompt cache never engaged. The system prompt is "
                  "probably under the\n           512-token minimum - fill in "
                  "--profile notes to cross it and pay 0.1x\n           on the "
                  "repeated prefix.", file=sys.stderr)


if __name__ == "__main__":
    main()