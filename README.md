# Job Crawler

**Finds jobs on company careers pages that never reach Indeed or LinkedIn.**

Plenty of companies hire without ever posting to a job board. They put a role on
their own careers page, tell their staff, and fill it from referrals. If you
don't happen to know someone there, you never hear about it.

This finds those pages systematically. It reads a free public index of the web,
pulls out every site with a careers page, fetches them, and uses a local AI model
to decide which openings match what you're looking for. Then it gives you a UI to
work through the results.

By default everything runs on your own machine. No account, no API key, no cost
per search, nothing sent to anyone. If your computer can't run a local AI model,
there's an optional paid Cloud mode that uses Claude instead (see below).

**Works for any field.** The examples happen to be software because they had to
be something. A nurse, an accountant, or a copywriter edits one file and the rest
is identical.

---

## What you need

| | |
|---|---|
| **Python 3.9+** | [python.org](https://python.org) — on Windows, tick *"Add Python to PATH"* |
| **Ollama** | [ollama.com](https://ollama.com) — the local AI that reads pages |
| **One model** | `ollama pull gemma4:e4b` — about 10 GB, downloaded once |
| **Two packages** | `python -m pip install -r requirements.txt` |

Runs comfortably with ~4 GB of graphics memory. It works without a graphics card,
just slower.

**No decent graphics card?** Skip Ollama and the model download. Instead, on the
**Run a scan** tab, switch *AI that reads the pages* to **Cloud (Claude)** and
paste an Anthropic API key (from [platform.claude.com](https://platform.claude.com/settings/keys)).
Claude then reads the pages instead of your computer. It's much faster, but you pay
per page read, and the page text is sent to Anthropic. The page shows a rough cost before
you start, and **Stop after N pages read** caps it. The key is checked when you
save it and kept only on your computer, in `settings.json`, which git ignores.

## Get going

```bash
git clone <this repo>
cd job_crawler
python -m pip install -r requirements.txt
ollama pull gemma4:e4b
python ui.py
```

Your browser opens at `http://localhost:8765`. If anything is missing, the page
tells you what and gives you the command to fix it.

Then:

1. **What I want** tab — describe the job you're after, and save.
2. **Run a scan** tab — pick `starter.csv`, press **Start scan**.
3. Come back in ~20 minutes and look at **To review**.

`starter.csv` is 400 companies included so you get real results quickly. When
you want more, the same tab builds a bigger list — see [Scaling up](#scaling-up).

## Telling it what you want

**This is required, and there is no default.** The tool ships with no keywords
of any kind — not even placeholder ones — because a populated default would
silently run somebody else's job search on your machine and you'd have no way to
tell. Run a scan without a profile and it stops and tells you to write one.

It's also the single biggest lever on result quality. Edit it in the **What I
want** tab, or copy `profile.example.json` to `profile.json` and edit that.

| Field | What goes in it |
|---|---|
| `keywords` | Specific skills, tools, certifications. **One** hit on a page is a strong signal. |
| `roles` | Job titles you'd actually take. |
| `vocabulary` | Broad everyday words from your field. **Two** hits let a page through the filter. |
| `notes` | Free text, read like a brief to a recruiter. **Say what to reject** — that's what cuts the noise. |

The shipped example is a generic web developer. Two other fields, both of which
work identically — `profile.example.json` carries these too:

```jsonc
// Nurse
"keywords":   ["ICU", "paediatrics", "NMC registered", "triage"],
"roles":      ["staff nurse", "registered nurse", "ward sister"],
"vocabulary": ["clinical", "patient", "ward", "healthcare", "NHS", "CQC"]

// Accountant
"keywords":   ["ACCA", "CIMA", "IFRS", "audit", "payroll", "Xero"],
"roles":      ["management accountant", "financial controller", "bookkeeper"],
"vocabulary": ["accounts", "ledger", "reporting", "tax", "practice", "finance"]
```

Start from `profile.example.json`, which is annotated.

## Using the results

**To review** is your inbox. Keyboard: `j`/`k` move, `o` opens the careers page,
`s` shortlist, `a` applied, `x` dismiss, `b` broken link. Or use the buttons.

Everything you triage stays triaged, so re-running a scan only ever shows you
things you haven't seen.

Other tabs:

- **Skipped pages** — what the filter passed over, and why. If companies you care
  about are being skipped, widen `vocabulary`.
- **Blocked** — hide companies by domain, or places by name. Blocking a domain
  also makes future scans faster, because those pages are never fetched.
- **Bad links** — dead pages and expired domains, kept separate from things you
  rejected on merit. Has a re-test button, since a site that was down may be up.

## How it works

```
Common Crawl index  ->  careers page URLs  ->  fetch  ->  filter  ->  read  ->  triage
     (ccquery.py)              (CSV)          (deepwatch.py)      (local AI)     (ui.py)
```

1. **`ccquery.py`** queries [Common Crawl](https://commoncrawl.org) — a free
   non-profit crawl of the public web — for every domain with a careers-style
   URL. It reads their index of URLs, not page content.
2. **`deepwatch.py`** fetches each careers page and tries four ways to extract
   jobs, cheapest first: a WordPress jobs API, structured job data in the HTML,
   a jobs sitemap, and finally handing the text to a local AI model.
3. Before that last (slow) step, a **free keyword filter** drops pages that
   can't plausibly be in your field. On real data this cuts the work by ~85%
   without losing anything relevant.
4. **`ui.py`** serves the interface and remembers what you've seen.

Results live in a local SQLite file. A scan is safe to stop: the next one skips
whatever was checked in the last week and carries on from there, so an
interrupted run resumes rather than starting the list over. After a week, pages
are fetched again but unchanged ones still skip the AI, so a weekly scan is fast
and shows only what's new. If you widen your profile and want everything read
again, set *Companies already checked* to **Read them again**
(`--recheck-after 0` on the command line).

## Scaling up

**Run a scan → Find more companies.** Pick a crawl and a size. Files are sampled
evenly across the whole index, so even a small pull is a fair cross-section.

| | Companies | Time to scan |
|---|---|---|
| Quick sample | ~27,000 | ~12 hours |
| Medium | ~90,000 | ~1.5 days |
| Whole crawl | ~540,000 | ~10 days |

Measured on a laptop with a mid-range GPU; yours will differ. Only the first scan
is slow — after that, unchanged pages are skipped.

## Being a good citizen

This fetches public careers pages the same way a browser does. It honours
`robots.txt`, rate-limits itself to one request per second per site, identifies
itself honestly in its User-Agent, and reads only the careers page — it doesn't
crawl entire sites.

Please don't remove those limits. One person job-hunting is invisible; a
thousand people running an impatient version of this is a problem for small
sites that can't absorb it.

The User-Agent in `deepwatch.py` has a placeholder contact address. Putting your
own there is polite, and means an admin can reach you rather than just blocking.

## Honest limitations

- **Most careers pages aren't in your field.** A sweep of the open web is mostly
  small local businesses. The filter makes that cheap to skip, but expect the
  funnel to be wide.
- **The local model is good, not perfect.** In testing it extracted 21 job
  postings from 35 real pages with zero invented ones — but its *judgment* about
  fit is looser than a human's. Expect to dismiss a fair number.
- **Nothing measures what it missed.** Testing showed it doesn't hallucinate
  jobs; it can't tell you about a real job it failed to spot.
- **The index is a snapshot.** Common Crawl runs monthly, so some links are
  already dead. About 30% of raw careers URLs, though far fewer among actual
  matches.
- **Slow sites get abandoned.** Each company gets about a minute of fetching
  before the scan gives up and moves to the next one. Some sites stall an
  unknown visitor deliberately, and without that limit a handful of them can
  hold up the whole run. Raise it with `--probe-budget` if you'd rather wait.
- **This finds openings. It doesn't apply for you**, and it shouldn't.

## Files

| | |
|---|---|
| `ui.py` | Web interface and job runner |
| `index.html` | The whole front end |
| `deepwatch.py` | Fetches pages, extracts jobs, tracks changes |
| `ccquery.py` | Builds company lists from Common Crawl |
| `profile.example.json` | Annotated template — copy to `profile.json` |
| `starter.csv` | 400 companies, so a fresh clone works immediately |

Your `profile.json`, `blocklist.json`, database and company lists are all
gitignored — they're yours, and a clone generates its own.

## Licence

MIT — see [LICENSE](LICENSE). Do what you like with it. If it gets you a job,
I'd love to hear about it.
