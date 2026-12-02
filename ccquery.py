#!/usr/bin/env python3
"""
ccquery - pull every careers page Common Crawl has seen.

Common Crawl is a nonprofit that has crawled the web monthly since 2008 and
publishes everything for free. You do NOT need the actual page content (that's
petabytes). You need the URL Index: one row per crawled page, ~26 columns,
including url, host, path, HTTP status, mime type and language. It's Parquet,
so a query touching 6 columns reads a fraction of the ~180GB per crawl.

Two transports:
  https  (default)  CloudFront. No credentials of any kind. Just works.
  s3     (--s3)     Needs real AWS credentials. The commoncrawl bucket returns
                    403 to unsigned requests - anonymous access is gone, so the
                    old "no account needed" trick no longer applies. Reads are
                    still free (the bucket is not requester-pays), the request
                    just has to be signed. Only marginally faster than https.

A full crawl is ~300 parquet files averaging ~600MB. Use --chunk-size so the
run is resumable: each chunk writes its own part file, re-running skips the
parts that already finished, and the parts are re-aggregated at the end.

  python ccquery.py --list                                          # crawl IDs
  python ccquery.py --crawl CC-MAIN-2026-25 --limit-files 5 -o sample.csv
  python ccquery.py --crawl CC-MAIN-2026-25 --chunk-size 25 -o domains.csv
  python ccquery.py --merge-only -o domains.csv        # re-merge existing parts

Output feeds straight into deepwatch.py.
"""
import argparse, glob as globmod, gzip, json, os, sys, urllib.request

COLLINFO = "https://index.commoncrawl.org/collinfo.json"
HTTPS_BASE = "https://data.commoncrawl.org"
S3_BASE = "s3://commoncrawl"
PATHS_TMPL = "{base}/crawl-data/{crawl}/cc-index-table.paths.gz"

CAREERS_PATHS = [
    "/careers", "/career", "/jobs", "/job-openings", "/join-us",
    "/join-our-team", "/work-with-us", "/work-for-us", "/employment",
    "/vacancies", "/open-positions", "/opportunities",
    "/about/careers", "/company/careers", "/about-us/careers",
]

# You already reach these via their public APIs. Excluding them here stops
# them from swamping the result set.
ATS_AND_BOARDS = [
    "greenhouse.io", "lever.co", "ashbyhq.com", "workable.com", "recruitee.com",
    "smartrecruiters.com", "myworkdayjobs.com", "workday.com", "icims.com",
    "taleo.net", "jobvite.com", "bamboohr.com", "jazzhr.com", "breezy.hr",
    "teamtailor.com", "personio.de", "successfactors.com", "adp.com",
    "indeed.com", "linkedin.com", "glassdoor.com", "ziprecruiter.com",
    "monster.com", "simplyhired.com", "careerbuilder.com", "dice.com",
    "totaljobs.com", "reed.co.uk", "seek.com.au", "naukri.com",
]

S3_HELP = """
--s3 could not authenticate.

The commoncrawl bucket no longer serves unsigned requests, so --s3 requires
working AWS credentials - environment variables, ~/.aws/credentials, or an
instance role. The data itself is still free (the bucket is not requester-pays);
the request simply has to be signed.

Two ways this shows up: "Secret Validation Failure" means no credentials were
found at all, and a 403 means credentials were found but rejected.

Drop --s3 to use the CloudFront endpoint instead. It needs no credentials and
reads the same files.
"""


def sqlstr(s):
    """Quote a value as a DuckDB string literal. Forward slashes so Windows
    paths don't collide with escape handling."""
    return "'" + str(s).replace("\\", "/").replace("'", "''") + "'"


def fetch(url, attempts=8):
    """GET with back-off. data.commoncrawl.org throttles in bursts of 503s that
    last several seconds; one unlucky request shouldn't end the run."""
    import time, urllib.error
    for i in range(attempts):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504) or i == attempts - 1:
                raise
        except (urllib.error.URLError, TimeoutError):
            if i == attempts - 1:
                raise
        time.sleep(min(2 * 1.5 ** i, 30))


def list_crawls():
    for c in json.loads(fetch(COLLINFO))[:12]:
        print(f"  {c['id']:<20} {c.get('name','')}")


def manifest_files(crawl):
    """Relative parquet paths for the warc subset of `crawl`.

    Used for both transports. HTTP has no directory listing so it can't glob,
    and driving s3 off the same explicit list keeps --chunk-size/--start-file
    behaving identically either way.
    """
    url = PATHS_TMPL.format(base=HTTPS_BASE, crawl=crawl)
    try:
        raw = gzip.decompress(fetch(url)).decode()
    except Exception as e:
        sys.exit(f"couldn't fetch path manifest {url}: {e}\n"
                 f"Open https://data.commoncrawl.org/crawl-data/{crawl}/index.html "
                 f"and check the manifest filename for this crawl.")
    files = [ln.strip() for ln in raw.splitlines()
             if ln.strip() and "subset=warc" in ln]
    if not files:
        sys.exit("manifest had no warc-subset parquet files - check --crawl")
    return files


def source_array(paths, use_s3):
    base = S3_BASE if use_s3 else HTTPS_BASE
    return "[" + ", ".join(sqlstr(f"{base}/{p}") for p in paths) + "]"


def build_sql(source, out, use_s3):
    paths = " OR ".join(f"url_path LIKE '{p}%'" for p in CAREERS_PATHS)
    excl = ", ".join(f"'{d}'" for d in ATS_AND_BOARDS)
    secret = ""
    if use_s3:
        # Anonymous reads were removed from the bucket, so we have to sign.
        # credential_chain picks up env vars, ~/.aws/credentials or a role -
        # but reaching ~/.aws at all needs the aws extension, not just httpfs.
        secret = ("INSTALL aws; LOAD aws;\n"
                  "CREATE OR REPLACE SECRET cc "
                  "(TYPE s3, PROVIDER credential_chain, REGION 'us-east-1');\n")
    return f"""
INSTALL httpfs; LOAD httpfs;
SET s3_region='us-east-1';
SET preserve_insertion_order=false;   -- lets DuckDB stream, caps memory
-- Common Crawl's CloudFront throttles with 503s under load. DuckDB's defaults
-- (3 quick retries, and a per-host quota that refuses throttled retries once
-- spent) turn one 503 into a dead run. Fewer threads = fewer parallel range
-- requests; patient exponential back-off rides out the throttling.
SET threads=2;
SET http_retries=15;
SET http_retry_wait_ms=2000;
SET http_retry_throttled_wait_ms=2000;
SET http_retry_backoff=1.5;
SET http_retry_quota_throttled=false;
SET http_timeout=120;
SET disable_parquet_prefetching=true;  -- prefetch fans out parallel range reads
{secret}
COPY (
  SELECT url_host_registered_domain AS domain,
         MIN(url)                   AS careers_url,
         COUNT(*)                   AS pages
  FROM read_parquet({source})
  WHERE fetch_status = 200
    AND content_mime_detected = 'text/html'
    AND content_languages LIKE 'eng%'
    AND ({paths})
    AND url_host_registered_domain NOT IN ({excl})
  GROUP BY 1
  ORDER BY pages DESC
) TO {sqlstr(out)} (HEADER, DELIMITER ',');
"""


def part_path(out, idx):
    stem, ext = os.path.splitext(out)
    return f"{stem}.part{idx:03d}{ext or '.csv'}"


def count_rows(path):
    # Explicit utf-8: domains carry non-ASCII bytes, and the default on Windows
    # is the ANSI codepage, which would blow up here after the query succeeded.
    with open(path, encoding="utf-8", errors="replace") as f:
        return max(sum(1 for _ in f) - 1, 0)


def run_query(con, files, dest, use_s3):
    """Run one query to `dest`. Writes to a .tmp and renames on success, so an
    interrupted run never leaves a truncated part file that resume would skip."""
    tmp = dest + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    sql = build_sql(source_array(files, use_s3), tmp, use_s3)
    try:
        con.execute(sql)
    except Exception as e:
        # "403" = credentials rejected; "Secret Validation Failure" = the
        # credential chain found nothing, which fails before any HTTP request.
        if use_s3 and ("403" in str(e) or "Secret Validation" in str(e)):
            sys.exit(S3_HELP)
        raise
    os.replace(tmp, dest)


def merge_parts(con, out):
    """Re-aggregate the part files. A plain concatenation would be wrong: each
    chunk GROUP BYs independently, so a domain seen in three chunks yields three
    rows with partial counts."""
    stem, ext = os.path.splitext(out)
    parts = sorted(globmod.glob(f"{stem}.part*{ext or '.csv'}"))
    if not parts:
        sys.exit(f"no part files matching {stem}.part*{ext or '.csv'}")
    lst = "[" + ", ".join(sqlstr(p) for p in parts) + "]"
    con.execute(f"""
COPY (
  SELECT domain,
         MIN(careers_url) AS careers_url,
         SUM(pages)       AS pages
  FROM read_csv({lst}, header=true)
  GROUP BY 1
  ORDER BY pages DESC
) TO {sqlstr(out)} (HEADER, DELIMITER ',');
""")
    return parts


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--list", action="store_true", help="show recent crawl IDs")
    p.add_argument("--crawl", help="e.g. CC-MAIN-2026-25")
    p.add_argument("--s3", action="store_true",
                   help="read via s3:// (needs AWS credentials; see --help)")
    p.add_argument("--limit-files", type=int,
                   help="only read N parquet files - use this to smoke test")
    p.add_argument("--start-file", type=int, default=0,
                   help="skip the first N parquet files")
    p.add_argument("--stride", type=int, default=1,
                   help="take every Nth file instead of a contiguous run. The "
                        "index is key-ordered, so the first N files are one "
                        "narrow alphabetical slice - striding samples the whole "
                        "crawl instead")
    p.add_argument("--chunk-size", type=int,
                   help="split into chunks of N files; resumable, merged at end")
    p.add_argument("--merge-only", action="store_true",
                   help="just re-merge existing part files into -o")
    p.add_argument("-o", default="domains.csv")
    p.add_argument("--print-sql", action="store_true")
    a = p.parse_args()

    if a.list:
        list_crawls(); return

    if a.merge_only:
        import duckdb
        con = duckdb.connect()
        parts = merge_parts(con, a.o)
        print(f"merged {len(parts)} parts -> {a.o} "
              f"({count_rows(a.o)} domains)")
        return

    if not a.crawl:
        sys.exit("need --crawl (see --list)")

    files = manifest_files(a.crawl)
    total = len(files)
    files = files[a.start_file::max(a.stride, 1)]
    if a.limit_files:
        files = files[:a.limit_files]
    if not files:
        sys.exit(f"--start-file {a.start_file} is past the end ({total} files)")
    print(f"{len(files)} of {total} parquet files"
          + (f", every {a.stride}th" if a.stride > 1 else ""), file=sys.stderr)

    if a.print_sql:
        print(build_sql(source_array(files, a.s3), a.o, a.s3)[:2000]); return

    import duckdb
    con = duckdb.connect()

    if not a.chunk_size:
        run_query(con, files, a.o, a.s3)
        print(f"{count_rows(a.o)} domains with careers pages -> {a.o}")
        return

    chunks = [files[i:i + a.chunk_size]
              for i in range(0, len(files), a.chunk_size)]
    for i, chunk in enumerate(chunks):
        dest = part_path(a.o, i)
        if os.path.exists(dest):
            print(f"[{i+1}/{len(chunks)}] {dest} done, skipping", file=sys.stderr)
            continue
        print(f"[{i+1}/{len(chunks)}] {len(chunk)} files -> {dest}",
              file=sys.stderr)
        run_query(con, chunk, dest, a.s3)
        print(f"[{i+1}/{len(chunks)}] {count_rows(dest)} domains",
              file=sys.stderr)

    parts = merge_parts(con, a.o)
    print(f"{count_rows(a.o)} domains with careers pages -> {a.o} "
          f"(merged from {len(parts)} parts)")


if __name__ == "__main__":
    main()
