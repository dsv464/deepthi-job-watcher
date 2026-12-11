"""Job watcher: finds new Berlin / EU-remote data jobs fast and sends them to the ntfy phone app (or Telegram).

Sources: LinkedIn (guest search, last 2 hours), company career pages via their public
job-board APIs (Greenhouse, Ashby, Lever, SmartRecruiters, Personio, Recruitee) and Arbeitnow.

Run:  python watcher.py            normal run (sends new matches)
      python watcher.py --discover re-check which job board each company uses
      python watcher.py --dry-run  print instead of sending
Env:  NTFY_TOPIC (ntfy app) and/or TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID
"""
import csv, html, json, os, re, sys, time, urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
SEEN_FILE = os.path.join(ROOT, "data", "seen.json")
RESOLVED_FILE = os.path.join(ROOT, "data", "resolved_companies.json")
JOBS_CSV = os.path.join(ROOT, "data", "jobs.csv")
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
DRY = "--dry-run" in sys.argv

CFG = yaml.safe_load(open(os.path.join(ROOT, "config.yaml")))


def get(url, as_json=True, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read().decode("utf-8", "replace")
    return json.loads(body) if as_json else body


def strip_html(s):
    s = html.unescape(s or "")
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", html.unescape(s)).strip()


def job(source, company, title, location, url, desc="", posted=None, salary_text=""):
    return {"id": f"{source}:{url}", "source": source, "company": company.strip(),
            "title": strip_html(title), "location": strip_html(location), "url": url,
            "desc": strip_html(desc), "posted": posted, "salary_text": salary_text}


# ---------------------------------------------------------------- ATS adapters
def ats_greenhouse(slug):
    for host in ("boards-api.greenhouse.io",):
        d = get(f"https://{host}/v1/boards/{slug}/jobs?content=true")
        return [job("greenhouse", d.get("name") or slug, j["title"], (j.get("location") or {}).get("name", ""),
                    j["absolute_url"], j.get("content", ""), j.get("first_published") or j.get("updated_at"))
                for j in d.get("jobs", [])]


def ats_ashby(slug):
    d = get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true")
    out = []
    for j in d.get("jobs", []):
        if not j.get("isListed", True):
            continue
        loc = j.get("location", "")
        if j.get("isRemote"):
            loc += " remote"
        for s in j.get("secondaryLocations") or []:
            loc += " / " + (s.get("location") or "")
        comp = (j.get("compensation") or {}).get("compensationTierSummary") or ""
        out.append(job("ashby", slug, j["title"], loc, j["jobUrl"], j.get("descriptionPlain", ""),
                       j.get("publishedAt"), comp))
    return out


def ats_lever(slug):
    out = []
    for host in ("api.lever.co", "api.eu.lever.co"):
        try:
            d = get(f"https://{host}/v0/postings/{slug}?mode=json")
        except Exception:
            continue
        if isinstance(d, list) and d:
            for j in d:
                cat = j.get("categories") or {}
                loc = " / ".join(cat.get("allLocations") or [cat.get("location", "")])
                if j.get("workplaceType") == "remote":
                    loc += " remote"
                sal = j.get("salaryRange") or {}
                sal_t = f"{sal.get('currency','')} {sal.get('min','')}-{sal.get('max','')}" if sal else ""
                ts = j.get("createdAt")
                out.append(job("lever", slug, j["text"], loc, j["hostedUrl"], j.get("descriptionPlain", ""),
                               datetime.fromtimestamp(ts / 1000, timezone.utc).isoformat() if ts else None, sal_t))
            return out
    return out


def ats_smartrecruiters(slug):
    d = get(f"https://api.smartrecruiters.com/v1/companies/{slug}/postings?limit=100")
    out = []
    for j in d.get("content", []):
        l = j.get("location") or {}
        loc = ", ".join(x for x in [l.get("city"), l.get("country")] if x) + (" remote" if l.get("remote") else "")
        out.append(job("smartrecruiters", (j.get("company") or {}).get("name", slug), j["name"], loc,
                       f"https://jobs.smartrecruiters.com/{slug}/{j['id']}", "", j.get("releasedDate")))
    return out


def ats_personio(slug):
    xml = get(f"https://{slug}.jobs.personio.de/xml", as_json=False)
    root = ET.fromstring(xml)
    out = []
    for p in root.findall("position"):
        pid = p.findtext("id")
        desc = " ".join(strip_html(v.findtext("value")) for v in p.iter("jobDescription"))
        out.append(job("personio", p.findtext("subcompany") or slug, p.findtext("name") or "",
                       p.findtext("office") or "", f"https://{slug}.jobs.personio.de/job/{pid}", desc,
                       p.findtext("createdAt")))
    return out


def ats_recruitee(slug):
    d = get(f"https://{slug}.recruitee.com/api/offers/")
    return [job("recruitee", slug, j["title"], f"{j.get('city','')} {j.get('country','')}" + (" remote" if j.get("remote") else ""),
                j["careers_url"], j.get("description", ""), j.get("published_at")) for j in d.get("offers", [])]


ATS = {"greenhouse": ats_greenhouse, "ashby": ats_ashby, "lever": ats_lever,
       "smartrecruiters": ats_smartrecruiters, "personio": ats_personio, "recruitee": ats_recruitee}


def discover(company):
    for slug in company["slugs"]:
        for name, fn in ATS.items():
            try:
                jobs = fn(slug)
                if jobs:
                    return {"ats": name, "slug": slug}
            except Exception:
                pass
    return None


# ---------------------------------------------------------------- other sources
def linkedin():
    out = []
    for kw in CFG["linkedin"]["keywords"]:
        for loc in CFG["linkedin"]["locations"]:
            q = {"keywords": kw, "location": loc["location"], "f_TPR": "r86400", "sortBy": "DD"}
            if loc.get("remote"):
                q["f_WT"] = "2"
            for start in (0, 25):
                q["start"] = start
                url = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search?" + urllib.parse.urlencode(q)
                try:
                    page = get(url, as_json=False)
                except Exception as e:
                    print("linkedin error", kw, loc, e)
                    break
                cards = page.split("<li")
                n = 0
                for c in cards:
                    m = re.search(r"jobPosting:(\d+)", c)
                    if not m:
                        continue
                    n += 1
                    t = re.search(r'base-search-card__title">\s*([^<]+)', c)
                    co = re.search(r'base-search-card__subtitle">.*?>\s*([^<]+)</a>', c, re.S) or \
                        re.search(r'base-search-card__subtitle">\s*([^<]+)', c)
                    lo = re.search(r'job-search-card__location">\s*([^<]+)', c)
                    dt = re.search(r'datetime="([^"]+)"', c)
                    out.append(job("linkedin", co.group(1) if co else "?", t.group(1) if t else "?",
                                   (lo.group(1) if lo else "") + (" remote" if loc.get("remote") else ""),
                                   f"https://www.linkedin.com/jobs/view/{m.group(1)}", "", dt.group(1) if dt else None))
                if n < 25:
                    break
                time.sleep(1)
    return out


def linkedin_desc(j):
    jid = j["url"].rstrip("/").split("/")[-1]
    try:
        page = get(f"https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{jid}", as_json=False)
        m = re.search(r'show-more-less-html__markup[^>]*>(.*?)</div>', page, re.S)
        j["desc"] = strip_html(m.group(1) if m else page)[:8000]
        s = re.search(r'salary[^>]*>\s*([^<]*€[^<]*)<', page)
        if s:
            j["salary_text"] = strip_html(s.group(1))
    except Exception as e:
        print("linkedin desc error", jid, e)


def arbeitnow():
    out = []
    for page in (1, 2):
        try:
            d = get(f"https://www.arbeitnow.com/api/job-board-api?page={page}")
        except Exception as e:
            print("arbeitnow error", e)
            break
        for j in d.get("data", []):
            loc = j.get("location", "") + (" remote" if j.get("remote") else "")
            out.append(job("arbeitnow", j.get("company_name", ""), j["title"], loc, j["url"], j.get("description", ""),
                           datetime.fromtimestamp(j["created_at"], timezone.utc).isoformat() if j.get("created_at") else None))
    return out


# ---------------------------------------------------------------- job portals (best effort)
def _links(page, pattern, base):
    """Find (url, title) pairs from anchor tags whose href matches pattern."""
    out = {}
    for m in re.finditer(r'<a[^>]+href="(' + pattern + r')"[^>]*>(.*?)</a>', page, re.S | re.I):
        url, title = html.unescape(m.group(1)), strip_html(m.group(2))
        if not url.startswith("http"):
            url = base + url
        url = url.split("?")[0] if "indeed" not in url else url
        if 4 < len(title) < 140 and url not in out:
            out[url] = title
    return out


def portal_stepstone(kw, city):
    url = f"https://www.stepstone.de/jobs/{urllib.parse.quote(kw.replace(' ', '-'))}/in-{city.lower()}?radius=10&sort=2&action=sort_publish&ag=age_1"
    page = get(url, as_json=False)
    return [job("stepstone", "", t, city, u) for u, t in
            _links(page, r'[^"]*/stellenangebote--[^"]+', "https://www.stepstone.de").items()]


def portal_indeed(kw, city):
    q = urllib.parse.urlencode({"q": kw, "l": city, "radius": 10, "fromage": 1, "sort": "date"})
    page = get(f"https://de.indeed.com/jobs?{q}", as_json=False)
    out = []
    for m in re.finditer(r'"jobkey":"(\w+)".{0,3000}?"title":"([^"]+)"', page, re.S):
        out.append(job("indeed", "", m.group(2), city, f"https://de.indeed.com/viewjob?jk={m.group(1)}"))
    for u, t in _links(page, r'[^"]*viewjob\?jk=\w+[^"]*|/rc/clk\?jk=\w+[^"]*', "https://de.indeed.com").items():
        jk = re.search(r"jk=(\w+)", u).group(1)
        out.append(job("indeed", "", t, city, f"https://de.indeed.com/viewjob?jk={jk}"))
    return out


def portal_xing(kw, city):
    q = urllib.parse.urlencode({"keywords": kw, "location": city, "radius": 20, "sort": "date"})
    page = get(f"https://www.xing.com/jobs/search?{q}", as_json=False)
    return [job("xing", "", t, city, u) for u, t in
            _links(page, r'(?:https://www\.xing\.com)?/jobs/[a-z0-9-]+-\d+', "https://www.xing.com").items()]


def portal_berlinstartupjobs():
    out = []
    for feed in ("https://berlinstartupjobs.com/engineering/feed/", "https://berlinstartupjobs.com/feed/"):
        try:
            root = ET.fromstring(get(feed, as_json=False))
        except Exception as e:
            print("berlinstartupjobs error", feed, e)
            continue
        for it in root.iter("item"):
            title = it.findtext("title") or ""
            co = ""
            if " // " in title:
                title, co = title.split(" // ", 1)
            out.append(job("berlinstartupjobs", co, title, "Berlin", it.findtext("link") or "",
                           it.findtext("description") or "", it.findtext("pubDate")))
    return out


def portals(stats):
    P = CFG.get("portals") or {}
    calls = [(n, fn) for n, fn in (("stepstone", portal_stepstone), ("indeed", portal_indeed), ("xing", portal_xing)) if P.get(n)]
    tasks = [(n, fn, kw, city) for n, fn in calls for kw in CFG["linkedin"]["keywords"] for city in P.get("locations", ["Berlin"])]

    def run(t):
        n, fn, kw, city = t
        try:
            return n, fn(kw, city)
        except Exception as e:
            return n, e

    out = []
    with ThreadPoolExecutor(6) as ex:
        for n, r in ex.map(run, tasks):
            if isinstance(r, Exception):
                stats.setdefault(n, 0); stats[n + "_errors"] = stats.get(n + "_errors", 0) + 1
                print(n, "error", r)
            else:
                stats[n] = stats.get(n, 0) + len(r); out += r
    if P.get("berlinstartupjobs"):
        r = portal_berlinstartupjobs(); stats["berlinstartupjobs"] = len(r); out += r
    return out


# ---------------------------------------------------------------- filtering + ranking
def rx(p):
    return re.compile(p, re.I)


INC = [rx(p) for p in CFG["title_include"]]
EXC = [rx(p) for p in CFG["title_exclude"]]
LOC_OK = rx(CFG["location_ok"])
GERMAN = rx(CFG["german_required"])
EXC_CO = [c.lower() for c in CFG.get("exclude_companies", [])]


def title_ok(j):
    t = j["title"]
    return any(p.search(t) for p in INC) and not any(p.search(t) for p in EXC) \
        and not any(c in j["company"].lower() for c in EXC_CO)


def parse_salary(text):
    """Return the top of the stated annual EUR range, or None."""
    if not text:
        return None
    vals = []
    for m in re.finditer(r"(?:€|eur)\s?(\d{2,3})(?:[.,\s]?(\d{3}))?\s?(k)?|(\d{2,3})(?:[.,\s]?(\d{3}))?\s?(k)?\s?(?:€|eur)", text, re.I):
        g = m.groups()
        num, thou, k = (g[0], g[1], g[2]) if g[0] else (g[3], g[4], g[5])
        if not (k or thou):
            continue  # "€200" alone is not a salary
        v = int(num) * 1000 if k else int(num + thou)
        if 30000 <= v <= 400000:
            vals.append(v)
    return max(vals) if vals else None


def score(j):
    text = (j["title"] + " " + j["desc"]).lower()
    hit = lambda words: [w for w in words if re.search(r"\b" + re.escape(w), text)]
    s = {k: hit(CFG["skills"][k]) for k in ("strong", "used", "learn")}
    pts = 3 * len(s["strong"]) + 1.5 * len(s["used"]) + 1 * len(s["learn"])
    t = j["title"].lower()
    for r in CFG["role_priority"]:
        if re.search(r["pattern"], t):
            pts += r["points"]
            break
    if j["desc"]:
        core = hit(CFG["primary_skills"])
        pts += 2 * len(core)
        if not core:
            pts -= 15  # main stack doesn't match her skills
    # % match: of the skills this job mentions, how many she has (strong = 1, used = 0.6, gap = 0)
    have_s, have_u = set(s["strong"]), set(s["used"])
    gaps = [g for g in hit(CFG["gaps"]) if g not in have_s | have_u]
    total = len(have_s) + len(have_u) + len(gaps)
    match = round(100 * (len(have_s) + 0.6 * len(have_u)) / total) if total >= 3 else None
    j.update(match=match, gaps=gaps[:5])
    german = bool(GERMAN.search(j["desc"]))
    if german: pts -= 10
    sal = parse_salary(j["salary_text"]) or parse_salary(j["desc"])
    if sal and sal >= CFG["salary_target_eur"]: pts += 6
    j.update(score=round(pts), strong=s["strong"][:5], learn=s["learn"][:4], german=german, salary=sal)
    return j


LOCATION_SEARCHED = {"linkedin", "stepstone", "indeed", "xing", "berlinstartupjobs"}


REMOTE_REGION_OK = re.compile(r"germany|deutschland|berlin|potsdam|europe|european|emea|\beu\b", re.I)


FULLY_REMOTE = re.compile(r"fully remote|100\s?% remote|remote.first|remote within (germany|europe|the eu)|work from anywhere|remote position|remote role|\\(remote\\)|- remote|mobiles arbeiten|vollständig remote", re.I)


def keep(j):
    # LinkedIn "remote" results are often remote within another country only (e.g. "Paris, France remote")
    if j["source"] == "linkedin" and "remote" in j["location"] and not REMOTE_REGION_OK.search(j["location"]):
        return False
    # LinkedIn's "remote" filter also returns on-site jobs elsewhere in Germany: outside Berlin/Potsdam,
    # keep them only if the description clearly says the role is remote.
    if j["source"] == "linkedin" and not re.search(r"berlin|potsdam", j["location"], re.I) \
            and not FULLY_REMOTE.search(j["title"] + " " + j["desc"]):
        return False
    if not LOC_OK.search(j["location"]) and j["source"] not in LOCATION_SEARCHED:
        return False
    if j["salary"] and j["salary"] < CFG["salary_min_eur"]:
        return False
    return True


# ---------------------------------------------------------------- telegram
def send(text, url=None, title="New job"):
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    topic = os.environ.get("NTFY_TOPIC")
    if DRY or not (tok or topic):
        print("\n" + text)
        return
    if topic:  # ntfy phone app: plain text, tap opens the job
        plain = re.sub(r"<[^>]+>", "", html.unescape(text))
        plain = "\n".join(l for l in plain.splitlines() if not l.startswith("Apply ("))
        headers = {"Title": title.encode("utf-8").decode("latin-1", "ignore"), "Tags": "briefcase"}
        if url:
            headers["Click"] = url
        try:
            urllib.request.urlopen(urllib.request.Request(f"https://ntfy.sh/{topic}", data=plain.encode(),
                                                          headers=headers), timeout=20)
        except Exception as e:
            print("ntfy error", e)
    if tok:
        data = urllib.parse.urlencode({"chat_id": chat, "text": text, "parse_mode": "HTML",
                                       "disable_web_page_preview": "true"}).encode()
        for attempt in range(3):
            try:
                urllib.request.urlopen(f"https://api.telegram.org/bot{tok}/sendMessage", data=data, timeout=20)
                break
            except urllib.error.HTTPError as e:
                body = e.read().decode("utf-8", "replace")
                print("telegram error", e.code, body[:200])
                if e.code == 429:  # rate limited: wait as told, then retry
                    m = re.search(r'"retry_after":(\d+)', body)
                    time.sleep(int(m.group(1)) + 1 if m else 5)
                elif e.code == 400 and attempt == 0:  # formatting problem: send as plain text
                    data = urllib.parse.urlencode({"chat_id": chat, "text": re.sub(r"<[^>]+>", "", text)}).encode()
                else:
                    break
            except Exception as e:
                print("telegram error", e)
                break
    time.sleep(1.1)  # Telegram allows about 1 message per second per chat


def fmt(j):
    e = html.escape
    sal = f"💶 up to €{j['salary']//1000}k" if j["salary"] else "💶 salary not listed"
    lines = [f"<b>{j['score']}</b> · <b>{e(j['title'])}</b>", f"🏢 {e(j['company'] or 'company on link')} · 📍 {e(j['location'][:60])}", sal]
    if j["strong"]: lines.append("✅ " + ", ".join(j["strong"]))
    if j.get("match") is not None:
        lines.append(f"🎯 {j['match']}% match with your profile")
    if j.get("gaps"): lines.append("🧩 missing: " + ", ".join(j["gaps"]))
    if j["german"]: lines.append("⚠️ German required")
    lines.append(f'<a href="{e(j["url"])}">Apply ({j["source"]})</a>')
    return "\n".join(lines)


# ---------------------------------------------------------------- main
def load(path, default):
    try:
        return json.load(open(path))
    except Exception:
        return default


def main():
    os.makedirs(os.path.join(ROOT, "data"), exist_ok=True)
    seen = load(SEEN_FILE, {})
    first_run = not seen
    resolved = load(RESOLVED_FILE, {})

    todo = [c for c in CFG["companies"] if c["name"] not in resolved or "--discover" in sys.argv]
    if todo:
        with ThreadPoolExecutor(12) as ex:
            for c, r in zip(todo, ex.map(discover, todo)):
                resolved[c["name"]] = r
        json.dump(resolved, open(RESOLVED_FILE, "w"), indent=1)
        print("not found:", [k for k, v in resolved.items() if not v])

    jobs = []

    def fetch_company(item):
        name, r = item
        try:
            js = ATS[r["ats"]](r["slug"])
            for j in js:
                j["company"] = name
            return js
        except Exception as e:
            print("company error", name, e)
            return []

    with ThreadPoolExecutor(12) as ex:
        for js in ex.map(fetch_company, [(k, v) for k, v in resolved.items() if v]):
            jobs += js
    stats = {"company pages": len(jobs)}
    a = arbeitnow(); stats["arbeitnow"] = len(a); jobs += a
    l = linkedin(); stats["linkedin"] = len(l); jobs += l
    jobs += portals(stats)
    print("source counts:", stats)
    with open(os.path.join(ROOT, "data", "runs.log"), "a") as f:
        f.write(f"{datetime.now(timezone.utc).isoformat(timespec='minutes')} {json.dumps(stats)}\n")
    with open(os.path.join(ROOT, "data", "last_run.json"), "w") as f:
        json.dump({"at": datetime.now(timezone.utc).isoformat(timespec="minutes"), "sources": stats,
                   "companies_not_found": [k for k, v in resolved.items() if not v]}, f, indent=1)

    # dedupe by id and by company+title
    new, keys = [], set()
    for j in jobs:
        k = (j["company"].lower() or j["url"], j["title"].lower())
        if j["id"] in seen or k in keys or "|".join(k) in seen:
            continue
        keys.add(k)
        if title_ok(j):
            new.append(j)
        seen[j["id"]] = seen["|".join(k)] = int(time.time())

    for j in new:
        if j["source"] == "linkedin" and not first_run:
            linkedin_desc(j)
    new = [j for j in map(score, new) if keep(j)]
    new.sort(key=lambda j: -j["score"])
    print(f"fetched {len(jobs)}, new matches {len(new)}, first_run={first_run}")

    # keep seen small: drop entries older than 60 days
    cutoff = time.time() - 60 * 86400
    seen = {k: v for k, v in seen.items() if v > cutoff}
    json.dump(seen, open(SEEN_FILE, "w"))

    newfile = not os.path.exists(JOBS_CSV)
    with open(JOBS_CSV, "a", newline="") as f:
        w = csv.writer(f)
        if newfile:
            w.writerow(["found_at", "score", "company", "title", "location", "salary_max_eur", "match_pct", "german", "strong", "learn", "source", "url"])
        now = datetime.now(timezone.utc).isoformat(timespec="minutes")
        for j in new:
            w.writerow([now, j["score"], j["company"], j["title"], j["location"], j["salary"] or "",
                        j.get("match") if j.get("match") is not None else "", j["german"], ";".join(j["strong"]), ";".join(j["learn"]), j["source"], j["url"]])

    if first_run:
        send(f"👋 Job watcher is live. Tracking {len(jobs)} current postings; "
             f"from now on you'll get each new match here at 9, 11, 13, 15 and 17 Berlin time.\n\n"
             f"Sources that answered: " + ", ".join(f"{k} {v}" for k, v in stats.items()) +
             f"\n\nTop {min(10, len(new))} current matches:")
        for j in new[:10]:
            send(fmt(j), j['url'], f"{j['score']} · {j['company'] or j['source']}")
    else:
        for j in new[:25]:
            send(fmt(j), j['url'], f"{j['score']} · {j['company'] or j['source']}")
        if len(new) > 25:
            send(f"…and {len(new) - 25} more lower-scored matches (see jobs.csv in the repo).")


if __name__ == "__main__":
    main()
