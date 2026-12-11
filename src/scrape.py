"""Stage 2: scrape Wikipedia for universities and research institutes.

Step 1 (lists): read the "List of universities in <country>" pages and the
"Research institutes in <country>" categories, and keep each institution's
name and link.
Step 2 (pages): visit each institution's page and read its city, year
founded, type (public or private) and other names from the infobox.
Step 3 (reference): merge both into one table of institutions
(data/silver/institutions.csv) and a table of their name variants
(data/silver/institution_aliases.csv), used in Stage 3 to match affiliations.

Test first, then run everything (pages already saved are never fetched again):
    python src/scrape.py --step lists
    python src/scrape.py --step pages --max-pages 20
    python src/scrape.py
"""
import argparse
import collections
import csv
import glob
import gzip
import hashlib
import json
import re
import time
import unicodedata
from urllib.parse import unquote, urljoin, urlparse

import requests
from bs4 import BeautifulSoup

# Reuse the Stage 1 politeness tools: same User-Agent, same robots.txt check,
# same bronze layout, same email scrubbing.
from collect import BRONZE_DIR, ROOT, allowed, save_raw, scrub_emails, session

WIKI = "https://en.wikipedia.org/wiki/"
COUNTRIES = ["Rwanda", "Kenya", "Uganda", "Tanzania", "Burundi"]
LIST_PAGES = {c: f"List_of_universities_in_{c}" for c in COUNTRIES}
CATEGORY_PAGES = {c: f"Category:Research_institutes_in_{c}" for c in COUNTRIES}
SILVER = ROOT / "data" / "silver" / "wikipedia"
LINKS_CSV = SILVER / "institution_links.csv"

# Sections of a list page that are not lists of institutions.
SKIP_SECTIONS = {"references", "see also", "external links", "further reading", "notes"}
# Kenya's list ends with private computer and secretarial schools: not research.
SKIP_SECTIONS.add("proprietary schools")


# --------------------------------------------------------------------------
# Polite fetching, with every page kept in bronze and read from there next time
# --------------------------------------------------------------------------

def page_name(kind, title):
    """A safe, unique file name for one Wikipedia page."""
    safe = re.sub(r"[^\w.-]+", "_", title)[:100]
    tag = hashlib.sha1(title.encode()).hexdigest()[:8]
    return f"{kind}_{safe}_{tag}"


def fetch(url, pause=1.0, retries=4):
    """Fetch one page politely. Returns the response, or None for a 404.

    Retries only when retrying can help (429 and 5xx, or network errors).
    """
    if not allowed(url):
        raise PermissionError(f"robots.txt does not allow {url}")
    for attempt in range(retries):
        try:
            response = session.get(url, timeout=60)
            if response.status_code == 404:
                time.sleep(pause)
                return None
            if response.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"status {response.status_code}")
            response.raise_for_status()
            time.sleep(pause)
            return response
        except requests.RequestException as err:
            if attempt == retries - 1:
                raise
            wait = 5 * 2 ** attempt
            print(f"  retry in {wait}s ({err})")
            time.sleep(wait)


def get_page(kind, title):
    """Return the saved copy of a page if we have one; otherwise fetch and save it.

    Returns the payload dict: url, status and html (html is None for a 404).
    """
    name = page_name(kind, title)
    saved = sorted(glob.glob(str(BRONZE_DIR / "source=wikipedia" / "ingest_date=*"
                                 / f"{name}.json.gz")))
    if saved:
        with gzip.open(saved[-1], "rt", encoding="utf-8") as f:
            return json.load(f)["payload"]
    url = WIKI + title
    response = fetch(url)
    payload = {"title": title, "url": url,
               "status": 404 if response is None else response.status_code,
               "html": None if response is None else response.text}
    payload = scrub_emails(payload)
    save_raw("wikipedia", name, payload)
    print(f"  fetched {title} ({payload['status']})")
    return payload


# --------------------------------------------------------------------------
# Small HTML helpers
# --------------------------------------------------------------------------

def clean_text(node):
    """Visible text of a node, without footnote marks like [12]."""
    for sup in node.select("sup"):
        sup.decompose()
    text = node.get_text(" ", strip=True)
    text = re.sub(r"\[\s*(?:\d+|[a-z]{2,3})\s*\]", "", text)   # [12], [ fr ]
    text = re.sub(r"\s+([.,;:)])", r"\1", text)
    text = re.sub(r"\(\s+", "(", text)
    return re.sub(r"\s+", " ", text).strip()


def article_title(href, base=WIKI):
    """The article title an href points to, or None if it is not an existing article
    (red links, footnotes, files, categories, external sites)."""
    if not href:
        return None
    parts = urlparse(urljoin(base, href))
    if parts.netloc != "en.wikipedia.org" or not parts.path.startswith("/wiki/"):
        return None
    if parts.query:                      # e.g. ?action=edit&redlink=1
        return None
    title = unquote(parts.path[len("/wiki/"):])
    if not title or ":" in title:        # File:, Category:, Help:, ...
        return None
    return title


def first_article_link(node, name):
    """The article of the institution itself: a link whose text starts the name.

    Other links in the same cell or line (towns, mentor universities) are ignored.
    """
    start = name.lower()[:12]
    for a in node.select("a[href]"):
        title = article_title(a["href"])
        anchor = a.get_text(" ", strip=True).lower()
        if title and anchor and (anchor.startswith(start) or start.startswith(anchor[:12])):
            return title
    return None


def split_name(text):
    """'Mount Kenya University (MKU)' -> ('Mount Kenya University', 'MKU')."""
    text = re.sub(r"\b(?:https?://|www\.)\S+", "", text).strip(" -–—,")
    acronym = None
    m = re.search(r"\(\s*([^()]{2,15})\s*\)\s*$", text)
    if m and re.fullmatch(r"[A-Z][A-Za-z&.\-]*[A-Z.]", m.group(1).strip()):
        acronym = m.group(1).strip()
        text = text[:m.start()].strip()
    else:
        m = re.search(r"\s[-–—]\s*([A-Z][A-Z&.\-]{1,10})$", text)   # 'Institute - ADMI'
        if m:
            acronym = m.group(1)
            text = text[:m.start()].strip()
    return text.strip(" -–—,"), acronym


INSTITUTION_WORD = r"(?:Institut\w*|College|Polytechnic|School|University|Centre|Center|Academy)"


def split_town(name):
    """'Intraglobal Training Institute - Kisumu' -> ('Intraglobal Training Institute', 'Kisumu').

    Kenya's list adds the town of each branch after a dash; without it the
    branches of one institution share one name.
    """
    m = re.match(rf"^(.*\b{INSTITUTION_WORD}\b[^-–—]*?)\s+[-–—]\s*([A-Z][\w'’ ,.]+)$", name)
    if m and not re.search(INSTITUTION_WORD, m.group(2)):
        return m.group(1).strip(), m.group(2).strip(" ,.")
    return name, ""


def section_of(node):
    heading = node.find_previous(["h2", "h3"])
    text = clean_text(BeautifulSoup(str(heading), "html.parser")) if heading else ""
    return "" if text.lower() == "contents" else text


# --------------------------------------------------------------------------
# Step 1: lists of universities and categories of research institutes
# --------------------------------------------------------------------------

HEADER_PATTERNS = {
    "name": r"name|institution|universit|college",
    "acronym": r"abbrev|acronym",
    "location": r"location|area|region|city",
    "founded": r"established|founded",
    "type": r"^type$",
}


def column_index(headers, kind):
    for i, h in enumerate(headers):
        h = h.lower()
        if kind == "name" and re.search(r"original|former|mentor", h):
            continue
        if re.search(HEADER_PATTERNS[kind], h):
            return i
    return None


def parse_tables(body, country, source):
    rows, short = [], 0
    for table in body.select("table.wikitable"):
        trs = table.select("tr")
        if not trs:
            continue
        headers = [clean_text(th) for th in trs[0].find_all(["th", "td"])]
        cols = {k: column_index(headers, k) for k in HEADER_PATTERNS}
        if cols["name"] is None:
            print(f"  {country}: table without a name column skipped: {headers}")
            continue
        section = section_of(table)
        for tr in trs[1:]:
            cells = tr.find_all(["td", "th"])
            if len(cells) <= cols["name"]:   # empty or separator row
                continue
            # A short row has merged cells: only the name column (on the left) still
            # lines up, so the other columns are left empty rather than guessed.
            aligned = len(cells) >= len(headers)
            if not aligned:
                short += 1

            def cell(kind):
                i = cols[kind]
                return clean_text(cells[i]) if i is not None and aligned else ""

            name, acronym = split_name(clean_text(BeautifulSoup(str(cells[cols["name"]]), "html.parser")))
            if not name:
                continue
            link = first_article_link(cells[cols["name"]], name)
            rows.append({
                "country": country, "name": name, "acronym": cell("acronym") or acronym or "",
                "wiki_title": link or "", "parent": "",
                "list_location": cell("location"), "list_founded": cell("founded"),
                "list_type": cell("type"), "section": section, "source_page": source})
    if short:
        print(f"  {country}: {short} table rows with merged cells (name kept, other columns left empty)")
    return rows


def own_text(li):
    """Text of a list item without its nested sub-list."""
    li = BeautifulSoup(str(li), "html.parser").li
    for sub in li.find_all(["ul", "ol"]):
        sub.decompose()
    return li, clean_text(li)


def parse_bullets(body, country, source):
    rows = []
    for li in body.select("li"):
        if li.find_parent("table") or li.find_parent(class_=["navbox", "reflist", "references", "toc"]):
            continue
        section = section_of(li)
        if section.lower() in SKIP_SECTIONS:
            continue
        li_own, text = own_text(li)
        name, acronym = split_name(text)
        name, place = split_town(name)
        if len(name) < 4:
            continue
        parent_li = li.find_parent("li")
        parent = split_name(own_text(parent_li)[1])[0] if parent_li else ""
        rows.append({
            "country": country, "name": name, "acronym": acronym or "",
            "wiki_title": first_article_link(li_own, name) or "", "parent": parent,
            "list_location": place, "list_founded": "", "list_type": "",
            "section": section, "source_page": source})
    return rows


def parse_category(html, country, source):
    """Pages of a category, and the titles of its subcategories."""
    soup = BeautifulSoup(html, "html.parser")
    rows = []
    for a in soup.select("#mw-pages li a[href]"):
        title = article_title(a["href"])
        if title:
            rows.append({
                "country": country, "name": a.get_text(strip=True), "acronym": "",
                "wiki_title": title, "parent": "", "list_location": "", "list_founded": "",
                "list_type": "",
                "section": "Research institutes", "source_page": source})
    subcats = [unquote(urlparse(urljoin(WIKI, a["href"])).path[len("/wiki/"):])
               for a in soup.select("#mw-subcategories li a[href]")]
    return rows, subcats


def scrape_lists():
    rows = []
    for country in COUNTRIES:
        page = get_page("list", LIST_PAGES[country])
        if page["html"]:
            body = BeautifulSoup(page["html"], "html.parser").select_one("div.mw-parser-output")
            found = parse_tables(body, country, LIST_PAGES[country])
            found += parse_bullets(body, country, LIST_PAGES[country])
            print(f"{country}: {len(found)} entries in the list of universities")
            rows += found
        # Research institutes: the category and its subcategories, one level down.
        todo = [CATEGORY_PAGES[country]]
        for depth in range(2):
            next_todo = []
            for title in todo:
                page = get_page("category", title)
                if not page["html"]:
                    print(f"{country}: no page {title}")
                    continue
                found, subcats = parse_category(page["html"], country, title)
                print(f"{country}: {len(found)} pages in {title}")
                rows += found
                next_todo += subcats
            todo = next_todo
    write_csv(LINKS_CSV, rows)
    linked = sum(1 for r in rows if r["wiki_title"])
    print(f"\n{len(rows)} entries, {linked} with a Wikipedia article -> {LINKS_CSV}")
    return rows


# --------------------------------------------------------------------------
# Step 2: each institution's own page, and its infobox
# --------------------------------------------------------------------------

PAGES_CSV = SILVER / "institution_pages.csv"
LABELS = {
    "city": ["city", "location", "headquarters", "address"],
    "founded": ["established", "founded", "formation", "opened", "founded in"],
    "type": ["type"],
    "other_names": ["other name", "other names", "former name", "former names",
                    "formerly called", "formerly", "abbreviation", "acronym",
                    "native name", "also known as"],
}
COUNTRY_WORDS = set(COUNTRIES) | {"Tanganyika", "Zanzibar", "Africa", "East Africa"}
# Parts of a location that are a street address rather than a town.
ADDRESS_WORDS = re.compile(
    r"(?i)\b(rd|road|street|st|wy|way|avenue|ave|boulevard|blvd|drive|highway|hwy|lane|"
    r"plot|box|p\.?\s?o|b\.?p|floor|building|house|district|county|region|province)\b")


def infobox_fields(soup):
    """Label -> text of every row of the page's infobox (empty dict if none)."""
    box = soup.select_one("table.infobox")
    if box is None:
        return {}
    for junk in box.select(".geo-inline, .geo, .geo-dec, .geo-dms, .plainlinks, "
                           "style, .noprint, sup"):
        junk.decompose()
    fields = {}
    for tr in box.select("tr"):
        th, td = tr.find("th"), tr.find("td")
        if th and td:
            label = clean_text(th).lower().rstrip(":")
            fields.setdefault(label, td)
    return fields


def pick(fields, kind):
    for label in LABELS[kind]:
        if label in fields:
            return fields[label]
    return None


def parse_city(td):
    """'B.P. 1550, Bujumbura, Burundi' -> 'Bujumbura'."""
    if td is None:
        return ""
    for br in td.find_all("br"):
        br.replace_with(", ")
    for part in re.split(r"[,;\n]| - ", clean_text(td)):
        part = re.sub(r"^[^:]{0,30}:\s*", "", part).strip(" .()")   # 'Main campus: X'
        if (len(part) > 2 and not re.search(r"\d", part) and part not in COUNTRY_WORDS
                and not ADDRESS_WORDS.search(part)
                and not any(re.search(rf"\b{c}\b", part) for c in COUNTRIES)):
            return part
    return ""


def parse_year(td):
    if td is None:
        return ""
    m = re.search(r"\b(1[6-9]\d\d|20[0-2]\d)\b", clean_text(td))
    return m.group(1) if m else ""


def parse_type(td):
    """('public' | 'private' | other, raw text)."""
    if td is None:
        return "", ""
    raw = clean_text(td)
    low = raw.lower()
    has_public = re.search(r"\b(public|government|state|national)\b", low)
    has_private = re.search(r"\b(private|non-profit|nonprofit|church|catholic|faith)\b", low)
    if has_public and not has_private:
        return "public", raw
    if has_private and not has_public:
        return "private", raw
    return "", raw


def parse_other_names(fields):
    names = []
    for label in LABELS["other_names"]:
        td = fields.get(label)
        if td is None:
            continue
        for br in td.find_all("br"):
            br.replace_with(" | ")
        for li in td.find_all("li"):
            li.insert_after(" | ")
        for part in re.split(r"\s*[|;]\s*|\s+/\s+", clean_text(td)):
            part = re.sub(r"\(\s*\d{4}\s*[–-]\s*\d{0,4}\s*\)", "", part)   # (1964–77)
            part = re.sub(r"^[^:]{0,30}:\s*", "", part).strip(" ,.()")         # 'Formerly: X'
            if part and len(part) <= 120:
                names.append(part)
    return names


def lead_paragraph(soup):
    body = soup.select_one("div.mw-parser-output")
    if body is None:
        return None
    for p in body.find_all("p"):
        if p.find_parent("table") or "mw-empty-elt" in (p.get("class") or []):
            continue
        if p.get_text(strip=True):
            return p
    return None


def parse_page(html):
    soup = BeautifulSoup(html, "html.parser")
    canonical = soup.select_one('link[rel="canonical"]')
    resolved = article_title(canonical["href"]) if canonical else None
    categories = [a.get_text(strip=True) for a in soup.select("#mw-normal-catlinks ul li a")]
    lead = lead_paragraph(soup)
    bold = [clean_text(b).strip(" ,.()") for b in lead.find_all("b")] if lead is not None else []
    lead_text = clean_text(BeautifulSoup(str(lead), "html.parser")) if lead is not None else ""
    fields = infobox_fields(soup)
    location_text = clean_text(BeautifulSoup(str(pick(fields, "city")), "html.parser")) \
        if pick(fields, "city") is not None else ""
    type_class, type_raw = parse_type(pick(fields, "type"))
    # Which of our five countries the page itself mentions: used later to catch
    # list links that point to the wrong article.
    evidence = " ".join([location_text, lead_text, " ".join(categories)])
    mentioned = [c for c in COUNTRIES if c in evidence]
    return {
        "resolved_title": resolved or "",
        "has_infobox": bool(fields),
        "city": parse_city(pick(fields, "city")),
        "founded": parse_year(pick(fields, "founded")),
        "type": type_class, "type_raw": type_raw[:120],
        "other_names": " | ".join(dict.fromkeys(parse_other_names(fields))),
        "lead_names": " | ".join(dict.fromkeys(b for b in bold if len(b) > 1)),
        "countries_mentioned": " | ".join(mentioned),
    }


def scrape_pages(max_pages=None):
    links = read_csv(LINKS_CSV)
    titles = list(dict.fromkeys(r["wiki_title"] for r in links if r["wiki_title"]))
    if max_pages:                                  # testing only
        titles = titles[:max_pages]
    rows = []
    for i, title in enumerate(titles, 1):
        page = get_page("page", title)
        row = {"wiki_title": title, "status": page["status"]}
        if page["html"]:
            row.update(parse_page(page["html"]))
        rows.append(row)
        if i % 25 == 0:
            print(f"  {i}/{len(titles)} pages")
    fieldnames = ["wiki_title", "status", "resolved_title", "has_infobox", "city", "founded",
                  "type", "type_raw", "other_names", "lead_names", "countries_mentioned"]
    rows = [{k: r.get(k, "") for k in fieldnames} for r in rows]
    write_csv(PAGES_CSV, rows)
    ok = [r for r in rows if r["status"] == 200]
    print(f"\n{len(rows)} pages ({len(ok)} found), "
          f"{sum(1 for r in ok if r['has_infobox'])} with an infobox: "
          f"city {sum(1 for r in ok if r['city'])}, founded {sum(1 for r in ok if r['founded'])}, "
          f"type {sum(1 for r in ok if r['type'])} -> {PAGES_CSV}")
    return rows


# --------------------------------------------------------------------------
# Step 3: one reference table of institutions, and a table of their name variants
# --------------------------------------------------------------------------

INSTITUTIONS_CSV = ROOT / "data" / "silver" / "institutions.csv"
ALIASES_CSV = ROOT / "data" / "silver" / "institution_aliases.csv"


def normalize(name):
    """Lower case, no accents, no punctuation: used to compare names."""
    name = re.sub(r"['’`.]", "", name)                     # K.A.G -> KAG, Paul's -> Pauls
    name = re.sub(r"[-–—/,()]", " ", name)
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    name = name.lower().replace("&", " and ")
    name = re.sub(r"[^a-z0-9]+", " ", name)
    name = re.sub(r"^the ", "", name.strip())
    return re.sub(r"\s+", " ", name).strip()


def slug(text):
    return re.sub(r"[^a-z0-9]+", "-", normalize(text)).strip("-")


def kind_of(section):
    s = section.lower()
    if "research" in s:
        return "research institute"
    if "technical" in s or "vocational" in s or "polytechnic" in s:
        return "technical college"
    if "nursing" in s:
        return "nursing school"
    return "university or college"


def type_from_list(row):
    for text in (row["list_type"], row["section"]):
        t = text.lower()
        if "public" in t or "military" in t:
            return "public"
        if "private" in t or "proprietary" in t:
            return "private"
    return ""


def usable_page(link, pages):
    """The page of this list entry, if we can trust it is about this institution."""
    page = pages.get(link["wiki_title"])
    if not page or page["status"] != "200":
        return None
    if page["resolved_title"].startswith("List_of"):          # redirect to a list
        return None
    if link["country"] not in page["countries_mentioned"].split(" | "):
        return None                                            # link to the wrong article
    # 'Eldoret Polytechnic' links to the article about the town of Eldoret: an
    # article whose title names no institution, for a longer name in the list.
    title = page["resolved_title"].replace("_", " ")
    if (not re.search(INSTITUTION_WORD, title, re.IGNORECASE)
            and normalize(title) != normalize(link["name"])):
        return None
    return page


def build_reference():
    links = read_csv(LINKS_CSV)
    pages = {p["wiki_title"]: p for p in read_csv(PAGES_CSV)}

    # 1. Group list entries into institutions: by article when we have a usable
    #    one, otherwise by country and normalised name.
    groups, key_of_name = {}, {}
    entries = [l for l in links if not l["parent"]]
    entries.sort(key=lambda l: not usable_page(l, pages))      # linked entries first
    for link in entries:
        page = usable_page(link, pages)
        name_key = (link["country"], normalize(link["name"]))
        if page:
            key = page["resolved_title"]
            # Every name the article gives is a way a name-only entry can find it.
            names = [page["resolved_title"].replace("_", " "), link["name"]]
            names += page["other_names"].split(" | ") + page["lead_names"].split(" | ")
            for n in names:
                if len(normalize(n)) > 6:                  # not short acronyms
                    key_of_name.setdefault((link["country"], normalize(n)), key)
        else:
            key = key_of_name.get(name_key, "name:" + "|".join(name_key))
        groups.setdefault(key, {"page": page, "links": []})["links"].append(link)
        key_of_name.setdefault(name_key, key)

    institutions, aliases = [], []
    id_of_key = {}
    for key, g in groups.items():
        links_ = g["links"]
        page = g["page"]
        countries = collections.Counter(l["country"] for l in links_)
        # Listed in two countries (a branch campus): home is where it is listed most,
        # then where it is listed under exactly its own name.
        title_norm = normalize(page["resolved_title"].replace("_", " ")) if page else ""
        country = max(countries, key=lambda c: (countries[c], any(
            normalize(l["name"]) == title_norm for l in links_ if l["country"] == c)))
        name = page["resolved_title"].replace("_", " ") if page else links_[0]["name"]
        home = [l for l in links_ if l["country"] == country]    # not a branch abroad
        list_years = [m.group(1) for l in home
                      if (m := re.search(r"\b(1[6-9]\d\d|20[0-2]\d)\b", l["list_founded"]))]
        list_cities = [l["list_location"].split(",")[0].strip() for l in home if l["list_location"]]
        list_types = [t for l in home if (t := type_from_list(l))]
        inst_id = f"{slug(country)[:3]}-{slug(name)}"
        id_of_key[key] = inst_id
        institutions.append({
            "institution_id": inst_id, "name": name, "country": country,
            "also_listed_in": " | ".join(sorted(set(countries) - {country})),
            "kind": kind_of(links_[0]["section"]),
            "city": (page or {}).get("city") or (list_cities[0] if list_cities else ""),
            "founded": (page or {}).get("founded") or (list_years[0] if list_years else ""),
            "type": (page or {}).get("type") or (list_types[0] if list_types else ""),
            "wiki_title": page["resolved_title"] if page else "",
            "wiki_url": WIKI + page["resolved_title"] if page else "",
            "list_founded": list_years[0] if list_years else "",
            "sources": " | ".join(sorted({l["source_page"] for l in links_})),
        })
        variants = [(name, "name")]
        variants += [(l["name"], "list name") for l in links_]
        variants += [(l["acronym"], "acronym") for l in links_ if l["acronym"]]
        if page:
            variants += [(v, "other name") for v in page["other_names"].split(" | ") if v]
            variants += [(v, "lead name") for v in page["lead_names"].split(" | ") if v]
        seen = set()
        for alias, kind in variants:
            alias = re.sub(r"\s*\([^)]*$", "", alias).strip()     # 'MuCCoBS (2004' -> 'MuCCoBS'
            norm = normalize(alias)
            if len(norm) < 2 or norm in seen:
                continue
            seen.add(norm)
            if kind != "acronym" and re.fullmatch(r"[A-Z][A-Za-z.&\-]{1,9}", alias) and alias.upper() == alias:
                kind = "acronym"
            aliases.append({"institution_id": inst_id, "country": country, "alias": alias,
                            "alias_norm": norm, "kind": kind})

    # 2. Sub-units (e.g. the colleges of the University of Rwanda) become name
    #    variants of their parent institution.
    for link in links:
        if not link["parent"]:
            continue
        parent_key = key_of_name.get((link["country"], normalize(link["parent"])))
        if parent_key not in id_of_key:
            continue
        for alias, kind in [(link["name"], "sub-unit"), (link["acronym"], "sub-unit acronym")]:
            if alias:
                aliases.append({"institution_id": id_of_key[parent_key], "country": link["country"],
                                "alias": alias, "alias_norm": normalize(alias), "kind": kind})

    # 3. A variant that points to more than one institution (e.g. 'MUST' for three
    #    universities, or a former name now used by another one) is ambiguous:
    #    Stage 3 must not match on it alone.
    owners = collections.defaultdict(set)
    for a in aliases:
        owners[a["alias_norm"]].add(a["institution_id"])
    for a in aliases:
        a["ambiguous"] = len(owners[a["alias_norm"]]) > 1

    institutions.sort(key=lambda r: (r["country"], r["name"]))
    aliases.sort(key=lambda r: (r["institution_id"], r["kind"], r["alias"]))
    write_csv(INSTITUTIONS_CSV, institutions)
    write_csv(ALIASES_CSV, aliases)
    report(institutions, aliases)
    return institutions, aliases


def report(institutions, aliases):
    print(f"{'country':10} {'institutions':>12} {'with page':>9} {'city':>5} {'founded':>7} {'type':>5}")
    for c in COUNTRIES:
        rows = [r for r in institutions if r["country"] == c]
        print(f"{c:10} {len(rows):12} {sum(bool(r['wiki_title']) for r in rows):9} "
              f"{sum(bool(r['city']) for r in rows):5} {sum(bool(r['founded']) for r in rows):7} "
              f"{sum(bool(r['type']) for r in rows):5}")
    print(f"{len(institutions)} institutions -> {INSTITUTIONS_CSV}")
    amb = sum(a["ambiguous"] for a in aliases)
    print(f"{len(aliases)} name variants ({amb} ambiguous) -> {ALIASES_CSV}")
    # Independent check: the founding year in the infobox against the one in the list.
    both = [r for r in institutions
            if r["wiki_title"] and r["list_founded"] and r["founded"]]
    same = [r for r in both if r["founded"] == r["list_founded"]]
    close = [r for r in both if abs(int(r["founded"]) - int(r["list_founded"])) <= 1]
    print(f"Check: for {len(both)} institutions with a founding year in both the infobox and "
          f"the list, the two agree exactly for {len(same)} and within one year for {len(close)}. "
          "Look at the rest by hand: often one source gives the year a college opened and "
          "the other the year it became a university.")


# --------------------------------------------------------------------------

def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def read_csv(path):
    if not path.exists():
        raise SystemExit(f"{path} is missing: run the earlier steps first "
                         "(python src/scrape.py runs lists, pages and reference in order)")
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


STEPS = {"lists": scrape_lists, "pages": scrape_pages, "reference": build_reference}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--step", choices=list(STEPS), help="run one step only (default: all)")
    ap.add_argument("--max-pages", type=int, default=None,
                    help="pages step: visit only the first N institution pages (testing)")
    args = ap.parse_args()
    for name, step in STEPS.items():
        if args.step in (None, name):
            print(f"== {name}")
            step(max_pages=args.max_pages) if name == "pages" else step()


if __name__ == "__main__":
    main()
