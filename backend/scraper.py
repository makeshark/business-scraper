"""
scraper.py – Core scraping logic for business info extraction.

Extraction pipeline per domain:
  1. Fetch homepage (HTTPS → HTTP fallback, www prefix fallback)
  2. Parse structured data: JSON-LD, itemprop/Schema.org, og: meta, hCard
  3. Regex fallbacks for phone, email, address
  4. Check /contact, /about, and other subpages for missing fields
  5. Google Maps Places API fallback for address (requires GOOGLE_API_KEY)
  6. Facebook page scrape fallback for email
"""

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

# ─── HTTP config ──────────────────────────────────────────────────────────────
TIMEOUT = httpx.Timeout(connect=20.0, read=45.0, write=20.0, pool=10.0)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "DNT": "1",
}

# Subpages to check when homepage is missing data
SUBPAGES = [
    "/contact",
    "/contact-us",
    "/contactus",
    "/about",
    "/about-us",
    "/aboutus",
    "/location",
    "/locations",
    "/find-us",
    "/store",
    "/reach-us",
]

# ─── Regex patterns ───────────────────────────────────────────────────────────
EMAIL_RE = re.compile(
    r"(?<![=@\w])"          # not preceded by = @ or word char (avoid CSS/URLs)
    r"[a-zA-Z0-9._%+\-]+"
    r"@"
    r"[a-zA-Z0-9.\-]+"
    r"\.[a-zA-Z]{2,}"
)

PHONE_RE = re.compile(
    r"(?:\+?1[\s.\-]?)?"                          # optional country code
    r"(?:\(?\d{3}\)?[\s.\-]?)"                    # area code
    r"\d{3}"
    r"[\s.\-]?"
    r"\d{4}"
    r"(?!\d)"                                      # not followed by digit
)

# US/CA street address pattern
ADDRESS_RE = re.compile(
    r"\d{1,6}\s+"
    r"(?:[A-Za-z0-9#&'.]+\s+){1,6}"
    r"(?:Street|St|Avenue|Ave|Boulevard|Blvd|Road|Rd|Drive|Dr|Lane|Ln|"
    r"Court|Ct|Place|Pl|Way|Circle|Cir|Highway|Hwy|Parkway|Pkwy|"
    r"Trail|Trl|Terrace|Ter|Suite|Ste|Floor|Fl|Unit|Apt)"
    r"(?:\.?\s+\d+)?"                             # suite/unit number
    r"[,\s]+"
    r"[A-Za-z\s]{2,30}"                           # city
    r",?\s*"
    r"(?:[A-Z]{2})"                               # state abbreviation
    r"\s+"
    r"\d{5}(?:-\d{4})?",                          # ZIP
    re.IGNORECASE,
)

# Emails to ignore
SKIP_EMAIL_RE = re.compile(
    r"noreply|no-reply|donotreply|do-not-reply|"
    r"webmaster|postmaster|bounce|mailer-daemon|"
    r"@sentry\.|@example\.|@test\.",
    re.IGNORECASE,
)

# Placeholder local-parts commonly found in HTML form placeholders / templates
PLACEHOLDER_LOCAL_RE = re.compile(
    r"^(your|name|email|username|user|someone|info|hello|contact|you|youremail)$",
    re.IGNORECASE,
)

# Image filenames accidentally matched by EMAIL_RE (e.g. "thumb@2x.png")
IMAGE_EXT_RE = re.compile(r"\.(png|jpg|jpeg|gif|svg|webp|ico|woff|ttf|eot)$", re.IGNORECASE)

# JSON-LD @type values that represent a business or organisation
_BUSINESS_LD_TYPES = {
    "localbusiness", "organization", "corporation", "store", "restaurant",
    "foodestablishment", "medicalorganization", "educationalorganization",
    "sportsorganization", "ngo", "hotel", "lodgingbusiness", "autodealer",
    "dentist", "physician", "legalservice", "financialservice",
    "realestateagent", "plumber", "electrician", "generalcontractor",
    "homegoodsstore", "clothingstore", "electronicsstore", "furniturestore",
    "hardwarestore", "professionalservice", "healthandbeautybuisness",
    "beautysalon", "hairsalon", "gymorsportsfacility", "bankorbankingbusiness",
    "insuranceagency", "accountingservice", "travelagency", "veterinarycare",
}

# Title segments that are page labels, not business names
_GENERIC_TITLE_WORDS = {
    "home", "homepage", "welcome", "index", "main", "about", "contact",
    "about us", "contact us", "services", "products", "news", "blog",
    "untitled", "default", "page", "site",
}

# Full US state / Canadian province names → 2-letter abbreviation
# Sorted longest-first so multi-word names replace before single-word substrings
_FULL_STATE_NAMES: dict[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR",
    "california": "CA", "colorado": "CO", "connecticut": "CT", "delaware": "DE",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
    "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS",
    "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN", "mississippi": "MS",
    "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK",
    "oregon": "OR", "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT",
    "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY", "district of columbia": "DC",
    # Canadian provinces
    "british columbia": "BC", "newfoundland and labrador": "NL",
    "newfoundland": "NL", "nova scotia": "NS", "new brunswick": "NB",
    "prince edward island": "PE", "ontario": "ON", "quebec": "QC",
    "alberta": "AB", "manitoba": "MB", "saskatchewan": "SK",
}
# Street suffix words used to split street from city in comma-free addresses
_STREET_SUFFIX_RE = re.compile(
    r"\b(?:Street|Avenue|Boulevard|Road|Drive|Lane|Court|Place|Way|"
    r"Parkway|Highway|Circle|Terrace|Trail|Pike|Loop|Run|"
    r"St|Ave|Blvd|Rd|Dr|Ln|Ct|Pl|Pkwy|Hwy|Cir|Ter|Trl)\b\.?",
    re.IGNORECASE,
)

# Compiled address-parsing patterns (built once at import time)
# Sorted longest-first so multi-word names match before single-word substrings
_STATE_TOKENS: list[str] = sorted(
    list(_FULL_STATE_NAMES.keys()) + list(set(_FULL_STATE_NAMES.values())),
    key=len,
    reverse=True,
)
_STATE_ALTS = "|".join(re.escape(t) for t in _STATE_TOKENS)
_ZIP_RE_STR = r"\d{5}(?:-\d{4})?|[A-Z]\d[A-Z]\s*\d[A-Z]\d"
# Matches: "ST ZIP" or "Full State Name ZIP" (entire comma-part)
_ADDR_STATE_ZIP = re.compile(
    r"^(" + _STATE_ALTS + r")\s+(" + _ZIP_RE_STR + r")$",
    re.IGNORECASE,
)
# Matches: "ST" or "Full State Name" alone (entire comma-part)
_ADDR_STATE_ONLY = re.compile(r"^(" + _STATE_ALTS + r")$", re.IGNORECASE)
# Matches: "City ST ZIP" or "City Full State Name ZIP" (space-separated, no comma)
_ADDR_CITY_STATE_ZIP = re.compile(
    r"^(.+)\s+(" + _STATE_ALTS + r")\s+(" + _ZIP_RE_STR + r")$",
    re.IGNORECASE,
)


# ─── Formatting helpers ───────────────────────────────────────────────────────
def _format_phone(raw: str) -> Optional[str]:
    """Normalize any phone number to (xxx) xxx-xxxx format."""
    if not raw:
        return raw
    digits = re.sub(r"\D", "", raw)
    if len(digits) == 11 and digits[0] == "1":
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
    return raw  # non-standard length — return as-is


def _normalize_state(token: str) -> str:
    """Return 2-letter abbreviation for a full state name, or pass through abbr."""
    return _FULL_STATE_NAMES.get(token.lower(), token.upper())


def _looks_like_street(s: str) -> bool:
    """True if string appears to be a street address (starts with number or has suffix)."""
    return bool(re.match(r"^\d", s)) or bool(_STREET_SUFFIX_RE.search(s))


def _split_street_from_city(street_city: str) -> tuple:
    """
    Given a combined 'street city' token with no comma separator, split at the
    last street-suffix keyword.  Returns (street, city) or (original, None).
    """
    last_suffix = None
    for m in _STREET_SUFFIX_RE.finditer(street_city):
        last_suffix = m
    if last_suffix:
        street = street_city[: last_suffix.end()].strip()
        city = street_city[last_suffix.end() :].strip() or None
        return street, city
    return street_city, None


def _split_address(address: str) -> dict:
    """
    Parse a US/Canadian address string into street, city, state, and zip.

    Handles all common formats:
      • Google Maps:  "123 Main St, Springfield, IL 62701, United States"
      • Website CSV:  "789 Pine Road, Kansas City MO 64105"
      • No commas:    "300 Market St Philadelphia PA 19106"
      • Full state:   "900 University Ave, Riverside, California 92521"
      • City+zip:     "400 Park Ave, New York 10022"
      • Newline-sep:  "300 Market St\nPhiladelphia PA 19106"
    """
    empty = {"street": None, "city": None, "state": None, "zip": None}
    if not address:
        return empty

    # Normalize newlines/tabs to comma separators
    cleaned = re.sub(r"[\n\r\t]+", ", ", address.strip())
    # Strip trailing country name
    cleaned = re.sub(
        r",?\s*\b(United States|USA|Canada)\s*$", "", cleaned, flags=re.IGNORECASE
    )

    parts = [p.strip() for p in cleaned.split(",") if p.strip()]
    if not parts:
        return empty

    street = city = state = zip_code = None
    last = parts[-1]
    remaining = parts[:-1]

    # ── Case 1: last part is "ST ZIP" or "Full State Name ZIP" ───────────────
    m = _ADDR_STATE_ZIP.match(last)
    if m:
        state_token, zip_code = m.group(1), m.group(2)
        state = _normalize_state(state_token)
        if remaining:
            # "Street, New York 10022" — if the only remaining part looks like a
            # street, the state name itself is the city (e.g. "New York").
            if len(remaining) == 1 and _looks_like_street(remaining[0]):
                street = remaining[0]
                city = state_token  # preserve original capitalisation
            else:
                city = remaining[-1]
                street = ", ".join(remaining[:-1]) or None
        return {"street": street, "city": city, "state": state, "zip": zip_code}

    # ── Case 2: last part is "City ST ZIP" (space-separated, no comma) ───────
    m = _ADDR_CITY_STATE_ZIP.match(last)
    if m:
        city_raw, state_token, zip_code = m.group(1), m.group(2), m.group(3)
        state = _normalize_state(state_token)
        if remaining:
            # Multi-part: remaining = street, city_raw = city
            city = city_raw
            street = ", ".join(remaining)
        else:
            # No commas: split city_raw into street + city using street suffixes
            street, city = _split_street_from_city(city_raw)
            if city is None:
                city = city_raw
                street = None
        return {"street": street, "city": city, "state": state, "zip": zip_code}

    # ── Case 3: last part is "ST" or "Full State Name" alone ─────────────────
    m = _ADDR_STATE_ONLY.match(last)
    if m:
        state = _normalize_state(m.group(1))
        if remaining:
            last_rem = remaining[-1]
            mz = re.search(r"\s+(\d{5}(?:-\d{4})?)$", last_rem)
            if mz:
                zip_code = mz.group(1)
                city = last_rem[: mz.start()].strip()
            else:
                city = last_rem
            street = ", ".join(remaining[:-1]) or None
        return {"street": street, "city": city, "state": state, "zip": zip_code}

    # ── Case 4: multiple parts, no recognised state — check last part for zip ─
    if len(parts) >= 2:
        city_part = parts[-1]
        mz = re.search(r"\s+(\d{5}(?:-\d{4})?)$", city_part)
        if mz:
            zip_code = mz.group(1)
            city = city_part[: mz.start()].strip()
        else:
            city = city_part
        street = ", ".join(parts[:-1])
        return {"street": street, "city": city, "state": None, "zip": zip_code}

    # ── Case 5: single token, no state/zip detected ───────────────────────────
    return {"street": parts[0], "city": None, "state": None, "zip": None}


# ─── Data model ───────────────────────────────────────────────────────────────
@dataclass
class BusinessResult:
    domain: str
    business_name: Optional[str] = None
    phone: Optional[str] = None
    email: Optional[str] = None
    address: Optional[str] = None
    status: str = "pending"
    error: Optional[str] = None
    name_source: Optional[str] = None
    phone_source: Optional[str] = None
    email_source: Optional[str] = None
    address_source: Optional[str] = None

    def to_dict(self) -> dict:
        found = sum(1 for v in [self.business_name, self.phone, self.email, self.address] if v)
        if self.status == "pending":
            if found == 4:
                self.status = "complete"
            elif found > 0:
                self.status = "partial"
            else:
                self.status = "failed"
        addr_parts = _split_address(self.address)
        return {
            "domain": self.domain,
            "business_name": self.business_name,
            "phone": _format_phone(self.phone),
            "email": self.email,
            "address": self.address,
            "street": addr_parts["street"],
            "city": addr_parts["city"],
            "state": addr_parts["state"],
            "zip": addr_parts["zip"],
            "status": self.status,
            "error": self.error,
            "sources": {
                "name": self.name_source,
                "phone": self.phone_source,
                "email": self.email_source,
                "address": self.address_source,
            },
        }


# ─── Helpers ──────────────────────────────────────────────────────────────────
def _clean_domain(raw: str) -> str:
    raw = raw.strip()
    if "://" in raw:
        return urlparse(raw).netloc.lstrip("www.")
    return raw.lstrip("www.")


def _is_valid_email(email: str) -> bool:
    local = email.split("@")[0]
    domain = email.split("@")[1] if "@" in email else ""
    if SKIP_EMAIL_RE.search(email):
        return False
    if IMAGE_EXT_RE.search(local) or IMAGE_EXT_RE.search(domain):
        return False
    if len(local) < 2 or len(domain) < 4:
        return False
    if PLACEHOLDER_LOCAL_RE.match(local):
        return False
    return True


def _is_valid_phone(raw: str) -> bool:
    digits = re.sub(r"\D", "", raw)
    return len(digits) in (10, 11)


def _extract_json_ld_blocks(soup: BeautifulSoup) -> list[dict]:
    blocks = []
    for script in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(script.string or "")
            if isinstance(data, list):
                blocks.extend(data)
            elif isinstance(data, dict):
                # Unwrap @graph if present
                if "@graph" in data:
                    blocks.extend(data["@graph"])
                else:
                    blocks.append(data)
        except (json.JSONDecodeError, AttributeError, TypeError):
            pass
    return blocks


def _parse_postal_address(addr: dict) -> str:
    """Convert a Schema.org PostalAddress dict to a human-readable string."""
    parts = [
        addr.get("streetAddress", ""),
        addr.get("addressLocality", ""),
        addr.get("addressRegion", ""),
        addr.get("postalCode", ""),
        addr.get("addressCountry", "") if addr.get("addressCountry") not in ("US", "USA") else "",
    ]
    return ", ".join(p for p in parts if p).strip(", ")


# ─── Name validation helpers ──────────────────────────────────────────────────
def _names_match(a: str, b: str) -> bool:
    """
    Return True if two name strings are meaningfully similar.
    Accepts exact substring containment (either direction) or a word-level match
    where ≥70% of significant words (length > 2) from `a` appear in `b`.
    """
    if not a or not b:
        return False
    a_l, b_l = a.lower().strip(), b.lower().strip()
    if a_l in b_l or b_l in a_l:
        return True
    words = [w for w in re.split(r"\W+", a_l) if len(w) > 2]
    if words:
        return sum(1 for w in words if w in b_l) / len(words) >= 0.7
    return False


def _name_from_title(title: str) -> Optional[str]:
    """
    Extract the most likely business-name segment from a title string.
    Splits on common separators and returns the first non-generic, non-geographic part.
    Geographic segments (e.g. "Mendocino County, CA" or "Austin, TX") are skipped
    so that patterns like "Home | City, ST | Business Name" resolve correctly.
    """
    # Matches location-like segments: "City, ST", "County Name, ST", bare state abbrevs, etc.
    _geo_seg = re.compile(
        r",\s*[A-Z]{2}$"                         # ends with ", ST"
        r"|\b(County|Parish|Township|Borough)\b", # contains a geographic administrative term
        re.IGNORECASE,
    )

    def _is_geo_segment(s: str) -> bool:
        return bool(_geo_seg.search(s))

    for sep in (" - ", " | ", " – ", " — ", " :: ", " » ", " • "):
        if sep in title:
            for part in title.split(sep):
                part = part.strip()
                if part and part.lower() not in _GENERIC_TITLE_WORDS and not _is_geo_segment(part):
                    return part
            break
    if title and title.lower() not in _GENERIC_TITLE_WORDS and not _geo_seg.search(title):
        return title
    return None


def _schema_name_candidates(soup: BeautifulSoup) -> list[str]:
    """
    Collect all business name candidates from Schema.org markup on the page,
    in descending confidence order:
      1. JSON-LD blocks typed as a business/organisation (legalName preferred)
      2. Any other JSON-LD block with a name field
      3. Microdata Organization / LocalBusiness containers
    Duplicates are removed while preserving order.
    """
    seen: list[str] = []

    ld_blocks = _extract_json_ld_blocks(soup)

    # Business-typed JSON-LD blocks first
    for block in ld_blocks:
        raw_type = block.get("@type", "")
        types = [raw_type] if isinstance(raw_type, str) else (raw_type if isinstance(raw_type, list) else [])
        if any(t.lower().split("/")[-1] in _BUSINESS_LD_TYPES for t in types):
            name = block.get("legalName") or block.get("name")
            if name and isinstance(name, str) and name.strip() and name.strip() not in seen:
                seen.append(name.strip())

    # Any remaining JSON-LD blocks
    for block in ld_blocks:
        name = block.get("name")
        if name and isinstance(name, str) and name.strip() and name.strip() not in seen:
            seen.append(name.strip())

    # Microdata: Organization / LocalBusiness containers
    for container in soup.find_all(True, itemtype=re.compile(r"Organization|LocalBusiness", re.I)):
        elem = container.find(itemprop="name")
        if elem:
            val = (elem.get("content") or elem.get_text(strip=True)).strip()
            if val and val not in seen:
                seen.append(val)

    return seen


# ─── Extraction functions ──────────────────────────────────────────────────────
def extract_business_name(soup: BeautifulSoup) -> Optional[str]:
    """
    Extract the business name using a three-signal validation pipeline.

    Signals used to confirm a candidate:
      • Schema markup  – name appears in JSON-LD or microdata on the page
      • Meta title     – name appears in <title> or <meta name="title">

    Priority:
      1. Schema name confirmed by title       (both signals agree — highest confidence)
      2. Non-schema name confirmed by schema  (schema cross-validates og:/app-name)
      3. Non-schema name confirmed by title   (title cross-validates og:/app-name)
      4. Best schema name (unconfirmed)       (schema is authoritative even alone)
      5. Title-derived name                   (fallback when no schema markup exists)
      6. Best unvalidated non-schema name     (last resort)
    """
    # ── Pre-extract schema names and title text ──
    schema_names = _schema_name_candidates(soup)

    title_text = ""
    title_tag = soup.find("title")
    if title_tag and title_tag.string:
        title_text = title_tag.string.strip()
    # <meta name="title"> — some CMSs set this explicitly and it can be more specific
    meta_title_tag = soup.find("meta", attrs={"name": "title"})
    if meta_title_tag and meta_title_tag.get("content"):
        mt = meta_title_tag["content"].strip()
        if len(mt) > len(title_text):
            title_text = mt

    # ── 1. Schema name confirmed by title ──
    for sn in schema_names:
        if _names_match(sn, title_text):
            logger.debug("Name '%s' confirmed by both schema and title", sn)
            return sn

    # ── Collect non-schema candidates ──
    non_schema: list[str] = []
    og = soup.find("meta", property="og:site_name")
    if og and og.get("content") and og["content"].strip():
        non_schema.append(og["content"].strip())
    app_meta = soup.find("meta", attrs={"name": "application-name"})
    if app_meta and app_meta.get("content") and app_meta["content"].strip():
        non_schema.append(app_meta["content"].strip())

    # ── 2. Non-schema name confirmed by schema markup ──
    for name in non_schema:
        if any(_names_match(name, sn) for sn in schema_names):
            logger.debug("Name '%s' confirmed by schema markup", name)
            return name

    # ── 3. Non-schema name confirmed by title ──
    for name in non_schema:
        if _names_match(name, title_text):
            logger.debug("Name '%s' confirmed by title", name)
            return name

    # ── 4. Best schema name (authoritative even without title confirmation) ──
    if schema_names:
        logger.debug("Returning unconfirmed schema name '%s'", schema_names[0])
        return schema_names[0]

    # ── 5. Title-derived name ──
    if title_text:
        title_name = _name_from_title(title_text)
        if title_name:
            return title_name

    # ── 6. Best unvalidated non-schema name ──
    return non_schema[0] if non_schema else None


def extract_phone(soup: BeautifulSoup, page_text: str) -> Optional[str]:
    # 1. tel: links (most reliable — explicitly placed by the site owner)
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if href.startswith("tel:"):
            phone = re.sub(r"[^\d+\-\(\)\s\.]", "", href[4:]).strip()
            if phone and _is_valid_phone(phone):
                return phone

    # 2. JSON-LD
    for block in _extract_json_ld_blocks(soup):
        tel = block.get("telephone")
        if tel and isinstance(tel, str) and _is_valid_phone(tel):
            return tel.strip()

    # 3. itemprop="telephone"
    elem = soup.find(itemprop="telephone")
    if elem:
        phone = (elem.get("content") or elem.get_text(strip=True)).strip()
        if phone and _is_valid_phone(phone):
            return phone

    # 4. Regex on full page text
    for match in PHONE_RE.finditer(page_text):
        candidate = match.group(0).strip()
        if _is_valid_phone(candidate):
            return candidate

    return None


def extract_email(soup: BeautifulSoup, page_text: str) -> Optional[str]:
    # 1. mailto: links
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if href.startswith("mailto:"):
            email = href[7:].split("?")[0].strip()
            if email and "@" in email and _is_valid_email(email):
                return email

    # 2. JSON-LD
    for block in _extract_json_ld_blocks(soup):
        em = block.get("email")
        if em and isinstance(em, str) and "@" in em and _is_valid_email(em):
            return em.strip()

    # 3. itemprop="email"
    elem = soup.find(itemprop="email")
    if elem:
        email = (elem.get("content") or elem.get_text(strip=True)).strip()
        if email and "@" in email and _is_valid_email(email):
            return email

    # 4. Regex on visible text only — avoids HTML attributes like placeholder="your@email.com"
    visible_text = soup.get_text(separator=" ", strip=True)
    for match in EMAIL_RE.finditer(visible_text):
        candidate = match.group(0).strip()
        if _is_valid_email(candidate):
            return candidate

    return None


def extract_address(soup: BeautifulSoup, page_text: str) -> Optional[str]:
    # 1. JSON-LD PostalAddress
    for block in _extract_json_ld_blocks(soup):
        addr = block.get("address")
        if isinstance(addr, dict):
            result = _parse_postal_address(addr)
            if result:
                return result
        elif isinstance(addr, str) and addr.strip():
            return addr.strip()
        # Also check location.address
        loc = block.get("location")
        if isinstance(loc, dict):
            addr = loc.get("address")
            if isinstance(addr, dict):
                result = _parse_postal_address(addr)
                if result:
                    return result

    # 2. itemprop PostalAddress
    postal = soup.find(itemtype=re.compile(r"PostalAddress", re.I))
    if not postal:
        postal = soup.find(itemprop="address")
    if postal:
        street = postal.find(itemprop="streetAddress")
        locality = postal.find(itemprop="addressLocality")
        region = postal.find(itemprop="addressRegion")
        postal_code = postal.find(itemprop="postalCode")
        parts = []
        for e in [street, locality, region, postal_code]:
            if e:
                parts.append(e.get("content") or e.get_text(strip=True))
        if parts:
            return ", ".join(p for p in parts if p)
        fallback = postal.get_text(separator=", ", strip=True)
        if fallback:
            return fallback

    # 3. hCard microformat
    hcard = soup.find(class_="adr")
    if hcard:
        text = hcard.get_text(separator=", ", strip=True)
        if text:
            return text

    # 4. Regex on full page text
    match = ADDRESS_RE.search(page_text)
    if match:
        return match.group(0).strip()

    return None


# ─── Network helpers ──────────────────────────────────────────────────────────
async def _fetch(url: str, client: httpx.AsyncClient) -> Optional[tuple[BeautifulSoup, str]]:
    """
    Fetch a URL and return (soup, response_text), or None on failure.
    Logs all failures for easy debugging.
    """
    try:
        logger.debug("GET %s", url)
        resp = await client.get(url, timeout=TIMEOUT, follow_redirects=True)
        resp.raise_for_status()
        logger.debug("GET %s → %s (%d bytes)", url, resp.status_code, len(resp.content))
        soup = BeautifulSoup(resp.text, "lxml")
        return soup, resp.text
    except httpx.TimeoutException:
        logger.warning("TIMEOUT fetching %s (connect=20s, read=45s)", url)
    except httpx.HTTPStatusError as exc:
        logger.warning("HTTP %s for %s", exc.response.status_code, url)
    except httpx.ConnectError as exc:
        logger.warning("Connect error for %s: %s", url, exc)
    except httpx.TooManyRedirects:
        logger.warning("Too many redirects: %s", url)
    except Exception as exc:
        logger.warning("Unexpected error fetching %s: %s", url, exc)
    return None


async def _check_subpages(base_url: str, result: BusinessResult, client: httpx.AsyncClient):
    """Check common contact/about subpages for any still-missing fields."""
    for path in SUBPAGES:
        if result.phone and result.email and result.address:
            logger.debug("All fields found, skipping remaining subpages for %s", base_url)
            break

        url = urljoin(base_url, path)
        fetched = await _fetch(url, client)
        if not fetched:
            continue
        soup, text = fetched
        logger.debug("Checking subpage %s for missing fields", url)

        if not result.phone:
            phone = extract_phone(soup, text)
            if phone:
                result.phone = phone
                result.phone_source = url
                logger.info("  ✓ phone found on subpage %s", url)

        if not result.email:
            email = extract_email(soup, text)
            if email:
                result.email = email
                result.email_source = url
                logger.info("  ✓ email found on subpage %s", url)

        if not result.address:
            address = extract_address(soup, text)
            if address:
                result.address = address
                result.address_source = url
                logger.info("  ✓ address found on subpage %s", url)

        await asyncio.sleep(0.3)


# ─── Google Maps fallback ─────────────────────────────────────────────────────
def _to_e164(phone: str) -> Optional[str]:
    """Normalize a phone number to E.164 format (+1XXXXXXXXXX) for US/CA numbers."""
    digits = re.sub(r"\D", "", phone)
    if len(digits) == 10:
        return f"+1{digits}"
    if len(digits) == 11 and digits[0] == "1":
        return f"+{digits}"
    return None


def _domain_matches(website_url: str, domain: str) -> bool:
    """Return True if a URL returned by Google Maps belongs to the scraped domain."""
    if not website_url:
        return False
    try:
        netloc = urlparse(website_url).netloc.lower().lstrip("www.")
        clean = domain.lower().lstrip("www.")
        return netloc == clean or netloc.endswith("." + clean) or clean.endswith("." + netloc)
    except Exception:
        return False


_GEO_SUFFIXES = {
    "county", "city", "township", "borough", "village", "town",
    "state", "province", "district", "region", "parish", "territory",
}

def _is_geographic_place(name: str, website: str) -> bool:
    """
    Return True if the Google Maps result looks like a geographic area
    (county, city, etc.) rather than a business listing.
    Checks the last word of the name and whether the website is a .gov domain.
    """
    if not name:
        return False
    last_word = name.strip().lower().split()[-1]
    if last_word in _GEO_SUFFIXES:
        # Confirm it's not a legitimate business that happens to end in a geo word
        # by checking the website — government/geo sites use .gov or county URLs
        if not website or "gov" in website or re.search(r"\bco\.[a-z]{2,}\.us\b", website):
            return True
    return False


async def _place_details(place_id: str, api_key: str, client: httpx.AsyncClient) -> dict:
    """
    Call the Place Details endpoint to retrieve phone and website for a known place_id.
    These fields are not available in findplacefromtext — a separate Details call is required.
    """
    try:
        resp = await client.get(
            "https://maps.googleapis.com/maps/api/place/details/json",
            params={
                "place_id": place_id,
                "fields": "formatted_phone_number,website",
                "key": api_key,
            },
            timeout=TIMEOUT,
        )
        resp.raise_for_status()
        data = resp.json()
        logger.debug("Google Maps Place Details raw response: %s", data)
        r = data.get("result", {})
        result = {}
        if r.get("formatted_phone_number"):
            result["phone"] = r["formatted_phone_number"]
        if r.get("website"):
            result["website"] = r["website"]
        return result
    except Exception as exc:
        logger.error("Google Maps Place Details error for place_id=%s: %s", place_id, exc)
    return {}


async def _places_findplace(
    input_value: str,
    input_type: str,
    api_key: str,
    client: httpx.AsyncClient,
    label: str,
) -> dict:
    """
    Call the Places findplacefromtext endpoint to get name, address, and place_id.
    Then calls Place Details for phone and website (not available in findplacefromtext).
    Returns a merged dict with any of: name, address, phone, website.
    """
    try:
        resp = await client.get(
            "https://maps.googleapis.com/maps/api/place/findplacefromtext/json",
            params={
                "input": input_value,
                "inputtype": input_type,
                "fields": "formatted_address,name,place_id",
                "key": api_key,
            },
            timeout=TIMEOUT,
        )
        resp.raise_for_status()
        data = resp.json()
        logger.debug("Google Maps (%s) raw response: %s", label, data)
        candidates = data.get("candidates", [])
        if candidates:
            c = candidates[0]
            result = {}
            if c.get("formatted_address"):
                result["address"] = c["formatted_address"]
            if c.get("name"):
                result["name"] = c["name"]

            # Fetch phone + website from Place Details using the place_id
            if c.get("place_id"):
                details = await _place_details(c["place_id"], api_key, client)
                result.update(details)

            logger.info(
                "Google Maps (%s) → name=%r phone=%r address=%r website=%r",
                label,
                result.get("name"),
                result.get("phone"),
                result.get("address"),
                result.get("website"),
            )
            return result
        logger.info("Google Maps (%s) returned no candidates for %r", label, input_value)
    except Exception as exc:
        logger.error("Google Maps API error (%s): %s", label, exc)
    return {}


async def _google_maps_lookup(
    business_name: Optional[str],
    phone: Optional[str],
    domain: str,
    client: httpx.AsyncClient,
) -> dict:
    """
    Search Google Maps for a business and return found fields plus a domain_verified flag.

    Strategies (in order):
      1. Phone number lookup   — E.164 phonenumber input (most precise)
      2. Domain + phone        — text query combining the domain and phone number
      3. Domain only           — text query using just the domain (only kept if website matches)
      4. Name + phone          — text query combining name and phone
      5. Name / domain-name    — broadest text fallback

    Every result includes domain_verified=True/False indicating whether the
    returned website URL matches the scraped domain.
    """
    api_key = os.getenv("GOOGLE_API_KEY", "").strip()
    if not api_key:
        logger.debug("GOOGLE_API_KEY not set – skipping Google Maps lookup for %s", domain)
        return {}

    def _with_verification(result: dict) -> dict:
        result["domain_verified"] = _domain_matches(result.get("website", ""), domain)
        return result

    # Strategy 1: phone number lookup (uniquely identifies a location)
    if phone:
        e164 = _to_e164(phone)
        if e164:
            logger.info("Google Maps phone lookup: %s (domain=%s)", e164, domain)
            result = await _places_findplace(e164, "phonenumber", api_key, client, "phone")
            if result:
                return _with_verification(result)

    # Strategy 2: domain + phone text query
    if phone:
        query = f"{domain} {phone}"
        logger.info("Google Maps domain+phone lookup: %r", query)
        result = await _places_findplace(query, "textquery", api_key, client, "domain+phone")
        if result:
            return _with_verification(result)

    # Strategy 3: domain-only text query — accept the result regardless of website match
    # (many businesses use a different domain for their website than the one being scraped)
    logger.info("Google Maps domain lookup: %r", domain)
    result = await _places_findplace(domain, "textquery", api_key, client, "domain")
    if result:
        return _with_verification(result)

    # Strategy 4: name + phone text query
    if business_name and phone:
        query = f"{business_name} {phone}"
        logger.info("Google Maps name+phone lookup: %r (domain=%s)", query, domain)
        result = await _places_findplace(query, "textquery", api_key, client, "name+phone")
        if result:
            return _with_verification(result)

    # Strategy 5: name or domain-name text query (broadest fallback)
    query = business_name or domain.replace(".", " ").replace("-", " ")
    logger.info("Google Maps name lookup: %r (domain=%s)", query, domain)
    result = await _places_findplace(query, "textquery", api_key, client, "name")
    if result:
        return _with_verification(result)

    return {}


# ─── Facebook fallback ────────────────────────────────────────────────────────
def _find_facebook_url(soup: BeautifulSoup) -> Optional[str]:
    """Find the business's own Facebook page link (not share buttons)."""
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if "facebook.com" not in href:
            continue
        # Skip share/sharer/dialog/login links
        if any(x in href for x in ["/sharer", "/share?", "/dialog/", "login", "l.facebook"]):
            continue
        # Normalize protocol-relative URLs
        if href.startswith("//"):
            href = "https:" + href
        if href.startswith("http"):
            logger.debug("Found Facebook link: %s", href)
            return href
    return None


async def _facebook_email(facebook_url: str, client: httpx.AsyncClient) -> Optional[str]:
    """
    Attempt to extract an email from a public Facebook About page.
    Facebook is increasingly client-rendered, so this is best-effort.
    """
    about_url = facebook_url.rstrip("/") + "/about"
    logger.info("Checking Facebook About page: %s", about_url)

    fetched = await _fetch(about_url, client)
    if not fetched:
        # Try the base page
        fetched = await _fetch(facebook_url, client)
    if not fetched:
        return None

    _, text = fetched
    for match in EMAIL_RE.finditer(text):
        candidate = match.group(0).strip()
        if not _is_valid_email(candidate):
            continue
        # Skip Facebook's own domains
        if any(d in candidate for d in ("facebook.com", "fb.com", "fbcdn.net")):
            continue
        logger.info("Found email on Facebook page: %s", candidate)
        return candidate

    logger.debug("No email found on Facebook page %s", about_url)
    return None


# ─── Main entry point ─────────────────────────────────────────────────────────
async def scrape_domain(domain: str, client: httpx.AsyncClient) -> BusinessResult:
    """
    Scrape a single domain and return a BusinessResult with all found fields.

    Pipeline:
      1. Fetch homepage (try HTTPS, then www prefix, then HTTP)
      2. Extract name/phone/email/address from homepage
      3. Check subpages for missing fields
      4. Google Maps → address (if still missing)
      5. Facebook → email (if still missing)
    """
    raw = domain.strip()
    # Strip protocol if present so we control it
    if "://" in raw:
        parsed = urlparse(raw)
        clean = parsed.netloc.lstrip("www.")
    else:
        clean = raw.lstrip("www.")

    result = BusinessResult(domain=clean)
    logger.info("──────────────────────────────────────────")
    logger.info("Scraping domain: %s", clean)

    urls_to_try = [
        f"https://{clean}",
        f"https://www.{clean}",
        f"http://{clean}",
        f"http://www.{clean}",
    ]

    main_soup: Optional[BeautifulSoup] = None
    main_text: str = ""
    main_url: str = ""

    for url in urls_to_try:
        fetched = await _fetch(url, client)
        if fetched:
            main_soup, main_text = fetched
            main_url = url
            logger.info("Loaded homepage: %s", url)
            break

    if main_soup is None:
        result.status = "failed"
        result.error = "Could not fetch website (all URL variants failed)"
        logger.error("Failed all URL variants for %s", clean)
        return result

    # ── Extract from homepage ──
    result.business_name = extract_business_name(main_soup)
    result.name_source = main_url

    result.phone = extract_phone(main_soup, main_text)
    if result.phone:
        result.phone_source = main_url

    result.email = extract_email(main_soup, main_text)
    if result.email:
        result.email_source = main_url

    result.address = extract_address(main_soup, main_text)
    if result.address:
        result.address_source = main_url

    logger.info(
        "Homepage results → name=%s | phone=%s | email=%s | address=%s",
        bool(result.business_name),
        bool(result.phone),
        bool(result.email),
        bool(result.address),
    )

    # ── Subpage check ──
    if not (result.phone and result.email and result.address):
        await _check_subpages(main_url, result, client)

    # ── Facebook URL (needed for email fallback later) ──
    facebook_url = _find_facebook_url(main_soup)

    # ── Google Maps — always run for name validation + fill missing fields ──
    gm = await _google_maps_lookup(result.business_name, result.phone, clean, client)
    if gm:
        gm_name = gm.get("name")

        if gm_name:
            domain_verified = gm.get("domain_verified", False)
            is_geo = _is_geographic_place(gm_name, gm.get("website", ""))

            # Website name containing "|" is likely a raw page title (e.g.
            # "Home | Acme Co | Services") — treat it as unreliable and
            # prefer the Google Maps name when available.
            if result.business_name and "|" in result.business_name:
                logger.info(
                    "  ✓ website name %r contains '|' — replacing with Google Maps name %r",
                    result.business_name, gm_name,
                )
                result.business_name = gm_name
                result.name_source = "google_maps"
            elif is_geo:
                logger.debug("  · Google Maps name %r looks geographic — skipping name update", gm_name)
            elif not result.business_name:
                # No name from the website — take Google Maps name
                logger.info("  ✓ name from Google Maps: %s", gm_name)
                result.business_name = gm_name
                result.name_source = "google_maps"
            elif domain_verified and result.business_name != gm_name:
                # Google Maps confirmed our domain — its name is authoritative
                logger.info(
                    "  ✓ name overridden by Google Maps (domain-verified): %r → %r",
                    result.business_name, gm_name,
                )
                result.business_name = gm_name
                result.name_source = "google_maps"
            elif domain_verified:
                logger.debug("  · name confirmed by Google Maps: %r", gm_name)
            else:
                logger.debug(
                    "  · Google Maps name %r not used — domain unverified, keeping website name %r",
                    gm_name, result.business_name,
                )

        if not result.phone and gm.get("phone"):
            result.phone = gm["phone"]
            result.phone_source = "google_maps"
            logger.info("  ✓ phone from Google Maps: %s", gm["phone"])
        if not result.address and gm.get("address"):
            result.address = gm["address"]
            result.address_source = "google_maps"
            logger.info("  ✓ address from Google Maps: %s", gm["address"])

    # ── Facebook email fallback ──
    if not result.email and facebook_url:
        email = await _facebook_email(facebook_url, client)
        if email:
            result.email = email
            result.email_source = facebook_url
            logger.info("  ✓ email from Facebook: %s", email)

    # Set final status
    found = sum(1 for v in [result.business_name, result.phone, result.email, result.address] if v)
    if found == 4:
        result.status = "complete"
    elif found > 0:
        result.status = "partial"
    else:
        result.status = "failed"

    logger.info(
        "Final → status=%s | name=%r | phone=%r | email=%r | address=%r",
        result.status,
        result.business_name,
        result.phone,
        result.email,
        result.address,
    )

    return result


async def scrape_domains(
    domains: list[str],
    job_results: list[dict],
    job_status: dict,
) -> None:
    """
    Process all domains sequentially (polite crawling) and populate
    job_results in place. Updates job_status['processed'] as work progresses.
    """
    logger.info("Starting job: %d domains", len(domains))

    async with httpx.AsyncClient(headers=HEADERS, follow_redirects=True) as client:
        for i, domain in enumerate(domains):
            logger.info("Progress: %d / %d  →  %s", i + 1, len(domains), domain)
            try:
                result = await scrape_domain(domain, client)
            except Exception as exc:
                logger.error("Unhandled error scraping %s: %s", domain, exc, exc_info=True)
                result = BusinessResult(domain=domain, status="failed", error=str(exc))

            job_results.append(result.to_dict())
            job_status["processed"] = i + 1

            # Polite delay between domains
            if i < len(domains) - 1:
                await asyncio.sleep(1.5)

    job_status["status"] = "completed"
    logger.info("Job complete. %d domains processed.", len(domains))
