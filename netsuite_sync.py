"""
netsuite_sync.py
----------------
Syncs school data from WIAA/IHSA into NetSuite Customer and Contact records.
Called by the master sync script.
"""

import os
import requests
import time
import random
import string
import hmac
import hashlib
import base64
import re
from urllib.parse import quote, urlparse
from bs4 import BeautifulSoup

# ============================================================
# CREDENTIALS - loaded from env vars or .env file
# ============================================================
def _load_dotenv():
    """Load .env file from the script's directory if it exists."""
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if os.path.exists(env_path):
        with open(env_path) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, val = line.split("=", 1)
                    os.environ.setdefault(key.strip(), val.strip())

_load_dotenv()

NS_ACCOUNT      = os.environ.get("NS_ACCOUNT",      "")
NS_CONSUMER_KEY = os.environ.get("NS_CONSUMER_KEY",  "")
NS_CONSUMER_SEC = os.environ.get("NS_CONSUMER_SEC",  "")
NS_TOKEN_KEY    = os.environ.get("NS_TOKEN_KEY",     "")
NS_TOKEN_SEC    = os.environ.get("NS_TOKEN_SEC",     "")
BASE_URL        = f"https://{NS_ACCOUNT}.suitetalk.api.netsuite.com/services/rest/record/v1"

# Custom field IDs
CF_LEVEL      = "custentity_school_level"
CF_NICKNAME   = "custentity_school_nickname"
CF_COLORS     = "custentity_school_colors"
CF_CONFERENCE = "custentity_school_conference"
CF_DISTRICT   = "custentity_wiaa_district"
CF_SIZE       = "custentity_school_size"
CF_ENROLLMENT = "custentity_school_enrollment"
CF_STATE      = "custentity_school_state"
CF_CLASS      = "custentity_school_class"  # internal ID: 4776

# Sales rep name -> NetSuite employee internal ID mapping
SALES_REP_MAP = {
    "Andrew Murray": "3",
}

# WIAA nav h5s to skip when parsing
NAV_H5S = {
    "Schools", "Contests", "General", "Tournaments", "Conferences",
    "School", "Conference", "Officials", "All Sports", "Football",
    "Golf", "Soccer",
}

SKIP_SITES = {
    "wiaawi.org", "google.com", "facebook.com", "twitter.com",
    "instagram.com", "youtube.com", "officials.wiaawi", "halftime.wiaawi",
}

WIAA_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Referer": "https://schools.wiaawi.org/Directory/School/List",
}

# ============================================================
# AUTH
# ============================================================
def make_auth(method, full_url):
    parsed   = urlparse(full_url)
    base_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
    nonce    = "".join(random.choices(string.ascii_letters + string.digits, k=11))
    ts       = str(int(time.time()))
    op = {
        "oauth_consumer_key":     NS_CONSUMER_KEY,
        "oauth_nonce":            nonce,
        "oauth_signature_method": "HMAC-SHA256",
        "oauth_timestamp":        ts,
        "oauth_token":            NS_TOKEN_KEY,
        "oauth_version":          "1.0",
    }
    all_p = dict(op)
    if parsed.query:
        for part in parsed.query.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                all_p[k] = v
    sp = "&".join(f"{quote(k,safe='')}={quote(v,safe='')}"
                  for k, v in sorted(all_p.items()))
    bs = "&".join([method.upper(), quote(base_url, safe=''), quote(sp, safe='')])
    sk = f"{quote(NS_CONSUMER_SEC,safe='')}&{quote(NS_TOKEN_SEC,safe='')}"
    sig = base64.b64encode(
        hmac.new(sk.encode(), bs.encode(), hashlib.sha256).digest()).decode()
    return (f'OAuth realm="{NS_ACCOUNT}",oauth_consumer_key="{NS_CONSUMER_KEY}",'
            f'oauth_token="{NS_TOKEN_KEY}",oauth_signature_method="HMAC-SHA256",'
            f'oauth_timestamp="{ts}",oauth_nonce="{nonce}",oauth_version="1.0",'
            f'oauth_signature="{quote(sig,safe="")}"')

def _ns_call(method, path, body=None, max_retries=5):
    """Single NS REST call with exponential backoff on 429 (concurrent
    request limit) AND on transport-level drops. NS returns HTTP 429 when
    too many concurrent requests land on the same account — common when
    running parallel per-rep jobs — and it also resets idle keep-alive
    sockets ('Connection reset by peer'), which surfaces as a requests
    ConnectionError rather than a status code. Untreated, one such reset
    killed an entire rep's nightly job twice this week. Sleep 2s, 4s, 8s,
    16s, 32s and retry up to 5 times for either."""
    import time as _t
    url = f"{BASE_URL}/{path}"
    delay = 2.0
    for attempt in range(max_retries + 1):
        headers = {
            "Authorization": make_auth(method, url),
            "Content-Type":  "application/json",
        }
        try:
            if body is not None:
                r = requests.request(method, url, headers=headers, json=body)
            else:
                r = requests.request(method, url, headers=headers)
        except (requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError,
                requests.exceptions.Timeout) as e:
            if attempt == max_retries:
                raise
            print(f"  [NS] transient network error on {method} {path[:60]} "
                  f"({type(e).__name__}) — retry {attempt + 1}/{max_retries} in {delay:.0f}s")
            _t.sleep(delay)
            delay *= 2
            continue
        if r.status_code != 429 or attempt == max_retries:
            return r
        _t.sleep(delay)
        delay *= 2
    return r  # unreachable but keeps linter happy


def ns_get(path):
    return _ns_call("GET", path)

def ns_post(path, body):
    return _ns_call("POST", path, body)

def ns_patch(path, body):
    return _ns_call("PATCH", path, body)

def ns_delete(path):
    return _ns_call("DELETE", path)

SUITEQL_URL = f"https://{NS_ACCOUNT}.suitetalk.api.netsuite.com/services/rest/query/v1/suiteql"

def ns_suiteql(query, limit=1000):
    """Run a SuiteQL query and return the list of result rows."""
    url = f"{SUITEQL_URL}?limit={limit}"
    r = requests.post(url, headers={
        "Authorization": make_auth("POST", url),
        "Content-Type": "application/json",
        "Prefer": "transient",
    }, json={"q": query})
    if r.status_code == 200:
        return r.json().get("items", [])
    return []


_inactive_contacts = {"by_id": None}


def inactive_contact_ids():
    """{contact id: lastName} for every INACTIVE contact, loaded once per run
    (keyset-paged SuiteQL; ns_suiteql caps a page at 1000 rows). Lets the
    stored-ID fast path in sync_contact see that a Sync=Y row points at an
    inactive record -- a PATCH to an inactive contact succeeds (204) and
    leaves it inactive, so without this such rows stayed inactive forever
    (14 Wisconsin contacts since the 2026-09 duplicate cleanup). If SuiteQL
    is unavailable this returns {} and behavior is unchanged."""
    if _inactive_contacts["by_id"] is None:
        out, last = {}, 0
        while True:
            rows = ns_suiteql("SELECT id, lastname FROM contact WHERE isinactive = 'T' "
                              f"AND id > {int(last)} ORDER BY id")
            for row in rows:
                out[str(row.get("id"))] = row.get("lastname") or ""
            if len(rows) < 1000:
                break
            nxt = rows[-1].get("id")
            if nxt is None or int(nxt) <= int(last):
                break
            last = nxt
        _inactive_contacts["by_id"] = out
    return _inactive_contacts["by_id"]


# ============================================================
# RESTLET — native contact attach/detach (shared contacts)
# ============================================================
# The SuiteTalk REST record API exposes a customer's contactRoles as a
# READ-ONLY sublist (POST -> 405, nested PATCH -> 400 "static sublist";
# both verified against this account). The UI's "Attach" button — one
# contact card shared across multiple schools — is only reachable through
# SuiteScript's record.attach/record.detach. suitescript/
# attach_contact_restlet.js is a thin RESTlet bridge for that; these env
# vars point at its deployment (see RESTLET_SETUP.md). When unset, every
# caller falls back to the old per-school duplicate-contact behavior.
NS_RESTLET_SCRIPT_ID = os.environ.get("NS_RESTLET_SCRIPT_ID", "").strip()
NS_RESTLET_DEPLOY_ID = os.environ.get("NS_RESTLET_DEPLOY_ID", "").strip()
RESTLET_URL = (f"https://{NS_ACCOUNT}.restlets.api.netsuite.com/app/site/hosting/restlet.nl"
               f"?script={NS_RESTLET_SCRIPT_ID}&deploy={NS_RESTLET_DEPLOY_ID}")


def restlet_available():
    return bool(NS_ACCOUNT and NS_RESTLET_SCRIPT_ID and NS_RESTLET_DEPLOY_ID)


def ns_restlet_health():
    """GET health check against the deployed RESTlet using the sync's own
    credentials. Returns (ok, detail). Distinguishes the two common
    deployment mistakes: wrong script/deploy ids (404) and the integration
    token's role missing from the deployment's Audience (401/403)."""
    if not restlet_available():
        return False, "NS_RESTLET_SCRIPT_ID / NS_RESTLET_DEPLOY_ID not set"
    try:
        r = requests.get(RESTLET_URL, headers={
            "Authorization": make_auth("GET", RESTLET_URL),
            "Content-Type": "application/json",
        }, timeout=30)
    except Exception as e:
        return False, f"request error: {e}"
    if r.status_code == 200:
        try:
            if r.json().get("success"):
                return True, "ok"
        except ValueError:
            pass
        return False, f"unexpected response body: {r.text[:200]}"
    if r.status_code in (401, 403):
        return False, (f"HTTP {r.status_code} — the integration token's ROLE is "
                       f"probably missing from the script deployment's Audience "
                       f"(NetSuite: Customization > Scripting > Script Deployments "
                       f"> BSG Attach Contact > Audience > Roles). {r.text[:200]}")
    if r.status_code == 404:
        return False, (f"HTTP 404 — script/deploy ids look wrong "
                       f"(script={NS_RESTLET_SCRIPT_ID}, deploy={NS_RESTLET_DEPLOY_ID}). "
                       f"{r.text[:200]}")
    return False, f"HTTP {r.status_code}: {r.text[:200]}"


def ns_restlet_version():
    """Version of the DEPLOYED RESTlet, from its GET health check, or None.

    The deployed copy can lag this repo — uploading attach_contact_restlet.js
    is a manual step in NetSuite. v1 has no removeAddress action, so callers
    that need it can say so plainly instead of surfacing v1's generic
    'Required fields: action ("attach"|"detach")' error."""
    if not restlet_available():
        return None
    try:
        r = requests.get(RESTLET_URL, headers={
            "Authorization": make_auth("GET", RESTLET_URL),
            "Content-Type": "application/json",
        }, timeout=30)
        if r.status_code == 200:
            return int(r.json().get("version", 1))
    except (ValueError, TypeError, Exception):
        pass
    return None


def ns_restlet_attach(contact_id, customer_id, action="attach"):
    """Attach/detach an existing contact to/from a customer via the deployed
    RESTlet (NetSuite's native mechanism — same as the UI's "Attach" button).

    Returns True on success. Returns False when the RESTlet isn't configured
    or the call fails; callers then fall back to per-school duplicates.
    An "already attached" style error is treated as success (idempotent)."""
    if not restlet_available():
        return False
    try:
        r = requests.post(RESTLET_URL, headers={
            "Authorization": make_auth("POST", RESTLET_URL),
            "Content-Type": "application/json",
        }, json={"action": action, "contactId": str(contact_id),
                 "customerId": str(customer_id)}, timeout=30)
    except Exception as e:
        print(f"  [NS] RESTlet {action} error: {e}")
        return False
    if r.status_code != 200:
        print(f"  [NS] RESTlet {action} HTTP {r.status_code}: {r.text[:200]}")
        return False
    try:
        data = r.json()
    except ValueError:
        print(f"  [NS] RESTlet {action} returned non-JSON: {r.text[:200]}")
        return False
    if data.get("success"):
        verb = "Attached" if action == "attach" else "Detached"
        prep = "to" if action == "attach" else "from"
        print(f"  [NS] {verb} shared contact {contact_id} {prep} customer {customer_id}")
        return True
    err = str(data.get("error", ""))
    if "already" in err.lower():
        return True  # already in the desired state — fine
    print(f"  [NS] RESTlet {action} failed: {err[:200]}")
    return False


def ns_restlet_remove_address(customer_id, label=None, label_prefix=None):
    """Delete addressBook line(s) from a customer via the RESTlet's
    removeAddress action (SuiteScript removeLine — the REST record API can't
    delete a sublist line).

    label        - remove the line whose label matches (a legacy
                   "(Removed) <name>" line matches "<name>" too).
    label_prefix - remove every line whose label starts with this, used by the
                   one-time "(Removed) " purge.

    Returns the number of lines removed, or None when the RESTlet isn't
    available / the call failed (so callers can fall back)."""
    if not restlet_available():
        return None
    body = {"action": "removeAddress", "customerId": str(customer_id)}
    if label:
        body["label"] = label
    if label_prefix:
        body["labelPrefix"] = label_prefix
    try:
        r = requests.post(RESTLET_URL, headers={
            "Authorization": make_auth("POST", RESTLET_URL),
            "Content-Type": "application/json",
        }, json=body, timeout=60)
    except Exception as e:
        print(f"  [NS] RESTlet removeAddress error: {e}")
        return None
    if r.status_code != 200:
        print(f"  [NS] RESTlet removeAddress HTTP {r.status_code}: {r.text[:200]}")
        return None
    try:
        data = r.json()
    except ValueError:
        print(f"  [NS] RESTlet removeAddress returned non-JSON: {r.text[:200]}")
        return None
    if data.get("success"):
        return int(data.get("removed", 0))
    print(f"  [NS] RESTlet removeAddress failed: {str(data.get('error', ''))[:200]}")
    return None

# ============================================================
# HELPERS
# ============================================================
def smart_title(s):
    """
    Proper-case a name without the bugs of str.title():
      - doesn't capitalize the letter after an apostrophe
        ('d'andrea' -> 'D'Andrea', not 'D'Andrea')  -- wait actually we want D'Andrea
        Actually: "o'brien" -> "O'Brien"  (cap after apostrophe IS wanted for names)
      - leaves already-mixed-case input alone ('McDonald' stays 'McDonald')
      - fixes all-caps ('JAMES HOVORKA' -> 'James Hovorka')
      - fixes all-lowercase ('james hovorka' -> 'James Hovorka')
    """
    t = str(s or "")
    if not t:
        return t
    if t != t.lower() and t != t.upper():
        return t  # mixed case already — trust it
    # Capitalize each word AND the letter after each apostrophe.
    return re.sub(
        r"[a-zA-Z]+",
        lambda m: m.group(0)[0].upper() + m.group(0)[1:].lower(),
        t,
    )


def slugify(name):
    s = name.upper().strip()
    s = re.sub(r"[^A-Z0-9]+", "-", s)
    return s.strip("-")[:50]


def _safe_title(role):
    """NetSuite's contact `title` field rejects values over its max length
    (a 100-char title was rejected, so the cap is <=99). Truncate to a safe
    95 with an ellipsis when we cut."""
    role = (role or "").strip()
    return role if len(role) <= 95 else role[:92].rstrip() + "..."

def extract_id_from_location(resp):
    loc = resp.headers.get("Location", "")
    m = re.search(r"/(\d+)$", loc)
    return m.group(1) if m else None

def decode_cf_email(encoded):
    """Decode Cloudflare-obfuscated email addresses."""
    try:
        r = int(encoded[:2], 16)
        return "".join(chr(int(encoded[i:i+2], 16) ^ r)
                       for i in range(2, len(encoded), 2))
    except:
        return ""

# ============================================================
# WIAA SCRAPER
# ============================================================
def scrape_wiaa_school_detail(wiaa_url):
    """
    Scrape a WIAA school detail page and return:
      - school info dict
      - list of admin contact dicts
      - list of coach contact dicts
    """
    info     = {}
    admins   = []
    coaches  = []

    try:
        resp = requests.get(wiaa_url, headers=WIAA_HEADERS, timeout=15)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")

        # ---- School info from h5 tags ----
        content_h5s = [h.get_text(strip=True) for h in soup.find_all("h5")
                       if h.get_text(strip=True) and h.get_text(strip=True) not in NAV_H5S]

        def h5(idx, default=""):
            return content_h5s[idx] if idx < len(content_h5s) else default

        info["level"]        = h5(0)
        info["school_class"] = h5(1)   # Public / Private
        info["wiaa_district"] = h5(6).replace("\xa0", " ").strip()
        info["school_size"]  = h5(7)

        # Dynamically find where the address block starts.
        # Strategy: find the h5 that contains "WI" or "IL" (state) then work backwards.
        # Address block is always: addr1, [addr2/building], city, state, zip, phone, fax
        # State is always a 2-letter abbreviation like "WI" or "IL"
        state_idx = None
        for _idx in range(8, len(content_h5s)):
            _val = content_h5s[_idx].strip()
            if _val in ("WI", "IL", "MN", "IA", "MI", "IN"):
                state_idx = _idx
                break

        if state_idx is not None:
            # Work backwards from state:
            # state-1 = city
            # state-2 = PO Box OR address1 (if no PO Box)
            # state-3 = address1 (if PO Box exists) OR conference
            city_val  = h5(state_idx - 1)
            prev2_val = h5(state_idx - 2)
            prev3_val = h5(state_idx - 3)

            if "BOX" in prev2_val.upper():
                # prev2 = PO Box, prev3 = address1
                info["address1"] = prev3_val
                info["address2"] = prev2_val
                conf_idx = state_idx - 4
            elif re.match(r"^[A-Za-z\s]+$", prev2_val) and not re.search(r"\d", prev2_val):
                # prev2 has no digits - could be building name (like "Patriots Hall")
                # Check prev3 for a street address
                if re.search(r"\d", prev3_val):
                    info["address1"] = prev3_val
                    info["address2"] = prev2_val
                    conf_idx = state_idx - 4
                else:
                    info["address1"] = prev2_val
                    info["address2"] = ""
                    conf_idx = state_idx - 3
            else:
                # prev2 is the street address
                info["address1"] = prev2_val
                info["address2"] = ""
                conf_idx = state_idx - 3

            info["city"]       = city_val
            info["state"]      = h5(state_idx)
            info["zip"]        = h5(state_idx + 1)
            info["phone"]      = h5(state_idx + 2)
            info["conference"] = h5(conf_idx)
            info["nickname"]   = h5(conf_idx - 1)
            info["colors"]     = h5(conf_idx - 2)
        else:
            # Fallback
            info["colors"]     = h5(9)
            info["nickname"]   = h5(10)
            info["conference"] = h5(11)
            info["address1"]   = h5(12)
            info["address2"]   = ""
            info["city"]       = h5(13)
            info["state"]      = h5(14)
            info["zip"]        = h5(15)
            info["phone"]      = h5(16)

        # A WIAA page that omits a header shifts the positional h5 parse
        # (Sun Prairie West's phone came back as "Sun Prairie West"). Never
        # store a non-phone in the phone field.
        if info.get("phone") and not re.search(r"\d{3}\D*\d{4}", info["phone"]):
            info["phone"] = ""

        # Enrollment
        full_text = soup.get_text(" ")
        m = re.search(r"School:\s*(\d+)", full_text)
        info["enrollment"] = int(m.group(1)) if m else None

        # Website
        info["website"] = ""
        for a in soup.find_all("a", href=True):
            href = a["href"]
            txt  = a.get_text(strip=True)
            if txt == "Website" and href.startswith("http"):
                info["website"] = href
                break
        if not info["website"]:
            for a in soup.find_all("a", href=True):
                href = a["href"]
                if href.startswith("http") and not any(s in href for s in SKIP_SITES):
                    info["website"] = href
                    break

        # ---- Admins ----
        admin_table = soup.find("table", {"id": "tblAdminList"})
        if admin_table:
            for row in admin_table.find_all("tr")[1:]:
                cols = row.find_all("td")
                if len(cols) >= 4:
                    role = cols[1].get_text(strip=True)
                    name = cols[2].get_text(" ", strip=True).strip()
                    etag = cols[3].find("span", {"class": "__cf_email__"})
                    email = decode_cf_email(etag["data-cfemail"]) if etag \
                            else cols[3].get_text(strip=True)
                    parts = name.split()
                    admins.append({
                        "first": parts[0] if parts else "",
                        "last":  " ".join(parts[1:]) if len(parts) > 1 else "",
                        "email": email,
                        "role":  role,
                        "type":  "Admin",
                    })

        # ---- Coaches ----
        coach_table = soup.find("table", {"id": "tblCoachList"})
        if coach_table:
            for row in coach_table.find_all("tr")[1:]:
                cols = row.find_all("td")
                if len(cols) >= 5:
                    sport = cols[1].get_text(strip=True)
                    name  = cols[2].get_text(" ", strip=True).strip()
                    role  = cols[3].get_text(strip=True)
                    etag  = cols[4].find("span", {"class": "__cf_email__"})
                    email = decode_cf_email(etag["data-cfemail"]) if etag \
                            else cols[4].get_text(strip=True)
                    parts = name.split()
                    # Clean up role: strip "Head Coach", "Assistant Coach" etc.
                    # Type becomes the coaching level, Role becomes the sport
                    role_clean = role.replace("Head Coach", "").replace("Assistant Coach", "").strip(" -")
                    coach_type = "Head Coach" if "Head" in role else "Assistant Coach" if "Assistant" in role else "Coach"
                    coaches.append({
                        "first": parts[0] if parts else "",
                        "last":  " ".join(parts[1:]) if len(parts) > 1 else "",
                        "email": email,
                        "role":  sport,
                        "type":  coach_type,
                    })

    except Exception as e:
        print(f"  [WIAA scrape warning] {wiaa_url}: {e}")

    return info, admins, coaches

# ============================================================
# CUSTOMER (SCHOOL) FUNCTIONS
# ============================================================
def get_customer_by_external_id(external_id):
    resp = ns_get(f"customer/eid:{external_id}")
    if resp.status_code == 200:
        return resp.json().get("id")
    return None

def build_address_items(school_info, contacts, school_name=""):
    """
    Build addressbook items list.
    Only creates one Ship-To per contact (Attn: First Last).
    Sets addressee explicitly to school_name so NetSuite doesn't
    prepend the customer number (e.g. "1669 Mount Horeb High School").
    """
    addr1 = school_info.get("address1", "")
    city  = school_info.get("city", "")
    st    = school_info.get("state", "")
    zp    = school_info.get("zip", "")
    items = []

    if addr1 and city:
        seen_names = set()
        for c in contacts:
            full_name = f"{c.get('first','')} {c.get('last','')}".strip()
            if not full_name or full_name in seen_names:
                continue
            seen_names.add(full_name)
            items.append({
                "defaultShipping": False,
                "defaultBilling":  False,
                "label":           full_name,
                "addressBookAddress": {
                    "addressee": school_name or "",
                    "attention": full_name,
                    "addr1":     addr1,
                    "city":      city,
                    "state":     st,
                    "zip":       zp,
                    "country":   {"id": "US"},
                }
            })

    return items

def sync_address_book(customer_id, school_info, contacts, school_name="",
                      heal_billing=True):
    """
    Sync Ship-To addresses for active contacts. Adds one Ship-To per
    contact that doesn't already have one (matched by label = contact name).

    NetSuite REST API PATCH always adds to addressBook — it cannot
    replace or clear. So we only add missing entries.
    Removals are handled by remove_contact_ship_to() when contacts depart.

    heal_billing: when True (the school's own customer record) the default
    Bill-To line's street/addressee are healed to the fresh WIAA address
    just like the Ship-To lines — that line is the address NetSuite shows
    on the customer, and it used to be the one place a stale address
    survived forever (Monroe stayed on 1600 26th St after WIAA moved the
    school to 1004 31st Ave). Pass False when syncing a district PARENT
    record: its Bill-To is the district office, not the school, and must
    not be overwritten with a child school's address.
    """
    addr1 = school_info.get("address1", "")
    city  = school_info.get("city", "")
    st    = school_info.get("state", "")
    zp    = school_info.get("zip", "")
    if not addr1 or not city:
        return

    # Deduplicated contact names
    seen = set()
    contact_names = []
    for c in contacts:
        name = f"{c.get('first','')} {c.get('last','')}".strip()
        if name and name not in seen:
            seen.add(name)
            contact_names.append(name)

    if not contact_names:
        return

    # Build the set of existing labels by reading each addressBook line.
    # expand=addressBook returns only links, not labels, so every line must
    # be fetched individually. We do NOT short-circuit on a sampled entry —
    # that was unreliable when the sample happened to be a Bill-To or a
    # pre-existing Ship-To, and it caused the same contacts to be re-added
    # on every run (80+ duplicate Ship-Tos on Barneveld as of Apr 2026).
    #
    # While we're reading each line, also HEAL lines to match the fresh
    # scrape:
    #   - addressee: a line left as "Harvard" after the school was renamed
    #     "Harvard High School" gets the canonical name. (Used to be a manual
    #     fix_address_names.py run.)
    #   - street/city/state/zip: a line carrying a stale street (e.g.
    #     Adams-Friendship's Ship-Tos still on 201 W 6th St after WIAA moved
    #     to 1109 E North St) gets the school's current address. The sheet
    #     and the NS customer's custom fields already self-heal to WIAA;
    #     existing address lines shouldn't be the one place stale data
    #     survives forever.
    # The default Bill-To line — the address NetSuite displays on the
    # customer — heals too when heal_billing=True (the school's own record).
    # It stays untouched on district PARENT records (heal_billing=False):
    # a district office's billing address must not become a child school's.
    existing_labels = set()
    healed = 0
    r = ns_get(f"customer/{customer_id}?expand=addressBook")
    if r.status_code == 200:
        items = r.json().get("addressBook", {}).get("items", [])
        for item in items:
            href = item.get("links", [{}])[0].get("href", "")
            line_id = href.rstrip("/").split("/")[-1] if href else None
            if not line_id:
                continue
            r2 = ns_get(f"customer/{customer_id}/addressBook/{line_id}")
            if r2.status_code != 200:
                continue
            line = r2.json()
            lbl = (line.get("label") or "").strip()
            if lbl:
                existing_labels.add(lbl.lower())
            # Legacy "(Removed) <name>" lines are dead weight awaiting the
            # purge — don't spend PATCHes healing an address nobody should
            # be shipping to.
            if lbl.lower().startswith("(removed)"):
                continue
            if heal_billing or not line.get("defaultBilling"):
                sub = ns_get(f"customer/{customer_id}/addressBook/{line_id}/addressBookAddress")
                if sub.status_code == 200:
                    cur = sub.json()
                    fix = {}
                    if school_name and (cur.get("addressee") or "").strip() \
                            and (cur.get("addressee") or "").strip() != school_name:
                        fix["addressee"] = school_name
                    def _same(a, b):
                        return str(a or "").strip().lower() == str(b or "").strip().lower()
                    if addr1 and not _same(cur.get("addr1"), addr1):
                        fix.update({"addr1": addr1, "city": city,
                                    "state": st, "zip": zp})
                    elif city and not _same(cur.get("city"), city):
                        fix.update({"city": city, "state": st, "zip": zp})
                    elif zp and not _same(cur.get("zip"), zp):
                        fix["zip"] = zp
                    if fix:
                        pr = ns_patch(
                            f"customer/{customer_id}/addressBook/{line_id}/addressBookAddress",
                            fix)
                        if pr.status_code in (200, 204):
                            healed += 1
    if healed:
        print(f"  [NS] Healed {healed} address line(s) to current WIAA "
              f"address/addressee ('{school_name}', {addr1}, {city} {zp})")

    new_items = []
    for name in contact_names:
        if name.lower() not in existing_labels:
            new_items.append({
                "defaultShipping": False,
                "defaultBilling":  False,
                "label":           name,
                "addressBookAddress": {
                    "addressee": school_name or "",
                    "attention": name,
                    "addr1":     addr1,
                    "city":      city,
                    "state":     st,
                    "zip":       zp,
                    "country":   {"id": "US"},
                }
            })

    if new_items:
        r = ns_patch(f"customer/{customer_id}",
                     {"addressBook": {"items": new_items}})
        if r.status_code == 204:
            print(f"  [NS] Added {len(new_items)} new Ship-To address(es) "
                  f"({len(existing_labels)} already on record)")
        else:
            print(f"  [NS] WARN: address add failed: {r.status_code} {r.text[:150]}")
    else:
        print(f"  [NS] Ship-To addresses up to date "
              f"({len(contact_names)} contacts, {len(existing_labels)} on record)")

def _set_sales_team(customer_id, team_item):
    """
    Set the sales team on an existing customer.
    If a salesTeam line already exists, PATCH it in-place (changing employee).
    If no salesTeam exists, add via customer-level PATCH.
    """
    emp_name = team_item.get("employee", {}).get("id", "?")

    # Check for existing salesTeam items
    r = ns_get(f"customer/{customer_id}?expand=salesTeam")
    if r.status_code != 200:
        print(f"  [NS] WARN: could not read salesTeam for customer {customer_id}")
        return

    existing = r.json().get("salesTeam", {}).get("items", [])

    if existing:
        # PATCH the first existing line item in-place
        href = existing[0].get("links", [{}])[0].get("href", "")
        if "/v1/" in href:
            path = href.split("/v1/")[1]
            r2 = ns_patch(path, team_item)
            if r2.status_code == 204:
                print(f"  [NS] Updated Sales Team on customer {customer_id}")
            else:
                print(f"  [NS] WARN: salesTeam patch failed: {r2.status_code} {r2.text[:150]}")
    else:
        # No existing team — add via customer body
        r2 = ns_patch(f"customer/{customer_id}", {
            "salesTeam": {"items": [team_item]}
        })
        if r2.status_code == 204:
            print(f"  [NS] Added Sales Team on customer {customer_id}")
        else:
            print(f"  [NS] WARN: salesTeam add failed: {r2.status_code} {r2.text[:150]}")

def build_customer_body(school_name, state, school_info, contacts=None, sales_rep=None):
    """Build the full Customer record body."""
    level     = school_info.get("level", "")
    # companyName is school_name as passed in — typically the Full Name column
    # from the Schools sheet. The caller decides the exact name; we do not
    # append the WIAA-scraped level (e.g. "High School") here.
    full_name = school_name
    external_id = slugify(school_name)
    st          = school_info.get("state", state)
    zp          = school_info.get("zip", "")
    school_class = school_info.get("school_class", "")

    # NetSuite rejects PATCH with HTTP 400 "Invalid url. Spaces are not
    # allowed" when the url field contains whitespace anywhere. Some sheet
    # rows have stray inner spaces (e.g. "https://www. district100.com")
    # from copy-paste. Strip all whitespace, not just leading/trailing.
    raw_url = str(school_info.get("website", "") or "")
    safe_url = re.sub(r"\s+", "", raw_url)

    body = {
        "companyName":  full_name,
        "externalId":   external_id,
        "isPerson":     False,
        "phone":        school_info.get("phone", ""),
        "url":          safe_url,
        CF_LEVEL:       level,
        CF_NICKNAME:    school_info.get("nickname", ""),
        CF_COLORS:      school_info.get("colors", ""),
        CF_CONFERENCE:  school_info.get("conference", ""),
        CF_DISTRICT:    school_info.get("wiaa_district", ""),
        CF_SIZE:        school_info.get("school_size", ""),
        CF_STATE:       st,
        CF_CLASS:       school_class,
    }
    if school_info.get("enrollment"):
        body[CF_ENROLLMENT] = school_info["enrollment"]

    # Sales rep (via salesTeam sublist — the salesRep field is ignored on this form)
    if sales_rep:
        emp_id = SALES_REP_MAP.get(sales_rep)
        if emp_id:
            body["salesTeam"] = {
                "items": [{
                    "employee": {"id": emp_id},
                    "salesRole": {"id": "-2"},  # -2 = "Sales Rep" role
                    "contribution": 100.0,
                    "isPrimary": True,
                }]
            }

    # Build addressbook with school addresses + per-contact Ship-Tos
    addr_items = build_address_items(school_info, contacts or [], school_name=full_name)
    if addr_items:
        body["addressBook"] = {"items": addr_items}

    return body

def sync_customer(school_name, state, school_info, contacts=None, ns_customer_id=None,
                  sales_rep=None):
    """
    Update or create a Customer record.

    If ns_customer_id is provided (from the NS Customer ID column in the Excel),
    it is used directly — no name lookup, no external ID lookup. This is the
    safe path for the 40 existing schools where we already know the correct ID.

    If ns_customer_id is blank, a new Customer is created and the new ID returned.
    The caller (school_netsuite_sync.py) is responsible for writing the new ID
    back to the Excel so future runs use the direct-ID path.

    Returns (ns_id, created_bool).
    """
    body = build_customer_body(school_name, state, school_info, contacts, sales_rep=sales_rep)

    if ns_customer_id:
        # ── Direct PATCH — bypass all name/externalId matching ──────────────
        # Handle salesTeam separately (can't add if one already exists)
        sales_team_data = body.pop("salesTeam", None)
        # Don't update externalId on existing customers. The slugify of
        # school_name can drift (e.g. School Name -> Full Name), and NS
        # rejects PATCHes that try to claim an externalId held by another
        # customer with HTTP 400 "This entity already exists".
        body.pop("externalId", None)

        r = ns_patch(f"customer/{ns_customer_id}", body)
        if r.status_code == 204:
            print(f"  [NS] Updated Customer: {body['companyName']} (ID: {ns_customer_id})")
        else:
            print(f"  [NS] ERROR updating customer: {r.status_code} {r.text[:200]}")

        # Set sales team: PATCH existing line or add new one
        if sales_team_data:
            _set_sales_team(ns_customer_id, sales_team_data["items"][0])

        return ns_customer_id, False
    else:
        # ── No ID yet — create new Customer ─────────────────────────────────
        r = ns_post("customer", body)
        if r.status_code == 204:
            new_id = extract_id_from_location(r)
            print(f"  [NS] Created Customer: {body['companyName']} (ID: {new_id})")
            return new_id, True
        elif r.status_code == 400 and "already exists" in r.text.lower():
            # The externalId is already taken — the customer exists in NS but
            # the sheet row lost its ID (e.g. manually cleared). Look it up by
            # externalId and return the existing ID so the sheet gets patched.
            ext_id = body.get("externalId", "")
            existing_id = get_customer_by_external_id(ext_id) if ext_id else None
            if existing_id:
                print(f"  [NS] Customer already exists (ID: {existing_id}) — recovering ID")
                return existing_id, False
            print(f"  [NS] ERROR creating customer: {r.status_code} {r.text[:200]}")
            return None, False
        else:
            print(f"  [NS] ERROR creating customer: {r.status_code} {r.text[:200]}")
            return None, False

# ============================================================
# CONTACT FUNCTIONS
# ============================================================
def get_contact_by_external_id(external_id):
    resp = ns_get(f"contact/eid:{external_id}")
    if resp.status_code == 200:
        data = resp.json()
        return data.get("id"), data.get("isInactive", False)
    return None, None

def make_contact_external_id(email, school_name=None, *_ignored):
    """
    Contact external ID.

    Per-school keying when a school is supplied: `{school_slug}__{email}`. This
    gives co-op coaches (same email, multiple schools) their own NS contact
    record per school, so each school's Contacts tab shows them. NetSuite's
    REST API doesn't allow sharing one contact across customers via
    contactRoles — per-school records are the working alternative.

    When called without a school (e.g. cleanup tooling that dedupes by
    email), falls back to the email-only format `EM_{email}`.
    """
    email_clean = re.sub(r"[^a-z0-9@._-]", "", (email or "").lower())[:80]
    if school_name:
        return f"{slugify(school_name)}__{email_clean}"[:150]
    return f"EM_{email_clean}"[:150]


def _make_legacy_school_ext_id(school_name, email):
    """Prior format: SCHOOL__email (per-school dedup). Used for fallback lookup."""
    school_slug = slugify(school_name)
    email_clean = re.sub(r"[^a-z0-9@._-]", "", (email or "").lower())[:50]
    return f"{school_slug}__{email_clean}"[:150]


def _make_legacy_ext_id(school_name, email, role):
    """Oldest format: SCHOOL__ROLE__email. Used for fallback lookup."""
    school_slug = slugify(school_name)
    role_slug   = re.sub(r"[^A-Z0-9]+", "-", (role or "").upper().strip())[:30]
    email_clean = re.sub(r"[^a-z0-9@._-]", "", (email or "").lower())[:50]
    return f"{school_slug}__{role_slug}__{email_clean}"[:150]


FREE_EMAIL_DOMAINS = {
    "gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "msn.com",
    "aol.com", "icloud.com", "att.net", "comcast.net", "sbcglobal.net",
    "verizon.net", "mail.com", "live.com", "me.com", "ymail.com",
    "cox.net", "charter.net", "bellsouth.net", "earthlink.net",
    "protonmail.com", "pm.me", "proton.me", "duck.com", "fastmail.com",
}


def extract_email_domain(email):
    """'john@barneveld.k12.wi.us' -> 'barneveld.k12.wi.us'. Empty string if no @."""
    s = (email or "").strip().lower()
    if "@" not in s:
        return ""
    return s.split("@", 1)[1]


def compute_school_domain(contacts):
    """
    Given the contacts for one school, return that school's institutional
    email domain (the most common non-free domain), or "" if none clear.
    Used to decide whether a contact's email identifies *this* school as
    the person's home school (primary company link).
    """
    counts = {}
    for c in contacts or []:
        dom = extract_email_domain(c.get("email", ""))
        if not dom or dom in FREE_EMAIL_DOMAINS:
            continue
        counts[dom] = counts.get(dom, 0) + 1
    if not counts:
        return ""
    return max(counts.items(), key=lambda kv: kv[1])[0]


def find_contact_any_format(school_name, email, role="", customer_id=None):
    """
    Locate an existing NS contact by trying each external-ID format in order:
      1. canonical: {SCHOOL}__{email}          (per-school — current scheme)
      2. legacy:    EM_{email}                 (email-only era)  *claimed only
         if that contact's `company` already points at customer_id, so we
         don't steal a co-op coach's home-school record for a second school
      3. oldest:    {SCHOOL}__{ROLE}__{email}
    Returns (contact_id, is_inactive, found_via). None values if nothing found.
    """
    cid, inactive = get_contact_by_external_id(make_contact_external_id(email, school_name))
    if cid:
        return cid, inactive, "school_email"

    cid, inactive = get_contact_by_external_id(make_contact_external_id(email))  # EM_ legacy
    if cid:
        if customer_id is None:
            return cid, inactive, "email"
        r = ns_get(f"contact/{cid}?fields=company")
        if r.status_code == 200:
            company = (r.json().get("company") or {}).get("id", "")
            if str(company) == str(customer_id):
                return cid, inactive, "email"

    if role:
        cid, inactive = get_contact_by_external_id(_make_legacy_ext_id(school_name, email, role))
        if cid:
            return cid, inactive, "legacy_school_role"
    return None, None, None

_contact_roles_cache = {}  # customer_id -> [contact internal ids]

def _list_customer_contact_ids(customer_id):
    """Contact internal ids linked to a customer via the contactRoles
    sublist. NS auto-populates contactRoles for primary-company links, and
    unlike contactList it actually returns items (and includes inactive
    contacts, which UI lists and dropdowns hide). Pages through all results
    using the sub-resource endpoint (customer/{id}/contactRoles?offset=N)
    rather than ?expand=contactRoles, which does not accept limit/offset.
    Cached per run."""
    key = str(customer_id)
    if key in _contact_roles_cache:
        return _contact_roles_cache[key]
    ids = []
    offset = 0
    limit  = 100
    while True:
        # Use the sub-resource path for pagination; ?expand= on the parent
        # record rejects limit/offset and returns only its own default page.
        r = ns_get(f"customer/{customer_id}/contactRoles?limit={limit}&offset={offset}")
        if r.status_code != 200:
            # Fall back to the single-page expand approach (works for most
            # schools; sub-resource may not exist for all NS account configs).
            if offset == 0:
                r2 = ns_get(f"customer/{customer_id}?expand=contactRoles")
                if r2.status_code == 200:
                    for item in r2.json().get("contactRoles", {}).get("items", []):
                        cid = (item.get("contact") or {}).get("id")
                        if not cid:
                            href = (item.get("links") or [{}])[0].get("href", "")
                            line = href.rstrip("/").split("/")[-1] if href else ""
                            if line:
                                r3 = ns_get(f"customer/{customer_id}/contactRoles/{line}")
                                if r3.status_code == 200:
                                    cid = (r3.json().get("contact") or {}).get("id")
                        if cid:
                            ids.append(str(cid))
            break
        body  = r.json()
        items = body.get("items", [])
        for item in items:
            cid = (item.get("contact") or {}).get("id")
            if not cid:
                href = (item.get("links") or [{}])[0].get("href", "")
                line = href.rstrip("/").split("/")[-1] if href else ""
                if line:
                    r2 = ns_get(f"customer/{customer_id}/contactRoles/{line}")
                    if r2.status_code == 200:
                        cid = (r2.json().get("contact") or {}).get("id")
            if cid:
                ids.append(str(cid))
        total  = body.get("totalResults", 0)
        offset += limit
        if offset >= total or not items:
            break
    _contact_roles_cache[key] = ids
    return ids

def _find_contact_via_suiteql(customer_id, email="", first="", last="", exclude_id=None):
    """Locate an existing contact on `customer_id` via SuiteQL — the reliable
    way to resolve NS's "contact record with this name already exists"
    collisions for co-op coaches (one person, a separate record per
    school/company).

    Requires the integration role to have the 'SuiteAnalytics Workbook'
    permission plus View access to Contacts. Without it, ns_suiteql returns []
    and this yields None, so callers fall back to the contactRoles sublist
    scan (the previous, unreliable behavior). Matches the person by email or
    first+last and returns the record whose primary company is THIS customer
    (the per-school record we should update), else None.
    """
    def esc(s):
        return str(s or "").replace("'", "''").lower()
    try:
        cust = int(str(customer_id))
    except (TypeError, ValueError):
        return None
    conds = []
    if email:
        conds.append(f"LOWER(email) = '{esc(email)}'")
    if first and last:
        conds.append(f"(LOWER(firstname) = '{esc(first)}' AND LOWER(lastname) = '{esc(last)}')")
    if not conds:
        return None
    rows = ns_suiteql(
        f"SELECT id, company FROM contact WHERE ({' OR '.join(conds)}) "
        f"AND (isinactive = 'F' OR isinactive IS NULL)", limit=50
    )
    for row in rows:
        cid = str(row.get("id") or "").strip()
        if not cid or cid == str(exclude_id or ""):
            continue
        if str(row.get("company") or "").strip() == str(cust):
            print(f"  [NS] SuiteQL located contact {cid} on customer {cust}")
            return cid
    return None


def _find_person_anywhere_via_suiteql(email="", first="", last="", exclude_id=None):
    """Find a person's existing contact record on ANY customer via SuiteQL
    (email match preferred, name match as fallback). Used by the shared-
    contact path: when creating a co-op coach at their second school, we
    want their record from the first school so it can be ATTACHED here
    instead of duplicated. Returns the contact internal id or None."""
    def esc(s):
        return str(s or "").replace("'", "''").lower()
    by_email, by_name = None, None
    if email:
        rows = ns_suiteql(
            f"SELECT id, company FROM contact WHERE LOWER(email) = '{esc(email)}' "
            f"AND (isinactive = 'F' OR isinactive IS NULL)", limit=50)
        for row in rows:
            cid = str(row.get("id") or "").strip()
            if cid and cid != str(exclude_id or ""):
                by_email = cid
                break
    if not by_email and first and last:
        rows = ns_suiteql(
            f"SELECT id, company FROM contact WHERE LOWER(firstname) = '{esc(first)}' "
            f"AND LOWER(lastname) = '{esc(last)}' "
            f"AND (isinactive = 'F' OR isinactive IS NULL)", limit=50)
        for row in rows:
            cid = str(row.get("id") or "").strip()
            if cid and cid != str(exclude_id or ""):
                by_name = cid
                break
    return by_email or by_name


def _find_card_by_email_anywhere(email):
    """A person's existing contact card on ANY customer, matched by EMAIL
    ONLY (never by name -- two different people can share a name). Used
    right before a create so a coach who leaves School A and is hired at
    School B under the same email keeps ONE card that is attached to School
    B, instead of getting a second contact record.

    Prefers an active card (lowest id = oldest). Failing that, the newest
    inactive card that is not a retired "(dup " record -- a mover whose old
    school was processed first has already been inactivated there.
    Returns (contact_id, was_inactive), or (None, False) when the email is
    blank, nothing matches, or SuiteQL is unavailable."""
    em = str(email or "").strip().lower().replace("'", "''")
    if not em:
        return None, False
    rows = ns_suiteql(
        f"SELECT id, lastname, isinactive FROM contact WHERE LOWER(email) = '{em}'",
        limit=200)
    active, inactive = [], []
    for row in rows:
        cid = str(row.get("id") or "").strip()
        if not cid.isdigit():
            continue
        if str(row.get("isinactive") or "F").strip().upper() == "T":
            if "(dup " not in (row.get("lastname") or ""):
                inactive.append(int(cid))
        else:
            active.append(int(cid))
    if active:
        return str(min(active)), False
    if inactive:
        return str(max(inactive)), True
    return None, False


def ensure_attached(contact_id, customer_id):
    """Make sure `contact_id` appears on `customer_id`'s Relationships >
    Contacts (contactRoles) — attaching via the RESTlet when it doesn't.
    No-op (returns True) if already attached. Returns False when the
    RESTlet is unavailable or the attach fails."""
    if str(contact_id) in _list_customer_contact_ids(customer_id):
        return True
    if not ns_restlet_attach(contact_id, customer_id, "attach"):
        return False
    # keep the per-run cache truthful so repeat calls don't re-attach
    _contact_roles_cache.setdefault(str(customer_id), []).append(str(contact_id))
    return True


def _find_same_name_contact(customer_id, first, last, email="", exclude_id=None):
    """Find the customer's own contact record matching first+last (the
    record behind NS's "unique name" PATCH rejection). Tries SuiteQL first
    (reliable when the role can run it), then falls back to GETting each
    candidate from the contactRoles sublist, so inactive records are found
    too."""
    via_ql = _find_contact_via_suiteql(customer_id, email, first, last, exclude_id)
    if via_ql:
        return via_ql
    target = f"{first} {last}".strip().lower()
    fallback = None
    for cid in _list_customer_contact_ids(customer_id):
        if exclude_id and str(cid) == str(exclude_id):
            continue
        r = ns_get(f"contact/{cid}")
        if r.status_code != 200:
            continue
        c = r.json()
        # A retired duplicate ("Lastname (dup 46176)", inactive) must never
        # be handed back as "the customer's own record" — that resurrects
        # exactly what the co-op merge put away.
        if "(dup " in (c.get("lastName") or ""):
            continue
        name = (f"{(c.get('firstName') or '').strip()} "
                f"{(c.get('lastName') or '').strip()}").strip().lower()
        if target and name == target:
            return str(cid)
        c_email = (c.get("email") or "").strip().lower()
        if fallback is None and email and c_email == email.strip().lower():
            fallback = str(cid)
    return fallback

def _find_inactive_on_customer(customer_id, email="", first="", last=""):
    """This customer's own INACTIVE contact for the person (email or
    first+last match), never a retired '(dup ' record. Used only to resolve a
    create collision for a Sync=Y row, where reviving it is correct."""
    def esc(v):
        return str(v or "").replace("'", "''").lower()
    try:
        cust = int(str(customer_id))
    except (TypeError, ValueError):
        return None
    conds = []
    if email:
        conds.append(f"LOWER(email) = '{esc(email)}'")
    if first and last:
        conds.append(f"(LOWER(firstname) = '{esc(first)}' AND LOWER(lastname) = '{esc(last)}')")
    if not conds:
        return None
    rows = ns_suiteql(
        f"SELECT id, lastname FROM contact WHERE company = {cust} AND isinactive = 'T' "
        f"AND ({' OR '.join(conds)}) ORDER BY id DESC", limit=20)
    for row in rows:
        if "(dup " in (row.get("lastname") or ""):
            continue
        cid = str(row.get("id") or "").strip()
        if cid:
            print(f"  [NS] SuiteQL located INACTIVE contact {cid} on customer {cust}")
            return cid
    return None


def _find_contact_for_customer(customer_id, email, first="", last="", exclude_id=None):
    """Search for a contact under a customer by email — or, when first/last
    are given, by contact name — using the contacts sublist.

    Name matching resolves NS's "contact record with this name already
    exists" collisions: the customer already owns a same-named contact
    record, so find it (excluding the record that just failed to PATCH)
    and update it instead of trying to move another record in.

    Note: SuiteQL and REST search are both blocked by the current role's
    permissions, so this falls back to the contactList expand. Many schools
    have empty contactList (contacts linked via company field but not the
    sublist), so this often returns None.
    """
    resp = ns_get(f"customer/{customer_id}?expand=contactList")
    if resp.status_code != 200:
        return None
    data = resp.json()
    contact_list = data.get("contactList", {}).get("items", [])
    target_name = f"{first} {last}".strip().lower()
    by_email = by_name = None
    for item in contact_list:
        c = item.get("fields", item)
        cid = c.get("contact", {}).get("id") or c.get("id")
        if not cid or (exclude_id and str(cid) == str(exclude_id)):
            continue
        c_email = c.get("email", "")
        if by_email is None and email and c_email and c_email.lower() == email.lower():
            by_email = cid
        ref = (c.get("contact", {}) or {}).get("refName", "") or c.get("name", "")
        if by_name is None and target_name and ref \
                and ref.strip().lower().endswith(target_name):
            by_name = cid
    return by_email or by_name

def sync_contact(customer_id, school_name, contact_row, school_info, shared=False):
    """
    Create or update a Contact linked to the Customer.
    contact_row: dict with first, last, email, role, type
    Returns contact NS internal ID.

    shared=True marks a co-op person — the SAME NS contact record serves
    multiple schools (their sheet NS Contact ID appears under 2+ schools).
    For those we update the record's fields WITHOUT touching its primary
    company (so nightly per-school runs don't thrash it back and forth) and
    ensure the record is ATTACHED to this school's customer via the RESTlet
    (suitescript/attach_contact_restlet.js — NetSuite's native mechanism,
    same as the UI's "Attach" button). One card per person, visible on the
    Relationships tab of every school they serve. When the RESTlet isn't
    deployed/configured, shared behaves like the old per-school-duplicate
    path so nothing breaks.
    """
    # Normalize casing so ALL-CAPS rows from WIAA/IHSA get fixed in NS on
    # every sync ("JAMES HOVORKA" -> "James Hovorka").
    first = smart_title(contact_row.get("first", ""))
    last  = smart_title(contact_row.get("last", ""))
    email = contact_row.get("email", "")
    role  = contact_row.get("role", "")
    state = school_info.get("state", "")

    ext_id = make_contact_external_id(email, school_name)

    # FAST PATH: trust the NS Contact ID already stored in the sheet
    # (contact_row["ns_id"]). externalId-based lookup breaks after a
    # school rename (the slug changes, e.g. CARY-C-GROVE__email ->
    # CARY-GROVE-HIGH-SCHOOL__email) so find_contact_any_format returns
    # nothing and we'd wrongly try to create a duplicate ("exists but
    # could not find ID"). The stored internal ID is rename-proof.
    known_id = str(contact_row.get("ns_id", "")).strip()
    revive = False
    if known_id and known_id.isdigit() and known_id in inactive_contact_ids():
        if "(dup " in inactive_contact_ids()[known_id]:
            # A retired co-op duplicate whose sheet repoint didn't land: never
            # revive it. Skip the fast path so the lookup below finds the
            # person's live card (shared attach / externalId / create).
            print(f"  [NS] {first} {last}: stored ID {known_id} is a retired "
                  f"duplicate -- looking up the live record instead")
            known_id = ""
        else:
            # Sync=Y means this person is current: reactivate the record the
            # row already points at (a departure clears the id, so this is a
            # wrongly-inactivated contact, not a departed one).
            revive = True
    if known_id and known_id.isdigit():
        # Do NOT set externalId here. For co-op coaches (one shared NS
        # contact referenced from several schools) trying to migrate the
        # externalId to this school's slug collides with the slug already
        # held for another school -> HTTP 400. We know the record by its
        # internal ID, so externalId is irrelevant to the update.
        # Inactive stored ids are resolved above: a retired "(dup " record
        # is skipped (lookup path finds the live card) and any other one is
        # revived (isInactive=False), because a Sync=Y row is a current
        # person -- a departure clears the row's id. NetSuite accepts a PATCH
        # to an inactive record WITHOUT reactivating it, so leaving
        # isInactive out used to strand such rows inactive forever.
        body_known = {
            "firstName":  first,
            "lastName":   last,
            "email":      email,
            "title":      _safe_title(role),
            "company":    {"id": customer_id},
            "comments":   f"{state} | Auto-synced by School Sync",
        }
        if revive:
            body_known["isInactive"] = False
        if shared and restlet_available():
            # Shared card: never move its primary company — each school's
            # nightly job would otherwise re-point it in turn. Update the
            # person's fields once and make sure the card is attached to
            # THIS school's Relationships tab.
            body_shared = {k: v for k, v in body_known.items() if k != "company"}
            r = ns_patch(f"contact/{known_id}", body_shared)
            if r.status_code == 204:
                ensure_attached(known_id, customer_id)
                print(f"  [NS] Updated shared Contact: {first} {last} (ID: {known_id})")
                return known_id
            print(f"  [NS] shared contact {known_id} PATCH failed "
                  f"({r.status_code} {r.text[:200]}); falling back")
            # fall through to the standard path below
        elif shared:
            # RESTlet momentarily unavailable: still never move a shared
            # card's company (that's the thrash that, via a unique-name
            # collision, used to route into the resurrect-a-retired-dup
            # path). Update fields only; the attach catches up next night.
            body_shared = {k: v for k, v in body_known.items() if k != "company"}
            r = ns_patch(f"contact/{known_id}", body_shared)
            if r.status_code == 204:
                print(f"  [NS] Updated shared Contact (RESTlet down — attach deferred): "
                      f"{first} {last} (ID: {known_id})")
                return known_id
        r = ns_patch(f"contact/{known_id}", body_known)
        if r.status_code == 204:
            if revive:
                inactive_contact_ids().pop(known_id, None)
                print(f"  [NS] Reactivated Contact (by stored ID): {first} {last} (ID: {known_id})")
            else:
                print(f"  [NS] Updated Contact (by stored ID): {first} {last} (ID: {known_id})")
            return known_id
        # Stored ID stale/invalid — fall through to lookup below.
        print(f"  [NS] stored ID {known_id} for {first} {last} didn't PATCH "
              f"({r.status_code} {r.text[:400]}); falling back to lookup")
        if "unique name" in r.text or "already exists" in r.text:
            # The PATCH tried to move this record's primary company to a
            # customer that already owns a same-named contact. With the
            # RESTlet available the RIGHT fix is sharing: leave the record's
            # primary company alone, update its fields, and attach the card
            # to this school instead of duplicating it here.
            if restlet_available():
                body_shared = {k: v for k, v in body_known.items() if k != "company"}
                r2 = ns_patch(f"contact/{known_id}", body_shared)
                if r2.status_code == 204 and ensure_attached(known_id, customer_id):
                    print(f"  [NS] Shared Contact via attach: {first} {last} "
                          f"(ID: {known_id}) now on customer {customer_id}")
                    return known_id
            # Legacy recovery: the target customer already owns a same-named
            # contact record (e.g. an original HS-native record where the
            # sheet previously pointed at the district parent). Update THAT
            # record and repoint the sheet to it.
            dup_id = _find_same_name_contact(customer_id, first, last, email,
                                             exclude_id=known_id)
            if dup_id:
                r2 = ns_patch(f"contact/{dup_id}", body_known)
                if r2.status_code == 204:
                    print(f"  [NS] Updated existing Contact on customer {customer_id}: "
                          f"{first} {last} (ID: {dup_id}; sheet repointed from {known_id})")
                    return dup_id
                print(f"  [NS] collision contact {dup_id} PATCH failed: "
                      f"{r2.status_code} {r2.text[:200]}")

    # Shared (co-op) person with no usable stored id: find their card
    # ANYWHERE and attach it here BEFORE consulting per-school externalIds.
    # The externalId scheme is per-school ({SCHOOL}__{email}), so for a
    # co-op person it resolves to the OLD per-school record — the very
    # duplicate the shared-card model retired. When the Contacts tab was
    # rebuilt with blank ids on 2026-09-02, the old ordering re-adopted
    # 1,686 such records and REACTIVATED 89 retired ones in one rep's run
    # alone (Scott Lattyak 91594), undoing the July migration.
    if shared and restlet_available():
        anywhere_id = _find_person_anywhere_via_suiteql(email, first, last)
        if anywhere_id and ensure_attached(anywhere_id, customer_id):
            ns_patch(f"contact/{anywhere_id}", {
                "firstName": first, "lastName": last, "email": email,
                "title": _safe_title(role),
                "comments": f"{state} | Auto-synced by School Sync",
                "isInactive": False,
            })
            print(f"  [NS] Shared existing Contact via attach: {first} {last} "
                  f"(ID: {anywhere_id}) now on customer {customer_id}")
            return anywhere_id

    contact_id, is_inactive, found_via = find_contact_any_format(
        school_name, email, role, customer_id=customer_id)

    if contact_id and is_inactive:
        # An inactive externalId hit may be a RETIRED DUPLICATE
        # ("Lastname (dup NNN)") rather than a departed-and-returned person.
        # Reactivating it re-creates the duplicate; treat it as not found.
        rc = ns_get(f"contact/{contact_id}?fields=lastName")
        if rc.status_code == 200 and "(dup " in (rc.json().get("lastName") or ""):
            print(f"  [NS] {first} {last}: externalId points at retired duplicate "
                  f"{contact_id} — not reactivating")
            contact_id, is_inactive, found_via = None, None, None

    body_create = {
        "externalId": ext_id,
        "firstName":  first,
        "lastName":   last,
        "email":      email,
        "title":      _safe_title(role),
        "company":    {"id": customer_id},
        "comments":   f"{state} | Auto-synced by School Sync",
    }

    if contact_id and is_inactive:
        body_update = dict(body_create)
        body_update["isInactive"] = False
        r = ns_patch(f"contact/{contact_id}", body_update)
        if r.status_code == 204:
            print(f"  [NS] Reactivated Contact: {first} {last} (ID: {contact_id})")
        return contact_id

    elif contact_id:
        # Per-school contact record: always set company to this school's customer.
        body_update = dict(body_create)
        r = ns_patch(f"contact/{contact_id}", body_update)
        if r.status_code == 204:
            if found_via == "school_email":
                print(f"  [NS] Updated Contact: {first} {last} (ID: {contact_id})")
            else:
                print(f"  [NS] Updated Contact (migrated from {found_via}): {first} {last} (ID: {contact_id})")
        else:
            print(f"  [NS] ERROR re-PATCHing found contact {contact_id} "
                  f"({first} {last}): {r.status_code} {r.text[:400]}")
            # Same name-collision recovery as the stored-ID path: the target
            # customer already owns a same-named record — update that one.
            if "unique name" in r.text or "already exists" in r.text:
                dup_id = _find_same_name_contact(customer_id, first, last, email,
                                                 exclude_id=contact_id)
                if dup_id:
                    body2 = {k: v for k, v in body_update.items() if k != "externalId"}
                    body2["isInactive"] = False
                    r2 = ns_patch(f"contact/{dup_id}", body2)
                    if r2.status_code == 204:
                        print(f"  [NS] Updated existing Contact on customer {customer_id}: "
                              f"{first} {last} (ID: {dup_id}; sheet repointed from {contact_id})")
                        return dup_id
                    print(f"  [NS] collision contact {dup_id} PATCH failed: "
                          f"{r2.status_code} {r2.text[:200]}")
        return contact_id

    else:
        # (The shared-person anywhere/attach pre-check now runs above,
        # before the externalId lookup, so a co-op coach never reaches this
        # create with an existing card somewhere else.)

        # Same EMAIL already on a card at another customer: the person
        # changed schools (left School A, hired at School B). Never create a
        # second contact for them -- attach the existing card to this school
        # and refresh its fields. Its primary company is left alone; the old
        # school's Sync=N row detaches it there (push_only's departure
        # branch sees the email still Sync=Y here). An attach that fails
        # returns None so the row is retried next run rather than duplicated.
        if email and restlet_available():
            moved_id, was_inactive = _find_card_by_email_anywhere(email)
            if moved_id:
                body_moved = {
                    "firstName": first, "lastName": last, "email": email,
                    "title":     _safe_title(role),
                    "comments":  f"{state} | Auto-synced by School Sync",
                }
                if was_inactive:
                    body_moved["isInactive"] = False
                r = ns_patch(f"contact/{moved_id}", body_moved)
                if r.status_code != 204:
                    print(f"  [NS] WARN: existing card {moved_id} for {email} "
                          f"didn't PATCH ({r.status_code} {r.text[:200]})")
                elif was_inactive:
                    inactive_contact_ids().pop(str(moved_id), None)
                if ensure_attached(moved_id, customer_id):
                    print(f"  [NS] Same email already in NetSuite -- attached existing "
                          f"Contact: {first} {last} (ID: {moved_id}"
                          f"{', reactivated' if was_inactive and r.status_code == 204 else ''}) "
                          f"to customer {customer_id}; no new contact created")
                    return moved_id
                print(f"  [NS] WARN: {first} {last} ({email}) already has Contact "
                      f"{moved_id} but it could not be attached to customer "
                      f"{customer_id} -- not creating a duplicate; will retry next run")
                return None

        # Create fresh — include company as the primary link.
        r = ns_post("contact", body_create)
        body = body_create  # kept for the error-path recovery block below
        if r.status_code == 204:
            new_id = extract_id_from_location(r)
            print(f"  [NS] Created Contact: {first} {last} - {role} (ID: {new_id})")
            return new_id
        elif r.status_code == 400 and "already exists" in r.text:
            # Contact exists but external ID mismatch — find by customer
            # contact list (email first, then contact name for the
            # "unique name" collision case)
            found_id = (_find_contact_via_suiteql(customer_id, email, first, last)
                        or _find_contact_for_customer(customer_id, email, first, last)
                        or _find_same_name_contact(customer_id, first, last, email))
            revived = False
            if not found_id:
                # The colliding record can be this person's own INACTIVE card
                # on this school -- typically inactivated earlier in the same
                # run under their old email. The finders above skip inactive
                # records, so this used to end in UNLINKED (Eric Hacker,
                # Berlin, 2026-11-06; ~30 people by then).
                found_id = _find_inactive_on_customer(customer_id, email, first, last)
                revived = bool(found_id)
            if found_id:
                # Sync=Y: the person is current, so the record must be active.
                body2 = {k: v for k, v in body.items() if k != "externalId"} if revived else dict(body)
                body2["isInactive"] = False
                r2 = ns_patch(f"contact/{found_id}", body2)
                if r2.status_code == 204:
                    inactive_contact_ids().pop(str(found_id), None)
                    print(f"  [NS] {'Reactivated' if revived else 'Updated'} Contact (recovered): "
                          f"{first} {last} (ID: {found_id})")
                return found_id
            # Not on this customer at all — the person's record lives at
            # ANOTHER school (co-op coach). With the RESTlet available,
            # share that one card here (the UI's "Attach") instead of
            # fighting the unique-name rule with a duplicate.
            if restlet_available():
                anywhere_id = _find_person_anywhere_via_suiteql(email, first, last)
                if anywhere_id and ensure_attached(anywhere_id, customer_id):
                    body_shared = {k: v for k, v in body.items()
                                   if k not in ("externalId", "company")}
                    ns_patch(f"contact/{anywhere_id}", body_shared)
                    print(f"  [NS] Shared existing Contact via attach: {first} {last} "
                          f"(ID: {anywhere_id}) now on customer {customer_id}")
                    return anywhere_id
            print(f"  [NS] WARN: contact {first} {last} exists but could not find ID"
                  f" ({r.text[:160]})")
            return None
        else:
            print(f"  [NS] ERROR creating contact {first} {last}: "
                  f"{r.status_code} {r.text[:200]}")
            return None

def inactivate_contact(contact_id, name):
    """Soft-delete a contact and note that their Ship-To should be removed."""
    r = ns_patch(f"contact/{contact_id}", {"isInactive": True})
    if r.status_code == 204:
        print(f"  [NS] Inactivated Contact: {name} (ID: {contact_id})")
    else:
        print(f"  [NS] ERROR inactivating {contact_id}: {r.status_code} {r.text[:100]}")

def remove_contact_ship_to(customer_id, contact_name):
    """
    Delete a departed contact's Ship-To address from the Customer addressbook.

    This used to only RELABEL the line "(Removed) <name>" and leave it on the
    record, because a customer-level PATCH can only ADD to addressBook. But
    the line still shows in the Ship To dropdown on every quote/order, so the
    list grew without bound and offered dead addresses as pickable options.

    Three ways to actually delete it, in order:
      1. REST DELETE on the sublist line.
      2. The RESTlet's removeAddress action (SuiteScript removeLine).
      3. Relabel — the old behavior, last resort only, so a deployment that
         has neither path is no worse off than before.
    Legacy "(Removed) <name>" lines match too, so the nightly run cleans up
    its own past output as departed people come back around.
    """
    target = contact_name.strip().lower()
    r = ns_get(f"customer/{customer_id}?expand=addressBook")
    if r.status_code != 200:
        return

    items = r.json().get("addressBook", {}).get("items", [])
    matches = []   # (line_id, label)
    for item in items:
        href = item.get("links", [{}])[0].get("href", "")
        line_id = href.rstrip("/").split("/")[-1] if href else None
        if not line_id:
            continue
        r2 = ns_get(f"customer/{customer_id}/addressBook/{line_id}")
        if r2.status_code != 200:
            continue
        lbl = (r2.json().get("label") or "").strip()
        bare = re.sub(r"^\(removed\)\s*", "", lbl, flags=re.I)
        if lbl.lower() == target or bare.lower() == target:
            matches.append((line_id, lbl))
    if not matches:
        return

    deleted = 0
    rest_delete_ok = True
    for line_id, _lbl in matches:
        if not rest_delete_ok:
            break
        d = ns_delete(f"customer/{customer_id}/addressBook/{line_id}")
        if d.status_code in (200, 204):
            deleted += 1
        else:
            # Sublist-line DELETE unsupported on this account — stop trying
            # and hand the whole job to the RESTlet. Report why once per
            # customer: a silent failure here looks identical to "nothing to
            # do" and cost a full live run to diagnose.
            rest_delete_ok = False
            print(f"  [NS] addressBook DELETE unsupported "
                  f"(HTTP {d.status_code}: {d.text[:160]}) — trying RESTlet")

    if deleted == len(matches):
        print(f"  [NS] Removed Ship-To for: {contact_name}"
              + (f" ({deleted} lines)" if deleted > 1 else ""))
        return

    removed = ns_restlet_remove_address(customer_id, label=contact_name)
    if removed:
        print(f"  [NS] Removed Ship-To for: {contact_name} via RESTlet"
              + (f" ({removed} lines)" if removed > 1 else ""))
        return

    # Last resort: keep the historical relabel so the line at least stops
    # matching a future contact of the same name.
    for line_id, lbl in matches:
        if lbl.lower().startswith("(removed)"):
            continue
        ns_patch(f"customer/{customer_id}/addressBook/{line_id}", {
            "label": f"(Removed) {contact_name}",
            "defaultShipping": False,
            "defaultBilling": False,
        })
    print(f"  [NS] WARN: could not delete Ship-To for {contact_name} "
          f"(REST DELETE rejected and RESTlet unavailable) — relabeled only")

# ============================================================
# MAIN SYNC FUNCTION
# ============================================================
def sync_school(school_name, school_url, state, sync_contacts, sales_rep=None,
                ns_customer_id=None):
    """
    Full sync for one school:
    - Scrapes WIAA page
    - Creates/updates Customer with all fields + address + per-contact Ship-Tos
    - Creates/updates Contacts where sync=True
    - Returns (ns_customer_id, school_info, all_contacts_found, created_bool)

    ns_customer_id: NS Internal ID from the Excel NS Customer ID column.
                    If provided, used directly for PATCH (no name matching).
                    If blank, a new Customer is created.
    sync_contacts:  list of dicts with keys first, last, email, role, type, sync(bool)
    """
    print(f"\n[SYNC] {school_name}" + (f" (NS ID: {ns_customer_id})" if ns_customer_id else " [NEW — will create]"))

    # Scrape
    school_info, scraped_admins, scraped_coaches = scrape_wiaa_school_detail(school_url)

    # Only pass contacts marked for sync to the address builder
    contacts_to_sync = [c for c in sync_contacts if c.get("sync")]

    # Sync Customer — pass through the known ID (or None to trigger creation)
    ns_id, created = sync_customer(school_name, state, school_info,
                                   contacts_to_sync, ns_customer_id=ns_customer_id,
                                   sales_rep=sales_rep)
    if not ns_id:
        return None, school_info, scraped_admins + scraped_coaches, False

    # Sync Contacts
    for c in contacts_to_sync:
        sync_contact(ns_id, school_name, c, school_info)
        time.sleep(0.3)

    all_found = scraped_admins + scraped_coaches
    return ns_id, school_info, all_found, created


# ============================================================
# PARENT RECORD SYNC
# ============================================================
def sync_parent_record(parent_id, school_info, contacts_to_sync, school_name=""):
    """
    Update a Parent (District) customer record:
    - ONLY updates the addressbook (per-contact Ship-Tos)
    - ONLY syncs the contacts linked to the parent record
    - Does NOT overwrite companyName, phone, url, or custom fields on the district
    """
    print(f"  [PARENT] Updating parent record (ID: {parent_id}) - contacts & addresses only")

    addr_items = build_address_items(school_info, contacts_to_sync, school_name=school_name)
    if addr_items:
        r = ns_patch(f"customer/{parent_id}", {"addressBook": {"items": addr_items}})
        if r.status_code == 204:
            print(f"  [PARENT] Updated addresses on parent (ID: {parent_id})")
        else:
            print(f"  [PARENT] ERROR updating addresses: {r.status_code} {r.text[:200]}")

    for c in contacts_to_sync:
        sync_contact(parent_id, f"PARENT-{parent_id}", c, school_info)
        time.sleep(0.3)


# ============================================================
# DIFF-BASED SYNC (used by Andy-WIAA Script.py)
# ============================================================
def sync_changes_to_netsuite(added_rows, removed_rows, columns):
    """
    Push diffs to NetSuite.
    added_rows:   list of tuples (one per new contact found)
    removed_rows: list of tuples (one per contact that disappeared)
    columns:      list of column names matching the tuple positions
    """
    col_map = {name: idx for idx, name in enumerate(columns)}

    def _get(row, key, default=""):
        idx = col_map.get(key, -1)
        return str(row[idx]).strip() if idx >= 0 and idx < len(row) else default

    # Process additions
    for row in added_rows:
        school = _get(row, "School")
        first  = _get(row, "First Name")
        last   = _get(row, "Last Name")
        email  = _get(row, "Email")
        role   = _get(row, "Role")
        state  = _get(row, "State", "WI")

        if not email or not school:
            continue

        ext_id = slugify(school)
        customer_id = get_customer_by_external_id(ext_id)
        if not customer_id:
            print(f"  [SKIP] No NS customer for '{school}' (ext: {ext_id})")
            continue

        contact_row = {"first": first, "last": last, "email": email, "role": role}
        school_info = {"state": state}
        sync_contact(customer_id, school, contact_row, school_info)
        time.sleep(0.3)

    # Process removals
    for row in removed_rows:
        school = _get(row, "School")
        first  = _get(row, "First Name")
        last   = _get(row, "Last Name")
        email  = _get(row, "Email")
        role   = _get(row, "Role")

        if not email or not school:
            continue

        ext_id = slugify(school)
        customer_id = get_customer_by_external_id(ext_id)
        if not customer_id:
            continue

        contact_id, is_inactive, _ = find_contact_any_format(school, email, role)
        if contact_id and not is_inactive:
            inactivate_contact(contact_id, f"{first} {last}")
            remove_contact_ship_to(customer_id, f"{first} {last}")
            time.sleep(0.3)


# ============================================================
# BACKWARD-COMPAT ALIASES (used by debug scripts)
# ============================================================
_h = lambda method, url: {
    "Authorization": make_auth(method, url),
    "Content-Type": "application/json",
}
scrape_wiaa_school = scrape_wiaa_school_detail
