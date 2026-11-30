"""
relay_scores_outlook.py
-----------------------
Runs on Andy's Windows PC (Task Scheduler, Monday mornings). Finds the
weekly scores emails the GitHub job delivered to andy@bsgsports.com —
subjects like "Kyle Loughrin — School Scores — Week of ..." — and re-sends
each one as a brand-new message FROM andy@bsgsports.com: same HTML body,
same subject, no forwarding header block. The rep is worked out from the
name at the front of the subject (REP_EMAILS below). Only emails from the
GitHub sender (GITHUB_SENDER) are considered, so the relay never picks up
its own copies. Each original is tagged with the Outlook category
"Scores Relayed" so it is never sent twice.

Requires classic Outlook (desktop) signed in as andy@bsgsports.com, and:
    pip install pywin32

Usage:
    python relay_scores_outlook.py                 # relay anything new
    python relay_scores_outlook.py --dry-run       # show what WOULD be sent
    python relay_scores_outlook.py --test-to andy@bsgsports.com
                                                   # relay, but deliver copies
                                                   # to Andy instead of reps
    python relay_scores_outlook.py --mark-existing # tag all current matches as
                                                   # done WITHOUT sending (run
                                                   # once at setup so old test
                                                   # batches are never relayed)
    --since-hours N   only consider emails received in the last N hours
                      (default 168 = one week, so an email GitHub delivers
                      after the Monday run is still relayed on the next
                      run; relayed emails are tagged, never sent twice)
"""

import argparse
import re
import sys
import time
from datetime import datetime, timedelta

# Who else is copied on a rep's email (mirrors REPS "cc" in rep_digests.py)
CC_FOR = {
    "paul@bsgsports.com": "julie@bsgsports.com",
}

SCRIPT_VERSION = "2026-11-30a"           # printed at startup so we know which copy is running
SENDER_ADDRESS = "andy@bsgsports.com"     # account to send from
# TEST MODE: while set to an address, every relay (including the Monday
# scheduled run) is delivered to that address instead of the reps.
# LIVE since 2026-11-30 (Andy): None = each email goes to its rep.
TEST_TO = None
RELAYED_CATEGORY = "Scores Relayed"
# Address the GitHub job sends from. Only mail from here is ever relayed.
GITHUB_SENDER = "andybsgsports@gmail.com"

# Rep name (front of the subject) -> rep address. Addresses confirmed by
# Andy 2026-11-30 (same ones the WIAA scrapers use). Andy's own digest is not listed, so it is never relayed.
REP_EMAILS = {
    "jeff howard":   "jeff@bsgsports.com",
    "tyler fuhrman": "tyler@bsgsports.com",
    "kyle loughrin": "kylel@bsgsports.com",
    "paul speth":    "paul@bsgsports.com",
    "john viles":    "johnv@bsgsports.com",
    "jeff wedvick":  "jwedvick@msn.com",
}

# Old tagged form "[TEST → rep@...] Name — School Scores — ..." (still accepted)
TAG_RE = re.compile(r"^\[TEST\s*(?:→|->|>)\s*([^\]]+)\]\s*(.+)$")
# Clean form "Name — School Scores — Week of ..."
SUBJECT_RE = re.compile(r"^(.+?)\s+(?:—|–|-|--)\s+School Scores\s+(?:—|–|-|--)\s+")


def relay_target(subject):
    """(rep_address, clean_subject) for a scores email subject, else None."""
    subject = (subject or "").strip()
    m = TAG_RE.match(subject)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    m = SUBJECT_RE.match(subject)
    if m:
        addr = REP_EMAILS.get(m.group(1).strip().lower())
        if addr:
            return addr, subject
    return None


def _sender_address(item):
    for attr in ("SenderEmailAddress",):
        try:
            v = str(getattr(item, attr) or "")
            if v:
                return v.lower()
        except Exception:
            pass
    try:
        return str(item.Sender.Address or "").lower()
    except Exception:
        return ""


def from_github(item):
    return GITHUB_SENDER in _sender_address(item)
INBOX = 6   # olFolderInbox
OUTBOX = 4  # olFolderOutbox


def log(msg):
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


# COM errors that mean "the Outlook process we talked to is gone or not
# ready" (still starting, shutting down from the previous run, or hung).
RPC_ERRORS = {
    -2147023174,   # 0x800706BA The RPC server is unavailable
    -2147023170,   # 0x800706BE The remote procedure call failed
    -2147417848,   # 0x80010108 The object invoked has disconnected
    -2147418111,   # 0x80010001 Call was rejected by callee (busy)
    -2146959355,   # 0x80080005 Server execution failed
}


def is_rpc_error(e):
    code = getattr(e, "hresult", None)
    if code is None and getattr(e, "args", None):
        code = e.args[0]
    return code in RPC_ERRORS


def kill_classic_outlook():
    """End a stuck classic Outlook (OUTLOOK.EXE). New Outlook runs as
    olk.exe and is not touched."""
    import subprocess
    log("  ending stuck classic Outlook process (OUTLOOK.EXE)")
    subprocess.run(["taskkill", "/IM", "OUTLOOK.EXE", "/F"],
                   capture_output=True, text=True)
    time.sleep(10)


def outlook_session(attempts=4):
    """Attach to classic Outlook, starting it in the background if needed.
    Retries when Outlook is still starting/closing or stuck.
    Returns (app, ns, started_by_us)."""
    try:
        import win32com.client as win32
    except ImportError:
        log("ERROR: pywin32 not installed. Run:  pip install pywin32")
        sys.exit(1)
    last = None
    for attempt in range(1, attempts + 1):
        try:
            try:
                app = win32.GetActiveObject("Outlook.Application")
                started = False
            except Exception:
                log("  classic Outlook not running — starting it in the background")
                app = win32.Dispatch("Outlook.Application")
                started = True
                time.sleep(15)                  # let the profile load
            ns = app.GetNamespace("MAPI")
            ns.Folders.Count                    # prove the connection works
            return app, ns, started
        except Exception as e:
            last = e
            log(f"  Outlook not responding (attempt {attempt}/{attempts}): {e}")
            if attempt == attempts - 1:
                kill_classic_outlook()
            else:
                time.sleep(30)
    raise last


def sync_mail(ns):
    try:
        ns.SendAndReceive(False)
    except Exception as e:
        log(f"  (send/receive request failed: {e})")


def wait_for_outbox(ns, max_seconds=180):
    """Block until everything we queued has actually left the Outbox."""
    deadline = time.time() + max_seconds
    while time.time() < deadline:
        try:
            if ns.GetDefaultFolder(OUTBOX).Items.Count == 0:
                return True
        except Exception:
            return True
        sync_mail(ns)
        time.sleep(10)
    log("  WARNING: Outbox still has items after waiting — leaving Outlook open")
    return False


def sending_account(ns):
    """The Outlook account for SENDER_ADDRESS, if configured (else default)."""
    try:
        for acct in ns.Accounts:
            if str(acct.SmtpAddress).lower() == SENDER_ADDRESS:
                return acct
    except Exception:
        pass
    return None


def _received_local(item):
    """Naive local datetime for item.ReceivedTime (pywin32 gives tz-aware)."""
    rt = item.ReceivedTime
    try:
        return rt.replace(tzinfo=None)
    except Exception:
        return datetime(rt.year, rt.month, rt.day, rt.hour, rt.minute, rt.second)


def _walk_mail_folders(folder, depth=0, max_depth=4):
    """Yield this folder and its subfolders (mail folders only)."""
    try:
        if folder.DefaultItemType == 0:          # olMailItem folders
            yield folder
    except Exception:
        pass
    if depth >= max_depth:
        return
    try:
        for sub in folder.Folders:
            yield from _walk_mail_folders(sub, depth + 1, max_depth)
    except Exception:
        pass


def all_mail_folders(ns, debug=False):
    """Every mail folder in the Outlook profile — Andy's own mailbox first,
    then other stores. Public Folders (thousands of shared folders) are
    skipped: the scores emails are never there and walking them takes ages."""
    out = []
    try:
        stores = list(ns.Stores)
    except Exception as e:
        log(f"  (stores unavailable: {e}); falling back to default inbox")
        return [ns.GetDefaultFolder(INBOX)]
    # own mailbox first so it is found quickly
    stores.sort(key=lambda st: 0 if SENDER_ADDRESS in
                str(getattr(st, "DisplayName", "")).lower() else 1)
    for store in stores:
        name = str(getattr(store, "DisplayName", "?"))
        if name.lower().startswith("public folders"):
            if debug:
                log(f"  store '{name}': skipped")
            continue
        try:
            folders = list(_walk_mail_folders(store.GetRootFolder()))
        except Exception as e:
            log(f"  (store {name} skipped: {e})")
            continue
        if debug:
            log(f"  store '{name}': {len(folders)} mail folder(s)")
        out.extend(folders)
    return out


def inbox_folders(ns, debug=False):
    """Andy's Inbox and its subfolders — where the scores emails land."""
    inbox = None
    try:
        inbox = ns.GetDefaultFolder(INBOX)
    except Exception:
        try:
            for store in ns.Stores:
                if SENDER_ADDRESS in str(store.DisplayName).lower():
                    inbox = store.GetDefaultFolder(INBOX)
                    break
        except Exception as e:
            log(f"  (inbox lookup failed: {e})")
    if inbox is None:
        return []
    folders = list(_walk_mail_folders(inbox))
    if debug:
        log(f"  inbox '{inbox.Name}': {len(folders)} folder(s) incl. subfolders")
    return folders


def _scan_folders(folders, cutoff, seen_ids, out, debug=False):
    for folder in folders:
        name = folder.Name
        if name.lower() in ("deleted items", "junk email", "junk e-mail",
                            "sent items", "outbox", "drafts", "archive"):
            continue
        try:
            items = folder.Items
            items.Sort("[ReceivedTime]", True)
        except Exception:
            continue
        checked = 0
        for item in items:
            try:
                if getattr(item, "Class", 0) != 43:      # olMail only
                    continue
                received = _received_local(item)
                if received < cutoff:
                    break                                # sorted desc: done here
                checked += 1
                subject = str(item.Subject or "")
                if debug and checked <= 5:
                    log(f"    [{name}] {received:%m/%d %H:%M}  {subject[:90]}")
                if relay_target(subject) is None:
                    continue
                if not from_github(item):
                    continue                             # our own relayed copy
                cats = str(item.Categories or "")
                if RELAYED_CATEGORY.lower() in cats.lower():
                    continue
                if item.EntryID in seen_ids:
                    continue
                seen_ids.add(item.EntryID)
                out.append(item)
            except Exception as e:
                log(f"  skip (unreadable item in {name}): {e}")
        if debug and checked:
            log(f"  folder '{name}': {checked} recent item(s) scanned")


def candidate_items(ns, since_hours, debug=False):
    cutoff = datetime.now() - timedelta(hours=since_hours)
    out, seen_ids = [], set()
    # Fast path: Inbox (+ subfolders). Stop here when the batch is found.
    first = inbox_folders(ns, debug=debug)
    _scan_folders(first, cutoff, seen_ids, out, debug=debug)
    if out:
        return out
    # Fallback: every other mail folder in every store (rule-filed elsewhere).
    if debug:
        log("  nothing in Inbox — scanning the rest of the mailbox")
    done = {f.EntryID for f in first}
    rest = [f for f in all_mail_folders(ns, debug=debug)
            if f.EntryID not in done]
    _scan_folders(rest, cutoff, seen_ids, out, debug=debug)
    return out


def mark_relayed(item):
    cats = str(item.Categories or "").strip()
    item.Categories = f"{cats}; {RELAYED_CATEGORY}" if cats else RELAYED_CATEGORY
    item.Save()


def relay(app, ns, item, test_to=None, dry_run=False):
    rep_addr, clean_subject = relay_target(str(item.Subject))
    to_addr = test_to or rep_addr
    cc_addr = "" if test_to else CC_FOR.get(rep_addr.lower(), "")

    log(f"  -> {to_addr}{' cc ' + cc_addr if cc_addr else ''} | {clean_subject}"
        + ("   [DRY RUN]" if dry_run else ""))
    if dry_run:
        return

    mail = app.CreateItem(0)
    acct = sending_account(ns)
    if acct is not None:
        try:
            mail._oleobj_.Invoke(*(64209, 0, 8, 0, acct))   # SendUsingAccount
        except Exception:
            try:
                mail.SendUsingAccount = acct
            except Exception:
                pass                                        # default account
    mail.To = to_addr
    if cc_addr:
        mail.CC = cc_addr
    mail.Subject = clean_subject
    mail.HTMLBody = item.HTMLBody          # identical body, no FW: header block
    mail.Send()
    mark_relayed(item)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--test-to", metavar="EMAIL",
                    help="send the relays to this address instead of the reps")
    ap.add_argument("--mark-existing", action="store_true",
                    help="tag all current matches as relayed without sending")
    ap.add_argument("--since-hours", type=float, default=168)
    ap.add_argument("--debug", action="store_true",
                    help="list accounts, folders and recent subjects scanned")
    ap.add_argument("--wait-minutes", type=float, default=5,
                    help="if nothing is found, keep syncing and re-checking "
                         "for this long (default 5) before giving up")
    args = ap.parse_args()

    log(f"Scores relay starting (script version {SCRIPT_VERSION})")
    app, ns, started = outlook_session()
    if args.debug:
        try:
            for acct in ns.Accounts:
                log(f"  account: {acct.SmtpAddress}")
            for store in ns.Stores:
                log(f"  store:   {store.DisplayName}")
        except Exception as e:
            log(f"  (could not list accounts: {e})")
    test_to = args.test_to or TEST_TO
    if test_to:
        log(f"  TEST MODE: copies go to {test_to}, NOT to the reps")
    else:
        log("  LIVE: copies go to the sales reps")
    sync_mail(ns)
    deadline = time.time() + args.wait_minutes * 60
    while True:
        items = candidate_items(ns, args.since_hours, debug=args.debug)
        if items or time.time() >= deadline:
            break
        log("  nothing found yet — syncing mail and re-checking in 60s")
        sync_mail(ns)
        time.sleep(60)
    log(f"{len(items)} tagged scores email(s) received in the last "
        f"{args.since_hours:g}h not yet relayed")

    if args.mark_existing:
        for item in items:
            mark_relayed(item)
            log(f"  marked (not sent): {item.Subject}")
        log("Done (mark-existing)")
        finish(app, ns, started, False)
        return

    sent = 0
    for item in items:
        try:
            relay(app, ns, item, test_to=test_to, dry_run=args.dry_run)
            sent += 1
        except Exception as e:
            log(f"  ERROR relaying '{item.Subject}': {e}")
    log(f"Done — {sent} relayed" + (" (dry run)" if args.dry_run else ""))
    finish(app, ns, started, sent > 0 and not args.dry_run)


def finish(app, ns, started, sent_something):
    if sent_something:
        wait_for_outbox(ns)
    if started:
        try:
            app.Quit()
            log("  closed classic Outlook (we started it)")
        except Exception:
            pass


if __name__ == "__main__":
    for run in (1, 2):
        try:
            main()
            break
        except Exception as e:
            # Outlook dropped the connection mid-run: start over once.
            # Already-relayed emails are tagged, so nothing is sent twice.
            if run == 1 and is_rpc_error(e):
                log(f"Outlook connection lost ({e}) — restarting in 60s")
                time.sleep(60)
                continue
            raise
