#!/usr/bin/env python3
"""Publish one watched Mainnet vote account's completed-epoch comparison (Python 3.8+, system curl for HTTPS)."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit

VORTEX = "https://api.vx.tools"
TRILLIUM = "https://api.trillium.so/validator_rewards/"
BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
FIRST_EPOCH = 1064
MAX_INPUT = 32 << 20
FACILITY_MIN = 5
GEO_METHOD = "metro-subsets-2026-12-02-v2"
HISTORY_FIELDS = ("epoch", "cluster", "voteAccount", "geoMethod", "geoEdition", "subject",
                  "cohorts", "fastCertificates", "sourceDigests")
MAX_OUTPUT = 16 * 1024
REFRESH_SECONDS = 24 * 60 * 60
FRANKFURT_METRO = ("metro:DE:Frankfurt", "Frankfurt metro subset")


def source_urls(epoch):
    return {"trillium": TRILLIUM + str(epoch),
            "vortex": VORTEX + "/epochs/leaderboard/participation?epoch=" + str(epoch)}


def _cert_count(value):
    return type(value) is int and 0 <= value < 2**64


def fast_range(roster, epoch=None):
    """Bound the common fast-certificate count using every admitted observation."""
    if not isinstance(roster, dict) or roster.get('consensus') != 'alpenglow' or roster.get('complete') is not True:
        return None
    shared = ('finalizedCerts', 'eligibleSlots', 'lastIngestedSlot', 'missingFooters')
    if not all(_cert_count(roster.get(field)) for field in (*shared, 'admitted', 'epoch')):
        return None
    if epoch is not None and (not _cert_count(epoch) or roster['epoch'] != epoch):
        return None
    if not isinstance(roster.get('records'), list):
        return None

    total = roster['finalizedCerts']
    lower, upper = 0, total
    accounts = set()
    admitted = 0
    for row in roster['records']:
        if not isinstance(row, dict) or type(row.get('admitted')) is not bool:
            return None
        account = row.get('voteAddress')
        if not isinstance(account, str) or not account or account in accounts:
            return None
        accounts.add(account)
        if not row['admitted']:
            continue
        if row.get('complete') is not True or any(
            not _cert_count(row.get(field)) or row[field] != roster[field] for field in shared
        ):
            return None
        fast, signed = row.get('fastFinalizedSlots'), row.get('finalizedSlots')
        if not _cert_count(fast) or not _cert_count(signed) or not fast <= signed <= total:
            return None
        admitted += 1
        # Every fast membership proves a fast opportunity; each slow one rules one out.
        lower = max(lower, fast)
        upper = min(upper, total - (signed - fast))
    if admitted != roster['admitted'] or not 0 < lower <= upper <= 2**53 - 1 or roster['missingFooters'] > 2**53 - 1:
        return None
    return lower, upper


def fast_rate(row, opportunities):
    """Percentage for an admitted row of the already validated common roster."""
    if not _cert_count(opportunities) or opportunities == 0 or not isinstance(row, dict):
        return None
    signed = row.get('fastFinalizedSlots')
    if row.get('admitted') is not True or not _cert_count(signed) or signed > opportunities:
        return None
    return 100 * signed / opportunities


def read_data(source):
    if isinstance(source, Path):
        with source.open("rb") as file:
            body = file.read(MAX_INPUT + 1)
    else:
        # Use the publishers' documented curl client. No redirect, client change, or retry on denial.
        command = ["/usr/bin/curl", "--disable", "--silent", "--fail", "--compressed", "--proto", "=https",
                   "--max-time", "30", "--max-filesize", str(MAX_INPUT), "--write-out", "\n%{http_code}", source]
        with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE) as transfer:
            packet = transfer.stdout.read(MAX_INPUT + 5)
            if len(packet) > MAX_INPUT + 4:
                transfer.kill()
                raise ValueError("HTTPS input exceeds 32 MiB")
            code = transfer.wait()
        body, _, status = packet.rpartition(b"\n")
        if len(status) == 3 and status.isdigit() and 300 <= int(status) <= 599:
            raise HTTPError(source, int(status), "provider refused request", {}, None)
        if code or status != b"200":
            raise OSError(f"public source transfer failed (curl {code})")
    if len(body) > MAX_INPUT:
        raise ValueError("input exceeds 32 MiB")
    return json.loads(body), hashlib.sha256(body).hexdigest()


def pubkey(key):
    if not isinstance(key, str) or not 32 <= len(key) <= 44:
        return False
    number = 0
    for digit in key:
        value = BASE58.find(digit)
        if value < 0:
            return False
        number = number * 58 + value
    leading = len(key) - len(key.lstrip("1"))
    return leading + (number.bit_length() + 7) // 8 == 32


def index_rows(rows, key):
    if not isinstance(rows, list):
        raise ValueError("expected an array of validator records")
    indexed = {}
    for row in rows:
        address = row.get(key) if isinstance(row, dict) else None
        if not pubkey(address) or address in indexed:
            raise ValueError("invalid or duplicated vote account in " + key)
        indexed[address] = row
    return indexed


def nonnegative(value, limit=None):
    if type(value) in (float, int) and 0 <= value <= 2**53 - 1:
        if limit is None or value <= limit:
            return value
    return None


def place_name(name):
    return (isinstance(name, str) and 0 < len(name) <= 64 and name[0].isalpha()
            and all(c.isalpha() or c in " .'-’" for c in name))


def geography(t, v):
    # The public source calls ASN-CC-City a datacenter. It establishes locality only.
    parts = (v["datacenter"].split("-", 2) if isinstance(v.get("datacenter"), str) else [])
    country, region, metro, place = (t.get(k) for k in ("country", "region", "metro", "city"))
    if (len(parts) != 3 or not parts[0].isascii() or not parts[0].isdigit()
            or not re.fullmatch(r"[A-Z]{2}", parts[1]) or not place_name(parts[2])
            or not place_name(country) or country != v.get("country")):
        return None, None, None
    cc, city = parts[1:]
    state = (f"region:{cc}:{region}", region + " (reported region)") if place_name(region) else None
    local, area = None, None
    if cc == "DE" and city == "Frankfurt am Main":
        if (country, region, metro) == ("Germany", "Hesse", "Frankfurt") and place in (
                "Frankfurt am Main", "Frankfurt", "Fechenheim", "Rödelheim"):
            local = ("city:DE:Frankfurt am Main:Hesse", city)
    elif city == place:
        if (cc, city, country, region) == ("US", "New York", "United States", "New York"):
            local = ("city:US:New York", city)
        elif state:
            local = (f"city:{cc}:{city}:{region}", city)
    # Named metro subsets use agreed localities in a dated, deliberately short membership list.
    if (cc == "US" and country == "United States" and metro in (None, "New York") and city == place
            and (region == "New York" and city in ("New York", "Staten Island")
                 or region == "New Jersey" and city in ("Newark", "Piscataway", "Secaucus", "Jersey City"))):
        area = ("metro:US:New York", "New York metro subset")
    if (cc == "DE" and country == "Germany" and region == "Hesse" and metro in (None, "Frankfurt")
            and (city == "Frankfurt am Main" and place in ("Frankfurt am Main", "Frankfurt", "Fechenheim", "Rödelheim")
                 or place == city and city in ("Offenbach", "Offenbach am Main", "Rüsselsheim am Main"))):
        area = FRANKFURT_METRO
    return local, area, state


def summary(label, keys, values, unit):
    sample = [values[k] for k in keys if values.get(k) is not None]
    counts = {"label": label, "eligible": len(keys), "measured": len(sample)}
    if unit == "Members":
        return dict(counts, medianMembers=statistics.median(sample) if sample else None)
    if len(sample) > 1:
        q1, med, q3 = statistics.quantiles(sample, method="inclusive")
    else:
        q1 = med = q3 = sample[0] if sample else None
    return {**counts, "median" + unit: med, "q1" + unit: q1, "q3" + unit: q3}


def withhold_sparse_facility_breadth(cohorts):
    facility = cohorts.get("facility")
    if not facility or facility.get("medianBreadthPct") is None:
        return False
    measured = facility.get("breadthMeasured")
    if type(measured) is int and measured >= FACILITY_MIN:
        return False
    facility["medianBreadthPct"] = None
    return True


def verified_facilities(mapping, epoch, admitted, identity_counts):
    if mapping is None:
        return {}
    if not isinstance(mapping, dict) or mapping.get("version") != 1 or mapping.get("cluster") != "mainnet-beta":
        raise ValueError("expected a version 1 Mainnet facility map")
    if "epochs" in mapping:
        entries = mapping["epochs"]
        if (not isinstance(entries, list) or any(not isinstance(row, dict) or type(row.get("epoch")) is not int
                                                 for row in entries) or len({r["epoch"] for r in entries}) != len(entries)):
            raise ValueError("facility map needs unique exact-epoch entries")
        mapping = next((row for row in entries if row["epoch"] == epoch), None)
        if mapping is None:
            return {}
    if type(mapping.get("epoch")) is not int:
        raise ValueError("facility map needs an exact effective epoch")
    if mapping["epoch"] != epoch:
        return {}
    groups = {}
    for key, row in index_rows(mapping.get("records"), "voteAccount").items():
        identity, facility = row.get("nodeIdentity"), row.get("facilityId")
        if not pubkey(identity) or not isinstance(facility, str) or not re.fullmatch(r"[\w.-]{1,96}", facility):
            raise ValueError("invalid node or facility in private map")
        source = urlsplit(row.get("source") or "")
        if (source.scheme != "https" or not source.hostname or source.username or source.password
                or row.get("attestedBy") not in ("operator", "hosting-provider")):
            raise ValueError("facility record needs an operator or hosting-provider HTTPS evidence reference")
        if admitted.get(key, {}).get("nodeAddress") == identity and identity_counts[identity] == 1:
            groups[key] = facility
    return groups


class Unavailable(ValueError):
    """A provider has not published a usable completed epoch yet."""


def compare(epoch, vote, timing, roster, facts, mapping=None, facility_context=None):
    if type(epoch) is not int or epoch < FIRST_EPOCH or not pubkey(vote):
        raise ValueError("expected an Alpenglow epoch and 32-byte base58 vote account")
    if not isinstance(roster, dict) or roster.get("epoch") != epoch or roster.get("consensus") != "alpenglow":
        raise ValueError("unmatched participation epoch or consensus")
    if roster.get("complete") is not True:
        raise Unavailable("participation epoch is incomplete")
    if facts is not None:
        if not isinstance(facts, dict) or facts.get("epoch") != epoch or facts.get("consensus") != "alpenglow":
            raise ValueError("unmatched epoch facts")
        if facts.get("complete") is not True:
            raise Unavailable("incomplete epoch facts")
    records = index_rows(roster.get("records"), "voteAddress")
    if any(type(r.get("admitted")) is not bool for r in records.values()):
        raise ValueError("ambiguous admission flag")
    admitted = {k: r for k, r in records.items() if r["admitted"]}
    if not admitted or type(roster.get("admitted")) is not int or len(admitted) != roster["admitted"]:
        raise ValueError("incomplete admitted roster")
    if not isinstance(timing, list) or any(not isinstance(r, dict) or type(r.get("epoch")) is not int
                                            or r["epoch"] != epoch for r in timing):
        raise ValueError("unmatched timing epoch")
    # The archive also carries non-admitted entries, including malformed legacy addresses.
    # Only rank-map keys are candidates for this epoch's join.
    rows = index_rows([r for r in timing if r.get("vote_account_pubkey") in admitted], "vote_account_pubkey")
    if not timing:
        raise Unavailable("timing archive empty")

    geo = roster.get("geography") or {}
    edition = None
    start = (facts or {}).get("startTime")
    if (isinstance(geo, dict) and geo.get("source") == "epoch"
            and type(start) is int and 0 < start < 253402300800):
        month = datetime.fromtimestamp(start, timezone.utc).strftime("%Y-%m")
        if geo.get("edition") == month:
            edition = month
    end = (facts or {}).get("endTime")
    dates = {"epochEndTime": end} if (type(start) is int and type(end) is int
                                     and 0 < start <= end < 253402300800) else {}

    ids = Counter(r.get("nodeAddress") for r in admitted.values())
    timing_ids = Counter(r.get("identity_pubkey") for r in rows.values())
    facilities = verified_facilities(mapping, epoch, admitted, ids)
    times, breadth, cities, metros, states = {}, {}, {}, {}, {}
    subject = {"status": "not_admitted", "arrivalMs": None, "reporters": None,
               "coveragePct": None, "breadthPct": None}
    for key, v in admitted.items():
        row = rows.get(key, {})
        identity = v.get("nodeAddress")
        if (not pubkey(identity) or row.get("identity_pubkey") != identity or ids[identity] != 1
                or timing_ids[identity] != 1):
            if key == vote:
                subject["status"] = "identity_unverified" if row else "no_timing"
            continue
        reporters = row.get("votor_reporters")
        if type(reporters) is not int or not 0 <= reporters <= 2**53 - 1:
            reporters = None
        times[key] = nonnegative(row.get("votor_notar_latency_ms")) if reporters else None
        if times[key] is not None:
            breadth[key] = nonnegative(row.get("votor_delivery_breadth"), 100)
        if edition:
            cities[key], metros[key], states[key] = geography(row, v)
        if key == vote:
            subject.update(status="measured" if times[key] is not None else "no_timing",
                           arrivalMs=times[key], reporters=reporters,
                           coveragePct=nonnegative(row.get("votor_vote_coverage"), 100) if reporters else None,
                           breadthPct=nonnegative(row.get("votor_delivery_breadth"), 100) if reporters else None)
    limits = fast_range(roster, epoch)
    if limits is None and not any(value is not None for value in times.values()):
        raise Unavailable("no comparable historical observations for this epoch")

    peers = set(admitted) - {vote}
    local = cities.get(vote)
    frankfurt = ("city:DE:Frankfurt am Main:Hesse", "Frankfurt am Main")
    facility = facilities.get(vote)
    if facility_context is not None:
        facility_context[epoch] = facility
    groups = {"network": ("Network", peers)}
    geo_groups = {}
    if local:
        geo_groups["city"] = (local, cities)
    if edition and local != frankfurt:
        geo_groups["frankfurt"] = (frankfurt, cities)
    region = metros.get(vote) or states.get(vote)
    if region:
        geo_groups["region"] = (region, metros if metros.get(vote) else states)
    if edition and metros.get(vote) != FRANKFURT_METRO:
        geo_groups["referenceRegion"] = (FRANKFURT_METRO, metros)
    for name, (scope, memberships) in geo_groups.items():
        groups[name] = (scope[1], {k for k in peers if memberships.get(k) == scope})
    if facility:
        groups["facility"] = ("Same facility", {k for k in peers if facilities.get(k) == facility})

    def cohorts(values, unit):
        result = dict.fromkeys(("network", "city", "frankfurt", "region", "referenceRegion", "facility"))
        for name, (label, keys) in groups.items():
            cohort = summary(label, keys, values, unit)
            if unit == "Ms":
                samples = [breadth[k] for k in keys if breadth.get(k) is not None]
                cohort.update(breadthMeasured=len(samples),
                              medianBreadthPct=statistics.median(samples) if samples else None)
            if name in geo_groups:
                cohort["scopeKey"] = geo_groups[name][0][0]
            if name != "facility" or cohort["measured"] >= FACILITY_MIN:
                result[name] = cohort
        if unit == "Ms":
            withhold_sparse_facility_breadth(result)
        return result

    fast = None
    bounded = {}
    if limits:
        low, high = limits
        members = {k: r["fastFinalizedSlots"] for k, r in admitted.items()}
        common = {"subjectMembers": members.get(vote), "missingFooters": roster["missingFooters"]}
        if low == high:
            rates = {k: fast_rate(r, low) for k, r in admitted.items()}
            fast = dict(common, opportunities=low, subjectPct=rates.get(vote), cohorts=cohorts(rates, "Pct"))
        else:
            bounded["fastCertificateBounds"] = dict(common, minOpportunities=low, maxOpportunities=high,
                                                    cohorts=cohorts(members, "Members"))
    return {**bounded, **dates, "version": 1, "cluster": "mainnet-beta", "epoch": epoch, "voteAccount": vote,
            "subject": subject, "geoMethod": GEO_METHOD, "geoEdition": edition, "cohorts": cohorts(times, "Ms"),
            "fastCertificates": fast, "sources": source_urls(epoch),
            "attribution": ["Data: Trillium (trillium.so)", "Vortex (vx.tools)", "IP Geolocation by DB-IP", "CC BY 4.0"],
            "_Trillium_Attribution": "Fueled By Trillium | Solana", "_Trillium_License": "CC BY 4.0",
            "_Trillium_License_URL": "https://legacy.trillium.so/pages/trillium-api-documentation.html#license"}


def cache_digest(document):
    return hashlib.sha256(json.dumps(document, sort_keys=True, allow_nan=False,
                                     separators=(",", ":")).encode()).hexdigest()


def read_cache(path, vote=None):
    try:
        with path.open("rb") as file:
            body = file.read(MAX_OUTPUT + 1)
    except FileNotFoundError:
        return None, None, False
    fingerprint = hashlib.sha256(body).digest()
    owned = False
    if len(body) > MAX_OUTPUT:
        return None, fingerprint, owned
    try:
        saved = json.loads(body)
        if not isinstance(saved, dict) or saved.get("version") != 1:
            return None, fingerprint, owned
        checksum = saved.pop("cacheDigest", None)
        subject = saved.get("voteAccount")
        # Recognize the publisher envelope independently of the derivative's integrity.
        # An unrelated operator file is never a candidate for withdrawal or replacement.
        owned = (type(saved.get("epoch")) is int and pubkey(subject) and saved.get("cluster") == "mainnet-beta"
                 and saved.get("sources") == source_urls(saved["epoch"])
                 and saved.get("_Trillium_Attribution") == "Fueled By Trillium | Solana"
                 and all(k in saved for k in ("subject", "cohorts", "fastCertificates")))
        if not owned or checksum != cache_digest(saved) or vote is not None and subject != vote:
            return None, fingerprint, owned
        head, history = saved["epoch"], saved.get("history", [])
        if (type(head) is not int or not isinstance(history, list) or len(history) > 4
                or [r["epoch"] for r in history] != list(range(head - len(history), head))):
            return None, fingerprint, owned
        for row in [saved] + history:
            if row.get("available") is False and row is not saved:
                if set(row) != {"epoch", "available"}:
                    return None, fingerprint, owned
                continue
            if (any(k not in row for k in HISTORY_FIELDS)
                    or row["voteAccount"] != subject or row["cluster"] != "mainnet-beta" or row["geoMethod"] != GEO_METHOD
                    or row.get("available", True) is not True or any(not re.fullmatch("[0-9a-f]{64}", row["sourceDigests"][source])
                                                                    for source in ("trillium", "vortex"))):
                return None, fingerprint, owned
        return saved, fingerprint, owned
    except (ValueError, KeyError, TypeError, AttributeError):
        return None, fingerprint, owned


def atomic_write(path, body, mode):
    temp = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".voting-", delete=False) as out:
            temp = Path(out.name)
            out.write(body)
            os.fchmod(out.fileno(), mode)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp, path)
        temp = None
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def state_path(path):
    return path.with_name("." + path.name + ".import-state")


def read_state(path, fingerprint):
    if fingerprint:
        try:
            with state_path(path).open("rb") as stream:
                state = json.loads(stream.read(2049))
            if (isinstance(state, dict) and state.get("file") == fingerprint.hex()
                    and isinstance(state.get("checked"), dict)):
                return state
        except (OSError, ValueError):
            pass
    return {}


def publish(path, data, previous, state=None):
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        # Never replace a newer or concurrently repaired publication with an older read.
        if read_cache(path)[1] != previous:
            raise OSError("another import changed the output; retry on the next run")
        if data is None:
            path.unlink(missing_ok=True)
            state_path(path).unlink(missing_ok=True)
            fingerprint = None
        else:
            data = dict(data, cacheDigest=cache_digest(data))
            body = (json.dumps(data, allow_nan=False, separators=(",", ":")) + "\n").encode()
            if len(body) > MAX_OUTPUT:
                raise ValueError("voting comparison exceeds 16 KiB")
            fingerprint = hashlib.sha256(body).digest()
            if previous != fingerprint:
                atomic_write(path, body, 0o644)
            if state is not None:
                state = dict(state, file=fingerprint.hex())
                if state != read_state(path, fingerprint):
                    atomic_write(state_path(path), json.dumps(state).encode(), 0o600)
        os.fsync(directory)
        return fingerprint
    finally:
        os.close(directory)


def withdraw_facility(row):
    changed = False
    for metric in (row, row.get("fastCertificates"), row.get("fastCertificateBounds")):
        if metric and metric["cohorts"].get("facility") is not None:
            metric["cohorts"]["facility"] = None
            changed = True
    return changed


def fetch_epoch(args, epoch, mapping, sites):
    sources = source_urls(epoch)
    timing, t_hash = read_data(args.trillium_file or sources["trillium"])
    if timing == []:
        raise Unavailable("timing archive empty")
    roster, v_hash = read_data(args.vortex_file or sources["vortex"])
    facts = args.epoch_facts_file
    if facts is None and args.trillium_file is None:
        facts = VORTEX + "/epoch?epoch=" + str(epoch)
    data = compare(epoch, args.vote_account, timing, roster, read_data(facts)[0] if facts else None, mapping, sites)
    data["sourceDigests"] = {"trillium": t_hash, "vortex": v_hash}
    return data


def run(args):
    if not pubkey(args.vote_account):
        raise ValueError("invalid public vote-account address")
    offline, automatic = args.trillium_file is not None, args.epoch is None
    count = args.history_epochs if args.history_epochs is not None else (5 if automatic else 1)
    if (offline != (args.vortex_file is not None) or (offline and (automatic or count != 1))
            or (args.epoch_facts_file and not offline)):
        raise ValueError("offline import requires one --epoch, --trillium-file and --vortex-file")
    outputs = (args.output.resolve(), state_path(args.output).resolve())
    for source in (args.trillium_file, args.vortex_file, args.epoch_facts_file, args.facility_map):
        if source and source.resolve() in outputs:
            raise ValueError("output must be separate from input files")
    if not automatic and args.epoch < FIRST_EPOCH:
        raise ValueError("pre-Alpenglow epoch")
    saved, fingerprint, owned = read_cache(args.output)
    if fingerprint and not owned:
        raise ValueError("existing output is not identifiable as an importer publication; use a dedicated output path")
    if owned and (saved is None or saved["voteAccount"] != args.vote_account):
        fingerprint = publish(args.output, None, fingerprint)
        saved = None
    state = read_state(args.output, fingerprint)
    mapping, map_digest = None, None
    try:
        if args.facility_map:
            mapping, map_digest = read_data(args.facility_map)
    finally:
        # Withdraw revoked private evidence before any upstream call, including on an outage.
        if saved:
            same_map = bool(map_digest and map_digest == state.get("map"))
            changed = False
            for row in [saved] + saved.get("history", []):
                if row.get("available", True):
                    if same_map:
                        changed |= withhold_sparse_facility_breadth(row["cohorts"])
                    else:
                        changed |= withdraw_facility(row)
            if changed:
                if not same_map:
                    state = {}
                fingerprint = publish(args.output, saved, fingerprint, state)
    if automatic:
        published, _ = read_data("https://api.trillium.so/epoch_data/")
        if not isinstance(published, list) or not 1 <= len(published) <= 10 or any(
                not isinstance(r, dict) or type(r.get("epoch")) is not int for r in published):
            raise ValueError("invalid Trillium published-epoch index")
        available = {r["epoch"] for r in published}
        newest = max(available)
        if saved and saved["epoch"] > newest:
            print("Retained completed epoch", saved["epoch"])
            return
    else:
        newest, available = args.epoch, None
    if newest < FIRST_EPOCH:
        raise ValueError("pre-Alpenglow epoch")

    cached, sites = {}, {}
    if saved:
        cached = {r["epoch"]: r for r in [saved] + saved.get("history", []) if r.get("available", True)}
    head, history = None, []
    now = int(time.time())
    checked = dict(state.get("checked", {}))
    epoch, fetched = newest, 0
    # Anchor the visible window at the newest jointly available epoch. Delayed new
    # publications can consume the fetch budget, but never evict a usable cached point.
    while epoch >= FIRST_EPOCH and epoch > (head["epoch"] if head else newest) - count:
        old = cached.get(epoch)
        last = checked.get(str(epoch))
        recent = type(last) is int and 0 <= now - last < REFRESH_SECONDS
        # A history projection lacks the latest record's full provenance links and credits.
        same_facility_scope = (mapping and saved and head and head["epoch"] == saved["epoch"]
                               and state.get("map") == map_digest)
        cached_scope = not mapping or same_facility_scope
        reused = automatic and old and (head or old is saved) and (
            cached_scope and (recent or epoch not in available) or fetched >= count)
        if reused:
            row = dict(old)
            if not cached_scope:
                checked.pop(str(epoch), None)
        elif (available is not None and epoch not in available) or fetched >= count:
            if old:
                raise Unavailable("could not requalify a previous epoch within this import")
            row = None
        else:
            fetched += 1
            try:
                row = fetch_epoch(args, epoch, mapping, sites)
                if not offline:
                    checked[str(epoch)] = now
            except (Unavailable, HTTPError) as exc:
                if ((not automatic and epoch == newest) or old
                        or isinstance(exc, HTTPError) and exc.code != 404):
                    raise
                row = None
        if head is None:
            if row is not None:
                head = row
                head.pop("history", None)
        elif row is None:
            history.append({"epoch": epoch, "available": False})
        else:
            point = {k: row[k] for k in HISTORY_FIELDS}
            for field in ("fastCertificateBounds", "epochEndTime"):
                if field in row:
                    point[field] = row[field]
            # Historical facilities describe the same physical site as the head or are suppressed.
            if mapping and (not sites.get(head["epoch"])
                            or (not reused or not same_facility_scope) and sites.get(epoch) != sites[head["epoch"]]):
                withdraw_facility(point)
            point["available"] = True
            history.append(point)
        epoch -= 1
    if head is None:
        raise Unavailable("no comparable recent completed epoch available; select older history with --epoch")
    if count > 1:
        head["history"] = history[::-1]
    if automatic and saved and head["epoch"] < saved["epoch"]:
        raise Unavailable("newest usable epoch predates the cached snapshot")
    current = {str(r["epoch"]) for r in [head] + history if r.get("available", True)}
    metadata = {"checked": {k: v for k, v in checked.items() if k in current and not offline}, "map": map_digest}
    publish(args.output, head, fingerprint, metadata)
    print("Retained completed epoch" if head == saved else "Published completed epoch", head["epoch"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vote-account", required=True, help="public vote account, in base58")
    parser.add_argument("--output", required=True, type=Path, help="path under an existing operator-owned directory")
    parser.add_argument("--epoch", type=int, help="refresh a specific completed epoch (default: most recent completed publication)")
    parser.add_argument("--history-epochs", type=int, choices=range(1, 6),
                        help="total epoch window, from 1 to 5 (default: 5 for latest, 1 with --epoch)")
    parser.add_argument("--trillium-file", type=Path, help="offline Trillium /validator_rewards/E response")
    parser.add_argument("--vortex-file", type=Path, help="offline Vortex participation leaderboard response")
    parser.add_argument("--epoch-facts-file", type=Path, help="offline Vortex /epoch?epoch=E response for dated geography")
    parser.add_argument("--facility-map", type=Path, default=os.getenv("VOTING_FACILITY_MAP") or None,
                        help="private operator-verified epoch map (default: VOTING_FACILITY_MAP)")
    try:
        run(parser.parse_args())
    except (OSError, ValueError, TypeError, AttributeError, OverflowError) as exc:
        parser.exit(1, f"Voting import failed: {exc}\n")


if __name__ == "__main__":
    main()
