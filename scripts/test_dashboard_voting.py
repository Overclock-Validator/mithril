"""Run with python3 -B test_dashboard_voting.py; optional real archive checks follow in the runbook."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase, main, mock
from urllib.error import HTTPError

spec = spec_from_file_location("dashboard_voting", Path(__file__).with_name("dashboard-voting.py"))
app = module_from_spec(spec)
spec.loader.exec_module(app)


def key(n):
    return "1" * 31 + app.BASE58[n]


class CompletedEpoch(TestCase):
    def setUp(self):
        self.t, self.rows = [], []
        for i in range(1, 8):
            self.t.append(dict(vote_account_pubkey=key(i), identity_pubkey=key(i + 10), epoch=1100,
                               votor_notar_latency_ms=i - 1, votor_reporters=10, votor_delivery_breadth=0.76,
                               votor_vote_coverage=99.99, country="United States", city="New York", metro="New York", region="New York"))
            self.rows.append(dict(voteAddress=key(i), nodeAddress=key(i + 10), admitted=True,
                                  datacenter="100-US-New York", country="United States"))
        self.v = dict(epoch=1100, complete=True, consensus="alpenglow", admitted=7, records=self.rows,
                      geography=dict(source="epoch", edition="2026-11"))
        self.facts = dict(epoch=1100, complete=True, consensus="alpenglow", startTime=1795921599)

    def view(self, **kwargs):
        return app.compare(1100, key(1), self.t, self.v, self.facts, **kwargs)

    def test_subject_and_peer_coverage(self):
        self.t[1]["votor_reporters"] = 0
        self.t[2]["identity_pubkey"] = key(45)
        self.t[3]["votor_notar_latency_ms"] = float("nan")
        self.t[4]["votor_notar_latency_ms"] = True
        sample = self.view()
        self.assertEqual(sample["subject"], dict(status="measured", arrivalMs=0, reporters=10,
                                                coveragePct=99.99, breadthPct=0.76))
        self.assertEqual(sample["cohorts"]["network"], dict(label="Network", eligible=6, measured=2,
                                                            medianMs=5.5, q1Ms=5.25, q3Ms=5.75,
                                                            breadthMeasured=2, medianBreadthPct=0.76))
        self.t[0]["identity_pubkey"] = key(47)
        self.assertEqual(self.view()["subject"]["status"], "identity_unverified")
        del self.t[0]
        self.assertEqual(self.view()["subject"]["status"], "no_timing")
        self.rows[0]["admitted"] = False
        self.v["admitted"] -= 1
        self.assertEqual(self.view()["subject"]["status"], "not_admitted")

    def test_bounds_witnesses_and_bad_rows(self):
        shared = dict(finalizedCerts=10, eligibleSlots=12, lastIngestedSlot=41,
                      missingFooters=1, complete=True)
        # Different validators establish the fast and slow bounds. Neither signed everything.
        rows = [dict(shared, voteAddress=key, admitted=True, fastFinalizedSlots=fast, finalizedSlots=signed)
                for key, fast, signed in [('a', 7, 8), ('b', 2, 5), ('c', 0, 0)]]
        roster = dict(shared, epoch=3, consensus='alpenglow', admitted=3, records=rows)
        self.assertEqual(app.fast_range(roster, 3), (7, 7))
        self.assertIsNone(app.fast_range(roster, 4))
        for field, value in [('complete', False), ('consensus', 'tower'), ('admitted', 2)]:
            with self.subTest(field=field, value=value):
                self.assertIsNone(app.fast_range(dict(roster, **{field: value})))
        # One fewer slow membership leaves the interval open. One more makes it inconsistent.
        self.assertEqual(app.fast_range(dict(roster, records=[rows[0], dict(rows[1], finalizedSlots=4), rows[2]])), (7, 8))
        for field, value in [('finalizedSlots', 6), ('fastFinalizedSlots', 6),
                             ('fastFinalizedSlots', True), ('fastFinalizedSlots', None), ('voteAddress', 'a'),
                             ('lastIngestedSlot', 40), ('finalizedCerts', 11), ('complete', False)]:
            with self.subTest(field=field, value=value):
                changed = [rows[0], dict(rows[1], **{field: value}), rows[2]]
                self.assertIsNone(app.fast_range(dict(roster, records=changed)))
        slow_only = dict(roster, admitted=1, records=[dict(rows[0], fastFinalizedSlots=0, finalizedSlots=10)])
        self.assertIsNone(app.fast_range(slow_only))
        self.assertIsNone(app.fast_rate(dict(rows[2], admitted=False), 7))
        self.assertEqual(app.fast_rate(rows[2], 7), 0)

    def test_fast_certificates_survive_unknown_epoch_timing(self):
        counts = dict(eligibleSlots=20, lastIngestedSlot=475631999, missingFooters=0, finalizedCerts=10)
        self.v.update(counts)
        for row in self.rows:
            row.update(counts, complete=True, finalizedSlots=10, fastFinalizedSlots=8)
        self.rows[0].update(fastFinalizedSlots=0, finalizedSlots=1)
        self.t[0]["votor_reporters"] = None
        snapshot = self.view()
        self.assertEqual(snapshot["subject"]["status"], "no_timing")
        self.assertEqual(snapshot["fastCertificates"]["missingFooters"], 0)
        self.assertEqual(snapshot["fastCertificates"]["opportunities"], 8)
        self.assertEqual(snapshot["fastCertificates"]["subjectMembers"], 0)
        self.assertEqual(snapshot["fastCertificates"]["subjectPct"], 0)
        self.assertEqual(snapshot["fastCertificates"]["cohorts"]["network"]["measured"], 6)
        for t, v in zip(self.t, self.rows):
            t["votor_notar_latency_ms"] = None
            v["missingFooters"] = 3
        self.v["missingFooters"] = 3
        snapshot = self.view()
        self.assertIsNone(snapshot["cohorts"]["network"]["medianMs"])
        self.assertEqual(snapshot["cohorts"]["network"]["measured"], 0)
        self.assertEqual(snapshot["fastCertificates"]["missingFooters"], 3)
        self.assertEqual(snapshot["fastCertificates"]["cohorts"]["network"]["measured"], 6)
        for i, row in enumerate(self.rows[1:]):
            row.update(fastFinalizedSlots=7 if i < 3 else 8, finalizedSlots=8 if i < 3 else 9)
        snapshot = self.view()
        self.assertIsNone(snapshot["fastCertificates"])
        bounded = snapshot["fastCertificateBounds"]
        self.assertEqual((bounded["minOpportunities"], bounded["maxOpportunities"],
                          bounded["subjectMembers"], bounded["missingFooters"]), (8, 9, 0, 3))
        self.assertEqual(bounded["cohorts"]["network"], dict(label="Network", measured=6, eligible=6,
                                                            medianMembers=7.5))
        self.rows[1]["finalizedCerts"] = 9
        with self.assertRaises(app.Unavailable):
            self.view()

    def test_reject_mismatched_or_ambiguous_inputs(self):
        self.assertNotIn("epochEndTime", self.view())
        self.facts["endTime"] = self.facts["startTime"] - 1
        self.assertNotIn("epochEndTime", self.view())
        self.facts["endTime"] += 50
        self.assertEqual(self.view()["epochEndTime"], self.facts["endTime"])
        for bad in [dict(self.v, epoch=1080), dict(self.v, complete=False), dict(self.v, admitted=99),
                    dict(self.v, records=self.rows + self.rows[:1])]:
            with self.assertRaises(ValueError):
                app.compare(1100, key(1), self.t, bad, self.facts)
        self.t[0]["epoch"] = 1080
        with self.assertRaises(ValueError):
            self.view()
        self.t[0]["epoch"] = 1100
        self.t.append(self.t[0])
        with self.assertRaises(ValueError):
            self.view()

    def test_location_custody_and_small_cohorts(self):
        self.assertEqual(self.view()["cohorts"]["city"]["eligible"], 6)
        self.v["geography"]["edition"] = "2026-10"
        self.assertIsNone(self.view()["cohorts"]["city"])
        self.v["geography"].update(edition="2026-11", source="current")
        self.assertIsNone(self.view()["cohorts"]["city"])
        self.v["geography"]["source"] = "epoch"
        self.rows[0]["datacenter"] = "100-US-Yonkers"
        self.assertIsNone(self.view()["cohorts"]["city"])
        mapping = dict(version=1, cluster="mainnet-beta", epoch=1100, records=[
            dict(voteAccount=key(i), nodeIdentity=key(10 + i), facilityId="private-building", attestedBy="operator",
                 source="https://example.org/private-evidence") for i in range(1, 7)])
        for row in self.t:
            row.pop("city")
        self.v["geography"]["source"] = "current"
        snapshot = self.view(mapping=mapping)
        self.assertIsNone(snapshot["cohorts"]["city"])
        self.assertEqual(snapshot["cohorts"]["facility"]["measured"], 5)
        self.assertEqual(snapshot["cohorts"]["facility"]["medianBreadthPct"], 0.76)
        self.t[1]["votor_delivery_breadth"] = None
        sparse = self.view(mapping=mapping)["cohorts"]["facility"]
        self.assertEqual((sparse["measured"], sparse["breadthMeasured"], sparse["medianBreadthPct"]), (5, 4, None))
        for private in ("private-building", "private-evidence", "100-US", key(2), key(12)):
            self.assertNotIn(private, json.dumps(snapshot))
        mapping["records"].pop()
        self.assertIsNone(self.view(mapping=mapping)["cohorts"]["facility"])
        mapping["epoch"] = 1101
        self.assertIsNone(self.view(mapping=mapping)["cohorts"]["facility"])

    def test_metro_subsets_and_reported_region(self):
        self.t[1].update(city="Newark", region="New Jersey")
        self.rows[1]["datacenter"] = "101-US-Newark"
        self.t[2].update(country="Germany", region="Hesse", city="Rödelheim", metro="Frankfurt")
        self.rows[2].update(country="Germany", datacenter="114-DE-Frankfurt am Main")
        self.t[3].update(country="Germany", region="Hesse", city="Rödelheim", metro="Tokyo")
        self.rows[3].update(country="Germany", datacenter="114-DE-Frankfurt am Main")
        self.t[4]["votor_delivery_breadth"] = None
        geo = self.view()["cohorts"]
        self.assertEqual((geo["region"]["scopeKey"], geo["region"]["measured"]), ("metro:US:New York", 4))
        self.assertEqual(geo["region"]["breadthMeasured"], 3)
        self.assertEqual(geo["referenceRegion"]["eligible"], 1)
        self.t[0].update(country="Germany", region="Hesse", city="Frankfurt", metro="Frankfurt")
        self.rows[0].update(country="Germany", datacenter="114-DE-Frankfurt am Main")
        self.assertIsNone(self.view()["cohorts"]["referenceRegion"])
        self.t[0].update(city="Darmstadt", metro=None)
        self.rows[0]["datacenter"] = "114-DE-Darmstadt"
        self.assertEqual(self.view()["cohorts"]["city"]["scopeKey"], "city:DE:Darmstadt:Hesse")
        self.assertEqual(self.view()["cohorts"]["region"]["scopeKey"], "region:DE:Hesse")
        self.assertEqual(self.view()["cohorts"]["region"]["measured"], 2)
        self.t[1].update(country="Germany", region="Hesse", city="Weiterstadt", metro="Darmstadt")
        self.rows[1].update(country="Germany", datacenter="101-DE-Darmstadt")
        self.assertEqual(self.view()["cohorts"]["city"]["eligible"], 0)

    def test_history_cache_gaps_and_facility_relocation(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "voting-performance.json"
            args = SimpleNamespace(vote_account=key(1), output=output, epoch=None, facility_map=None, history_epochs=5,
                                   trillium_file=None, vortex_file=None, epoch_facts_file=None)
            missing, advertised = {1098}, 1100
            def source(url):
                if isinstance(url, Path):
                    body = url.read_bytes()
                    return json.loads(body), app.hashlib.sha256(body).hexdigest()
                if url.endswith("/epoch_data/"):
                    return [{"epoch": e} for e in range(1096, advertised + 1)], "0" * 64
                epoch = int(url.split("=")[-1] if "=" in url else url.rsplit("/", 1)[-1])
                if epoch in missing:
                    raise HTTPError(url, 404, "not published", {}, None)
                if "trillium" in url:
                    result = [dict(r, epoch=epoch) for r in self.t]
                elif "leaderboard" in url:
                    counts = dict(eligibleSlots=12, lastIngestedSlot=41, missingFooters=0, finalizedCerts=10)
                    result = dict(self.v, epoch=epoch, **counts, records=[
                        dict(r, **counts, complete=True, fastFinalizedSlots=8, finalizedSlots=9 if epoch == 1097 else 10)
                        for r in self.rows])
                else:
                    result = dict(self.facts, epoch=epoch)
                return result, "a" * 64

            with mock.patch.object(app, "read_data", side_effect=source) as reads:
                app.run(args)
                cold = json.loads(output.read_bytes())
                self.assertEqual(len(reads.call_args_list), 14)
                self.assertEqual([p["epoch"] for p in cold["history"]], [1096, 1097, 1098, 1099])
                self.assertEqual(cold["history"][2], {"available": False, "epoch": 1098})
                self.assertTrue(all(p["voteAccount"] == key(1) for p in cold["history"] if p["available"]))
                missing.clear()
                reads.reset_mock()
                app.run(args)
                self.assertEqual(len(reads.call_args_list), 4)
                reads.reset_mock()
                app.run(args)
                self.assertEqual(len(reads.call_args_list), 1)
                complete = output.read_bytes()
                # The provider index advances before the two archives are jointly available.
                advertised = 1101
                missing.add(1101)
                reads.reset_mock()
                app.run(args)
                self.assertEqual(output.read_bytes(), complete)
                self.assertEqual(len(reads.call_args_list), 2)
                # Source corrections age per epoch even when a later unready head costs a request.
                self.t[0]["votor_notar_latency_ms"] = 31
                clock = int(app.time.time()) + app.REFRESH_SECONDS + 5
                with mock.patch.object(app.time, "time", return_value=clock):
                    app.run(args)
                    app.run(args)
                    updated = json.loads(output.read_bytes())
                    self.assertEqual(updated["subject"]["arrivalMs"], 31)
                    self.assertTrue(all(r["subject"]["arrivalMs"] == 31 for r in updated["history"]))
                advertised = 1100
                valid = json.loads(complete)
                foreign = deepcopy(valid)
                foreign["history"][0]["voteAccount"] = key(2)
                del foreign["cacheDigest"]
                foreign["cacheDigest"] = app.cache_digest(foreign)
                output.write_text(json.dumps(foreign))
                self.assertIsNone(app.read_cache(output, key(1))[0])
                args.facility_map = Path(tmp) / "private-facility.json"
                records = [dict(voteAccount=key(i), nodeIdentity=key(10+i), facilityId="site-a",
                                attestedBy="operator", source="https://example.org/attested") for i in range(1, 8)]
                args.facility_map.write_text(json.dumps(dict(version=1, cluster="mainnet-beta", epochs=[
                    {"epoch": e, "records": [dict(r, facilityId="site-b" if e == 1098 else "site-a") for r in records]}
                    for e in range(1096, 1101)])))
                app.run(args)
                final = json.loads(output.read_bytes())
                self.assertIsNone(final["history"][2]["cohorts"]["facility"])
                self.assertEqual(final["history"][1]["cohorts"]["facility"]["measured"], 6)
                self.assertNotIn(b"site-a", output.read_bytes())
                self.assertLessEqual(len(output.read_bytes()), 16384)
                self.assertEqual(app.state_path(output).stat().st_mode & 0o777, 0o600)
                # An older importer may have published a sparse breadth for a retained epoch.
                saved, fingerprint, _ = app.read_cache(output)
                state = app.read_state(output, fingerprint)
                facility = saved["history"][1]["cohorts"]["facility"]
                facility.update(breadthMeasured=1, medianBreadthPct=0.76)
                app.publish(output, saved, fingerprint, state)
                with mock.patch.object(app, "fetch_epoch", side_effect=OSError("archive unavailable")):
                    with self.assertRaises(OSError):
                        app.run(args)
                qualified = json.loads(output.read_bytes())
                self.assertIsNone(qualified["history"][1]["cohorts"]["facility"]["medianBreadthPct"])
                self.assertEqual(qualified["cohorts"]["facility"], final["cohorts"]["facility"])
                advertised = 1101
                app.run(args)
                retained = json.loads(output.read_bytes())
                self.assertEqual(retained, qualified)
                self.assertIsNotNone(retained["history"][1]["fastCertificateBounds"]["cohorts"]["facility"])
                self.assertIsNotNone(retained["fastCertificates"]["cohorts"]["facility"])
                with mock.patch.object(app, "read_data", side_effect=OSError("unavailable")):
                    with self.assertRaises(OSError):
                        app.run(args)
                    self.assertTrue(all(p["cohorts"]["facility"] is None
                                        for p in json.loads(output.read_bytes())["history"]))
                app.run(args)
                # Removing an otherwise readable map revokes every epoch before the index responds.
                args.facility_map = None
                with mock.patch.object(app, "read_data", side_effect=OSError("index down")):
                    with self.assertRaises(OSError):
                        app.run(args)
                    saved = json.loads(output.read_bytes())
                    self.assertTrue(all(p["cohorts"]["facility"] is None for p in [saved] + saved["history"]))
                    for row in [saved] + saved["history"]:
                        metric = row["fastCertificates"] or row["fastCertificateBounds"]
                        self.assertIsNone(metric["cohorts"]["facility"])
                    self.assertEqual(saved["subject"], final["subject"])
                    args.vote_account = key(2)
                    with self.assertRaises(OSError):
                        app.run(args)
                    self.assertFalse(output.exists())

    def test_auto_falls_back_and_keeps_last_complete_file(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "voting-performance.json"
            args = SimpleNamespace(vote_account=key(1), output=output, epoch=None, facility_map=None, history_epochs=None,
                                   trillium_file=None, vortex_file=None, epoch_facts_file=None)
            def source(url):
                if url.endswith("/epoch_data/"):
                    return [{"epoch": 1101}, {"epoch": 1100}], "0"
                if "1101" in url:
                    raise HTTPError(url, 404, "not published", {}, None)
                result = self.t if "trillium" in url else self.v if "leaderboard" in url else self.facts
                return result, "a" * 64

            with mock.patch.object(app, "read_data", side_effect=source) as reads:
                with mock.patch.object(app, "GEO_METHOD", "previous-city-method"):
                    app.run(args)
                reads.reset_mock()
                app.run(args)
                self.assertEqual(len(reads.call_args_list), 5)
                original = output.read_bytes()
                self.assertEqual(json.loads(original)["geoMethod"], app.GEO_METHOD)
                self.assertEqual(output.stat().st_mode & 0o777, 0o644)
                self.assertEqual(json.loads(original)["epoch"], 1100)
                reads.reset_mock()
                app.run(args)
                self.assertEqual(len(reads.call_args_list), 2)
            with mock.patch.object(app, "read_data", side_effect=OSError("provider unavailable")):
                with self.assertRaises(OSError):
                    app.run(args)
            self.assertEqual(output.read_bytes(), original)
            with self.assertRaises(OSError):
                app.publish(output, dict(json.loads(original), epoch=1099), previous=None)
            self.assertEqual(output.read_bytes(), original)
            damaged = json.loads(original)
            damaged["cacheDigest"] = "f" * 64
            output.write_text(json.dumps(damaged))
            args.vote_account = key(2)
            with mock.patch.object(app, "read_data", side_effect=OSError("index down")):
                with self.assertRaises(OSError):
                    app.run(args)
            self.assertFalse(output.exists())
            unrelated = b'{"subject":"operator file"}'
            output.write_bytes(unrelated)
            with mock.patch.object(app, "read_data") as network:
                with self.assertRaisesRegex(ValueError, "dedicated output path"):
                    app.run(args)
                network.assert_not_called()
            self.assertEqual(output.read_bytes(), unrelated)


if __name__ == "__main__":
    main()
