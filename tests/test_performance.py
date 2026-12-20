import json
import unittest

from performance import compare, validate, NETWORK, SENSOR


class PerformanceTests(unittest.TestCase):
    def test_slowdown(self):
        self.assertEqual(compare([100, 103, 99], [130, 131, 135])[-1], "regression")
        self.assertEqual(compare([100]*3, [100]*3)[-1], "no warning")
        self.assertEqual(compare([100]*3, [101, 190, 135])[-1], "inconclusive")
        self.assertEqual(compare([99, 101, 100], [101, 122, 128])[-1], "inconclusive")

    def test_report(self):
        times = dict.fromkeys(["p50", "p95", "p99", "p99.9", "max"], 100)
        rows = [json.dumps(dict(via=route, samples=5, function="inc", round_trip_ns=times,
                                worker_elapsed_ns=times, execution_ns=times)) for route in NETWORK]
        validate("\n".join(rows), NETWORK, 5)
        for text in [rows[0], "\n".join(rows[::-1]), "\n".join(rows).replace("100", "NaN")]:
            with self.assertRaises(ValueError):
                validate(text, NETWORK, 5)
        with self.assertRaises(ValueError):
            validate("\n".join(rows), NETWORK, 5, 90)

    def test_sensor_requires_every_checked_variant_and_real_timings(self):
        times = dict.fromkeys(["p50", "p95", "p99", "p99.9", "max"], 150)
        rows = []
        for route in SENSOR:
            via, encoding, case = route.split("/")
            row = dict(function="summary", samples=5, via=via, case=case, encoding=encoding,
                       output_checked=True, input_bytes=10, output_bytes=8, round_trip_ns=times,
                       abi="wit" if encoding == "json" else "raw")
            if encoding == "json":
                row.update(execution_ns=times, worker_elapsed_ns=times)
            rows.append(row)

        def verify(items):
            return validate("\n".join(map(json.dumps, items)), SENSOR, 5)

        self.assertEqual(list(verify(rows)), list(SENSOR))
        for bad in (dict(output_checked=False), dict(execution_ns=times), dict(case="ok")):
            with self.assertRaises(ValueError):
                verify(rows[:-1] + [dict(rows[-1], **bad)])
