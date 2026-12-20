import os
import unittest
from unittest.mock import call, patch

from isolation_cost import pinned, placement_groups, writer_delta


class IsolationTests(unittest.TestCase):
    def test_move_only_job_worker(self):
        allowed = {0, 2, 4, 5, 6, 8, 11, 12, 14, 17, 18}
        separate = placement_groups(allowed, "split")
        shared = placement_groups(allowed, "shared")
        self.assertEqual(shared["job_worker"], shared["worker"])
        self.assertEqual(separate, dict(shared, job_worker=[4, 5]))
        self.assertEqual(len(set().union(*separate.values())), 10)
        self.assertEqual(placement_groups([], "system"), {})
        with self.assertRaises(ValueError):
            placement_groups(range(4), "shared")

    def test_restore_placement_after_failure(self):
        with patch.object(os, "sched_getaffinity", create=True, side_effect=[{1, 2}, {1}]), \
                patch.object(os, "sched_setaffinity", create=True) as change:
            with self.assertRaisesRegex(RuntimeError, "worker"):
                pinned([1], self.fail_launch)
            self.assertEqual(change.call_args_list, [call(0, [1]), call(0, {1, 2})])

    @staticmethod
    def fail_launch():
        raise RuntimeError("worker")

    def test_writer_counters_exclude_prefill(self):
        def sample(n):
            op = {"queue_depth": 0}
            for stage in ("wait_ns", "work_ns"):
                op.update({stage + "_count": n, stage + "_le_1000000": n - 2, stage + "_le_5000000": n - 1})
            return {"writer": {"admission": op, "completion": op.copy()}}

        initial, final = sample(1025), sample(1028)
        self.assertEqual(writer_delta(initial, final)["admission"]["work_ns_count"], 3)
        final["writer"]["completion"]["wait_ns_le_5000000"] += 1
        with self.assertRaises(AssertionError):
            writer_delta(initial, final)
