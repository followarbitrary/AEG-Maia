import csv
from collections import Counter
from itertools import pairwise, permutations
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


class OrderTests(unittest.TestCase):
    def orders(self, rounds, *options):
        # Exercise the CLI without measuring or pinning real workers.
        with TemporaryDirectory() as folder:
            root = Path(folder)
            output = root / "out.csv"
            cmd = [Path(__file__).with_name("run.py"), output, root, root,
                   "--only", "micro", "--workers", "1", "--rounds", str(rounds)]
            for option in options:
                cmd.extend([option, root])
            with patch.object(sys, "argv", list(map(str, cmd))), patch("builtins.print"), \
                    patch("subprocess.Popen") as spawn:
                process = spawn.return_value.__enter__.return_value
                process.communicate.return_value = (b"1 1000 1 1 1 1 1 1", None)
                process.returncode = 0
                runpy.run_path(str(cmd[0]))
            orders = [[] for _ in range(rounds)]
            with output.open() as stream:
                for row in csv.DictReader(stream):
                    if row["keys"] == "hot" and row["locks"] == "1":
                        orders[int(row["round"]) - 1].append(row["version"])
            return list(map(tuple, orders))

    def test_four_builds_balance_positions_and_preceding_versions(self):
        orders = self.orders(4, "--reference", "--variant")
        versions = ("before", "reference", "after", "variant")
        for position in zip(*orders, strict=True):
            self.assertCountEqual(position, versions)
        pairs = Counter(pair for order in orders for pair in pairwise(order))
        self.assertEqual(pairs, Counter(permutations(versions, 2)))

    def test_previous_orders(self):
        self.assertEqual(self.orders(2), [("before", "after"), ("after", "before")])
        self.assertCountEqual(self.orders(6, "--reference"),
                              permutations(("before", "reference", "after")))
