#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

import importlib.util
import tempfile
import unittest
from pathlib import Path

import pyarrow.parquet as pq


GENERATOR_PATH = Path(__file__).with_name("generate_latency_coalescing_data.py")
MODULE_SPEC = importlib.util.spec_from_file_location(
    "generate_latency_coalescing_data", GENERATOR_PATH
)
generator = importlib.util.module_from_spec(MODULE_SPEC)
MODULE_SPEC.loader.exec_module(generator)


class GenerateLatencyCoalescingDataTest(unittest.TestCase):
    def test_generated_fixtures_have_expected_gaps_and_projected_values(self):
        with tempfile.TemporaryDirectory() as output_dir:
            for spec in generator.FIXTURE_SPECS:
                with self.subTest(filename=spec.filename):
                    path = Path(output_dir) / spec.filename
                    generator.generate_fixture(path, spec.filler_bytes)

                    gaps = generator.measure_gaps(path)
                    self.assertEqual(2, len(gaps))
                    self.assertTrue(
                        all(spec.min_gap <= gap <= spec.max_gap for gap in gaps)
                    )
                    table = pq.read_table(path, columns=["p0", "p1", "p2"])
                    self.assertEqual(
                        {"p0": [11], "p1": [22], "p2": [33]}, table.to_pydict()
                    )


if __name__ == "__main__":
    unittest.main()
