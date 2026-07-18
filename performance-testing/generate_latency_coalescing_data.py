#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

"""Generate deterministic Parquet fixtures with physical inter-column gaps."""

import argparse
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


DEFAULT_OUTPUT_DIR = Path(
    "performance-testing/test-data-setup/target/benchmark-data"
)


@dataclass(frozen=True)
class FixtureSpec:
    filename: str
    filler_bytes: int
    min_gap: int
    max_gap: int


FIXTURE_SPECS = (
    FixtureSpec("coalescing_gap_32k.parquet", 32 * 1024, 24 * 1024, 48 * 1024),
    FixtureSpec(
        "coalescing_gap_128k.parquet", 128 * 1024, 96 * 1024, 160 * 1024
    ),
    FixtureSpec(
        "coalescing_gap_2m.parquet",
        2 * 1024 * 1024,
        int(1.75 * 1024 * 1024),
        int(2.25 * 1024 * 1024),
    ),
)

_PROJECTED_COLUMN_INDEXES = (0, 2, 4)


def generate_fixture(path, filler_bytes):
    """Write one deterministic row group with filler between projected columns."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "p0": pa.array([11], type=pa.int64()),
            "f0": pa.array(
                [bytes([0xA5]) * filler_bytes], type=pa.binary(filler_bytes)
            ),
            "p1": pa.array([22], type=pa.int64()),
            "f1": pa.array(
                [bytes([0x5A]) * filler_bytes], type=pa.binary(filler_bytes)
            ),
            "p2": pa.array([33], type=pa.int64()),
        }
    )
    pq.write_table(
        table,
        path,
        compression="NONE",
        use_dictionary=False,
        data_page_version="1.0",
        write_page_index=False,
        row_group_size=1,
    )


def _projected_chunks(path):
    row_group = pq.ParquetFile(path).metadata.row_group(0)
    chunks = []
    for column_index in _PROJECTED_COLUMN_INDEXES:
        column = row_group.column(column_index)
        offsets = [column.data_page_offset]
        if column.dictionary_page_offset is not None:
            offsets.append(column.dictionary_page_offset)
        start_offset = min(offset for offset in offsets if offset >= 0)
        chunks.append((start_offset, column.total_compressed_size))
    return chunks


def measure_gaps(path):
    """Return physical gaps between the three projected column chunks."""
    path = Path(path)
    chunks = _projected_chunks(path)
    gaps = [
        chunks[index + 1][0] - (chunks[index][0] + chunks[index][1])
        for index in range(2)
    ]
    if any(gap <= 0 for gap in gaps):
        raise RuntimeError(
            f"{path.name}: non-positive physical gap; "
            f"measured offsets={chunks}, gaps={gaps}"
        )
    return gaps


def _validate_gaps(path, spec, gaps):
    if not all(spec.min_gap <= gap <= spec.max_gap for gap in gaps):
        raise RuntimeError(
            f"{Path(path).name}: physical gap outside accepted interval "
            f"[{spec.min_gap}, {spec.max_gap}]; "
            f"measured offsets={_projected_chunks(path)}, gaps={gaps}"
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_dir", nargs="?", type=Path, default=DEFAULT_OUTPUT_DIR)
    args = parser.parse_args(argv)

    for spec in FIXTURE_SPECS:
        path = args.output_dir / spec.filename
        generate_fixture(path, spec.filler_bytes)
        gaps = measure_gaps(path)
        _validate_gaps(path, spec, gaps)
        print(f"{spec.filename}: accepted physical gaps {gaps}")


if __name__ == "__main__":
    main()
