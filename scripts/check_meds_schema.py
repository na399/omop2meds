"""Validate a MEDS dataset (and optionally a label directory) against the installed `meds` package.

Usage: python scripts/check_meds_schema.py MEDS_ROOT [LABEL_DIR]

Every data shard, metadata/codes.parquet, metadata/subject_splits.parquet and metadata/dataset.json is
validated with the `meds` schemas (`pip install -r scripts/medstab-requirements.txt`); label shards, if
given, with `meds.LabelSchema`. Used by crates/omop2meds-cli/tests/medstab.rs.
"""

import json
import sys
from importlib.metadata import version
from pathlib import Path

import meds
import pyarrow.parquet as pq


def main(root: Path, label_dir: Path | None) -> None:
    meds_version = version("meds")
    metadata = json.loads((root / meds.dataset_metadata_filepath).read_text())
    meds.DatasetMetadataSchema.validate(metadata)
    stamped = metadata.get("meds_version", "")
    if stamped.split(".")[:2] != meds_version.split(".")[:2]:
        raise ValueError(f"dataset.json meds_version {stamped!r} does not match meds {meds_version}")

    meds.CodeMetadataSchema.validate(pq.read_table(root / meds.code_metadata_filepath))
    splits = pq.read_table(root / meds.subject_splits_filepath)
    meds.SubjectSplitSchema.validate(splits)
    allowed = {meds.train_split, meds.tuning_split, meds.held_out_split}
    unknown = set(splits.column("split").to_pylist()) - allowed
    if unknown:
        raise ValueError(f"unknown splits {sorted(unknown)}")

    shards = sorted((root / meds.data_subdirectory).rglob("*.parquet"))
    if not shards:
        raise ValueError(f"no data shards under {root / meds.data_subdirectory}")
    for shard in shards:
        meds.DataSchema.validate(pq.read_table(shard))

    labels = sorted(label_dir.rglob("*.parquet")) if label_dir else []
    for label in labels:
        meds.LabelSchema.validate(pq.read_table(label))
    print(f"meds {meds_version}: {len(shards)} data shards, metadata and {len(labels)} label shards valid")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]) if len(sys.argv) > 2 else None)
