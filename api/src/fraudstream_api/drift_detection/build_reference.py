"""Build the drift reference for one model version from the rows it was trained on."""

import argparse
from pathlib import Path

from fraudstream_api.drift_detection.reference import build_reference
from fraudstream_api.drift_detection.snapshot import prepared_rows


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--snapshot", required=True, help="the Iceberg snapshot the model trained on")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True, help="the pipeline's train_end: training rows stop here")
    parser.add_argument("--model-name", default="fraud-detection")
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--out", help="write the PSI reference JSON")
    parser.add_argument("--alibi-out", help="write a sampled training reference as an NPZ file")
    parser.add_argument("--trino-host", default="localhost")
    parser.add_argument("--trino-port", type=int, default=18082)
    arguments = parser.parse_args()
    if not arguments.out and not arguments.alibi_out:
        parser.error("provide --out or --alibi-out")

    frame, names = prepared_rows(
        arguments.snapshot, arguments.start, arguments.end,
        host=arguments.trino_host, port=arguments.trino_port,
    )
    if arguments.out:
        reference = build_reference(
            {name: frame[name].to_numpy() for name in names},
            model_name=arguments.model_name,
            model_version=arguments.model_version,
            data_snapshot_id=arguments.snapshot,
        )
        Path(arguments.out).write_text(reference.to_json() + "\n")
        print(f"{reference.rows:,} rows, {len(reference.features)} features -> {arguments.out}")
    if arguments.alibi_out:
        import numpy as np

        if len(frame) < 2:
            parser.error("the reference must contain at least two training rows")
        sample = frame[names].sample(n=min(2000, len(frame)), random_state=42)
        with Path(arguments.alibi_out).open("wb") as output:
            np.savez_compressed(
                output, values=sample.to_numpy(dtype=np.float32), features=np.asarray(names),
                model_version=arguments.model_version, snapshot=arguments.snapshot,
            )
        print(f"{len(sample):,} rows, {len(names)} features -> {arguments.alibi_out}")


if __name__ == "__main__":
    main()
