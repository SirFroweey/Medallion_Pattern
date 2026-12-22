"""Keep each lakehouse dbt layer's quality board in S3, rendered to HTML with the local dbt Charts CLI.

The dbt DAGs call ``publish_board`` after every build. ``python -m pipeline.charts --tenant <tenant>``
(or ``make charts TENANT=<tenant>``) downloads the latest boards; it needs only boto3 and AWS credentials.
"""

import argparse
import json
import os
import subprocess
from contextlib import closing
from hashlib import sha256
from pathlib import Path

from pipeline.lake_store import LakeStore, charts_prefix

ROOT = Path(__file__).resolve().parents[1]
RENDER_TIMEOUT_SECONDS = 120


def s3_client():
    import boto3

    return closing(boto3.client("s3"))


def board_key(tenant_id, object_id, layer):
    return f"{charts_prefix(tenant_id)}{object_id}_{layer}.html"


def render_board(target_dir):
    output = target_dir / "quality.html"
    subprocess.run(
        [
            os.environ.get("DCT_EXECUTABLE", "dct"),
            "render",
            str(target_dir / "quality.yml"),
            "--project-dir",
            str(target_dir),
            "--cache",
            str(target_dir / "charts.duckdb"),
            "--format",
            "html",
            "--output",
            str(output),
        ],
        check=True,
        timeout=RENDER_TIMEOUT_SECONDS,
    )
    return output.read_bytes()


def publish_board(config, item, layer, target_dir):
    """Replace the layer's board in S3. A chart problem is logged and never fails or masks the dbt build."""
    if not (target_dir / "quality.yml").is_file():
        print("No dbt results to chart.")
        return None
    key = board_key(config.tenant_id, item.object_id, layer)
    try:
        body = render_board(target_dir)
        with s3_client() as client:
            LakeStore(client, config.aws.bucket).put(
                key,
                body,
                "text/html; charset=utf-8",
                digest=sha256(body).hexdigest(),
                immutable=False,
            )
    except Exception as error:
        print(f"Quality board was not published: {error!r}")
        return None
    print(f"Quality board: s3://{config.aws.bucket}/{key}")
    return key


def download_boards(tenant_id, bucket, output):
    """Copy the tenant's latest boards to ``output`` and return their paths."""
    prefix = charts_prefix(tenant_id)
    output.mkdir(parents=True, exist_ok=True)
    paths = []
    with s3_client() as client:
        for entry in LakeStore(client, bucket).list_objects(prefix):
            path = output / Path(entry["Key"]).name
            client.download_file(bucket, entry["Key"], str(path))
            paths.append(path)
    return paths


def main():
    parser = argparse.ArgumentParser(description="Download a tenant's latest dbt quality boards from S3.")
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--output", type=Path, help="Defaults to data/charts/<tenant>.")
    args = parser.parse_args()
    config_path = ROOT / "tenants" / args.tenant / "config.json"
    if not config_path.is_file():
        parser.error(f"No tenant config at {config_path}.")
    aws = json.loads(config_path.read_text(encoding="utf-8")).get("aws")
    if not aws:
        parser.error(f"Tenant {args.tenant!r} has no aws settings.")
    paths = download_boards(args.tenant, aws["bucket"], args.output or ROOT / "data" / "charts" / args.tenant)
    if not paths:
        parser.exit(1, "No boards in S3 yet. They appear after the first dbt DAG run.\n")
    for path in paths:
        print(path)


if __name__ == "__main__":
    main()
