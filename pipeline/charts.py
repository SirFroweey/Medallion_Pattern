"""Keep each lakehouse dbt layer's quality board in S3, rendered to HTML with the local dbt Charts CLI.

The dbt DAGs call ``publish_board`` after every build. ``python -m pipeline.charts --tenant <tenant>``
(or ``make charts TENANT=<tenant>``) downloads the latest boards; it needs only boto3 and AWS credentials.
"""

import argparse
import json
import logging
import subprocess
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pipeline.contracts import Layer
from pipeline.lake_store import LakeStore, charts_prefix
from pipeline.settings import tool_settings

if TYPE_CHECKING:
    # Only for annotations: lakehouse_dbt imports this module, and the download command needs no tenant models.
    from pipeline.config import ObjectConfig, TenantConfig

ROOT = Path(__file__).resolve().parents[1]
RENDER_TIMEOUT_SECONDS = 120

logger = logging.getLogger(__name__)


def s3_client() -> closing[Any]:
    import boto3

    return closing(boto3.client("s3"))


def board_key(tenant_id: str, object_id: str, layer: str) -> str:
    return f"{charts_prefix(tenant_id)}{object_id}_{layer}.html"


def render_board(target_dir: Path) -> bytes:
    output = target_dir / "quality.html"
    subprocess.run(
        [
            tool_settings().dct_executable,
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


def publish_board(config: "TenantConfig", item: "ObjectConfig", layer: Layer, target_dir: Path) -> str | None:
    """Replace the layer's board in S3. A chart problem is logged and never fails or masks the dbt build."""
    if not (target_dir / "quality.yml").is_file():
        logger.info("No dbt results to chart.")
        return None
    key = board_key(config.tenant_id, item.object_id, layer)
    try:
        bucket = config.lakehouse_aws().bucket
        body = render_board(target_dir)
        with s3_client() as client:
            LakeStore(client, bucket).put(
                key,
                body,
                "text/html; charset=utf-8",
                digest=sha256(body).hexdigest(),
                immutable=False,
            )
    # Broad on purpose: the board is a best-effort side output and must never fail or mask the dbt build.
    except Exception:
        logger.warning("Quality board was not published.", exc_info=True)
        return None
    logger.info("Quality board: s3://%s/%s", bucket, key)
    return key


def download_boards(tenant_id: str, bucket: str, output: Path) -> list[Path]:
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


def main() -> None:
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
