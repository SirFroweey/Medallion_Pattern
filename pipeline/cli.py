"""Run a tenant's customer orders pipeline without Airflow."""

import argparse
import logging
from datetime import UTC, date, datetime

from pipeline.config import read_tenant_config, tenant_config_paths
from pipeline.extract import extract
from pipeline.gold import load
from pipeline.object_pipeline import transform_object


def main() -> None:
    # Library modules report progress through logging; show it on the console like the summary below.
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    configs = tenant_config_paths()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tenant", default="demo", choices=configs)
    parser.add_argument("--partition-date", type=date.fromisoformat, default=datetime.now(UTC).date())
    parser.add_argument("--object", help="Run one object. Defaults to all configured objects.")
    args = parser.parse_args()
    config = read_tenant_config(configs[args.tenant])
    if config.aws is not None and config.aws.assetPipeline is not None:
        parser.error("This tenant uses the AWS lakehouse DAGs. Run it in Airflow.")
    objects = [item for item in config.objects if args.object is None or item.object_id == args.object]
    if not objects:
        parser.error(f"Tenant {config.tenant_id!r} has no object named {args.object!r}.")
    for item in objects:
        raw = extract(config, item, args.partition_date)
        silver = transform_object(raw["reference"], config, item, args.partition_date)
        count = load(silver, config, item, authoritative=raw["authoritative"])
        print(f"Published {count} rows for {config.tenant_id}/{item.object_id} to gold.{item.gold_table}.")
