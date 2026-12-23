"""Discover tenant configuration and SQL."""

import json
import re
from pathlib import Path
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StrictBool, model_validator

from pipeline.aws_backend import AssetPipelineConfig, AwsConfig
from pipeline.constants import DEFAULT_TEMPLATE_TENANT, LEGACY_GOLD, TEMPLATE_SECTIONS, TENANT_ID_REGEX
from pipeline.query_config import AthenaQueries, QueryConfig
from pipeline.sources import Identifier, SecretName, SourceConfig

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
TENANTS = ROOT / "tenants"
TenantId = Annotated[str, Field(pattern=f"^{TENANT_ID_REGEX}$")]
TENANT_ID_PATTERN = re.compile(TENANT_ID_REGEX)


ParquetFile = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]+\.parquet$")]


class ArtifactConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bronze_file: ParquetFile = Field(alias="bronzeFile")
    silver_files: dict[TenantId, ParquetFile] = Field(alias="silverFiles")
    summary: TenantId

    @model_validator(mode="after")
    def validate_summary(self) -> Self:
        if self.summary not in self.silver_files:
            raise ValueError("The Silver summary must name a configured artifact.")
        if len(set(self.silver_files.values())) != len(self.silver_files):
            raise ValueError("Each Silver model needs a distinct artifact filename.")
        return self


class ResourceConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    batch_rows: int = Field(10000, ge=1, le=100000, alias="batchRows")
    duckdb_memory: Annotated[str, Field(pattern=r"^[1-9][0-9]*(MB|GB)$")] = Field("512MB", alias="duckdbMemory")
    duckdb_threads: int = Field(2, ge=1, le=32, alias="duckdbThreads")
    max_active_tasks: int = Field(4, ge=1, alias="maxActiveTasks")
    task_pool: str | None = Field(None, alias="taskPool")


class TenantMetadata(BaseModel):
    legacy: StrictBool = True


class BronzeColumns(BaseModel):
    model_config = ConfigDict(extra="forbid")

    customer_id: Identifier = "customer_id"
    name: Identifier = "name"
    email: Identifier = "email"
    address: Identifier = "address"
    order_id: Identifier | None = "order_id"
    amount: Identifier | None = "amount"

    @model_validator(mode="after")
    def check_distinct_names(self) -> Self:
        fields = [value for value in self.model_dump().values() if value is not None]
        if len(fields) != len(set(fields)):
            raise ValueError("Each bronze input column must have a distinct name.")
        return self


class ObjectConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    object_id: TenantId = Field(alias="objectId")
    source: SourceConfig
    bronze_model: TenantId = Field("bronze_customer_order_rows", alias="bronzeModel")
    bronze_columns: BronzeColumns = Field(default_factory=BronzeColumns, alias="bronzeColumns")
    silver_selector: str | None = Field(None, alias="silverSelector")
    gold_table: TenantId = Field(alias="goldTable")
    gold_ledger: TenantId = Field(alias="goldLedger")
    transform_engine: Literal["dbt", "python", "pandas"] = Field("dbt", alias="transformEngine")
    dbt_state_scope: Literal["object", "tenant"] = Field("object", alias="dbtStateScope")


class TenantConfig(BaseModel):
    tenant_id: TenantId = Field(alias="tenantId")
    description: str | None = None
    dag_suffix: TenantId | None = Field(None, alias="dagSuffix")
    sql_template_tenant: TenantId | None = Field(None, alias="sqlTemplateTenant")
    metadata: TenantMetadata = Field(default_factory=TenantMetadata)
    objects: Annotated[list[ObjectConfig], Field(min_length=1)]
    gold_db_secret_name: SecretName = Field(alias="goldDbSecretName")
    queries: QueryConfig
    artifacts: ArtifactConfig
    resources: ResourceConfig = Field(default_factory=ResourceConfig)
    aws: AwsConfig | None = None

    @model_validator(mode="after")
    def check_objects(self) -> Self:
        if len({item.object_id for item in self.objects}) != len(self.objects):
            raise ValueError("Object IDs must be unique within a tenant.")
        if sum(item.dbt_state_scope == "tenant" for item in self.objects) > 1:
            raise ValueError("Only one object can reuse tenant-level dbt state.")
        destinations = [name for item in self.objects for name in (item.gold_table, item.gold_ledger)]
        if len(set(destinations)) != len(destinations):
            raise ValueError("Each object requires its own Gold table and ledger.")
        return self

    @model_validator(mode="after")
    def check_lakehouse(self) -> Self:
        if not self.uses_lakehouse:
            return self
        if self.queries.athena is None:
            raise ValueError("The lakehouse pipeline needs queries.athena for the consumer's Silver reads.")
        if any(item.transform_engine != "dbt" for item in self.objects):
            raise ValueError(
                "The lakehouse builds Silver with dbt on Athena; python and pandas engines are local only."
            )
        return self

    @property
    def uses_lakehouse(self) -> bool:
        """True when this tenant runs the S3/Athena DAGs instead of the local all-in-one DAG."""
        return self.aws is not None and self.aws.assetPipeline is not None

    def object_config(self, object_id: str) -> ObjectConfig:
        return next(item for item in self.objects if item.object_id == object_id)

    # Only lakehouse tenants reach the AWS code paths, and validation guarantees they have these settings.
    # The accessors turn a broken guarantee into a clear error instead of an AttributeError on None.
    def lakehouse_aws(self) -> AwsConfig:
        if self.aws is None:
            raise RuntimeError(f"Tenant {self.tenant_id} has no aws settings.")
        return self.aws

    def lakehouse_pipeline(self) -> AssetPipelineConfig:
        """Schedules, batch size and query timeout for the lakehouse DAGs."""
        pipeline = self.lakehouse_aws().assetPipeline
        if pipeline is None:
            raise RuntimeError(f"Tenant {self.tenant_id} has no aws.assetPipeline settings.")
        return pipeline

    def athena_queries(self) -> AthenaQueries:
        """The Athena SQL files the lakehouse consumers need."""
        if self.queries.athena is None:
            raise RuntimeError(f"Tenant {self.tenant_id} has no queries.athena settings.")
        return self.queries.athena

    @property
    def dag_id(self) -> str:
        if self.dag_suffix:
            return f"{self.tenant_id}_{self.dag_suffix}"
        return f"customer_orders_{self.tenant_id}"

    def dbt_project_dir(self) -> Path:
        tenant_dir = TENANTS / self.tenant_id
        if (tenant_dir / "dbt_project.yml").is_file():
            return tenant_dir
        if self.sql_template_tenant is not None:
            template_dir = TENANTS / self.sql_template_tenant
            if (template_dir / "dbt_project.yml").is_file():
                return template_dir
        raise FileNotFoundError(f"No dbt_project.yml for tenant {self.tenant_id} or its SQL template.")

    def read_sql(self, filename: str) -> str:
        own_sql = TENANTS / self.tenant_id / "sql" / filename
        if own_sql.is_file() or self.sql_template_tenant is None:
            return own_sql.read_text(encoding="utf-8")
        shared_sql = TENANTS / self.sql_template_tenant / "sql" / filename
        if not shared_sql.is_file():
            raise FileNotFoundError(f"SQL file not found: {own_sql} or {shared_sql}")
        return shared_sql.read_text(encoding="utf-8")


def tenant_config_paths() -> dict[str, Path]:
    paths = {path.stem: path for path in TENANTS.glob("*.json")}
    paths.update({path.parent.name: path for path in TENANTS.glob("*/config.json")})
    return dict(sorted(paths.items()))


def read_tenant_config(path: Path) -> TenantConfig:
    """Load a tenant config, upgrading older layouts in place, then validate it."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    legacy_layout = path.parent == TENANTS
    expected_id = path.stem if legacy_layout else path.parent.name
    if raw.get("tenantId") != expected_id:
        raise ValueError(f"{path}: tenantId must match {expected_id!r}.")
    _inherit_template_sections(raw, legacy_layout)
    _upgrade_single_source(raw)
    _upgrade_single_object(raw)
    _upgrade_publish_gold(raw)
    return TenantConfig.model_validate(raw)


def _inherit_template_sections(raw: dict[str, Any], legacy_layout: bool) -> None:
    """Configs without their own queries or artifacts take them from their SQL template tenant (demo by default)."""
    if legacy_layout or ("objects" not in raw and "queries" not in raw):
        raw.setdefault("sqlTemplateTenant", DEFAULT_TEMPLATE_TENANT)
    missing = set(TEMPLATE_SECTIONS) - raw.keys()
    template = raw.get("sqlTemplateTenant")
    if not missing or not template:
        return
    if not isinstance(template, str) or not TENANT_ID_PATTERN.fullmatch(template):
        raise ValueError("Invalid SQL template tenant ID.")
    defaults = json.loads((TENANTS / template / "config.json").read_text(encoding="utf-8"))
    raw.update({key: defaults[key] for key in missing})


def _upgrade_single_source(raw: dict[str, Any]) -> None:
    """Oldest layout: one PostgreSQL source named by sourceDbSecretName."""
    if "source" not in raw and "sourceDbSecretName" in raw:
        raw["source"] = {
            "type": "sql",
            "dialect": "postgresql",
            "dbSecretName": raw["sourceDbSecretName"],
            "queryFile": raw["queries"]["extract"]["defaultQuery"],
        }


def _upgrade_single_object(raw: dict[str, Any]) -> None:
    """Layout before `objects`: one top-level source publishing the customer summary."""
    if "objects" not in raw and "source" in raw:
        raw["objects"] = [
            {"objectId": "customer_orders", "source": raw["source"], **LEGACY_GOLD, "dbtStateScope": "tenant"}
        ]


def _upgrade_publish_gold(raw: dict[str, Any]) -> None:
    """`publishGold` became an explicit engine plus an explicit Gold destination."""
    engine = "python" if raw.get("metadata", {}).get("legacy") else "pandas"
    for item in raw.get("objects", []):
        if "publishGold" not in item:
            continue
        publishes = item.pop("publishGold") is True
        item.setdefault("transformEngine", engine)
        for key, value in LEGACY_GOLD.items() if publishes else ():
            item.setdefault(key, value)
