"""Register every tenant's DAGs: the lakehouse DAGs on AWS, or the all-in-one local DAG."""

from pipeline.aws_dags import build_aws_dags
from pipeline.config import read_tenant_config, tenant_config_paths
from pipeline.local_dags import LocalCustomerDag


registered_dags = {}
for config_path in tenant_config_paths().values():
    config = read_tenant_config(config_path)
    tenant_dags = build_aws_dags(config) if config.uses_lakehouse else (LocalCustomerDag(config).build(),)
    for tenant_dag in tenant_dags:
        if tenant_dag.dag_id in registered_dags:
            raise ValueError(f"{config_path}: duplicate DAG ID {tenant_dag.dag_id}.")
        registered_dags[tenant_dag.dag_id] = tenant_dag
globals().update(registered_dags)
