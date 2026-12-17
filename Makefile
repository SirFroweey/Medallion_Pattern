PYTHON ?= python
TENANT ?= aws_demo

.PHONY: charts

# Download the tenant's latest dbt quality boards from S3 to data/charts/<tenant>/. Needs boto3 and AWS credentials.
charts:
	$(PYTHON) -m pipeline.charts --tenant $(TENANT)
