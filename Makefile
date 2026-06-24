# Convenience targets for the TPC-H multi-engine benchmark.
# `make help` lists everything. Override vars on the command line, e.g. `make duckdb SF=10`.

SF      ?= 1
RUNS    ?= 5
PY      ?= python
INFRA   ?= infra

.PHONY: help install gen duckdb polars-local polars-cloud compare \
        tf-init tf-plan tf-apply destroy clean

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

install:  ## Install pinned Python deps
	$(PY) -m pip install -r requirements.txt

gen:  ## Generate TPC-H Parquet locally (add UPLOAD=1 ACCOUNT=<acct> to push to ADLS)
	$(PY) benchmark/gen_data.py --sf $(SF) $(if $(UPLOAD),--upload --account $(ACCOUNT),)

duckdb:  ## Run the DuckDB reference engine
	$(PY) benchmark/run_duckdb.py --sf $(SF) --runs $(RUNS)

polars-local:  ## Run local Polars (add STREAMING=1 for the streaming engine)
	$(PY) benchmark/run_polars_local.py --sf $(SF) --runs $(RUNS) $(if $(STREAMING),--streaming,)

polars-cloud:  ## Run Polars distributed on AKS (needs POLARS_COMPUTE_ADDRESS)
	$(PY) benchmark/run_polars_cloud.py --sf $(SF) --runs $(RUNS)

compare:  ## Build charts + Markdown summary from results/runs.parquet
	$(PY) benchmark/compare.py --sf $(SF)

tf-init:  ## terraform init
	cd $(INFRA) && terraform init

tf-plan:  ## terraform plan
	cd $(INFRA) && terraform plan

tf-apply:  ## terraform apply (provisions AKS + ADLS — this starts billing!)
	cd $(INFRA) && terraform apply

destroy:  ## terraform destroy — TEAR DOWN all cloud resources (stops billing)
	cd $(INFRA) && terraform destroy

clean:  ## Remove generated local data + results
	rm -rf data benchmark/results/*.parquet benchmark/results/*.png benchmark/results/*.md
