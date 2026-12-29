# PipelineDoc

An AI assistant for data reliability engineering. It is meant to connect to observability tools such as Grafana and Splunk, and explain why data pipelines break or slow down.

The project is at the research stage. The assistant isn't built yet; the test lab is the first code.

## Fault-injection lab

[`lab/`](lab/README.md) runs a small Airflow, Spark, dbt and Postgres pipeline that breaks in 12 known ways, with the evidence visible in Grafana. It is used to score how well an assistant finds the cause.

## Research

- [General research](docs/research/01-general-research.md): existing products, architecture, integrations, applications, training and evaluation
- [Agent foundation](docs/research/02-agent-foundation.md): whether to extend HolmesGPT or build a new agent
