# Agent foundation: extend HolmesGPT or build new

_Research for [issue #3](https://github.com/riballes/pipeline-doc/issues/3), as of 29 December 2026._

**Decision, 29 December 2026:** use HolmesGPT as a library.

## Recommendation

Build PipelineDoc as its own project, and use HolmesGPT inside it as a library. Do not fork it, and do not write a new agent loop yet.

HolmesGPT already runs investigations and connects to Grafana, Loki, Tempo, Prometheus and Splunk. It has nothing for Airflow, dbt, Spark or lineage. That missing part is what makes PipelineDoc different, so it is where the work should go.

Keep HolmesGPT behind one small interface of our own. If it gets in the way later, only that part has to be replaced.

## Options compared

| Option | For | Against |
| --- | --- | --- |
| **Use HolmesGPT as a library (recommended)** | Working agent loop and connectors. Apache 2.0 license. Our code stays separate | We depend on its Python interface, which changes with the project |
| Fork HolmesGPT | Full control | We would maintain about 62,000 lines of Python, mostly unrelated to data pipelines |
| Start from [OpenSRE](https://github.com/Tracer-Cloud/opensre) | Already has Airflow tools. Apache 2.0 license | Labeled public alpha. Its focus is now failed CI runs. I found no lineage, dbt or Spark tools |
| Build a new agent | Exact fit, and full control for training a planner | Rebuilds parts that already exist before we learn whether the idea works |

## What I tested

I installed HolmesGPT 0.50.0 and ran it against a scripted stand-in for the AI models. This tests how the parts connect, not how well it diagnoses.

| Need | Result |
| --- | --- |
| Add our own pipeline tool without changing its code | Works, through `additional_toolsets` |
| Use a small specialist model inside a tool, with a different planner model | Works |
| Replace its Kubernetes-focused instructions with ours | Works. The default instructions were about 18,000 characters |
| Check each cited piece of evidence against what the tools returned | Works, as a step after the answer. It caught an invented run ID |
| Keep the full investigation for training data | Works. Every message and tool result is returned |
| Limit the assistant to our tools only | Works, but only when we pass an explicit tool list |

## Things to watch

- **Extra tools are on by default.** Shell, web page and network-check tools loaded alongside ours, and turning them off in the configuration did not work in my test. Always pass an explicit tool list, because text planted in logs could try to misuse them.
- **Small models may struggle as planners.** In HolmesGPT's [October 2026 results](https://github.com/HolmesGPT/holmesgpt/blob/master/docs/development/evaluations/history/results_20261021_072130.md), the best model passed 19 of 20 tests and the 80B open model Qwen-Next passed 8. The test set is small and mostly about infrastructure, and I found no results for models under 30B.
- **No built-in evidence checker.** Its instructions ask the model to support its claims, but I found no code that verifies the final answer. We need to build this either way.
- **One company leads the project.** Eleven of its 12 listed maintainers work at Robusta, and one works at Microsoft. It is a CNCF sandbox project, which is an early stage.
- **Training a planner may need a different loop.** Reinforcement learning runs many investigations in parallel. HolmesGPT was not designed for that, so review this choice before the training step.

## What we would build

1. Read-only tools for Airflow, dbt, Spark and OpenLineage.
2. The evidence graph that links runs, tables, logs and query plans.
3. The evidence checker.
4. The fault-injection lab and its scoring.

The first three can also be offered through an MCP server. Other assistants could then use them, and we would depend less on HolmesGPT.

## When to change course

Move to our own agent loop if any of these happens:

- Baseline tests show the loop, not the model or tools, causes many of the failures.
- HolmesGPT updates break our integration repeatedly.
- We decide to train a planner, and its loop cannot run investigations at the needed scale.

## Sources

- [HolmesGPT code](https://github.com/HolmesGPT/holmesgpt), read at commit `1af6393`, including its Python SDK guide, maintainer list and evaluation results
- [OpenSRE code](https://github.com/Tracer-Cloud/opensre), read at commit `13094ae`
- [General research](01-general-research.md)
