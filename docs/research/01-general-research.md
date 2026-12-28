# Data reliability AI assistant: training and applications

_General research, as of 28 December 2026._

## Summary

The assistant is feasible, and the integration side is largely solved: Grafana and Splunk both ship MCP servers that an agent can query. The hard part is diagnosis that is correct and backed by evidence.

- **Differentiator:** join run, lineage, log, metric and query-plan evidence across tools. Most products found cover one platform or stop at infrastructure.
- **Models:** use small models for narrow jobs such as log triage and plan reading. Do not start with one as the planner. In the closest public benchmark, a 9B model found the root cause in 28% of cases, a 27B open model in 59%, and the best frontier model in 69%.
- **Training:** fine-tuning on example answers alone can make a model name the right cause without support. Reinforcement learning that rewards evidence did better in the one directly relevant study.
- **First step:** build a fault-injection lab and a baseline before training anything. Rules and an evidence checker gave large gains with no training.

## What already exists

The opening is between two groups: infrastructure assistants that see logs and metrics, and data platforms that see tables and jobs.

| Product | Strength | Gap for this idea |
| --- | --- | --- |
| [Grafana Assistant Investigations](https://grafana.com/whats-new/2026-07-29-assistant-investigations-is-now-generally-available-in-grafana-cloud/) | Investigates alerts across metrics, logs, traces and profiles | Grafana Cloud only. Its announcement does not mention data lineage |
| [Monte Carlo Bayes](https://montecarlo.ai/bayes) | Traces data and AI issues to a likely cause, using [query logs, code and data samples](https://montecarlo.ai/blog-monte-carlo-observability-agents) | Commercial platform. Its page gives no accuracy figure |
| [AWS Spark agents](https://builder.aws.com/content/3NmesQYcqVfVvkD07bOsQHtIQeV/meet-the-two-apache-spark-agents-one-finds-why-your-job-failed-the-other-makes-it-run-better) | Explain failed Spark jobs and tune slow ones | AWS only, one job run per question |
| [HolmesGPT](https://raw.githubusercontent.com/HolmesGPT/holmesgpt/master/README.md) | Open source (Apache 2.0), with Grafana, Loki, Tempo and Splunk connections | Its readme lists no Airflow, dbt or Spark support |

HolmesGPT is the project to study first. Extending it may be faster than writing a new agent loop, and it accepts custom data sources.

## Architecture

Use a larger model to plan, small models for narrow jobs, and ordinary code for joining and checking evidence. This design is a proposal drawn from the sources below.

```mermaid
flowchart TD
    G["Grafana<br/>Logs, metrics, traces"] --> C
    S["Splunk<br/>Logs, fired alerts"] --> C
    O["OpenLineage<br/>Runs, tables, columns"] --> C
    W["Spark, warehouse<br/>Query plans, stages"] --> C
    C["Read-only connectors<br/>Clean untrusted text"] --> E["Evidence graph<br/>Ordinary code links runs, jobs, tables and logs"]
    E --> P["Planner<br/>Larger model"]
    P <--> L["Log triage"]
    P <--> T["Lineage tracing"]
    P <--> F["Performance"]
    P <--> M["Changes, metrics"]
    L --> K["Evidence checker<br/>Every claim must cite evidence"]
    T --> K
    F --> K
    M --> K
    K -->|gaps| P
    K --> R["Incident report"]
```


- **Why small specialists:** log triage and plan reading are repetitive and need fixed output formats. [NVIDIA researchers](https://arxiv.org/pdf/2506.02153) argue small models suit such work at 10–30 times lower serving cost.
- **Why a larger planner:** planning quality matters most in long investigations. In [one study](https://arxiv.org/pdf/2608.21310), a Qwen-based agent fell from 86% to 57% accuracy as the chain of causes grew from two steps to five, while a Claude Sonnet version stayed above 85%.
- **Why not more agents by default:** in the same study, the framework used mattered less than the model among the top performers. Add a specialist only when it beats a single agent in your tests.
- **Why a checker:** adding evidence checks raised accuracy in all 14 setups that study tested.

## Integrations

Start with Grafana, then add Splunk. Grafana’s MCP server is self-run, so the whole stack can sit in a local lab.

| System | What it gives the assistant | What to plan for |
| --- | --- | --- |
| [Grafana MCP server](https://grafana.com/docs/grafana-cloud/ai-tools/mcp-servers/oss-mcp/introduction/) | Loki logs, Prometheus metrics, Tempo traces, alerts and annotations ([tool list](https://grafana.com/docs/grafana-cloud/ai-tools/mcp-servers/oss-mcp/reference/mcp-tools-table/)) | Needs Grafana 9.0 or later. Use a service account with read permissions and `--disable-write` |
| [Splunk MCP Server 2.0](https://www.splunk.com/en_us/blog/artificial-intelligence/splunk-mcp-server-2-0.html) | SPL and SPL2 queries, saved searches, fired alerts, custom tools | Queries pass a command allowlist and run with the caller’s permissions. Admins can set rate limits |
| [OpenLineage](https://www.datadoghq.com/knowledge-center/openlineage/) | Runs, jobs, datasets and column lineage from Airflow, dbt, Spark and Flink | Names must be consistent, or the same table looks like two |
| [Spark history MCP server](https://www.zenml.io/llmops-database/llm-powered-spark-sql-plan-analysis-for-performance-optimization.md) | Execution plans, stage metrics, shuffle and spill | Limit analysis to the slowest queries in each application |

### Joining the evidence

Correlation depends on shared identifiers, so it should be ordinary code, not a model’s guess.

- **Within a pipeline:** OpenLineage’s run ID and parent-run fields connect an Airflow task to the dbt or Spark job it started. [Datadog’s setup guide](https://docs.datadoghq.com/data_observability/jobs_monitoring/airflow/) shows the exact settings.
- **To logs:** add the Airflow DAG ID, run ID, task ID and attempt number to every log line.
- **To infrastructure:** match on host, pod or cluster within the run’s time window. This link is weaker, so label it as inferred.

On the way out, the assistant can post its finding as a Grafana annotation, a ticket or a chat message. It can also expose its own MCP server, so other assistants can call it.

## Applications

Breakages and slowdowns can share one investigation flow, but they need different evidence.

| Problem | Evidence to join | Useful answer |
| --- | --- | --- |
| Task failed after a schema change | Error log, column lineage, recent commits | The upstream change, plus every table it affects |
| Data is late | Run history, upstream run states, queue metrics | The first late run in the chain, not the last |
| Data is wrong but nothing failed | Row counts, null rates, lineage | The first table where the values changed |
| Job is slow from skew or spill | Spark stage metrics, query plan | The stage and join key, with a suggested fix |
| Query scans too much | Query plan, table partitioning | The missing filter and the data scanned |
| Runtime crept up over weeks | Run history, data volume, plan changes | Whether data, code or capacity changed |

**Silent errors are the most valuable and hardest case.** They dominate the [DataTrace benchmark](https://arxiv.org/pdf/2611.18926), where accuracy fell as the cause sat further upstream.

**Performance is the easiest early win.** Two companies report results from their own systems:

- [Expedia Group](https://www.zenml.io/llmops-database/llm-powered-spark-sql-plan-analysis-for-performance-optimization.md) reports 40–95% shorter runtimes, varying by workload. Checking for a fixed list of known problems worked better than an open-ended prompt.
- [Datadog](https://www.datadoghq.com/blog/using-agentic-ai-with-jobs-monitoring.md) cut one Spark job’s daily cost by 44%. Its engineers said the agent’s first suggestions were often off target.

## Training

Train last, on faults you inject yourself, and reward evidence as well as the right answer.

### What the studies show

| Approach | Result | Source |
| --- | --- | --- |
| Rules mined from labeled incidents, no training | Fully correct cases rose from 14% to 36% on a held-out system | [OpenRCA study](https://arxiv.org/pdf/2607.13548) |
| Evidence checks added to existing agents, no training | Median accuracy gain of 10.5 points on one benchmark | [DiagGuard](https://arxiv.org/pdf/2608.21310) |
| Fine-tuning on example investigations | Unsupported correct answers rose from 16% to 52%, and accuracy fell from 29% to 17% | [DataTrace](https://arxiv.org/pdf/2611.18926) |
| Reinforcement learning with an evidence reward | Unsupported correct answers fell from 16% to 5%, and accuracy rose from 29% to 37% | [DataTrace](https://arxiv.org/pdf/2611.18926) |
| Fine-tuning, then reinforcement learning, on operations data | A 32B model scored 32% on the hardest set, against 22% for GPT-5.2. The 7B version scored 13% | [OpsLLM](https://arxiv.org/html/2605.02906) |

The two DataTrace rows come from one held-out batch and a 30B model. A second, larger fine-tuning run in the same paper raised accuracy, but unsupported answers still rose. Treat the direction as useful and the exact figures as provisional.

### Where training data comes from

1. **Injected faults.** Break a working pipeline in a known way, run it, and record the telemetry. The cause is known, so no manual labeling is needed.
2. **Resolved incidents.** Use tickets, postmortems and fix commits, with personal data removed.
3. **Expert traces.** Keep a stronger model’s investigations only when both the cause and the evidence check out.
4. **Healthy runs.** Include them so the model learns to say that nothing is wrong.

Public application-operations datasets help with general log and trace skills, but they do not cover table lineage or query plans.

### Scale and starting models

- **Data volume:** OpsLLM used about 15,000 examples for fine-tuning and 1,538 for reinforcement learning. An [NVIDIA position paper](https://arxiv.org/pdf/2506.02153) suggests 10,000–100,000 examples per small model.
- **Specialists:** try models under 10B parameters, with one lightweight adapter (LoRA) per job.
- **Local planner:** try [Qwen3.6-27B](https://rits.shanghai.nyu.edu/ai/qwen3-6-27b-a-dense-27b-model-that-beats-a-397b-moe-on-coding). It has an Apache 2.0 license, and a compressed version fits on a 24 GB graphics card.
- **Trained planner:** NVIDIA’s [8B orchestrator](https://arxiv.org/html/2511.21689v1) beat GPT-5 on three general benchmarks at about a third of the cost. It could call larger models, including GPT-5, and was not tested on incident diagnosis.

## Evaluation

Measure whether the evidence supports the answer, not only whether the answer is right.

[DataTrace](https://arxiv.org/pdf/2611.18926) is the closest public benchmark. It injects faults into data pipelines and scores both the cause and the evidence path.

| Model | Correct cause | Correct cause with evidence |
| --- | --- | --- |
| GPT-5.6 Sol | 69% | 59% |
| Claude Sonnet 5 | 63% | 52% |
| Qwen3.6-27B | 59% | 51% |
| Qwen3.5-9B | 28% | 26% |

These are single-paper results over 128 runs per model, and the paper reports different numbers for some small models elsewhere. Rerun them before choosing a model.

### Measures to track

- **Correct cause**, and correct cause with evidence.
- **Unsupported answers:** the share of correct answers that lack evidence.
- **Knowing when to stop:** how often it says “not enough evidence” when that is true.
- **False alarms** on healthy runs.
- **Time and cost** per investigation.

Hold out whole pipelines and whole fault types, not random incidents. Otherwise the model can score well by remembering the lab.

Two other benchmarks help at the edges: [OpenRCA](https://arxiv.org/pdf/2607.13548) for application telemetry, and [Data-eng-bench](https://www.snowflake.com/en/blog/engineering/data-eng-bench-data-engineering-agent-benchmark/) for fixing dbt projects.

## Recommended first version

Build a read-only assistant for Airflow, dbt and Spark, connected to Grafana. Each step below has a test to pass before moving on. The thresholds are proposals, not published standards.

1. **Lab.** Run a small pipeline with OpenLineage and a Grafana stack, and script about 10 fault types. *Pass:* every fault replays reliably, and its evidence is visible in the telemetry.
2. **Baseline.** Give a frontier model and Qwen3.6-27B the same tools and compare them. *Pass:* a scored report on at least 100 held-out incidents.
3. **Correlation, rules and evidence checker.** Add these without training. *Pass:* a clear gain in correct cause with evidence over the baseline.
4. **Specialists.** Replace one narrow job at a time with a small model, starting with log triage. *Pass:* accuracy within 2 points of the larger model at a lower cost.
5. **Trained planner.** Use reinforcement learning with an evidence reward. *Pass:* better than step 3 on pipelines it has never seen.
6. **Splunk and a real pilot.** Run it alongside engineers before it posts anything automatically.

If step 3 is good enough, steps 4 and 5 become cost and privacy choices.

## Risks

- **Attacks through logs.** Researchers planted misleading text in telemetry and steered operations agents in about [90% of trials](https://www.usenix.org/system/files/conference/usenixsecurity26/sec26_prepub_pasquini.pdf). Clean untrusted fields before a model sees them, and keep the assistant read-only.
- **Platform vendors move into this space.** Grafana, Datadog, AWS and Monte Carlo already ship related agents. Cross-tool correlation is the defensible part.
- **Lab faults are not real faults.** Expect accuracy to drop on real incidents, and plan the pilot early.
- **Missing lineage.** Without it, the assistant can only match events by time, which confuses coincidence with cause.
- **Unclear data license.** DataTrace’s [project page](https://hkustdial.github.io/datatrace/) states no license. Ask the authors before training on it.

## Open questions

- [ ] Is the goal a product, an open-source project or an internal tool?
- [ ] Which warehouse comes first: Snowflake, BigQuery, Databricks or another?
- [ ] Must models run inside the customer’s network? If so, the local planner matters from step 2.
- [ ] Are real incident records available for the pilot?
