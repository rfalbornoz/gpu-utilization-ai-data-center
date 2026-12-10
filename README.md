# GPU Utilization in an AI Data Center: Generative-AI Training vs. Inference

A big-data analysis of Alibaba's public GPU cluster trace that asks a capacity-planning question: should an AI data center buy more GPUs, or first recover capacity it already has? Using PySpark on Google Cloud Dataproc, the team processed 535 million rows (27.4 GB) from two seven-day windows six months apart and reduced them to 39.4 million GPU pod-hours. The cluster grew 38% and went from 89% to 95% allocated, yet the GPUs held by generative-AI workloads are lightly used: online inference runs at 10-14% utilization, offline inference at 29-38% and training at 38-42%. About 81% of installed GPU capacity is not busy, worth roughly $1.9 billion a year at rental-equivalent prices. A consolidation model shows that 31-58% of the measurable GPUs could be freed (about $575 million to $1.1 billion a year), and a stress test shows that the estimate stays positive under every single adverse assumption tested.

**Course:** QST843 Big Data Analytics for Business (MSBA, Fall 2026)
**Instructor:** Professor Mohammad Soltaniehha
**Section / Team:** Team 2 (QST2)
**Institution:** Boston University, Questrom School of Business

## Team Members

- Roberto Albornoz (project manager): scheduling analysis, additions to and re-run of the cost model with Max Levin, stress test of the savings estimate, final integration review and final run
- Angela Liou: daily allocation pattern and change in the workload and hardware mix
- Max Levin: prediction model, consolidation and cost model, notebook integration
- Muhannad Alsahaf: utilization by workload type and by GPU model
- Shengqi (Charles) Wei: data cleaning and validation

## Project Overview

Companies are investing heavily in GPU infrastructure for generative AI, and the usual signal for buying more is that the cluster is "full". This project tests that signal. A cluster can be full in the sense that almost every GPU is allocated to a workload while most of that allocated capacity sits idle. If that is the case, the cheaper decision is to recover capacity before buying more.

The analysis uses the Alibaba Cluster Trace GPU v2026, a production trace of a large heterogeneous GPU cluster. We compare how generative-AI training, online inference and offline inference use the GPUs they hold, look at where and when capacity is allocated, check whether the scheduler is part of the problem, test whether underused allocations can be predicted before they run, and put a dollar value on the idle capacity and on what consolidation could recover.

The notebook follows the order in which a capacity planner would ask the questions: is allocated capacity actually used, where is the waste, when does allocation peak, how is the mix changing, is the scheduler to blame, can the waste be found early, and what is it worth.

## Research Questions

1. Do training, online inference and offline inference use the GPUs they hold differently?
2. Is low utilization concentrated on a few GPU models?
3. Does generative-AI allocation follow a daily pattern, and are the peak hours stable?
4. How did the workload and hardware mix change between the two windows?
5. Do low-priority pods wait longer to be scheduled than high-priority pods?
6. Can underutilized allocations be predicted before they run?
7. How many GPUs are not busy, what does that capacity cost, and how much could consolidation save?

## Data Sources

- **Alibaba Cluster Trace GPU v2026**: a public trace of Alibaba's production GPU cluster covering 185 days (about 356 GB in full). Repository: https://github.com/alibaba/clusterdata/tree/master/cluster-trace-gpu-v2026. Paper: Li, S., et al. (2026). *Heterogeneity at Hyperscale: Characterization and Scheduling of Large Production AI Clusters at Alibaba.* OSDI '26.
- **Subset used**: every hourly file from days 0-6 and days 178-184, plus the full job execution summary table.

| Table | One row is | Rows | Files | Size |
|---|---|---:|---:|---:|
| `asi_opensource_pod_hourly` | a pod on a GPU server in one hour | 483,168,498 | 336 | 25.96 GB |
| `asi_opensource_server_hourly` | a GPU server in one hour | 11,066,976 | 336 | 0.24 GB |
| `asi_opensource_job_execution_summary` | one pod or workload execution span | 40,522,321 | 1 | 1.19 GB |
| **Total** | | **534,757,795** | **673** | **27.39 GB** |

- **GPU rental prices (Question 7)**: public price pages collected in November 2026 and listed in Section 13 of the notebook. At least eight of the thirteen prices are assumptions, which is why every dollar figure is reported with a low, base and high value.

**The trace files are not included in this repository.** They are large and are distributed by Alibaba, which asks users to cite the paper above. To reproduce the analysis:

1. Download the hourly pod and server files for days 0-6 and 178-184 and the job execution summary, following Alibaba's download guide (`docs/data_download.md` in the trace repository), and convert them to Parquet in a Cloud Storage bucket.
2. Create a single-node Dataproc cluster with Spark 3.5 and the Jupyter component. The final run used a 16-vCPU, 64 GB node (image 2.3, Spark 3.5.3); a 32 GB node could not hold the cached tables.
3. Set the bucket paths in the setup cell of the notebook (Section 1.8). All paths derive from one `BUCKET` and one `CLEAN` variable.
4. Run all cells in order with the PySpark kernel. Section 2 rebuilds the cleaned tables from the raw trace (about ten minutes); Sections 3-11 read the cleaned tables once, cache them, and answer every question from that cache. The full run took about 13 minutes on that node.

## Methodology

**Data cleaning and validation (Section 2)**
- The 672 hourly Parquet files do not all share one schema. Each file's schema was read on its own, the odd file was located, and everything was loaded with an explicit schema.
- One hour of the published trace (day 5, hour 06) has no request data. We confirmed against the official file list that the gap is in the published file, and every hourly metric treats that hour as missing rather than as an hour of zero demand.
- Cleaning rules come from the official schema, Alibaba's own aggregation script and the maintainers' answers to two GitHub issues: keep pods with `gpu_request > 0`, normalize utilization per requested GPU, measure allocation with `used_gpu_hours`, turn scheduling delays of -1 into missing values, and never fill a missing utilization reading with zero.
- Result: four cleaned Parquet tables, the largest with 39,356,459 GPU pod-hours.

**Load once, cache once (Section 3)**
- The cleaned tables are read a single time, pruned to the columns the questions need, persisted with `MEMORY_AND_DISK` and exposed as temporary views. No question reads the bucket again. Pod and workload identifiers are replaced by 64-bit hashes (`xxhash64`) to keep the cache small.

**Utilization, allocation and scheduling (Questions 1-5)**
- Utilization is the GPU streaming-multiprocessor (SM) utilization, weighted by GPU-hours and computed on measured hours only; every figure reports its coverage, because 28% of GPU pod-hours have no reading.
- "Underutilized" means below 20% SM utilization; the results were re-checked at 10% and 30%.
- Scheduling delay is compared by priority class, request size and GPU model, using exact counts for the shares of pods waiting more than one and ten minutes and `percentile_approx` for the tails.
- Aggregation is done in Spark (Spark SQL and the DataFrame API: joins, pivots, conditional aggregates, approximate percentiles); only small summary tables are collected for plotting.

**Prediction of underutilized allocations (Question 6)**
- Spark reduces 16.5 million generative-AI pod-hours to one row per pod (4.6 million pods), with 13 features known before the pod runs: workload type, priority, GPU model, cluster, GPU, memory and CPU requests, server size and start hour.
- A histogram-based gradient-boosted tree classifier (`scikit-learn`) is trained with a time-ordered split: pods that started on days 0-6 and 178-180 for training, pods that started on days 182-184 for testing. The pod table fits on one node, so distributed training would add overhead without adding speed; the notebook explains this choice and names the equivalent Spark MLlib pipeline.
- The model is compared with a simple rule (the underutilization rate of the pod's workload type and priority) and with random review, by pod and weighted by GPU-hours, and is also tested across the six-month gap (train on the first week only).

**Cost, consolidation and stress test (Question 7)**
- Busy capacity in each hour is the GPU-hours allocated in that hour times the GPU model's average utilization. Unused capacity is priced at rental-equivalent rates per GPU model.
- The consolidation model sizes each cluster and GPU model so that the GPUs kept run 30%, 40% or 50% busy in a 99th-percentile hour, and counts the GPUs that would be freed. The one GPU model with almost no telemetry (XPU-A, about 19% of the fleet) is kept out of the headline and reported separately.
- A 12-month forecast phases the consolidation in over six months.
- The stress test changes one assumption at a time (owner cost at 50% and 30% of the rental price, the low price range, only half of the freed GPUs retired, proprietary GPUs priced like the cheapest named GPU, a one-time cost per freed GPU) and then all of them together in a deliberately harsh "acid" case.

## Key Findings

**Nearly full on paper, lightly used in practice**
- Installed capacity grew 38% between the two windows (112,665 to 155,286 GPUs) and allocation rose from 89% to 95% of capacity.
- GPU-hour-weighted SM utilization is 10-14% for online inference, 29-38% for offline inference and 38-42% for training. Online inference holds 37-40% of generative-AI GPU-hours, and 76-82% of its measured GPU-hours run below 20%.
- Online inference is also the fastest-growing workload (+56.5%), and the fastest-growing hardware, XPU-A, reports almost no utilization data.

![Chart 1: utilization by workload type](figures/chart01_utilization_by_workload.png)

**The waste follows the work, and allocation moves within a narrow daily band**
- Low utilization is spread across GPU models roughly in proportion to their volume: the three largest models hold 77% and 71% of the low-utilization hours in the two windows, against 79% and 72% of the measured hours.
- Generative-AI allocation stays between about 35% and 51% of the GPUs online. In 11 of 14 days the daily peak falls in trace hours 1-5, and early-hour variability rose from 1.4 to 5.4 percentage points. This question measures when GPUs are allocated, not when they are busy.

**Scheduling works as designed, with two exceptions**
- Among pods asking for 5-8 GPUs, 92% of low-priority pods waited more than a minute against 30% of high-priority pods.
- A small group of single-GPU high-priority pods waits for hours: 14% waited more than ten minutes, against 8% of low-priority pods. This happens on most GPU models while low-priority pods on the same models are placed in seconds, so it is unlikely to be a hardware shortage. The trace has no quota fields, so the explanation (high-priority reservations that run out) is an inference.

**Underutilized allocations can be flagged before they run**

| Method | AUC by pod | AUC by GPU-hour | Underutilized GPU-hours found in the riskiest 20% |
|---|---:|---:|---:|
| Gradient-boosted model | 0.650 | 0.744 | 46.7% |
| Rule by workload type and priority | 0.505 | 0.551 | 28.7% |
| Random review | 0.500 | 0.500 | 20.0% |

- The signal is moderate, so the recommendation is a ranked review queue for the platform team, not automatic rejection.
- Trained on the first week only and tested six months later, the model keeps its GPU-hour-weighted ranking (AUC 0.720) but not its pod-level ranking (0.521), so it should be retrained regularly.

![Chart 12: risk-ranked review](figures/chart12_risk_ranked_review.png)

**The prize**
- About 81% of installed GPU capacity is not busy (125,345 of 155,286 GPU-equivalents), about $1.9 billion a year at base rental-equivalent prices (range $1.3 to $3.4 billion). About 93% of that cost is GPUs that a pod holds but does not use.
- Consolidation would free 31%, 48% or 58% of the measurable GPUs at the three utilization targets, worth about $575 million, $898 million or $1.09 billion a year, and $455 million to $866 million in the first twelve months with a six-month phase-in.
- Stress test (moderate target): an owner cost of 30% of the rental price still leaves $269 million a year; retiring only half of the freed GPUs leaves $449 million. Only the case with every adverse assumption at once brings the saving near zero ($17 million a year), and even there the first year breaks even if 70% of the freed GPUs are really retired.

![Chart 14: GPUs freed by consolidation](figures/chart14_gpus_freed_by_consolidation.png)

**Recommendations**
1. Consolidate online inference first, starting with the GPU models where it is least used.
2. Set utilization targets and approve consolidation only together with a retirement plan for the freed GPUs, because the saving depends on GPUs actually being retired.
3. Use the prediction model as a review queue for new allocations.
4. Review how high-priority reservations are sized and pack multi-GPU jobs more tightly.
5. Fix utilization telemetry on XPU-A before buying more of it.

## Limitations

- Two seven-day windows are two snapshots six months apart, not a trend; the path between them and any seasonality are not observed.
- Dollar figures use public rental prices as a stand-in for Alibaba's own cost, and most of those prices are assumptions. They are orders of magnitude, not quotes.
- 28% of GPU pod-hours have no utilization reading, and XPU-A (about 19% of installed GPUs) has almost none.
- The consolidation model is a sizing calculation, not a scheduler: it ignores GPU memory fit and latency requirements and uses each GPU model's weekly-average utilization.
- The prediction results describe pods that started in the three test days. Training pods still running in those days were labeled partly with hours from the test period; the notebook states this limit.
- Findings are associations in observational data, not causes.

## My Contribution

As project manager of Team 2, my specific contributions to this project were:

- **Project management and infrastructure**: coordinated the five-member team across the proposal, team-assignment and final phases, owned the team's Google Cloud project, storage bucket and Dataproc cluster, and ran the final end-to-end execution of the notebook.
- **Scheduling analysis (Question 5)**: compared scheduling delay by priority class and request size, and designed the follow-up by GPU model that tested, and rejected, the hypothesis that the long waits of single-GPU high-priority pods come from one scarce GPU model.
- **Cost model (Question 7), with Max Levin**: applied my background in financial modeling and structured-finance stress testing (M.S. in Finance; rating analyst at S&P Global) to review and extend the consolidation and cost model. I re-ran that section so that its inputs, definitions and outputs were consistent with the rest of the notebook, verified each GPU price against its cited source, and had every price that could not be confirmed relabeled as an assumption and carried through the model as a low, base and high value.
- **Stress test of the savings estimate (Question 7d)**: designed a one-at-a-time sensitivity analysis on the model's main assumptions (owner cost at 50% and 30% of the rental price, the low end of the price range, only half of the freed GPUs retired, proprietary GPUs priced like the cheapest named GPU, a one-time cost per freed GPU) and a combined worst case, and derived the break-even retirement rate (70% of the freed GPUs) at which even the worst case pays for itself in the first year.
- **Integration and final review**: wrote the proposal-and-evolution and big-data-challenges sections, unified the color scheme, led the final review of the notebook against the project rubric (including the check of every quoted number against the executed outputs and of the price sources), and coordinated the team's final wording decisions.

## Tools and Technologies

- **Big data processing**: Apache Spark 3.5.3 with PySpark (DataFrame API and Spark SQL), Parquet
- **Cloud**: Google Cloud Dataproc (single-node cluster, 16 vCPUs, 64 GB) and Cloud Storage
- **Machine learning**: scikit-learn (HistGradientBoostingClassifier, roc_auc_score, average_precision_score, permutation_importance)
- **Analysis and visualization**: pandas, NumPy, matplotlib
- **Environment**: JupyterLab on Dataproc; the final run was executed headlessly with `jupyter nbconvert --execute`, top to bottom in one fresh session, with a fixed seed (42)

## Repository Contents

- `QST2-GPU-Utilization-in-an-AI-Data-Center-2026.ipynb`: the final notebook as submitted, with all outputs (126 cells, 15 charts): executive summary, introduction, data cleaning, the seven questions, conclusion, big-data challenges, references and generative-AI disclosure. If GitHub does not render it, open it in [nbviewer](https://nbviewer.org/github/rfalbornoz/gpu-utilization-ai-data-center/blob/main/QST2-GPU-Utilization-in-an-AI-Data-Center-2026.ipynb).
- `figures/`: the 15 charts of the notebook as PNG files, numbered as in the notebook.
- `requirements.txt`: Python dependencies.
- `.gitignore`: excludes data files and notebook checkpoints.

## Use of Generative AI

Generative AI tools (Claude and ChatGPT) were used as team assistants for coding help, debugging, integration of the individual notebooks, wording and a final review of the notebook against the project guidelines. The team framed the project, ran the analysis, wrote the interpretation and approved every result. The full disclosure, including what the tools proposed and how their output was validated, is in Section 14 of the notebook. This README was drafted with an AI assistant from the notebook's content and reviewed by the author.

## Course Context

**QST843 Big Data Analytics for Business** is a course in the Boston University MSBA program at the Questrom School of Business. It covers the analysis of datasets too large for a single machine: distributed storage and computation with Hadoop on Google Cloud, in-memory computing with Spark and PySpark, Spark SQL and MLlib, and BigQuery. The final project is carried out by teams of four to five students and is presented to the class, with the other teams acting as project stakeholders.

## Other Projects

- [Mortgage Prepayment Across Rate Regimes](https://github.com/rfalbornoz/mortgage-prepayment-rate-regimes): individual capstone research paper modeling voluntary prepayment on Freddie Mac loan-level data (2018 and 2020 vintages) with a cross-regime model transfer test.
- [Loan Default Risk Prediction](https://github.com/rfalbornoz/loan-default-risk-prediction): supervised ML pipeline (logistic regression, decision tree, random forest, XGBoost) on LendingClub data for New England and New York (team project).
- [European Pharmaceutical R&D Analysis](https://github.com/rfalbornoz/european-pharmaceutical-rd-analysis): unsupervised learning and statistical testing on EMA drug-authorization data (team project).
- [Massachusetts Loan Default Risk](https://github.com/rfalbornoz/analytics-massachusetts-loan-risk): descriptive and geospatial analysis integrating LendingClub loans with ACS Census estimates (team project).

Full list of projects: [github.com/rfalbornoz](https://github.com/rfalbornoz)
