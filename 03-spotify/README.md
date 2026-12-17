# Spotify Engineering — System Design Study Notes

- **Blog URL:** https://engineering.atspotify.com/

Spotify's infrastructure engineering balances exabyte-scale data and ML workloads on Google Cloud Platform with sub-second interactive personalization for hundreds of millions of listeners and AI agents. Across these three case studies, Spotify consistently eliminates duplicated infrastructure and host bottlenecks—whether by indexing shared GCS Parquet files directly, migrating microservice ML DAGs onto streaming Google Dataflow, or unifying fragmented LLM inference engines into TensorRT LLM.

## Covered Articles

| # | Article Study Note | Primary Source | Themes | Key Study Takeaway |
|---|---|---|---|---|
| 1 | [Indexing the Data Lake for Online Point Queries](./01-indexing-data-lake-online-point-queries.md) | [Spotify Engineering (2026-07)](https://engineering.atspotify.com/2026/7/indexing-the-data-lake-for-online-point-queries) | Storage, Caching | Random Access Parquet (RAP) adds an external multimap index and ZSTD-frame/interleaving layouts so online services and AI agents run O(1) point lookups directly on GCS Parquet without copying data to Bigtable. |
| 2 | [Large-Scale Generation of ML Podcast Previews at Spotify with Google Dataflow](./02-ml-podcast-previews-google-dataflow.md) | [Spotify Engineering (2023-04)](https://engineering.atspotify.com/2023/4/large-scale-generation-of-ml-podcast-previews-at-spotify-with-google-dataflow) | Streaming / Event Pipelines, Compute / Scheduling / Orchestration, AI Infrastructure / ML Platforms | Moving multi-framework podcast preview ML ensembles from hourly batch onto streaming Apache Beam / Klio on Google Dataflow with GPU fusion breaks cut median latency 30× (111.7 min -> 3.7 min). |
| 3 | [Advancing Generative Recommendation Inference: our collaboration with NVIDIA on TensorRT LLM](./03-generative-recommendation-inference-tensorrt-llm.md) | [Spotify Engineering (2026-10)](https://engineering.atspotify.com/2026/10/advancing-generative-recommendation-inference-our-collaboration-with-nvidia-on-tensorrt-llm) | AI Infrastructure / ML Platforms, Compute / Scheduling / Orchestration | Co-engineering in-engine beam search, soft-token `image_embeds` plugins, and multi-item scoring inside TensorRT LLM unified vLLM + SGLang and cut Qwen3 1.7B beam-search serving costs by up to 54%. |

## Cross-Cutting Architectural Insight

A unifying thread across all three Spotify systems is **collapsing unnecessary indirection between compute and data/model state**:
- In **RAP**, Spotify collapses Parquet's multi-round-trip metadata chain into precomputed byte offsets so GCS object storage serves interactive point queries directly.
- In **Dataflow Podcast Previews**, Spotify collapses Podz's fragmented per-model microservice RPC DAG into fused streaming Beam/Klio stages on T4 GPUs with explicit fusion breaks.
- In **TensorRT LLM Recommendations**, Spotify collapses CPU-side beam search and two separate inference stacks into GPU-resident sampling, candidate masking, and soft-token embedding injection.
