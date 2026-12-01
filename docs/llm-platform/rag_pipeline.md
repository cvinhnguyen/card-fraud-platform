# RAG data pipeline

**Status:** done with limits; runs as the Airflow DAG `rag_ingest` in compose profile `orch`, started by Jenkins;
last measured on run `docs-1792579215` on 2026-10-21.

The RAG (retrieval-augmented generation) data pipeline cuts the bank's card documents into chunks, turns each into a
1024-number vector of its meaning, and stores both in a Feast feature view. The risk agent then answers policy
questions from these chunks instead of making up fees and rules. In run `docs-1792579215` the five documents became 57
chunks, all 7 checks passed, and 57/57 chunks read back identical from the online store.

Code: [`pipelines/airflow/dags/rag_ingest.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/rag_ingest.py) ·
[`ml/jobs/rag_ingest.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/rag_ingest.py) ·
[`ml/feature_repo_kb/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/ml/feature_repo_kb)

```mermaid
flowchart LR
    d[("s3://bank-documents<br/>5 markdown files")] -->|"documents"| c["chunk_documents"]
    c -->|"57 chunks (staging Parquet)"| e["embed_chunks"]
    l["llama.cpp<br/>Qwen3-Embedding-0.6B"] -->|"1024-dim vectors"| e
    e -->|"chunks + vectors"| w["write_feature_store"]
    w -->|"history"| o[("offline: s3://lakehouse/kb/policy_chunks.parquet")]
    w -->|"latest"| p[("online: pgvector")]
    p --> v["validate_rag<br/>7 checks"]
    v -->|"assertions + lineage"| dh["DataHub"]
```

The pipeline reads five markdown files from bucket `bank-documents`: terms and conditions, fee schedule, dispute
policy, authentication rules and FAQ. It writes Feast project `card_support_kb`, the history to the lakehouse and the
latest chunks to pgvector. The policy-rag and card-data tool servers read them ([agents.md](agents.md)). In the Layer 3
picture this is the K flow ([architecture.md](../architecture.md#system-diagram-layer-3)).

## Steps

`rag_ingest` is a Layer 3 Airflow DAG (directed acyclic graph, Airflow's name for a workflow of tasks). After a
document or code change, the Jenkins pipeline `rag-pipeline` builds a new image, sets the Airflow Variable `rag_image`
and starts the DAG ([cicd.md](../operations/cicd.md#rag-data-pipeline)). Each task of the DAG
([`pipelines/airflow/dags/rag_ingest.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/rag_ingest.py))
runs one step of
[`ml/jobs/rag_ingest.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/rag_ingest.py)
in a container of the ml image. The tasks pass each other S3 paths. The embedding server runs on the host
([llm_platform.md](llm_platform.md)).

| Task | What it does |
|---|---|
| `chunk_documents` | reads `s3://bank-documents/*.md` and chunks the documents, with ids such as `card_terms#4.2` |
| `embed_chunks` | calls `/v1/embeddings` on the host (Qwen3-Embedding-0.6B) for 1024-number vectors |
| `write_feature_store` | writes Feast project `card_support_kb`: the offline history and the online store, Postgres with pgvector ([rag_ingest.py L108-L123](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/rag_ingest.py#L108-L123)) |
| `validate_rag.run_checks` | 7 checks, in the report format of the Layer 1 validate stages |
| `validate_rag.publish_results` | sends the checks to DataHub as assertions and fails the run if one failed |

### Chunking

`chunk_documents` makes one chunk per numbered clause, fee table or FAQ question, and keeps the document title and
heading in the text so each chunk stands alone. How it splits one document, from
[rag_ingest.py L46-L63](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/rag_ingest.py#L46-L63):

```python
def split_document(doc: str, text: str) -> list[dict]:
    """Chunks of one Markdown document: numbered clauses, else whole `##` sections (FAQ: one per question)."""
    title = text.splitlines()[0].lstrip("# ").strip()
    version = re.search(r"Version (\d{4}-\d{2}-\d{2})", text).group(1)
    chunks = []
    for i, block in enumerate(re.split(r"^## ", text, flags=re.M)[1:], start=1):
        heading, *body = block.strip().splitlines()
        lines = [line.strip() for line in body if line.strip()]
        clauses = [m for m in map(CLAUSE.match, lines) if m]
        numbered = SECTION.match(heading)
        if clauses:
            parts = [(m.group(1), m.group(2)) for m in clauses]
        else:   # a fee table or an FAQ answer: the whole section is one chunk
            parts = [(numbered.group(1) if numbered else str(i), "\n".join(lines))]
        for number, content in parts:
            chunks.append({"chunk_id": f"{doc}#{number}", "document": doc, "section": number,
                           "text": f"{title} > {heading}\n{content}", "version": version})
    return chunks
```

### Run on 2026-10-21

In run `docs-1792579215` every task succeeded; the slowest, `write_feature_store`, took 7.1 s. Its CI
release is in [cicd.md](../operations/cicd.md#rag-data-pipeline).

![Airflow graph of rag_ingest run docs-1792579215: chunk_documents, embed_chunks, write_feature_store and validate_rag all success](../images/rag_airflow_graph.png)

## Feature view and retrieval

The feature view `policy_chunks` (entity `chunk_id`) holds `document`, `section`, `text` and a 1024-number `embedding`
with a cosine vector index
([`ml/feature_repo_kb/kb_features.py`
L26-L41](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/feature_repo_kb/kb_features.py#L26-L41)).
policy-rag embeds a question, asks the online store for the nearest candidates, and ranks them by its own cosine
similarity
([`services/card_support_mcp/app/service.py`
L69-L76](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/service.py#L69-L76)).

## Data governance

The pipeline follows the same rules as the Layer 1 pipelines ([airflow.md](../data-platform/airflow.md),
[datahub.md](../data-platform/datahub.md)):

| Rule | How |
|---|---|
| Quality gate | `validate_rag` runs 7 checks after every write, from at least 20 chunks to the online store matching the offline history; one failure fails the run ([Limits](#limits)) |
| Validation history | each report in the lakehouse, and as assertion results on `card_support_kb.policy_chunks` in DataHub |
| Lineage | the tasks' inlets and outlets, turned into lineage by the DataHub Airflow plugin |
| Secrets | none in the DAG: passwords and the embedding key come from Airflow connections, masked in logs ([`pipelines/airflow/dags/rag_ingest.py` L33-L39](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/pipelines/airflow/dags/rag_ingest.py#L33-L39)) |
| Code provenance | tasks run only the CI-built ml image in GHCR, named in Airflow Variable `rag_image`; Airflow starts containers through `docker-proxy`, which denies exec, build and volumes |

The 7 checks of `validate_rag.run_checks`, from
[rag_ingest.py L141-L158](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/ml/jobs/rag_ingest.py#L141-L158):

```python
    online = FeatureStore(repo_path=os.environ["FEAST_KB_REPO"]).get_online_features(
        features=["policy_chunks:text"], entity_rows=[{"chunk_id": c} for c in df.chunk_id]).to_dict()
    mismatched = sum(o != t for o, t in zip(online["text"], df.text))
    results = [
        check("expect_table_row_count_to_be_between", n >= 20, n, n, min_value=20),
        check("expect_column_values_to_be_unique", df.chunk_id.is_unique, int(df.chunk_id.duplicated().sum()), n,
              int(df.chunk_id.duplicated().sum()), column="chunk_id"),
        check("expect_column_values_to_not_be_null", df.text.notna().all(), int(df.text.isna().sum()), n,
              int(df.text.isna().sum()), column="text"),
        check("expect_column_value_lengths_to_be_between", short == 0, int(short), n, int(short), column="text",
              min_value=20),
        check("expect_embedding_dimension_to_equal", (dims == EMBEDDING_DIM).all(), sorted(dims.unique().tolist()), n,
              int((dims != EMBEDDING_DIM).sum()), column="embedding", value=EMBEDDING_DIM),
        check("expect_every_document_to_have_chunks", len(docs) >= 5, docs, n, max(0, 5 - len(docs)), column="document",
              min_documents=5),
        check("expect_online_store_to_match_offline", mismatched == 0, f"{n - mismatched}/{n} chunks identical online",
              n, mismatched, column="text"),
    ]
```

In run `docs-1792579215`, all 7 checks were `ok`, with 57 rows and 57/57 chunks identical online:

![Airflow log of validate_rag.publish_results: 7 checks ok, 57 rows, 57/57 chunks identical online, 7 assertion results sent to DataHub](../images/rag_airflow_checks.png)

DataHub shows the feature view's lineage and its 7 assertions, all passing in the last run:

![DataHub lineage of card_support_kb.policy_chunks: the five documents, the three tasks, the feature view and the validate task](../images/rag_datahub_lineage.png)

![DataHub Quality tab of card_support_kb.policy_chunks: the 7 assertions, all passing in the last run](../images/rag_datahub_assertions.png)

## Run it

Start the embedding server on the host first ([llm_platform.md](llm_platform.md#start-the-model-servers)). The kind
cluster stays stopped while Airflow and DataHub run, because the Docker VM has 8 GB:

```bash
# Airflow (orch) + DataHub (gov) + the stores; Kafka for DataHub
docker compose -f infra/docker-compose.yaml --profile core --profile ml --profile orch --profile gov up -d
.venv/Scripts/python generator/load_source.py --part documents      # the 5 documents -> s3://bank-documents
docker exec airflow-scheduler airflow dags trigger rag_ingest       # or the CI pipeline, which also sets rag_image
```

Without DataHub (`DATAHUB_ENABLED=false`, as in CI), the checks still gate the run.

## Gotchas

- Feast 0.66's `retrieve_online_documents_v2(...).to_df()` can pair the wrong text and vector with a `chunk_id`.
  policy-rag therefore uses it only for candidate ids and reads the features by id itself
  ([`services/card_support_mcp/app/clients.py`
  L68-L77](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/app/clients.py#L68-L77)).
- After a change of the embedding model, stored vectors no longer match question vectors. Re-run the pipeline with
  the model policy-rag uses.

## Limits

- The agents can read chunks from a run that failed its checks, because the checks run after the write. Writing to a
  staging view and switching after the checks would close that gap.

Coursework rubric: A9 (C9, C10).
