# RAG Knowledge Workspace

[![CI](https://github.com/Sujith-Medisetty/rag-knowledge-workspace/actions/workflows/ci.yml/badge.svg)](https://github.com/Sujith-Medisetty/rag-knowledge-workspace/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-3776AB)
![React 19](https://img.shields.io/badge/react-19-149ECA)

Upload documents and spreadsheets, ask questions in plain words, and get answers that cite the exact page, section
or line. It is a self-hosted web app for a small team, with a command line and an MCP server on the same core.

![The Pipeline page: every step a file goes through, with its time](docs/images/pipeline.png)

## What makes it different

- **Only what changed is embedded again.** Files are compared passage by passage, like a git diff, so replacing a long
  document costs only its edited parts, and existing citations keep working.
- **Search by meaning and by exact words.** Dense and BM25 results are fused and reranked. When the documents do not
  hold the answer, the assistant is built to say so.
- **Real SQL for tables.** CSV and Excel questions run as DuckDB queries over the whole file, not over a few sampled rows.
- **Citations are checked.** An optional check removes citations that do not back their sentence before you see the answer.
- **It knows when an answer is out of date.** Replace a file mid-chat and older answers that used it are flagged.
- **Safety is tested, not assumed.** Uploaded text is treated as data, secrets are redacted before indexing, card and
  bank numbers are masked, and a set of 33 injection, leak and off-topic questions checks it.
- **Built-in evaluations.** Admins run question sets, compare two versions, and see a scorecard against release targets.
- **Everyone uses their own API keys.** Keys are encrypted and never shared between people.

## How it works

```mermaid
flowchart LR
    subgraph Ingest
        A[Upload] --> B[Parse] --> C[Scan for secrets] --> D[Split into passages] --> E[Diff against last version] --> F[Embed only changes]
    end
    F --> Q[(Qdrant<br/>dense + keyword)]
    A -- CSV, Excel --> T[(Parquet<br/>+ DuckDB)]
    U[Question] --> G[LangGraph agent]
    G <-- hybrid search + rerank --> Q
    G <-- read-only SQL --> T
    G --> R[Answer with citations]
```

| Part | Built with |
|---|---|
| Server | Python, FastAPI, LangGraph and LangChain |
| Web app | React, TypeScript, Tailwind, Vite |
| Search and storage | Qdrant, DuckDB, SQLite (Postgres optional for the manifest) |
| Models | Anthropic, OpenAI, Google, or any OpenAI-compatible server |
| Parsing, embeddings, reranking | LlamaParse and Voyage, with offline stand-ins for development |

## Measured results

From stored runs on 15 December 2026. DeepSeek-Flash answered (low thinking effort) and a model graded the answers.

| Test | Result |
|---|---|
| Golden set: 50 questions over real documents | **49 / 50**, median 11.3 s |
| Citations that support their sentence (golden set) | **99%** |
| Prompt injection, leaks and off-topic questions | **33 / 33** |
| Follow-ups, conflicting versions, poisoned documents, privacy | **22 / 22** |
| Spreadsheet questions over 21 million rows | **18 / 21** |
| Hard multi-step questions across far-apart passages | **30 / 38** |

These sets are small, so treat differences under about 5 points as noise. The method, the failures and the rejected
ideas are all in the [experiment log](docs/EXPERIMENT-LOG.md).

## Quick start

You need [uv](https://docs.astral.sh/uv/), Node 20 or newer, and Docker (for the Qdrant search server).

```bash
git clone https://github.com/Sujith-Medisetty/rag-knowledge-workspace.git
cd rag-knowledge-workspace

docker compose up -d qdrant
uv sync
(cd web && npm ci && npm run build)

uv run rag user-add you@example.com --role admin --name "You"   # asks for a password
uv run rag serve                                                # http://127.0.0.1:8000
```

You can upload text, Markdown and CSV files without any API key. To chat, add a model key in **Settings**. For real
search quality, and to read PDF, Word and PowerPoint files, add Voyage and LlamaParse keys there too.

## Screenshots

| Sources | Evaluations |
|---|---|
| ![Shared and personal files, searchable by name and content](docs/images/sources.png) | ![Choosing documents and question sets for a test run](docs/images/evals.png) |

## Documentation

| Read this | For |
|---|---|
| [Guide](docs/GUIDE.md) | How every part works, the design decisions, and every setting and route |
| [Reference](docs/REFERENCE.md) | All commands, web app features and the folder layout |
| [Experiment log](docs/EXPERIMENT-LOG.md) | What was tried, measured, kept and rejected |
| [Evaluation coverage](docs/EVAL-COVERAGE.md) | What is tested and what is not yet |
| [Before deploying](docs/TODO-before-deploy.md) | What to finish before putting it on a public server |

## Development

```bash
uv sync --extra dev --extra ragas
uv run ruff check src tests scripts
uv run mypy
uv run pytest        # about 1,500 tests; the ones that need Qdrant are skipped if it is not running
```

GitHub Actions runs the same checks against real Postgres and Qdrant servers on every push.

## Known limits

- Built for one server and a small team. Google sign-in, an audit log and email are not built yet.
- When summarising a document that contains a planted instruction, the assistant can mention that instruction, though it
  did not obey it in testing.
- Questions that link facts far apart in long documents are the weakest area.
- Scanned pages rely on LlamaParse and have not been checked yet.
