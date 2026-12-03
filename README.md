# Data Engineer Assessment: Sambunjana

| Part | Folder | Status |
|---|---|---|
| 1. Python | `part1-python/` | Done, tests run |
| 2. C# | `part2-csharp/` | Compiles (.NET 8). De-duplicator tests pass. Consumer not run against real Kafka/Postgres |
| 3. Infrastructure | `part3-infrastructure/` | Complete (Q1-Q3 and Decision Log). Spark rewrite tested locally; compose file and DAG reviewed, not run |
| 4. Design scenario | `part4-design/` | Complete (4a-4e and Decision Log). Design only; diagram not rendered |

Each part has an `ANSWERS.md` with the written answers and a Decision Log. Original data files are not included.

## Tools and environment

- **IDE: Visual Studio Code** (macOS, zsh). Used to open, review and edit the files, run pytest, and build and test the C#. VS Code was chosen because it supports Python and C# in one workspace (Python and C# Dev Kit extensions) and is a standard, widely used editor.
- **AI assistant: Kiro**, working in the same local folder. It reads the assessment files, runs Python and pytest against the real `data/` files, and shows the output before anything is committed. The work proceeds one task at a time with each action explained.
- **Runtime:** Python 3.14, pandas 3.0, pytest 9, Java 21, pyspark 4.3.0 (local `.venv`, not committed). `dotnet@8` 8.0.134 (Homebrew, keg-only). Docker is not installed, so the Part 3 compose file cannot be run.
- **AI usage:** see the "AI tools used" entry in each part's Decision Log.
