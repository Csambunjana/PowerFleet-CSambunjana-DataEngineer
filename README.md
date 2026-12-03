# Data Engineer Assessment: Sambunjana

| Part | Folder | Status |
|---|---|---|
| 1. Python | `part1-python/` | Done, tests run |
| 2. C# | `part2-csharp/` | Compiles (.NET 8). De-duplicator tests pass. Consumer not run against real Kafka/Postgres |
| 3. Infrastructure | `part3-infrastructure/` | Complete (Q1-Q3 and Decision Log). Spark rewrite tested locally; compose file and DAG reviewed, not run |
| 4. Design scenario | `part4-design/` | Complete (4a-4e and Decision Log). Design only; diagram not rendered |

Each part has an `ANSWERS.md` with the written answers and a Decision Log. Original data files are not included.

## Tools and environment

- **IDE: Visual Studio Code** (macOS, zsh). Used to open, review and edit the files, run pytest, and build and test the C#. It supports Python and C# in one workspace (Python and C# Dev Kit extensions) and is a standard, widely used editor.
- **AI assistant: Kiro.** See the declaration below.
- **Runtime:** Python 3.14, pandas 3.0, pytest 9, Java 21, pyspark 4.3.0 (local `.venv`, not committed). `dotnet@8` 8.0.134 (Homebrew, keg-only). Docker is not installed, so the Part 3 compose file cannot be run.
- **AI usage:** see the "AI tools used" entry in each part's Decision Log.

## AI usage declaration

**Tool:** Kiro, an AI coding assistant, used alongside Visual Studio Code.

**How I used it**
- I used Kiro to help write efficient code and to speed up drafting. I guided it with prompts, one task at a time, so that it did exactly what each question asks. When its output did not match what I wanted I corrected it with further prompts. For example, I asked it to go task by task and explain every action, to keep to the number of tests a question allows, and to make the code readable for other engineers.
- I read the requirements for each part myself, worked out what was being asked, and decided which assumptions to keep. They are recorded in each part's Decision Log.
- I asked for comments in the code for clarity and readability, and Kiro wrote them.
- At my request Kiro installed the tools needed to run and check the work: pyspark in a local virtual environment and the .NET 8 SDK through Homebrew.

**How the work was checked.** Python tests (37), C# build and tests (12), and Spark logic tests (2) were run, and the results are quoted in each part. Several claims were checked against the real data files, and each Decision Log states what was *not* verified. In short: the Kafka consumer has not been run against a real Kafka and Postgres, the Docker and Airflow files were reviewed and not executed, and the cost and latency figures in Part 4 are estimates.

**Where AI output was wrong and was corrected.** During the work Kiro's first drafts had mistakes that were found and fixed: an optimisation listed in Part 1 Q3 that was not a real change, a count in the validation report that was wrong for records that were both fixed and flagged, a function signature in Q3 that did not match what the question asked for, more tests than the question allows (Part 1 Q1c and Part 2 Q1c), and claims that code was "not compiled" after it had been.
