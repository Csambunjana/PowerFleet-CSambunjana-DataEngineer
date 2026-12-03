# Data Engineer Assessment: Sambunjana

Senior Data Engineer assessment (fleet telematics platform). One folder per part, one sub-folder per question. Open a question's folder to see its answer (`README.md`) and its code.

## Contents

### [01-Python](01-Python/README.md)
| Question | Answer and code |
|---|---|
| Q1: Incident Debugging | [`Q1_Incident_Debugging/`](01-Python/Q1_Incident_Debugging/README.md) |
| Q2: Data Validation | [`Q2_Data_Validation/`](01-Python/Q2_Data_Validation/README.md) |
| Q3: Performance Optimisation | [`Q3_Performance_Opt/`](01-Python/Q3_Performance_Opt/README.md) |

### [02-CSharp](02-CSharp/README.md)
| Question | Answer and code |
|---|---|
| Q1: Event Consumer Code Review | [`Q1_Event_Consumer_Code_Review/`](02-CSharp/Q1_Event_Consumer_Code_Review/README.md) |
| Q2: Cross-Language Implementation | [`Q2_Cross_Language_Implementation/`](02-CSharp/Q2_Cross_Language_Implementation/README.md) |

### [03-Infrastructure](03-Infrastructure/README.md)
| Question | Answer and code |
|---|---|
| Q1: PySpark Job Debugging | [`Q1_PySpark_Job_Debugging/`](03-Infrastructure/Q1_PySpark_Job_Debugging/README.md) |
| Q2: Docker for Production | [`Q2_Docker_For_Production/`](03-Infrastructure/Q2_Docker_For_Production/README.md) |
| Q3: Airflow DAG Code Review | [`Q3_Airflow_DAG_Code_Review/`](03-Infrastructure/Q3_Airflow_DAG_Code_Review/README.md) |

### [04-Design](04-Design/README.md)
One question with five tasks: [4a Design](04-Design/4a_Real_Time_Alerting_Design.md), [4b Data residency](04-Design/4b_Data_Residency.md), [4c Rollout plan](04-Design/4c_Phased_Rollout_Plan.md), [4d Top 3 risks](04-Design/4d_Top_3_Risks.md), [4e CEO reply](04-Design/4e_Reply_To_CEO_Predictive_Alerts.md).

Each part's `README.md` also holds its **Decision Log** (assumptions, alternatives, AI tools). The original data files are not included.

## Status at a glance

| Part | What was run | What was not |
|---|---|---|
| 01-Python | 37 tests pass; fixes and rewrite checked against the real data | Python 3.9 (only 3.14 was run) |
| 02-CSharp | Builds with no warnings; 12 de-duplicator tests pass | The consumer against a real Kafka and Postgres |
| 03-Infrastructure | Spark rewrite tested locally (2 tests); compose file checked statically | The Spark job on real data, the compose file in Docker, the Airflow DAG |
| 04-Design | Arithmetic and two calculations on `events.json` | A design: nothing is built. Costs are estimates; the diagram was not rendered |

## How to run the checks

```bash
pytest 01-Python 03-Infrastructure -q                         # Python and Spark tests (needs Java + pyspark for Spark)
cd 02-CSharp/Q2_Cross_Language_Implementation/tests && dotnet test   # C# tests (.NET 8)
python 03-Infrastructure/Q2_Docker_For_Production/check_compose.py   # compose static check
```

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
