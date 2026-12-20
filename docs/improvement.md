# Improvement beyond the brief: SCOREBOARD RECEIPT — Every number has a story

## The problem it solves

Module 5B already gives Nana a live scoreboard showing shopper views, cart additions and purchases by category and minute.

However, a correct-looking scoreboard number does not automatically explain where that number came from.

When Nana or Adwoa questions a published figure, Adwoa may need to investigate the underlying event records, source files, repeated deliveries and conflicting versions manually.

This creates an additional operational burden. It also makes it harder to explain discrepancies quickly during a promotion, when decisions need to be made using current information.

The original brief requires trustworthy, duplicate-safe numbers. This improvement goes further by making those numbers explainable and traceable.

I therefore built SCOREBOARD RECEIPT, a read-only investigation tool that explains how a selected published category-minute figure was produced.

Its purpose is simple:

**Every published number should have an explanation that Adwoa can inspect.**

## What I built

I developed SCOREBOARD RECEIPT as an interactive reporting application using the existing Module 5B PostgreSQL database.

The application discovers available categories and reporting minutes directly from the database rather than maintaining a hardcoded list of the original four categories.

For a selected category and minute, it provides:

- The published views, cart additions and purchase counts.
- An independent reconstruction of those counts from accepted event records.
- The difference between the published and reconstructed figures.
- The number of accepted events contributing to the result.
- The source files that contributed to the published activity.
- The individual event identifiers, source filenames and source-line positions.
- Conflicting event versions, displayed separately from accepted activity.
- Pipeline-wide batch reconciliation totals.
- Pipeline-wide quarantine reasons.

The application also provides interactive controls to search event identifiers, filter activity types, inspect contributing source files and examine conflicting versions.

### How it works

The application uses the existing database objects:

| Existing database object | How SCOREBOARD RECEIPT uses it |
|---|---|
| `streaming.live_scoreboard` | Retrieves the published category-minute figures. |
| `streaming.valid_events` | Independently reconstructs accepted activity. |
| `streaming.raw_events` | Traces accepted and conflicting event versions to their source files and lines. |
| `streaming.quarantine` | Shows pipeline-wide quarantine reasons. |
| `streaming.processed_batches` | Shows pipeline-wide source reconciliation and batch classifications. |

All investigation queries run in a read-only, consistent database transaction.

The application does not modify incoming records, accepted events, the published scoreboard, streaming checkpoints or existing database transactions.

It does not require another database, streaming engine or external reporting service.

### Evidence from the first real investigation

I selected the Phones and Accessories category for 19 December 2026 at 23:08 UTC.

The existing published scoreboard contained the following figures:

| Activity | Published | Independently reconstructed | Difference |
|---|---:|---:|---:|
| Views | 1,233 | 1,233 | 0 |
| Cart additions | 179 | 179 | 0 |
| Purchases | 40 | 40 | 0 |
| **Total** | **1,452** | **1,452** | **0** |

The source-file investigation independently identified 60 contributing files containing 1,452 accepted events.

The results were:

- Published and reconstructed counts matched.
- All 1,452 accepted events were accounted for in the source-file breakdown.
- No unexplained difference remained.

The SQL investigation returned `receipt_status = PASS`.

### Validation

The initial automated test suite contains ten focused tests.

All ten passed, covering:

- Dynamic category discovery.
- Reporting-minute discovery for the selected category.
- UTC timestamp handling.
- Invalid and timezone-free timestamp rejection.
- Published and reconstructed count differences.
- Duplicate event identifiers.
- Missing scoreboard records.
- Source-file reconciliation.
- Successful receipt validation.

The application also started successfully and reported read-only database access.

The automated tests establish the report's validation rules. The first real SQL investigation establishes the correctness of the selected historical scoreboard example.

Full browser-to-database integration and visual verification across all categories remain part of the final acceptance checks. They are not being presented as completed measurements.

## What it is worth to Nana

SCOREBOARD RECEIPT makes the live scoreboard more accountable.

Nana does not need to rely solely on a number displayed on a screen. Her analyst can investigate the records behind that number and explain where the activity originated.

This is particularly valuable during promotions, when the business may need to question an unexpected increase or decrease in views, cart additions or purchases.

For Adwoa, it reduces the manual work required to trace a published figure back to its contributing records.

It also provides a consistent way to investigate discrepancies without changing the live processing pipeline.

The improvement supports the recommendation in the one-page client memo: Nana should be able to rely on the published shopper figures while retaining the ability to investigate their underlying records.

It does not replace the existing duplicate-protection mechanisms, Finance reconciliation or freshness monitoring. It adds an explanation and investigation capability to the figures those existing controls produce.

The application also discovers categories from the database. When a new category is successfully accepted by the upstream ingestion process and appears on the scoreboard, the receipt can discover it without maintaining another category list.

This is useful as Kloud Kart introduces additional product categories, although the upstream product and category resolution rules must also support each new category.

## What it cost

The improvement uses the existing PostgreSQL database and Python environment.

No additional cloud service, paid product, database table or streaming infrastructure was introduced.

The work required:

- A read-only database investigation layer.
- An interactive reporting interface.
- Independent scoreboard reconstruction queries.
- Source-file and event-level traceability.
- Focused automated validation tests.
- Documentation and acceptance checks.

The main ongoing cost is maintaining the reporting application as the database schema evolves.

The application also retrieves event-level evidence for the selected category-minute. Large reporting periods would require additional pagination or export controls, so the initial implementation deliberately focuses on one minute at a time.

The improvement does not establish that every source occurrence can be attributed to an individual category-minute. Duplicate and quarantine totals are preserved at their available batch or source level rather than being assigned to a minute without supporting evidence.

SCOREBOARD RECEIPT therefore improves the explainability of Nana's published figures without claiming that it replaces the underlying controls or proves more than the stored evidence supports.