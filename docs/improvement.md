# Improvement beyond the brief: Scoreboard receipt

## The problem it solves

During a promotion, Nana needs to know whether a sudden increase in purchases reflects genuine shopper activity or repeated records.

A scoreboard showing 40 purchases gives her a figure without explaining which events support it. Investigating the figure manually takes time while the promotion is still running.

If the number is inflated, Nana could continue an ineffective offer or make an unnecessary stock decision.

## What I built

I built a read-only scoreboard receipt that allows an analyst to select a category and reporting minute and investigate the published figures.

The receipt discovers the available categories and reporting minutes from the live scoreboard. For each selection, it:

- Reconstructs views, cart additions and purchases from accepted shopper events.
- Compares reconstructed activity with the published scoreboard.
- Checks that accepted event identifiers are unique.
- Reconciles the number of events contributed by each source file.
- Shows the supporting event identifiers, product identifiers and source-line positions.
- Identifies late activity and conflicting event versions.

The receipt also displays duplicate, conflict and quarantine summaries for the wider pipeline. These remain separate because rejected and repeated records cannot always be attributed reliably to a particular category and minute.

I investigated Phones and Accessories on 19 December 2026 at 23:08 UTC.

| Activity | Published | Reconstructed | Difference |
|---|---:|---:|---:|
| Views | 1,233 | 1,233 | 0 |
| Cart additions | 179 | 179 | 0 |
| Purchases | 40 | 40 | 0 |
| Total | 1,452 | 1,452 | 0 |

All 1,452 accepted events had distinct identifiers. Their contributions reconciled across 60 source files.

The investigation succeeded using the restricted analyst account. The account could read the approved reporting views without direct access to the underlying operational tables or permission to change the records.

Ten automated tests passed, including checks for missing scoreboard entries, duplicate identifiers, incorrect activity counts and inconsistent source-file totals. All nine reconciliation checks also passed against the live database for the selected minute.

## What it is worth to Nana

Nana can ask her analyst to investigate an unexpected movement in shopper activity before changing a promotion.

For the minute examined, all 40 reported purchases were supported by distinct accepted purchase events. The investigation found no unexplained difference between the published figures and the underlying accepted activity.

The receipt gives the team a way to distinguish a genuine increase in recorded activity from a counting discrepancy and trace unexpected figures back to their supporting records.

It also allows an analyst to investigate the scoreboard without receiving permission to change the underlying shopper data.

The receipt verifies recorded shopper activity. Confirmation of completed sales and their financial value still requires independent Finance records.

## What it cost

The improvement required three additional read-only reporting views, a local browser interface, a reconciliation query and automated tests.

It uses the existing analytics database and requires no additional paid service, database server or cloud subscription.

Each investigation requires additional database processing. Restricting the investigation to one category and reporting minute limits the amount of detailed information returned.

The main ongoing cost is maintaining the reporting views and validation rules when the database structure or scoreboard eligibility rules change.

I have not measured staff time saved or a financial return from the improvement.