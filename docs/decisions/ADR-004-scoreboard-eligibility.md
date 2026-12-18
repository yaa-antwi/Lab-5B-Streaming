# ADR-004: Count identifiable actions and review unreliable financial fields separately

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineer

## Context

Nana needs to see when shoppers add items to their carts without checking out. Job 02 placed 4,529 rows in its candidate group. Another 129 required field review, including one purchase each with a missing price, missing product, invalid quantity and invalid timestamp. These problems affect different questions.

## Decision

Count one action for each unambiguous event with a valid ID, a usable event time, a recognised action and a resolvable category. Keep field problems visible, withhold unreliable amounts from financial use and present purchase counts as provisional until Finance reconciles them.

## Alternatives considered

### Alternative A: Accept only the Job 02 candidate group

- **How it would work:** Exclude every row with any field problem.
- **Why it is attractive:** A single rule is easy to explain and audit.
- **Why rejected:** It would remove 118 identifiable shopper actions, including three purchase-labelled rows, even though their time, action and category can be established.

### Alternative B: Supply missing values automatically

- **How it would work:** Use file time for missing event time and default a missing price or quantity.
- **Why it is attractive:** Fewer exceptions interrupt reporting.
- **Why rejected:** Invented times can move purchases between days. Default prices or quantities can create false amounts.

## Consequences

- **What this buys:** Normalise the 11 supplied action labels, parse the four time formats in UTC and count one event regardless of quantity. For a known product use the simulator catalogue category and flag disagreements. For an absent or unknown product use a recognised source category and flag the product. Keep anonymous shoppers and flag missing sessions for journey analysis.
- **What this costs:** Preserve field issues beside countable events. Convert valid whole pesewas to cedis with decimal arithmetic. Keep invalid amounts, nonstandard price text and invalid quantities out of financial calculations pending review. Quarantine malformed lines, unresolved IDs, times, actions or categories with original text, location and reason.
- **What it costs the client if I am wrong:** A wrong fallback category could exaggerate demand. A purchase action may never settle. Never describe the category count as paid orders or revenue.
- **What would make me revisit this:** A different catalogue, a change to the meaning of checkout, or a discrepancy with Finance.

## What this survives

The reference calculation on the 60 files reconciled 4,718 data rows to 10 structural failures, 26 additional copies, 24 disputed versions, 11 further invalid times and 4,647 countable actions. The twelfth invalid time was already in the disputed group. The additional 118 actions comprise 99 views, 16 cart adds and three purchases.

| Category | Views | Cart adds | Purchase actions |
|---|---:|---:|---:|
| Phones and Accessories | 1,271 | 181 | 40 |
| Appliances | 904 | 138 | 40 |
| Fashion | 893 | 127 | 19 |
| Groceries | 872 | 135 | 27 |
| **Total** | **3,940** | **581** | **126** |

Reproduce from the project root with `python tests/reference_counts.py` against the unchanged snapshot. The output is in the `evidence\reference_counts_2026-12-18.txt`. The checker reads each file as supplied and compares final results across input orders. It does not measure freshness or confirm Finance's total.
