# ADR-005 — Keep the 5A warehouse outside the live reporting pipeline

**Status** Proposed for adoption in 5B  
**Date** 18 December 2026  
**Decision owner** Lab 5B data engineer

## Context

The cohort_1 handover describes nine tagged snapshots and 96,565,517 historical views, cart additions and purchase events. The historical window ends at 1 October 2026 UTC, exclusive. The simulator has no proven continuity with that history. The existing live schema has event IDs but no order IDs.

## Decision

Build the 5B scoreboard exclusively from eligible live events. Retain the 5A handover and evidence in 5A for separately authorised historical comparisons.

## Alternatives considered

- Import history into PostgreSQL. This could give analysts one query for both periods. It would introduce an unverified relationship between event identities and make a live replay harder to reconcile.
- Mount the 5A warehouse read-only. This could support direct comparisons. It introduces a runtime dependency and access requirements without improving live freshness or proving daily Finance agreement.

## Consequences

The stream can start and recover independently. A historical comparison requires a separate step. Verify the snapshot IDs and compare like periods and measures first. Mixing periods could lead Nana to misread a promotion. Revisit this decision if a combined report is required and the source keys, product mapping and coverage have been verified.

Compare live purchase actions to Finance only after agreeing the business date, timezone, close, unit, cancellations, returns and treatment of late changes. Obtain a reliable order link if Finance counts orders.
