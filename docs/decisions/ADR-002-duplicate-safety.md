# ADR-002: Count each unambiguous event once and withdraw disputed contributions

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineer

## Context

Job 02 found 26 extra copies and 12 IDs attached to 24 different records. Another 18 groups matched on all fields except the ID. An afternoon re-upload creates new filenames and new batch IDs. Batch tracking alone cannot recognise those events.

File 46, lines 29 and 44 contain identical purchase details. The ID on line 44 also appears on a grocery view in file 29. A rule based on arrival order can change which action Nana sees.

## Decision

Keep one raw business record per event ID with evidence of each distinct version, and let only eligible IDs contribute to the scoreboard. Treat repeats as no-ops, block disputed versions and correct any earlier contribution in the same transaction.

## Alternatives considered

### Alternative A: Keep the first row for every ID

- **How it would work:** Ignore every later insert with the same ID.
- **Why it is attractive:** A single unique key handles unchanged re-uploads cheaply.
- **Why rejected:** The grocery view wins in one file order and the purchase wins in the other. Neither order proves which row is genuine.

### Alternative B: Collapse every matching set of fields across IDs

- **How it would work:** Discard the ID and keep one copy of each remaining set of values.
- **Why it is attractive:** It catches the matching purchase in file 46.
- **Why rejected:** Two distinct views can have identical details within the time precision supplied. The capture has six matching view groups even after conflicting IDs are held.

## Consequences

- **What this buys:** Compare the 12 parsed source values, excluding filenames, arrival times and optional experiment assignment. Retain the original line and location. Count identical copies once. For a valid ID with conflicting complete versions, hold every version until resolved. After that check, hold matching purchases under multiple surviving IDs for review. Keep distinct views and cart adds under distinct valid IDs.
- **What this costs:** Store evidence for disputed versions and index the purchase comparisons. Re-evaluate both old and new groups on changes. An earlier count can decrease when a conflict arrives or increase when an ambiguity clears.
- **What it costs the client if I am wrong:** Genuine actions may be withheld. In this capture 22 view rows, one cart row and one purchase row are disputed. Operations must surface unresolved purchases to Finance before reporting a final daily count.
- **What would make me revisit this:** A reliable order reference, a source correction sequence or proof that legitimately identical purchases are frequent.

## What this survives

The reference calculation kept the same 4,647 event IDs and 156 non-empty minute/category/action counts when file order was reversed, when the supplied generator re-uploaded 30 files under new names, and when all files were repeated in memory. Line 29 of file 46 counted once. Both versions of the ID on line 44 were held.

Run `python tests/reference_counts.py --check-replay` from the project root on a stopped capture. The generator writes copies to a temporary folder. It cannot establish live transaction safety. Verify that a replay changes neither raw event membership nor any scoreboard bucket, including after a restart. A queue switch must retain the same identity rules across different offsets.
