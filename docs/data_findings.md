# Data findings — Kloud Kart

## Summary

I inspected 60 shopper activity files from 17 December 2026. All 4,776 lines reconcile. The main risk to Nana is counting the same purchase twice or losing it when two different events share an ID. In file 46, two rows have identical details for a GHS 2,702.68 purchase under different IDs. One of those IDs also appears on a grocery view in file 29.

Of 128 complete rows labelled as purchases, 123 remain candidates, four have field problems and one has a conflicting ID. The 123 include one of the two matching rows in file 46. Finance has not confirmed a daily total. These figures describe the supplied files only.

I used Job 01 to inspect file structure and Job 02 to profile complete rows on 18 December 2026. I checked the exceptions against the original CSV lines and the supplied generator. Both jobs read the source files without changing them. The findings below distinguish what I checked from controls still to be built.

## Reconciliation

Each row enters one group. The delta column shows how many rows leave the running balance at each stage. All exceptions remain traceable in the source.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| All source lines | 4,776 | — | 60 files, numbered 000002 through 000061 |
| Data rows | 4,718 | −58 | 58 files had a header. Two began with an event. |
| Complete rows | 4,708 | −10 | Ten rows contained 4 to 11 fields. |
| After setting aside additional exact copies | 4,682 | −26 | Count each identical line once for diagnosis. |
| After setting aside conflicting IDs | 4,658 | −24 | Both versions of each of 12 IDs require review. |
| Remaining candidates | 4,529 | −129 | Other rows with one or more field problems. |

**Check by event type.** Counts below cover the 4,708 complete rows only. The event names follow the generator's definitions.

| Outcome | Views | Cart adds | Purchases | Total |
|---|---:|---:|---:|---:|
| Candidate | 3,841 | 565 | 123 | 4,529 |
| Conflicting ID | 22 | 1 | 1 | 24 |
| Additional exact copy | 21 | 5 | 0 | 26 |
| Other field review | 109 | 16 | 4 | 129 |
| **Total** | **3,993** | **587** | **128** | **4,708** |

**Why 133 field problems become 129 rows.** File 7, line 62 has both a missing product and an invalid quantity. That leaves 132 affected rows. Two were already counted as exact repeats and one as an ID conflict. The remaining 129 enter field review. No row is subtracted twice.

There are 4,680 distinct readable event IDs across all data rows and 4,670 among complete rows. The ten truncated rows account for the difference. The identity comparisons below use complete rows.

## Findings, ranked by risk

I ranked risks to purchase counts and amounts first, followed by risks to the category scoreboard and session analysis. Scales can overlap across findings. File numbers refer to the sequence in the filename, and line numbers include any header.

### F-01: Reused IDs and matching purchases — Severity: Critical

- **What it is:** One ID can describe different events. Different IDs can also carry identical values in every other field.
- **How I detected it:** I compared the full lines for each ID, then compared all fields after the ID across different IDs.
- **Scale:** 12 conflicting IDs cover 24 rows. Separately, 18 groups covering 37 rows match on everything except ID. The groups overlap with other findings.
- **Effect on the client's number:** File 46, lines 29 and 44 each show one purchase of product 9008 for GHS 2,702.68. Counting both could add one purchase and GHS 2,702.68. The ID on line 44, `e-a86171160dac1`, also identifies a grocery view in file 29, line 10.
- **What I did about it:** I separated both versions of each conflicting ID and flagged matching content for investigation. I kept the other purchase on line 29 visible as a candidate.
- **Residual risk:** Arrival order cannot establish which version is correct. Two real actions may also have identical details. A rule that drops every matching row could suppress genuine activity.

### F-02: Extra copies inflate the scoreboard — Severity: Critical

- **What it is:** Some complete event lines occur more than once.
- **How I detected it:** I grouped by the original line and counted occurrences after the first, ordered by filename and line number.
- **Scale:** 26 extra copies comprise 21 views and five cart adds. None was a purchase in this sample.
- **Effect on the client's number:** Counting those copies inflates interest in the promotion. A re-upload could repeat purchases too.
- **What I did about it:** I counted the extra copies separately and excluded them from the candidate balance.
- **Residual risk:** The live job still needs a replay test proving that neither stored events nor category totals increase on a re-upload.

### F-03: Inconsistent event names hide purchases — Severity: High

- **What it is:** The feed uses 11 spellings for three shopper actions.
- **How I detected it:** I grouped the original labels and checked their meaning against the generator's view, cart and purchase lists.
- **Scale:** 2,280 variants include 1,983 views, 233 cart adds and 64 purchases. The 64 purchase variants comprise 23 `PURCHASE`, 20 `Purchase` and 21 `checkout`.
- **Effect on the client's number:** Counting only the literal label `purchase` would find 64 of the 128 purchase-labelled rows before duplicate checks.
- **What I did about it:** I mapped known spellings to the three actions for the report and kept the original labels.
- **Residual risk:** The generator uses `checkout` for a purchase. The storefront team should confirm that meaning before applying it to a different feed.

### F-04: Missing or misleading prices and quantities — Severity: High

- **What it is:** Some prices are absent or formatted as text. Some quantities are zero or negative. Two currency units are in use.
- **How I detected it:** I checked price text, currency and positive whole quantities separately. I converted pesewas to cedis for comparison.
- **Scale:** 20 missing prices comprise six blanks, nine `null` and five `N/A`. Another 14 contain a currency prefix or a thousands separator. There are nine zero and 22 negative quantities. Of 51 prices in pesewas, one belongs to a purchase.
- **Effect on the client's number:** File 10, line 33 lacks a purchase price. File 51, line 41 has quantity −1. In file 25, line 21, 19,345 pesewas means GHS 193.45 per unit. Reading it as cedis would overstate that price 100 times.
- **What I did about it:** I flagged missing and nonstandard prices separately and retained the original values. I flagged invalid quantities without treating them as returns.
- **Residual risk:** Removing a prefix or comma may produce a readable but incorrect amount. A missing price does not by itself prove that a purchase never occurred.

### F-05: Missing event times and delayed events affect the reporting day — Severity: High

- **What it is:** Some events have no usable time. Others describe activity well before the file was written.
- **How I detected it:** I parsed the four observed time formats and compared event time with the filename time, assuming UTC for timestamps without an offset and for filenames.
- **Scale:** Of 4,708 complete rows, two times were blank and ten were invalid. Of 4,696 with usable times, 4,509 were within one minute, 164 were over one and up to 30 minutes, and 23 were over 30 minutes. Four of the 23 exceeded 24 hours.
- **Effect on the client's number:** File 29, line 42 shows a purchase with no reliable reporting day. Four purchases appeared over one and up to 30 minutes late. A one-minute cutoff could miss all four.
- **What I did about it:** I kept invalid times separate from valid older events and counted purchases by age band. I did not substitute file time for a missing purchase time.
- **Residual risk:** No purchase exceeded 30 minutes in this sample. A longer run may contain one. Filename time only approximates arrival, and the live late-event policy still needs testing.

### F-06: Truncated records hide shopper actions — Severity: High

- **What it is:** Ten source lines end before all required fields are present.
- **How I detected it:** I parsed quoted CSV fields and compared each row's width with its file layout.
- **Scale:** Ten rows contain four to eleven fields. Six still identify a view. Four end before the event type.
- **Effect on the client's number:** Dropping all ten loses evidence of six views. The other four could include purchases.
- **What I did about it:** I retained the filename, line number and original text in the inspection output and counted the ten separately.
- **Residual risk:** The four unidentified actions cannot be reconstructed reliably from these files. The live job needs to retain them for review.

### F-07: Product and category errors distort comparisons — Severity: High

- **What it is:** Product IDs can be blank or outside the catalogue. Some categories disagree with the product even after spelling differences are removed.
- **How I detected it:** I reconstructed the generator's product-to-category mapping and compared it with trimmed, case-normalised labels, treating `&` as `and`.
- **Scale:** 24 rows lack a product and ten have an unknown product. Of 26 nonstandard category labels, 22 disagree with the product, affecting 20 views and two cart adds.
- **Effect on the client's number:** A category can appear to attract more shoppers than it did. File 49, line 22 records a Fashion purchase with no product ID.
- **What I did about it:** I separated simple spelling differences from catalogue disagreements and flagged missing and unknown products independently.
- **Residual risk:** The supplied catalogue describes the simulator. Correcting a real promotional category would require the relevant product record for that date.

### F-08: Missing headers can hide the first event — Severity: Medium

- **What it is:** Two files begin immediately with data.
- **How I detected it:** I compared the first record of each file with the expected field names.
- **Scale:** Files 33 and 34 lack headers. The other 58 have the standard header.
- **Effect on the client's number:** Skipping the first line of every file would lose a Phones and Accessories view and a Fashion cart add.
- **What I did about it:** I included both first events in the data count and removed only recognised headers from this snapshot.
- **Residual risk:** No file contained the optional extra column in this run. Future column changes still need a live test.

### F-09: Missing sessions weaken shopper journey analysis — Severity: Medium

- **What it is:** Some events cannot be linked to a shopping session.
- **How I detected it:** I checked the session field independently of the customer field.
- **Scale:** 32 complete rows lack a session ID, comprising 29 views and three cart adds.
- **Effect on the client's number:** Those actions can contribute to category totals, but they cannot reliably show which shoppers moved from viewing to adding an item.
- **What I did about it:** I flagged the missing sessions without assigning them all to a single invented shopper.
- **Residual risk:** Any later report on individual shopping journeys must disclose the missing links.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| 2,005 missing customer IDs | The customer appears untraceable. | The feed permits anonymous shopping. Rejecting these rows would remove 51 purchase-labelled records. |
| 456 rows list Lagos | The retailer is based in Ghana. | Lagos is an allowed source city. Geography alone does not invalidate the eight purchase-labelled rows in this group. |
| Four cities contain commas | A simple comma split produces extra fields. | The values are correctly quoted. A CSV reader keeps each city in one field. |
| 51 prices use GHp | The amounts look unusually large. | The unit is pesewas. Dividing by 100 converts them to cedis. |
| Four timestamp formats | A single date pattern fails on valid events. | The standard format covers 3,747 rows. The other 949 usable values comprise 617 with an offset, 253 in epoch milliseconds and 79 in day-first format. |
| Four nonstandard category labels agree after normalisation | The wording differs from the catalogue. | Their meaning is unchanged. The other 22 disagreements remain flagged in F-07. |

## Could not verify

- **Daily purchases against Finance.** The capture covers roughly three minutes of file generation. It contains no independent Finance total or order reference that resolves the disputed purchase.
- **Which matching events are genuine.** The source alone cannot settle all 18 groups with identical details under different IDs. I did not subtract those groups from the balance.
- **Live freshness and late-event recovery.** The files do not record when each event became queryable. Measuring the 30-second target requires a live run. Job 00 confirmed two CPUs and 4 GiB of memory for the Spark container.
- **Duplicate safety after a failure or re-upload.** These jobs inspected files. The streaming job still needs to demonstrate that both event records and scoreboard counts reconcile after replay and recovery.
