# Data findings — Kloud Kart

## Summary

I examined 60 shopper activity files generated for cohort_1 on 19 December 2026. The files contained 4,718 data records. Every record was accounted for.

After separating incomplete records, conflicting identifiers, identical repeats and unusable event times, 4,647 distinct events remained eligible for the scoreboard. These comprised 3,940 views, 581 cart additions and 126 purchases.

The greatest risks were counting disputed purchases, misinterpreting monetary units and assigning activity to incorrect categories.

One purchase could have overstated its value by GHS 38,303.10. Another 22 events were assigned to categories that disagreed with the simulator's reference catalogue, even though overall activity totals balanced.

Of the 126 eligible purchases, 124 had usable prices and quantities, giving a calculable source amount of GHS 288,714.25. Two purchase amounts remained unresolved.

The streaming implementation addresses the identified problems through record validation, duplicate protection, conflict handling, monetary unit conversion, category normalisation and targeted scoreboard recalculation.

The findings in this document relate to the original 60-file investigation. Subsequent load tests and incident recovery datasets are reported separately.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Physical source lines | 4,776 | N/A | All lines across 60 files |
| Data records | 4,718 | -58 | Excluded identified headers |
| Structurally complete records | 4,708 | -10 | Separated truncated records |
| Records without conflicting identifiers | 4,684 | -24 | Separated all versions of 12 disputed identifiers |
| Records after identical repeats | 4,658 | -26 | Retained one occurrence of each identical event |
| Eligible scoreboard events | 4,647 | -11 | Separated remaining records without usable event times |
| Unaccounted records | 0 | N/A | Every source record assigned an outcome |

The 4,647 eligible events contained 4,647 distinct event identifiers.

| Activity | Events |
|---|---:|
| Views | 3,940 |
| Cart additions | 581 |
| Purchases | 126 |
| Total | 4,647 |

Of the 128 structurally complete purchase records, one had a conflicting identifier and another had an unusable event time. This left 126 eligible purchase events on 19 December 2026.

The findings below can overlap. The reconciliation assigns each record a single outcome to prevent double-counting exceptions.

## Findings, ranked by risk

### F-01: Conflicting and repeated event identifiers — Severity: High

- **What it is:** Some events appeared more than once. Others shared an identifier despite describing different shopper activity.

- **How I detected it:** I grouped complete records by event identifier, compared their original contents and checked whether the occurrences arrived in the same file or different files.

- **Scale:** 25 identifiers appeared in 51 identical records, including 26 additional copies. A further 12 identifiers appeared in 24 conflicting records across different files.

- **Effect on the client's number:** Counting every copy would inflate shopper activity. One disputed identifier represented both a grocery view and a phone accessories purchase worth GHS 2,702.68. Keeping the first or last record changed whether that purchase appeared.

- **What I did about it:** I retained one occurrence of each identical event and excluded every version of a conflicting identifier from eligible activity. The streaming implementation uses event identifiers and payload fingerprints to distinguish identical duplicates from conflicting versions. When a conflict is discovered after an event has already been accepted, the earlier contribution is removed from the affected scoreboard period. A committed batch ledger prevents previously committed batches from being applied again during recovery.

- **Residual risk:** The pipeline cannot determine which conflicting version represents the original shopper action without authoritative source information. Disputed activity remains excluded until the conflict can be resolved.

### F-02: Monetary values recorded in different units — Severity: High

- **What it is:** Some prices were supplied in Ghana cedis and others in pesewas.

- **How I detected it:** I grouped records by currency, converted pesewas to cedis and compared purchase amounts before and after conversion.

- **Scale:** 51 of the 4,708 complete records used pesewas, including one purchase.

- **Effect on the client's number:** Two units priced at 19,345 pesewas each were worth GHS 386.90. Reading the supplied number as cedis would produce GHS 38,690.00, overstating the purchase by GHS 38,303.10.

- **What I did about it:** I converted pesewa prices to cedis before calculating amounts and used decimal arithmetic. The streaming implementation normalises supported monetary units while retaining the original record content for investigation.

- **Residual risk:** A price carrying the wrong currency label could still produce an incorrect amount. Independent financial reconciliation remains necessary.

### F-03: Unusable prices and quantities — Severity: High

- **What it is:** The feed contained missing prices, missing-value markers, formatted price strings and zero or negative quantities.

- **How I detected it:** I checked whether prices could be interpreted as positive monetary values and whether quantities were positive whole numbers. I compared potentially recoverable formatted prices with the reference catalogue.

- **Scale:** 34 complete records had invalid or non-standard prices and 31 had non-positive quantities. There was no overlap, giving 65 affected records. Two eligible purchases had unusable amounts.

- **Effect on the client's number:** One purchase had a missing price and another had a quantity of -1. Including unsupported amounts would distort purchase value. Removing both events entirely would understate recorded purchase activity.

- **What I did about it:** I separated purchase activity from monetary eligibility. Of 126 eligible purchases, 124 had calculable amounts totalling GHS 288,714.25. All 13 formatted prices remaining among the eligible events disagreed with their reference prices, so I did not silently repair them. The streaming implementation retains otherwise eligible purchase events while excluding unusable prices and quantities from monetary calculations.

- **Residual risk:** The two unresolved purchase amounts require confirmation. The calculable source amount cannot establish the final Finance total.

### F-04: Inconsistent activity names — Severity: High

- **What it is:** The same shopper action appeared under different names and capitalisation.

- **How I detected it:** I counted the original activity names and compared them with the three business activities used by the scoreboard.

- **Scale:** Eleven different spellings represented 3,993 views, 587 cart additions and 128 purchases across structurally complete records.

- **Effect on the client's number:** Matching only the exact names `view`, `add_to_cart` and `purchase` would miss 1,983 views, 233 cart additions and 64 purchase records. Half of the recorded purchase activity would be missed before other quality checks.

- **What I did about it:** I mapped recognised spellings to the three business activities while retaining the original values. All observed activity names were recognised. The streaming implementation quarantines unrecognised activity names rather than assigning them to an unsupported business activity.

- **Residual risk:** New legitimate activity names may remain outside the scoreboard until their meaning is confirmed and the supported mapping is updated.

### F-05: Shopper activity assigned to incorrect categories — Severity: High

- **What it is:** Some category names differed only in spelling. Other records assigned known products to incorrect categories.

- **How I detected it:** I standardised category spelling and compared product identifiers against the catalogue reconstructed from the supplied feed simulator.

- **Scale:** 22 eligible events across 14 products disagreed with their reference categories. These comprised 20 views and two cart additions.

- **Effect on the client's number:** Phones and Accessories had ten more views and one more cart addition than the reference comparison supported. Nana could misjudge the performance of a promotion even when overall activity totals were correct.

- **What I did about it:** I compared the reported categories with a reference reconstruction. The streaming implementation uses the simulator's product-to-category mapping for recognised products and retains a recognised supplied category where no matching product is available. Original category values remain available for investigation. Overall views, cart additions and purchases remained unchanged.

- **Residual risk:** The simulator's catalogue is a diagnostic reference, not a verified production catalogue. A maintained product reference is necessary to confirm category assignments in a production environment.

| Category | Reported views | Reference views | Reported cart additions | Reference cart additions | Purchases |
|---|---:|---:|---:|---:|---:|
| Appliances | 897 | 904 | 137 | 138 | 40 |
| Fashion | 896 | 893 | 127 | 127 | 19 |
| Groceries | 866 | 872 | 135 | 135 | 27 |
| Phones and Accessories | 1,281 | 1,271 | 182 | 181 | 40 |
| Total | 3,940 | 3,940 | 581 | 581 | 126 |

### F-06: Late events and activity crossing business days — Severity: High

- **What it is:** Events sometimes reached the landing folder long after the shopper acted. Some belonged to the previous business day.

- **How I detected it:** I compared each usable event timestamp with its file modification time and measured the impact of alternative age thresholds on distinct scoreboard candidates.

- **Scale:** 168 eligible events were more than 30 seconds old, including four purchases. Twenty-two were more than 30 minutes old. Four views belonged to the previous day. The oldest event was approximately 30 hours old.

- **Effect on the client's number:** Rejecting events older than 30 seconds would remove four purchases, three from Appliances and one from Groceries. Assigning activity to the day it arrived would move four views into the wrong day.

- **What I did about it:** I retained the original event date and measured how many events and purchases each proposed threshold would affect. The streaming implementation classifies events arriving more than 30 minutes after their event time as late but does not discard otherwise valid events. It recalculates affected minute and category totals using accepted raw events, including periods belonging to previous business days. Event age is kept separate from the 30-second file-to-queryable freshness requirement.

- **Residual risk:** No purchase in this sample was more than 30 minutes old, but future purchases could arrive later. Previously reported daily totals may change when delayed events arrive. Finance has not supplied a formal business-day closing and correction policy.

| Event age threshold | Older events | Older purchases |
|---|---:|---:|
| 30 seconds | 168 | 4 |
| 5 minutes | 157 | 3 |
| 15 minutes | 100 | 2 |
| 30 minutes | 22 | 0 |
| 1 hour | 22 | 0 |
| 24 hours | 4 | 0 |

### F-07: Missing and invalid event timestamps — Severity: High

- **What it is:** Events arrived with missing dates, impossible dates and text that could not be interpreted as a timestamp.

- **How I detected it:** I checked the four supported timestamp representations and counted values that failed conversion.

- **Scale:** 12 complete records had unusable timestamps. One was already classified as a conflicting identifier, leaving 11 additional exceptions, including one purchase.

- **Effect on the client's number:** A purchase without a usable time cannot be assigned confidently to a business day or promotion minute. Substituting its arrival time could shift it into the wrong reporting period.

- **What I did about it:** I retained the original values and separated events without a usable timestamp from the eligible scoreboard. I counted the overlapping conflict only once in the investigation reconciliation. The streaming implementation normalises supported timestamps to UTC and quarantines records with unusable event times.

- **Residual risk:** The affected purchase cannot be allocated to its correct business day without additional source information.

### F-08: Incomplete records and missing file headers — Severity: Medium

- **What it is:** Some records ended before all expected fields were present. Two files arrived without a header.

- **How I detected it:** I inspected physical lines, identified headers by their contents and counted fields while allowing commas inside quoted values.

- **Scale:** Ten records were truncated. Six could be identified as views and four lacked enough information to establish the activity. The two headerless files contained 224 complete records.

- **Effect on the client's number:** Skipping the first line of every file would lose two valid events. Accepting incomplete rows without inspection could produce misleading activity counts.

- **What I did about it:** I preserved the first data record in headerless files and separated all ten truncated records for investigation. The six identifiable views remained outside the eligible scoreboard. The streaming implementation recognises supported headers by their contents, preserves data records in headerless files and quarantines structurally incomplete records with their original contents and rejection reasons.

- **Residual risk:** The four unclassifiable records could include purchase activity. Their missing fields cannot be reconstructed reliably from the available records.

### F-09: Missing and unrecognised product identifiers — Severity: Medium

- **What it is:** Some shopper events had no product identifier or referred to a product absent from the reference catalogue.

- **How I detected it:** I compared eligible events with the 26 products in the supplied simulator's catalogue.

- **Scale:** 24 eligible events had no product identifier. A further ten referenced ten unknown products. Together these affected 28 views, five cart additions and one purchase.

- **Effect on the client's number:** Removing these events would understate shopper activity. Their product and category attribution cannot be independently confirmed, including one purchase worth GHS 299.11.

- **What I did about it:** I retained the reported activity and recognised category where available and identified records without a matching product separately. The streaming implementation does not reject otherwise eligible events solely because their product identifier is missing or absent from the simulator's catalogue.

- **Residual risk:** The reported category may be incorrect. A current and authoritative product reference is needed to resolve these records.

### F-10: Missing session identifiers — Severity: Medium

- **What it is:** Some events could not be linked to a shopping session.

- **How I detected it:** I counted missing session identifiers by recognised event type.

- **Scale:** 32 complete records were affected, comprising 29 views and three cart additions. No purchase records were affected.

- **Effect on the client's number:** Nana can still see the activity, but an analyst cannot reliably establish whether these views and cart additions came from the same shopping journey.

- **What I did about it:** I preserved otherwise eligible events in the activity counts and identified the missing session information separately. The streaming implementation does not reject an otherwise eligible shopper event solely because its session identifier is missing.

- **Residual risk:** Session-level conversion and abandonment analysis will remain incomplete for the affected records.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| File numbering begins at 000002 | The first file appears to be missing. | The supplied generator increments its initial sequence before writing. Its 60-file total matches the files received. |
| 2,005 complete records have no customer identifier | A large share of activity appears to have missing customer data. | The feed permits anonymous shopping. A missing customer identifier alone does not invalidate a shopper action. |
| Twelve records contain quoted commas | A simple comma split suggests additional fields. | Four commas occur inside city values and eight inside price values. The CSV structure remains valid, although the affected prices require separate checks. |
| Multiple valid timestamp formats | The values appear inconsistent. | Standard dates, timestamps with offsets, epoch milliseconds and day-first dates can be interpreted consistently in UTC. |
| Some prices are in pesewas | The amounts appear unusually large. | Pesewas are a legitimate monetary unit when converted correctly to Ghana cedis. |
| The optional experiment field is absent | A field supported by the generator appears to be missing. | The 60 files used the standard layout. The additional field is optional. |

## Could not verify

- Whether the 126 eligible purchase events and GHS 288,714.25 in calculable amounts agree with an independent Finance record for 19 December 2026. No Finance control total was supplied with this feed.

- Which version of each of the 12 conflicting event identifiers represents the original shopper action.

- Whether the four truncated records without an identifiable activity included purchases.

- The correct product attribution for the 34 events without a matching catalogue entry.

- Whether the simulator's product catalogue accurately represents Kloud Kart's production product catalogue.

- The correct monetary amounts for the two eligible purchases with unusable financial information.

- The exact cause of one event timestamp falling one millisecond after its file modification time. I retained it as a timing discrepancy rather than treating it as evidence of a separate shopper action.

- Whether the observed event-age distribution represents future promotions or extended feed interruptions. The sample was generated without normal pacing.