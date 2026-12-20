# Data findings — Kloud Kart historical and live shopper activity

## Summary

I compared Kloud Kart's historical promotion results from Module 5A with the independently reconciled live shopper sample from Module 5B.

The historical analysis covers 1 October 2024 to 30 September 2026. The live investigation covers 60 files generated on 19 December 2026.

The historical data contains 107,493,310 accepted shopper events. Of these, 96,565,517 represent the three activities measured by the live scoreboard.

The live sample contains 4,647 eligible shopper events, comprising 3,940 views, 581 cart additions and 126 purchases.

All 74 historical promotions recorded higher product views, cart additions, purchases, orders and sales after discounts than their matched ordinary periods. Across 72 flash sales, the median order result was approximately 16 times the usual number of orders.

Finance's corrections reduced reported sales for the Fashion promotion FS2603A by GHS 337,039.56.

The live investigation also identified differences in purchase activity across categories. Appliances recorded the highest purchase-to-view ratio at 4.42%, while Fashion recorded the lowest at 2.13%.

These results support further investigation of promotion performance, particularly in Fashion. They do not establish customer-level conversion, additional profit or the cause of changes in demand.

## Reconciliation

The historical and live populations cover different periods and remain separate throughout the analysis.

### Historical shopper activity

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Historical shopper events delivered | 107,923,388 | N/A | Combined storefront deliveries |
| After verified resends | 107,493,893 | -429,495 | Removed repeated deliveries matching original events |
| Accepted historical shopper events | 107,493,310 | -583 | Excluded records outside the agreed reporting period |
| After separating searches | 100,768,832 | -6,724,478 | Searches fall outside the live scoreboard measures |
| Comparable historical shopper events | 96,565,517 | -4,203,315 | Wishlist activity falls outside the live scoreboard measures |
| Unaccounted historical events | 0 | N/A | All source events accounted for |

Search and wishlist events remain part of the accepted historical dataset. They are excluded only from this three-activity comparison.

| Activity | Historical events |
|---|---:|
| Product views | 80,494,184 |
| Cart additions | 10,981,854 |
| Purchase events | 5,089,479 |
| Total comparable activity | 96,565,517 |

### Historical orders and Finance corrections

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Original order-line versions | 5,310,290 | N/A | All delivered order-line versions retained |
| Current order-line records | 5,089,479 | -220,811 | Earlier versions excluded from current-state reporting |
| Finance instructions received | 1,891 | N/A | Separate Finance instruction population |
| Distinct Finance instructions | 1,889 | -2 | Removed repeated instructions |
| Applied Finance instructions | 1,884 | -5 | Five instructions had no matching order line |

The original order-line versions remain available for investigation. Each distinct matched Finance instruction was applied once.

The historical promotion analysis covered 74 promotions and 1,200 reference products.

### Live shopper activity

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Physical source lines | 4,776 | N/A | Sixty source files |
| Data records | 4,718 | -58 | Recognised headers excluded |
| Structurally complete records | 4,708 | -10 | Truncated records separated |
| Records without disputed identifiers | 4,684 | -24 | Conflicting versions separated |
| Records after identical repeats | 4,658 | -26 | Additional identical copies excluded |
| Eligible live events | 4,647 | -11 | Remaining unusable timestamps excluded |
| Unaccounted live records | 0 | N/A | Every source record assigned an outcome |

One disputed event version also had an invalid timestamp. The initial diagnosis counted it under conflicting identifiers, while the streaming implementation placed it in quarantine.

Both approaches retained the same 4,647 eligible events.

| Activity | Independent reference | Published scoreboard | Difference |
|---|---:|---:|---:|
| Views | 3,940 | 3,940 | 0 |
| Cart additions | 581 | 581 | 0 |
| Purchases | 126 | 126 | 0 |
| Total | 4,647 | 4,647 | 0 |

The category and minute comparison also returned zero missing groups and zero additional groups.

The following category results use eligible activity after applying the product-category reference rules.

| Category | Views | Cart additions | Purchases | Purchases per 100 views |
|---|---:|---:|---:|---:|
| Appliances | 904 | 138 | 40 | 4.42 |
| Fashion | 893 | 127 | 19 | 2.13 |
| Groceries | 872 | 135 | 27 | 3.10 |
| Phones and Accessories | 1,271 | 181 | 40 | 3.15 |
| Total | 3,940 | 581 | 126 | 3.20 |

The ratios divide purchase-event counts by view-event counts. A shopper can generate multiple events, so these figures cannot establish the percentage of individual shoppers who completed a purchase.

## Findings, ranked by risk

### F-01: Historical promotion sales required Finance corrections — Severity: High

- **What it is:** Historical order exports contained incorrect discounts on order lines for which Finance supplied replacement values.
- **How I detected it:** I matched original and corrected order-line versions against Finance instructions using source, order identifier and line number. I recalculated the affected promotion results using the same promotion windows and cancellation rules.
- **Scale:** Finance supplied 1,891 instructions. Of these, 1,884 were applied, two were repeated and five remained unmatched. One of the 74 historical promotions had its reported sales changed.
- **Effect on the client's number:** Reported sales for the 17 March 2026 Fashion promotion FS2603A fell from GHS 2,731,858.69 to GHS 2,394,819.13. The reduction was GHS 337,039.56, or 12.34%.
- **What I did about it:** I applied each distinct matched correction once, preserved its reason in the historical audit and used the corrected promotion results for business comparisons.
- **Residual risk:** Five instructions remain unmatched. Recorded sales after discounts cannot establish final profit or cash retained by the business.

### F-02: Live purchase activity cannot independently establish Finance sales — Severity: High

- **What it is:** The live feed records shopper purchase activity. Confirmed orders, payments and refunds require separate financial evidence.
- **How I detected it:** I examined the eligible purchase records, their quantities and monetary values, and compared the available live fields with the information needed for independent financial reconciliation.
- **Scale:** The live sample contained 126 eligible purchases. Of these, 124 had calculable amounts totalling GHS 288,714.25. Two purchase amounts remained unresolved.
- **Effect on the client's number:** Treating every recorded purchase event as confirmed revenue could overstate or understate the amount recognised by Finance.
- **What I did about it:** I retained eligible purchase activity in the scoreboard and separated monetary eligibility from activity counting. I kept historical corrected sales and live purchase-event measures separate.
- **Residual risk:** Exact agreement with Finance requires an independent daily control total, matching business definitions and a reliable way to associate the corresponding transactions.

### F-03: Live purchase activity differs by category — Severity: Medium

- **What it is:** The relationship between product views and purchases varied across the four categories.
- **How I detected it:** I divided eligible purchase events by eligible product views for each category in the reconciled 60-file sample.
- **Scale:** Appliances recorded 40 purchases from 904 views, Fashion 19 from 893, Groceries 27 from 872 and Phones and Accessories 40 from 1,271.
- **Effect on the client's number:** Appliances recorded 4.42 purchases per 100 views, compared with 2.13 for Fashion. Fashion attracted a similar number of views to Appliances but recorded 21 fewer purchases.
- **What I did about it:** I compared categories using consistent event definitions and identified Fashion as a priority for investigation during the next promotion. Cart additions and purchases should be reviewed together before changing an offer.
- **Residual risk:** The sample cannot establish long-term demand, individual shopping journeys or whether price, stock availability or checkout difficulties explain the differences.

### F-04: Historical promotion results depend on comparable ordinary periods — Severity: Medium

- **What it is:** Comparing promotion results with an arbitrary previous day can give a misleading impression of performance.
- **How I detected it:** I reviewed the historical promotion calculations and the selection rules for ordinary comparison periods.
- **Scale:** The analysis covered 74 promotions, including 72 flash sales. Comparison periods matched category, weekday, start time and duration, with promotion days excluded.
- **Effect on the client's number:** The median flash-sale order result was approximately 16 times the usual number of orders. All 74 promotions recorded higher measured activity and sales than their matched ordinary periods.
- **What I did about it:** I reused the verified historical promotion-performance results and retained their established comparison rules. I separated recorded sales performance from conclusions about profitability.
- **Residual risk:** Traffic growth, stock availability, customer demand and purchases brought forward from later periods may influence the observed results.

### F-05: Matching categories do not establish matching product identities — Severity: Medium

- **What it is:** The historical and live systems use the same four business categories but their product identifiers belong to different source populations.
- **How I detected it:** I compared historical product definitions and category labels with the live feed's product reference and event identifiers.
- **Scale:** Four category labels match across the two modules. The historical product dimension contains 1,200 products, while the live simulator provides 26 reference products.
- **Effect on the client's number:** Joining products directly by identifier could associate unrelated products and produce misleading product-level promotion results.
- **What I did about it:** I restricted comparisons to the four shared category labels and kept historical and live product identities separate.
- **Residual risk:** Product-level comparisons require an independently verified mapping between the two systems.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Historical comparable activity is lower than accepted history | More than ten million accepted events appear to be missing. | The difference consists of 6,724,478 searches and 4,203,315 wishlist events outside the three scoreboard measures. |
| Historical and live totals differ considerably | The historical figures are much larger. | They cover different observation periods and populations. |
| Historical purchases and current order lines both total 5,089,479 | The matching counts appear to establish a direct relationship. | Equal totals alone cannot establish that individual purchase events correspond to individual order lines. |
| The same four categories appear in both modules | It may appear safe to join products directly. | Shared business categories support category-level comparison while product identities remain separate. |
| Fashion sales fell after Finance corrections | The promotion may appear unsuccessful. | Corrected sales still exceeded the ordinary comparison average by GHS 2,296,360.68. |
| All historical promotions recorded higher sales | It may suggest that every promotion was profitable. | Recorded sales after discounts do not include all product costs, refunds or campaign expenses. |
| Fashion recorded fewer purchases per 100 views | It may suggest that the discount was inadequate. | The sample establishes an observed difference. The reason requires further investigation. |

## Could not verify

- Whether the additional historical sales represented incremental profit after product costs, margins and campaign expenses.
- The final cash retained after pending transactions, returns and refunds.
- The correct treatment of the five unmatched Finance instructions.
- An authoritative product-level mapping between the historical and live systems.
- Exact agreement between live purchase events and independent Finance records for the same business day.
- The monetary amounts of the two live purchases with unusable financial information.
- Customer-level conversion and the precise reasons for differences between categories.
- Whether the live sample represents longer-term shopper behaviour.
- Whether the promotions caused all the additional recorded activity or shifted purchases from other periods.