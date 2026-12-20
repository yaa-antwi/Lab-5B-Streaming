# Data findings — Kloud Kart historical and live shopper activity

## Summary

I compared Kloud Kart's two-year historical shopper activity and promotion performance from Module 5A with the independently reconciled 60-file live shopper sample from Module 5B.

The historical data covers 1 October 2024 to 30 September 2026. The live sample contains 4,647 eligible shopper events: 3,940 views, 581 cart additions and 126 purchases.

The four category labels match across both systems. However, product-level identifier mapping has not been established, so the comparison is limited to category-level activity.

The historical promotion analysis found that all 74 promotions recorded higher views, cart additions, purchases, orders and sales after discounts than their matched ordinary periods. The median flash-sale order result was approximately 16 times the usual number of orders across 72 flash sales.

The live sample showed different purchase-event ratios across categories. Appliances recorded the highest ratio at 4.42%, while Fashion recorded the lowest at 2.13%. These are aggregate event ratios, not customer conversion rates.

Finance's corrections also demonstrated why recorded sales must not be treated as final profit. The Fashion promotion FS2603A had its reported sales reduced by GHS 337,039.56 after corrections.

## Reconciliation

### Historical and live source populations

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Historical shopper events delivered | 107,923,388 | — | Two storefronts combined |
| Historical accepted shopper events | 107,493,310 | — | After resend and reporting-period exclusions |
| Historical verified resends | 429,495 | — | Matched original deliveries |
| Historical outside-window events | 583 | — | Outside the agreed two-year period |
| Historical promotion records | 74 | 0 | Unique promotion calendar entries |
| Historical product records | 1,200 | 0 | Unique product identifiers |
| Live physical source lines | 4,776 | — | Sixty source files |
| Live data records | 4,718 | −58 | Recognised headers excluded |
| Live provisional eligible events | 4,647 | −71 | Structural issues, conflicting identifiers, repeated events and unusable timestamps excluded |
| Live unaccounted records | 0 | 0 | Every source record assigned an outcome |

The historical and live populations are separate. They have not been combined into one reporting total.

### Live activity reconciliation

| Activity | Independent reference | Published scoreboard | Difference |
|---|---:|---:|---:|
| Views | 3,940 | 3,940 | 0 |
| Cart additions | 581 | 581 | 0 |
| Purchases | 126 | 126 | 0 |
| Total activity | 4,647 | 4,647 | 0 |

The live reference counts were independently calculated from the 60-file source set. The database's valid-event totals and published scoreboard matched those figures.

The category-minute comparison also returned zero missing groups and zero additional groups.

### Historical activity reconciliation

| Activity | Historical events |
|---|---:|
| Views | 80,494,184 |
| Cart additions | 10,981,854 |
| Purchase events | 5,089,479 |
| Total | 96,565,517 |

These counts represent eligible historical shopper events. Purchase events must not be interpreted as distinct orders or confirmed Finance transactions.

## Findings, ranked by risk

### F-01: Historical promotion sales required Finance corrections — Severity: High

- **What it is:** The original order exports contained zero discounts on 1,884 lines for which Finance supplied replacement discounts.
- **How I detected it:** I matched the original and corrected order-line versions against Finance's instructions using source, order ID and line number. I then recalculated the affected promotion results using the same promotion windows and cancellation rules.
- **Scale:** Finance supplied 1,891 instructions. Of these, 1,884 were applied, two were repeated and five remained unmatched.
- **Effect on the client's number:** The 17 March 2026 Fashion promotion FS2603A fell from GHS 2,731,858.69 to GHS 2,394,819.13 in reported sales. The reduction was GHS 337,039.56, or 12.34%.
- **What I did about it:** I applied each distinct matched correction once, preserved its reason in the audit and recalculated the promotion results. The corrected results matched all 74 published promotion totals.
- **Residual risk:** The figures show recorded sales after discounts, not final profit or cash retained. Five Finance instructions still require clarification.

### F-02: Live purchase-event ratios differ by category — Severity: Medium

- **What it is:** The live reference sample showed different relationships between views and purchase events across the four categories.
- **How I detected it:** I divided eligible purchase events by eligible views for each category in the independently reconciled 60-file sample.
- **Scale:** Appliances recorded 40 purchases from 904 views, Fashion 19 from 893, Groceries 27 from 872 and Phones and Accessories 40 from 1,271.
- **Effect on the client's number:** Fashion had the lowest aggregate purchase-event ratio at 2.13%. Appliances had the highest at 4.42%. These differences identify categories worth investigating but do not establish customer-level conversion or a permanent performance trend.
- **What I did about it:** I retained the four category totals and compared their activity ratios using consistent event definitions.
- **Residual risk:** The sample covers 60 files, not a complete production period. It does not establish unique shoppers, customer journeys or the reasons for differences between categories.

### F-03: Historical promotion results require comparable ordinary periods — Severity: Medium

- **What it is:** Comparing promotional sales with an arbitrary previous day could give Nana a misleading impression of promotion performance.
- **How I detected it:** I reviewed the existing promotion calculation and its matching rules for ordinary comparison windows.
- **Scale:** The analysis covered 74 promotions, including 72 flash sales. Each offer was compared with ordinary periods matching category, weekday, start time and duration.
- **Effect on the client's number:** The median flash-sale order result was approximately 16 times the usual number of orders across 72 flash sales. All 74 promotions recorded higher measured activity and sales than their comparable ordinary periods.
- **What I did about it:** I reused the completed historical promotion-performance table and its established comparison rules rather than rebuilding the calculations.
- **Residual risk:** Higher recorded sales do not establish that the discount caused the increase. Traffic growth, stock availability, product costs and purchases brought forward from later periods may affect the result.

### F-04: Matching category names do not establish matching product identities — Severity: Medium

- **What it is:** Both modules contain Appliances, Fashion, Groceries and Phones and Accessories, but their product identifiers belong to separate source systems.
- **How I detected it:** I compared the category definitions and schemas of the historical product dimension and live event data.
- **Scale:** Four category labels match across the two modules. No verified product-level mapping has been established.
- **Effect on the client's number:** A direct product-ID join could associate unrelated products and produce incorrect product-level conclusions.
- **What I did about it:** I restricted the historical and live comparison to the four shared category labels and kept their underlying product identifiers separate.
- **Residual risk:** Product-level historical and live comparisons remain unavailable until a reliable cross-system mapping is supplied.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Historical and live activity totals differ greatly | The historical totals are much larger than the live sample. | They cover different observation periods and populations. Their raw totals are not directly comparable. |
| Historical purchase events equal corrected order lines | Both contain 5,089,479 records. | This numerical equality does not establish a one-to-one relationship between purchase events and order lines. |
| Four categories have matching names | It may appear that products can be joined directly. | Matching labels support category-level comparison, not product-level identity matching. |
| Fashion has a lower live purchase-event ratio | It may suggest that the category is performing poorly. | The sample is small and does not measure unique shoppers, stock availability or customer-level conversion. |
| Promotion sales fell after Finance corrections | It may appear that the promotion performed poorly. | FS2603A still recorded GHS 2,296,360.68 more sales than its ordinary comparison average after correction. |
| Historical promotions recorded higher sales | It may suggest every promotion was profitable. | Sales after discounts do not account for all product costs, refunds, campaign expenses or incremental profit. |

## Could not verify

- **Incremental profit:** The historical comparison establishes higher recorded sales and orders during promotion windows, but product costs, margins and campaign expenses are required to establish additional profit.
- **Final cash retained:** Sales include pending and returned lines. Final receipts and refunds cannot be established from the available historical figures.
- **Unmatched Finance instructions:** Five instructions remain unresolved and must be confirmed by Finance before their discounts can affect reported sales.
- **Product-level historical and live identity:** The four category labels match, but a verified product mapping between the two systems is unavailable.
- **Customer-level conversion:** The live reference sample provides aggregate event counts, not a reliable count of unique shoppers who viewed, added to cart and purchased.
- **Long-term live category trends:** The 60-file reference sample is not sufficient to establish persistent changes in category demand.
- **Promotion causality:** Higher activity during promotion periods does not prove that discounts caused the additional purchases. Some shoppers may have bought anyway or moved purchases forward.
- **Daily Finance agreement:** The live purchase-event counts cannot be declared equal to Finance's order or payment totals without an independent comparable Finance population and matching business rules.