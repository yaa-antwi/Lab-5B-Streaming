# Memo to Nana

**From:** Data Engineer  
**Date:** 20 December 2026  
**Subject:** Promotion results, reliable live shopper figures and operating costs

## What I found

All 74 historical promotions recorded higher views, cart additions, purchases, orders and sales after discounts than comparable ordinary periods. Across the 72 flash sales, the median number of orders was approximately 16 times the usual number for comparable periods.

The live shopper trial also shows that activity differs by category. In the independently reconciled sample, Appliances recorded 40 purchases from 904 views, while Fashion recorded 19 from 893 views. These are event-count comparisons, not customer conversion rates.

Finance's corrections reduced reported sales for the 17 March 2026 Fashion promotion FS2603A from GHS 2,731,858.69 to GHS 2,394,819.13, a reduction of GHS 337,039.56. The corrected figure still exceeded its ordinary comparison average.

**Re-upload risk: No, the tested re-upload and replay did not inflate the accepted event records or scoreboard totals.** The replay of 2,496 source occurrences preserved the verified results. Repeated and conflicting records were handled separately rather than counted as additional accepted activity.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live views, cart additions and purchases by category | Complete in testing | Published category-minute figures independently reconstructed from accepted events. |
| Reporting within 30 seconds | Met at normal and triple demand | Normal and 79-events-per-second tests passed; the highest passing tested workload was 320 requested events per second. |
| Protection against repeated deliveries | Passed in tested replay | 2,496 replayed source occurrences did not inflate accepted events or scoreboard totals. |
| Recovery when processing stops | Demonstrated | Existing checkpoint recovered the interrupted application; records reconciled after restart. |
| Warning when figures become stale | Demonstrated | Operations received an alert and a recovery notification. |
| Explanation of published figures | Implemented; integration checks continuing | SCOREBOARD RECEIPT reconstructs a selected category-minute and traces accepted events to source files. |

## What I recommend

**No, Kloud Kart does not need to rent a larger cluster now.** The existing allocation of two CPUs and 4 GB of container memory met the 30-second target at normal and three-times-normal demand. The target also held at 320 requested events per second, although the worst observed delay was 28.914 seconds.

At 440 requested events per second, the target failed. I recommend keeping the current arrangement for the expected workload and reviewing capacity before accepting sustained demand approaching that level.

Keep the promotion budget steady rather than increasing spending across every category. Investigate the Appliances and Phones and Accessories opportunities, and examine Fashion's lower live purchase activity before repeating its offers. Use corrected sales figures when reviewing historical performance.

## What I could not stand behind

I cannot confirm that promotions caused all the additional purchases or that recorded sales represent profit or cash retained by the business.

Five Finance correction instructions remain unmatched. The corrected historical sales figures therefore still have outstanding Finance queries.

The live sample does not establish long-term customer behaviour or customer-level conversion. I also cannot confirm exact agreement between live purchase events and Finance's daily order and payment totals without a matching independent Finance reconciliation.

The current capacity results are short-duration tests, not proof of unlimited sustained throughput.

My recommendation is to retain the existing operating arrangement, rely on the tested duplicate protections, and use the live figures alongside corrected historical results when making promotion decisions.