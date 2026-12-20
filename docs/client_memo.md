# Memo to Nana

**From:** Data Engineer  
**Date:** 20 December 2026  
**Subject:** Live shopper activity and readiness for the next promotion

## What I found

Your team can monitor shopper activity during a promotion and investigate unexpected changes while there is still time to act.

In the initial trial, 4,647 eligible shopper actions included 3,940 product views, 581 cart additions and 126 purchases.

Appliances recorded 40 purchases from 904 views, compared with 19 purchases from 893 Fashion views. Fashion deserves investigation before the next offer. These figures describe recorded activity and cannot establish why individual shoppers abandoned a purchase.

The historical review also found that Finance's corrections reduced reported sales for the 17 March 2026 Fashion promotion by GHS 337,039.56. Promotion decisions should use the corrected figures.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Live activity by category and minute | Delivered | Published views, cart additions and purchases matched the underlying accepted activity. |
| Figures available within 30 seconds | Met in normal and triple-demand trials | All ten files in the running-system trial became available within 2.645 seconds. |
| Protection against repeated deliveries | Passed | Re-uploading 2,496 records left accepted activity and scoreboard counts unchanged. |
| Handling of delayed activity | Delivered | Valid delayed events update the period in which the shopper acted. |
| Warning when figures become stale | Demonstrated | Operations received a warning and a recovery message during a controlled interruption. |
| An explanation for unexpected figures | Delivered | The analyst verified 40 purchases against 1,452 distinct shopper actions across 60 files. |

## What I recommend

**Can re-uploading the same records inflate the scoreboard? No.** The tested re-upload left both the stored shopper activity and the published counts unchanged. Disputed records are excluded until their correct version can be established.

**Do we need to pay for a larger system now? No.** The existing resources met the reporting target at normal and approximately three times normal demand. Review capacity before sustained demand approaches 260 shopper actions per second, where unfinished work began accumulating substantially during testing.

For the next Fashion promotion, watch cart additions alongside purchases. If additions rise while purchases stall, use the scoreboard receipt to check the figures before changing the offer. Ask Marketing to investigate pricing, stock availability and the checkout experience.

## What I could not stand behind

I cannot confirm exact agreement with Finance for the live trial without an independent daily total covering the same purchases. Two purchase amounts also require clarification.

The historical results do not establish that discounts caused the additional sales or that every promotion was profitable.

The short demand trials also cannot guarantee performance throughout an extended period of unusually heavy traffic.