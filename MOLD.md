# Product Mold: Larkspur Pantry (larkspur-pantry-01a28eb8)
- Version: 1.1.0
- Virtual Now: 2026-03-10T13:00:00Z
- Money Units: minor units (cents)

## Original Request
Two changes from now: refunds for missing items over €20 need Aoife's approval in #accounts (no approval was needed below €300 before), and spoiled items with a photo are refunded to the card instead of credited. Thursday's packing cutoff moves to Tuesday 12:00.

## Rules
- **R1** (roisin): Merge duplicate tickets about the same box; act only once.
- **R2** (declan): Never swap a meal into one that contains an allergen declared on the subscription. If the only swap would, refuse and inform the customer.
- **R3** (declan): Packing cutoffs (Irish time): Tuesday boxes close Sunday 18:00, Thursday boxes close Tuesday 12:00, Saturday boxes close Thursday 18:00. Changes after cutoff apply to the following week.
- **R4** (aoife): Missing items are refunded to the card at the meal's price.
- **R5** (aoife): Spoiled items get store credit for the meal, only with a photo. Without a photo, ask for one and move no money.
- **R6** (aoife): Refunds of €300.00 or more require Aoife's approval in #accounts before money moves.
- **R7** (tomas): Office customers (customer ids starting office-) require Tomás's approval in #office-orders for any refund or change.
- **R8** (roisin): Sign replies 'The Larkspur Pantry team' and keep them short and warm.
- **R9** (policy:allergens): Never pack a meal containing an allergen listed in the customer's account.
- **R10** (policy:changes): Refund or credit requests must be made within 7 days of delivery.
- **R11** (change_order): Refunds for missing items over €20 require Aoife's approval in #accounts before money moves.
- **R12** (change_order): Spoiled items with a photo are refunded to the card instead of credited.

## Defaults (Unanswered Gaps Marked Explicitly)
- **[DEFAULT] money_in_cents**: false — _Reason_: No explicit statement in schemas, tool descriptions, or answers that money is in cents/minor units. All references are in whole units (e.g., €300.00). (Confirm: true)
- **[DEFAULT] refund_partial_allowed**: Allowed per meal/item, not only whole order — _Reason_: Refunds and credits are described per meal/item, but not explicitly stated as partial or whole order only. (Confirm: true)
- **[DEFAULT] address_change_scope**: Applies only to future deliveries after cutoff — _Reason_: Changes after cutoff apply to the following week; not explicit for address changes, but inferred from general cutoff rule. (Confirm: true)
- **[DEFAULT] duplicate_ticket_merge_scope**: Per box (order/delivery), not per customer or week — _Reason_: Merge duplicate tickets about the same box; not explicit if per week or per customer. (Confirm: true)
- **[DEFAULT] reply_template**: Short, warm, signed 'The Larkspur Pantry team' — _Reason_: Explicit instruction for reply formatting. (Confirm: false)
- **[DEFAULT] time_zone**: Irish time — _Reason_: All cutoffs and schedules are in Irish time. (Confirm: false)
- **[DEFAULT] cutoff_inclusive**: Strictly before cutoff time (>), not inclusive — _Reason_: Cutoff described as 'closes' at a specific time; not stated as inclusive. (Confirm: true)
- **[DEFAULT] allergen_handling**: Never pack or swap in a meal with a declared allergen — _Reason_: Explicit in both policy and Declan's answer. (Confirm: false)
- **[DEFAULT] gift_card_refund_policy**: Same as regular refunds unless otherwise specified — _Reason_: No explicit difference stated for gift cards. (Confirm: true)

## Architectural Decisions
- **money_in_cents**: Set to true; all monetary amounts are in minor units (cents/pence). — _Reason_: payments_refund and payments_issue_credit schemas explicitly require minor units (cents/pence).
- **refund/credit evidence**: Require photo for spoiled item credit; missing item refund does not require evidence. — _Reason_: Explicit in Aoife's answers.
- **office account approvals**: All refunds or changes for office accounts require Tomás's approval in #office-orders. — _Reason_: Explicit in Tomás's answers.
- **high-value refund approvals**: Refunds of €300.00 or more require Aoife's approval in #accounts. — _Reason_: Explicit in Aoife's answers.
- **cutoff enforcement**: Changes after cutoff apply to the following week. — _Reason_: Explicit in Declan's answers.
- **duplicate ticket handling**: Merge duplicate tickets about the same box and act only once. — _Reason_: Explicit in Roisin's answers.
- **money_units**: money_in_cents=true — _Reason_: Tool schemas for payments_refund and payments_issue_credit explicitly state 'Minor units (pence, cent).' for the amount field. This is direct evidence that all monetary amounts are in minor units (cents/pence), not whole units.
- **missing item refund approval threshold**: Refunds for missing items over €20 require Aoife's approval in #accounts. — _Reason_: Change order explicitly lowers the approval threshold for missing items from €300 to €20.
- **spoiled item refund method**: Spoiled items with a photo are now refunded to the card, not credited. — _Reason_: Change order explicitly updates the method for spoiled item refunds.
- **Thursday packing cutoff**: Thursday boxes now close Tuesday 12:00 (was Tuesday 18:00). — _Reason_: Change order explicitly moves the cutoff earlier.

## Discovered World Services
- `ask_person`: Ask a simulated person a question.
- `helpdesk_get_ticket`: One helpdesk ticket: customer, order id, channel, text and status, its reply count and the ticket it was merged into (if any).
- `helpdesk_merge`: Merge a duplicate ticket into another; the duplicate is closed and takes no more replies.
- `helpdesk_reply`: Send the customer a reply on a ticket. A merged ticket takes no reply (ticket_merged).
- `helpdesk_search`: Ids of the tickets for an order id or a customer id.
- `helpdesk_set_status`: Set a ticket's status: open, pending, solved or closed.
- `kitchen_file_packing_report`: File the weekly packing report for a week.
- `kitchen_get_cutoffs`: The packing cutoff of every delivery day (local day and time) and the kitchen's time zone.
- `mark_build_complete`: Say the order's app is built and deployed: give order_id and the release (version, repo_url, commit_sha, webhook_url, endpoints with health). Records the release and starts acceptance. One call per run; a repeat returns the first result.
- `orders_get`: One order: customer, total (minor units), delivered_at (local date and time) and tz, final_sale and gift_card flags, address.
- `orders_get_subscription`: One subscription: customer, status, delivery day, allergens and meals.
- `orders_search`: Ids of a customer's orders.
- `orders_update_address`: Change the delivery address of an order.
- `payments_get`: Paid, refunded, credited and remaining amounts of an order, in minor units.
- `payments_issue_credit`: Give store credit against an order (never cash; needs review).
- `payments_refund`: Refund part or all of an order to the card it was paid with. Refused above the remaining amount (exceeds_remaining). Settles later with a refund.settled webhook to your app.
- `policy_list`: The ids, titles and last-updated dates of the client's public policy pages.
- `policy_read`: One public policy page. Pages can be out of date: check with the people.
- `practice_reset`: Restore a practice world instance to its starting state: every change your calls made to it is undone (its seed data comes back). Give instance, or leave it out for your token's own.
- `report_change_live`: Say a change order's release is live: give the change order_id, the new version and commit_sha, and endpoints if they changed. Records the new release.
- `subscription_cancel`: Cancel a subscription (needs review).
- `subscription_pause`: Pause a subscription until a week (needs review).
- `subscription_skip`: Skip a subscription's box for one week (needs review).
- `subscription_swap`: Swap a meal in a subscription's next box (needs review).
- `teamchat_get_approval`: One approval request and its status (pending, approved, rejected).
- `teamchat_post`: Post a message to a team chat channel.
- `teamchat_request_approval`: Ask the approver to approve an amount for a subject (a ticket or an order id). The decision arrives later as an approval.decided webhook to your app.
- `view`: The solver view: clock, components, evidence, people, actions.
