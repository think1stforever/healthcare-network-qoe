# How Observe Watches Clinical Portals and Hospital Sites: A Guide for Network Operations

This plain-language guide is written for **Network Operations (MC)** operators. For technical rules, datasets, and routing configuration, see [`SHADOW_MONITORS.md`](./SHADOW_MONITORS.md) and [`ALERT_AUDIENCE_AND_CARDS.md`](./ALERT_AUDIENCE_AND_CARDS.md).

## The Idea in One Minute

1. **Automated probes test key apps all day.** ControlUp synthetic probes open the clinical portal, load the grid, and call the data API every 15 minutes from multiple cloud locations. Other probes test email, Teams, and network paths directly at hospital and clinic sites.
2. **Every site reports how it is performing.** SD-WAN routers, campus Wi-Fi, and Microsoft Teams send health metrics to Observe every few minutes.
3. **Observe learns what "normal" looks like.** For each site and service, Observe tracks the typical behavior for that exact hour of a weekday or weekend across the past 90 days.
4. **Alerts wait for persistence.** A single blip is ignored — a check must be worse than normal across 2 of the last 3 checks (or 3 of 4 for hourly trends) before alerting.
5. **Teams receives a card only when people need to know.** If a card is noisy or unhelpful, let the platform team know so the rule or wording can be tuned.

## Reading an Alert Card

Every card shares the same glance layout:

| Part of the Card | What It Tells You |
| --- | --- |
| Top line | **ACTION** (you do something) or **FYI** (awareness only), plus the audience: Network Operations or Platform team. On the right: `Open`, `Still firing`, or `Resolved`. |
| Big title | What is wrong, in plain words (for example: *"Clinical portal grid is not loading"*). |
| One sentence | The exact next step to take right now. |
| Up to 3 facts | Since when (Pacific time and duration), how severe it is, and where it is happening. |
| Buttons | **Runbook** (troubleshooting steps), **Open in Observe** (alert page), and **Details** (collapsible IDs and diagnostics for engineers). |

When an issue ends, a short green reply appears **under the same card thread**: *"Resolved at 11:20 AM PT after 38 min."* You do not receive a separate closing post.

## Which Cards Are for Network Operations

| Badge | Example | What to Do |
| --- | --- | --- |
| **ACTION · Network Operations** | Clinical portal is down for users; portal grid test is failing. | Follow the action line and runbook; page the portal on-call team. |
| **FYI · Network Operations** | Mail tests fail at a clinic while the site network is healthy; Observe data is late so site alerts are blind. | Stay aware and inform callers if asked. Another team is already handling the fix. |
| *(Not sent to MC)* | Ingest cost, plumbing, token expiry, inventory changes. | Handled strictly inside the Platform team's channel. |

## Where the Cards Go

Every card is delivered by a single poster — the **Alert Dispatcher** — so formatting is consistent and updates stay in one thread:

| Teams Channel | Cards Posted |
| --- | --- |
| **NetOps - Alerts** | **ACTION · Network Operations**: Clinical portal down for users; portal synthetic check fails 2 of last 3 runs |
| **NetOps - FYI** | **FYI · Network Operations**: ControlUp service/site/region/slow trends; Wi-Fi data missing at a site; SD-WAN site links; Teams poor calls at a site |
| **Platform Ops - Alerts** | **Platform team only**: SD-WAN edge and link checks, Wi-Fi site count, data freshness, cost, tokens, Terraform drift |

## Summary of Active Checks

| Check | What It Watches | Channel |
| --- | --- | --- |
| Clinical portal tests | Page load, grid load, and API checks | ACTION — NetOps - Alerts |
| ControlUp trends | Failures or slowdowns across a service, site, or region | FYI — NetOps - FYI |
| SD-WAN site | Site WAN links worse or down relative to normal (isolated cellular backup drops ignored) | FYI — NetOps - FYI |
| Wi-Fi | A site stops sending wireless health telemetry | FYI — NetOps - FYI |
| Microsoft Teams | Higher-than-normal poor/critical call share at a hospital or clinic | FYI — NetOps - FYI |

## What These Checks Cannot See

- Clinicians working from home or over VPN (the Teams check covers managed facility networks only).
- Sites without a synthetic probe or SD-WAN router reporting into Observe.
- Portal outages while the synthetic probe platform itself is offline (in that case, you receive an FYI card stating telemetry is late).
