# Standalone reference template (not wired into infra/prod/teams.tf in this public snapshot).
# Full root deployment also includes trend_baseline.tf, dns_health.tf, dashboards.tf, and skills_datasets.tf.

locals {
  healthcare_glossary = templatefile("${path.module}/skills/healthcare_glossary.md.tftpl", {
    datasets  = local.skill_datasets
    dns_rules = true
  })

  core_glossary = templatefile("${path.module}/skills/healthcare_glossary.md.tftpl", {
    datasets  = local.skill_datasets
    dns_rules = false
  })

  dns_glossary_keys = ["incident_triage"]

  security_glossary = replace(
    local.core_glossary,
    "- Do not use the Crowdstrike dataset in any answer.",
    "- Use the Crowdstrike dataset only as the steps above say, and show only counts.",
  )

  platform_skills = {
    healthcare_glossary = {
      label       = "platform-healthcare-glossary"
      description = "Healthcare organization definitions for Observe: site_code, region, tier, edge and link names, the source datasets with their IDs, what healthy means for SD-WAN, MS Teams, Wireless, ControlUp and datastreams, and dataset naming. Load it before you answer any question about a healthcare site, datastream or dataset. Owner: Observe Platform team."
      template    = null
    }
    site_health = {
      label       = "platform-site-health"
      description = "How is a healthcare site doing? Give a site_code (7 characters, for example SITE001) or an SD-WAN edge name. Checks SD-WAN link QoE, link and edge state, ControlUp synthetic tests and alerts, MS Teams call quality and Wireless health, and cites the dataset and time range of every number. Owner: Observe Platform team."
      template    = "site_health.md.tftpl"
    }
    datastream_health = {
      label       = "platform-datastream-health"
      description = "Is Observe data arriving? Checks the freshness and volume of every datastream, or of one named datastream (for example MS_Teams), against the Platform freshness baselines, and names stale datastreams and datastreams without a baseline or owner. Owner: Observe Platform team."
      template    = "datastream_health.md.tftpl"
    }
    incident_triage = {
      label       = "platform-incident-triage"
      description = "Triage a problem at a healthcare site or SD-WAN edge: finds what is not healthy, when it started and which links, paths and peers are involved, checks existing Observe alerts, and drafts ServiceNow ticket text. It never creates a ticket. Owner: Observe Platform team."
      template    = "incident_triage.md.tftpl"
    }
    cadence_awareness = {
      label       = "platform-cadence-awareness"
      description = "Is the data late, missing or really bad? Checks how old the newest sample of each source is for a site or for every datastream, against each source's sample interval and delay, so that a missing value, a 0 or a low count before the next sample is not reported as an outage. Use it before any outage conclusion. Owner: Observe Platform team."
      template    = "cadence_awareness.md.tftpl"
    }
    cross_domain_correlation = {
      label       = "platform-cross-domain-correlation"
      description = "Main correlation skill: what happened at a site, address or region, in which order, and why? Connects SD-WAN, ControlUp, MS Teams, Wireless and monitor alarms by site and time, compares each value with its own normal, finds degradation (brownout), precursors such as edge restarts, WAN-before-application order and recovery, and returns an evidence record for downstream automation. Owner: Observe Platform team."
      template    = "cross_domain_correlation.md.tftpl"
    }
    proactive_correlation = {
      label       = "platform-proactive-correlation"
      description = "What is abnormal now, before anyone asks? Checks every site for links below their own normal QoE, unstable links, edges that stopped answering, more poor Teams calls, Wi-Fi issues and more failed ControlUp tests, ranks the sites and correlates the worst ones. Owner: Observe Platform team."
      template    = "proactive_correlation.md.tftpl"
    }
    ad_account_security = {
      label       = "platform-ad-account-security"
      description = "Active Directory account lockouts, unlocks and self-service password resets from the restricted CrowdStrike data (members of sso-observe-security only): trend against normal, repeat lockouts from stale credentials, possible password spray, help desk and self-service load, before and after a policy change, and policy guidance with cited sources. Shows counts only, never an account. Owner: Observe Platform team."
      template    = "ad_account_security.md.tftpl"
    }
    correlation_relay_site_alert = {
      label       = "platform-correlation-relay-site-alert"
      description = "Investigate an alarm of an Observe Correlation Relay monitor: Platform/ControlUp Service Failure Trend, Platform/ControlUp Site Failure Trend, Platform/ControlUp Region Failure Trend, Platform/Wireless Site Missing or Low Volume or Platform/Wireless Site Count Changed. Gives the rule numbers, checks provider side or organization side first (cloud hives, other sites), then the site context (ControlUp tests, Wireless, SD-WAN, region and tier). Read only. Owner: Observe Platform team."
      template    = "correlation_relay_site_alert.md.tftpl"
    }
    observe_cost = {
      label       = "platform-observe-cost"
      description = "Where do the Observe credits go? Credits by team, datastream and kind (transform, query, monitor, platform), the top objects that used the most credits, the change against the week before, transform cost against ingest, and the unattributed share, from the Platform usage-by-datastream dataset. Raw credits only; no user data. Owner: Observe Platform team."
      template    = "observe_cost.md.tftpl"
    }
  }
}

resource "observe_skill" "platform" {
  for_each = local.platform_skills

  label       = each.value.label
  description = each.value.description
  visibility  = "Workspace"
  content = each.value.template == null ? local.healthcare_glossary : templatefile("${path.module}/skills/${each.value.template}", {
    datasets = local.skill_datasets
    dns      = local.dns_skill_values
    security = { for key, dataset in local.security_skill_datasets : key => dataset if contains(local.security_skill_keys, each.key) }
    glossary = contains(local.security_skill_keys, each.key) ? local.security_glossary : contains(local.dns_glossary_keys, each.key) ? local.healthcare_glossary : local.core_glossary
  })
}
