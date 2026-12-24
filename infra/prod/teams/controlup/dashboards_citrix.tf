locals {
  citrix_dataset_inputs = {
    "Sessions_Connected"  = module.controlup_citrix_sessions.dataset_id
    "Connection_Attempts" = module.controlup_citrix_attempts.dataset_id
    "Unmapped_Clients"    = module.controlup_citrix_unmapped.dataset_id
    "Sites"               = var.sdwan_sites_dataset_id
  }

  citrix_card_time_ranges = {
    "sessions-now" = {
      display               = "Past 15 minutes"
      originalDisplay       = "Past 15 minutes"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 900000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_15_MINUTES" }
    }
    "failures-now" = {
      display               = "Past 4 hours"
      originalDisplay       = "Past 4 hours"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 14400000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_4_HOURS" }
    }
    "failures-hourly" = {
      display               = "Past 7 days"
      originalDisplay       = "Past 7 days"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 604800000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_7_DAYS" }
    }
    "sessions-by-site-now" = {
      display               = "Past 15 minutes"
      originalDisplay       = "Past 15 minutes"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 900000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_15_MINUTES" }
    }
    "failures-by-site" = {
      display               = "Past 4 hours"
      originalDisplay       = "Past 4 hours"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 14400000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_4_HOURS" }
    }
    "logon-now" = {
      display               = "Past 4 hours"
      originalDisplay       = "Past 4 hours"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 14400000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_4_HOURS" }
    }
    "unmapped-clients" = {
      display               = "Past 4 hours"
      originalDisplay       = "Past 4 hours"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 14400000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_4_HOURS" }
    }
    "unmapped-share" = {
      display               = "Past 24 hours"
      originalDisplay       = "Past 24 hours"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 86400000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_24_HOURS" }
    }
    "logon-by-site" = {
      display               = "Past 4 hours"
      originalDisplay       = "Past 4 hours"
      startTime             = null
      endTime               = null
      millisFromCurrentTime = 14400000
      timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_4_HOURS" }
    }
  }
  citrix_single_stat_colors = {
    sessions = { starting = "Red", thresholds = [{ value = 1, exceedsColor = "Green" }] }
    failures = { starting = "Yellow", thresholds = [] }
    logon    = { starting = "Default", thresholds = [] }
  }

  citrix_single_stat = {
    for name, field in { sessions = "Sessions Connected", failures = "User connection failures", logon = "Average logon duration (s)" } : name => {
      type                        = "SingleStat"
      aggregation                 = "last-non-null"
      y                           = field
      style                       = { label = field }
      yConfig = {
        color  = { field = field, config = { colorConfigType = "Threshold", thresholds = { startingColor = local.citrix_single_stat_colors[name].starting, thresholds = local.citrix_single_stat_colors[name].thresholds } } }
        format = { options = { notation = "standard" } }
      }
    }
  }

  citrix_cards = [
    {
      key      = "sessions-now"
      label    = "Sessions Connected: all sites, newest 5-minute interval in the past 15 minutes (0 when none; data time in the table view)"
      inputs   = ["Sessions_Connected"]
      pipeline = file("${path.module}/dashboards/citrix_sessions_now.opal")
      vega     = local.citrix_single_stat.sessions
    },
    {
      key      = "failures-now"
      label    = "User connection failures: all failed attempts (failed, timed out or canceled, aborted) in the newest complete hour of data. The label of the data hour is in the table view (Data from and Data to, PT); the source lag varies, normally under 1 h"
      inputs   = ["Connection_Attempts"]
      pipeline = file("${path.module}/dashboards/citrix_failures_now.opal")
      vega     = local.citrix_single_stat.failures
    },
    {
      key      = "logon-now"
      label    = "Average logon duration: logon end minus logon start of the successful connection attempts in the newest 60 minutes of data (12 newest 5-minute buckets, like the Citrix Average logon duration; data times in the table view)"
      inputs   = ["Connection_Attempts"]
      pipeline = file("${path.module}/dashboards/citrix_logon_now.opal")
      vega     = local.citrix_single_stat.logon
    },
    {
      key      = "failures-hourly"
      label    = "User connection failures per hour: all failed attempts, last 24 complete hours (the newest hour is the newest complete hour of data; usual 200 to 300 per hour, incidents near 1,000)"
      inputs   = ["Connection_Attempts"]
      pipeline = file("${path.module}/dashboards/citrix_failures_hourly.opal")
      vega     = merge(local.portal_line_chart, { y = ["User connection failures per hour", "Normal top (300)", "Incident (1,000)"] })
    },
    {
      key      = "sessions-by-site"
      label    = "Sessions Connected by site_code over time (sites with 500 or more sessions at peak, and unmapped; 5 minute buckets)"
      inputs   = ["Sessions_Connected"]
      pipeline = file("${path.module}/dashboards/citrix_sessions_by_site.opal")
      vega     = merge(local.portal_line_chart, { y = ["Sessions Connected"], color = "site_code" })
    },
    {
      key      = "failure-rate-by-site"
      label    = "User connection failure rate by site_code over time (all failed attempts in %, 1 hour buckets, sites with 30 or more attempts in the hour)"
      inputs   = ["Connection_Attempts"]
      pipeline = file("${path.module}/dashboards/citrix_failure_rate_by_site.opal")
      vega     = merge(local.portal_line_chart, { y = ["Failure rate (%)"], color = "site_code" })
    },
    {
      key      = "sessions-by-site-now"
      label    = "Sessions Connected by site, newest 5-minute snapshot in the past 15 minutes (one row per site; Unmapped = home, public and VPN users)"
      inputs   = ["Sessions_Connected", "Sites"]
      pipeline = file("${path.module}/dashboards/citrix_sessions_by_site_now.opal")
      vega     = null
    },
    {
      key      = "failures-by-site"
      label    = "User connection failures by site: all failed attempts in the newest complete hour of data (failed, timed out or canceled and aborted shown apart), with the failure rate and the most frequent failure reason"
      inputs   = ["Connection_Attempts", "Sites"]
      pipeline = file("${path.module}/dashboards/citrix_failures_by_site.opal")
      vega     = null
    },
    {
      key      = "logon-by-site"
      label    = "Average logon duration by site: logon end minus logon start of the successful connection attempts in the newest 60 minutes of data, slowest first (see Logons for the sample size)"
      inputs   = ["Connection_Attempts", "Sites"]
      pipeline = file("${path.module}/dashboards/citrix_logon_by_site.opal")
      vega     = null
    },
    {
      key      = "failure-reasons"
      label    = "Failure reasons: ControlUp failure category of the unsuccessful connection attempts (failed, timed out or canceled, aborted; dashboard time range)"
      inputs   = ["Connection_Attempts"]
      pipeline = file("${path.module}/dashboards/citrix_failure_reasons.opal")
      vega     = null
    },
    {
      key      = "unmapped-clients"
      label    = "Unmapped client IPs: clients without a site in the newest complete hour of data, by user connection failures then peak sessions (Peak sessions = highest 5-minute snapshot; other = all IPs outside the top 200)"
      inputs   = ["Unmapped_Clients"]
      pipeline = file("${path.module}/dashboards/citrix_unmapped_clients.opal")
      vega     = null
    },
    {
      key      = "unmapped-share"
      label    = "Unmapped share of failures (%): user connection failures of unmapped clients divided by all user connection failures, per 30 minutes, past 24 hours (starts 2026-12-17 22:39Z)"
      inputs   = ["Unmapped_Clients", "Connection_Attempts"]
      pipeline = file("${path.module}/dashboards/citrix_unmapped_share.opal")
      vega     = merge(local.portal_line_chart, { y = ["Unmapped share of failures (%)"] })
    },
  ]

  citrix_stages = [
    for index, card in local.citrix_cards : {
      id       = "stage-citrix-sessions-${card.key}"
      params   = null
      pipeline = card.pipeline
      input = [
        for name in card.inputs : {
          inputName   = name
          inputRole   = "Data"
          datasetId   = local.citrix_dataset_inputs[name]
          datasetPath = null
          stageId     = null
        }
      ]
      layout = {
        type          = "table"
        index         = index
        label         = card.label
        serializable  = true
        isInternal    = false
        disableOutput = false
        cardLinks     = []
        dataLinks     = []
        steps = [
          {
            id            = "step-${card.key}-input"
            opal          = []
            type          = "InputStep"
            index         = 0
            isPinned      = false
            customName    = "Input"
            customSummary = card.inputs[0]
          },
          {
            id            = "step-${card.key}-opal"
            opal          = split("\n", card.pipeline)
            type          = "unknown"
            index         = 1
            isPinned      = false
            customSummary = ""
          },
        ]
        inputList = [
          for position, name in card.inputs : {
            id          = "query-input-${card.key}-${position}"
            inputName   = name
            inputRole   = "Data"
            isUserInput = true
            datasetId   = local.citrix_dataset_inputs[name]
          }
        ]
        managers = [for vega in [card.vega] : { id = "vis-${card.key}", type = "Vis", isDisabled = false, vegaVis = vega } if vega != null]
        viewModel = {
          stageTab              = card.vega == null ? "table" : "vis"
          showTimeRuler         = false
          inspectRailWidth      = 640
          inspectRailPinned     = false
          inspectRailCollapsed  = true
          aiQueryGenerationMode = false
          railCollapseState     = { script = true, minimap = false, inputsOutputs = false }
        }
        queryPresentation                       = { rollup = {}, initialRollupFilter = { mode = "Last" } }
        hasCustomTimeOverride                   = contains(keys(local.citrix_card_time_ranges), card.key)
        stageTimeRange                          = lookup(local.citrix_card_time_ranges, card.key, local.portal_time_range)
        insertNonDestructiveActionsBeforeFilter = false
        dataTableViewState = {
          viewType                    = "Auto"
          selection                   = { rows = {}, cells = {}, columns = {}, selectionType = "table", highlightState = {}, columnSelectSequence = [] }
          rowHeights                  = []
          columnWidths                = []
          minColumnWidth              = 60
          columnVisibility            = []
          defaultColumnWidth          = 70
          columnOrderOverride         = []
          autoExpandColumnWidth       = false
          cellValuePresentation       = []
          disableFixedLeftColumns     = false
          preserveCellAndRowSelection = true
          tableWidth                  = 0
        }
      }
    }
  ]

  citrix_grid = [
    { card = "sessions-now", h = 6, w = 4, x = 0, y = 0 },
    { card = "failures-now", h = 6, w = 4, x = 4, y = 0 },
    { card = "logon-now", h = 6, w = 4, x = 8, y = 0 },
    { card = "failures-hourly", h = 10, w = 12, x = 0, y = 6 },
    { card = "sessions-by-site", h = 10, w = 12, x = 0, y = 16 },
    { card = "failure-rate-by-site", h = 10, w = 12, x = 0, y = 26 },
    { card = "sessions-by-site-now", h = 10, w = 12, x = 0, y = 36 },
    { card = "failures-by-site", h = 10, w = 12, x = 0, y = 46 },
    { card = "logon-by-site", h = 10, w = 12, x = 0, y = 56 },
    { card = "failure-reasons", h = 8, w = 12, x = 0, y = 66 },
    { card = "unmapped-clients", h = 10, w = 12, x = 0, y = 74 },
    { card = "unmapped-share", h = 10, w = 12, x = 0, y = 84 },
  ]
}

resource "observe_dashboard" "citrix_sessions" {
  name        = "ControlUp/Citrix Sessions"
  description = "Citrix user layer from the ControlUp Realtime API, replicating the Network Operations Citrix fields. Sessions Connected: connected sessions summed over all site_code for the newest 5-minute interval; site_code = unmapped is home, public and VPN clients. User connection failures: all failed attempts (attempts_failed + attempts_timed_out_or_canceled + attempts_aborted, the sum of the failure categories) in the newest complete hour of data; the failures-per-hour graph shows the last 24 complete hours with lines at 300 (normal top) and 1,000 (incident). The attempts source lag varies, normally under 1 h, so the failures cards can be older than the sessions card. The tables show the newest values by site with SDWAN/Sites names; failure reasons use the ControlUp failure category names. The last 2 cards list the unmapped client IPs of the newest complete hour and the unmapped share of all failures. Definition and the difference from the Citrix dashboard: infra/docs/CONTROLUP.md."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages      = jsonencode(local.citrix_stages)
  parameters  = jsonencode([])

  layout = jsonencode({
    autoPack = true
    gridLayout = {
      sections = [
        {
          card = { cardType = "section", closed = false, title = "How many Citrix sessions are connected, and how many users fail to connect, by site?" }
          items = [
            for item in local.citrix_grid : {
              card   = { cardType = "stage", stageId = "stage-citrix-sessions-${item.card}" }
              layout = { h = item.h, w = item.w, x = item.x, y = item.y }
            }
          ]
        },
      ]
    }
    stageListLayout = {
      isModified      = false
      opalVersion     = "v2021_01_01"
      selectedStageId = "stage-citrix-sessions-sessions-now"
      timeRange       = local.portal_time_range
    }
  })

  depends_on = [module.controlup_citrix_sessions, module.controlup_citrix_attempts, module.controlup_citrix_unmapped]
}
