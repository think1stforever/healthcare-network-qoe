locals {
  portal_dataset_inputs = {
    "Web_Transactions" = module.controlup_test["web_transactions"].dataset_id
    "Site_Load"        = module.controlup_test["siteload"].dataset_id
    "Net_HTTP"         = module.controlup_test["net_http"].dataset_id
  }

  portal_line_chart = {
    type       = "LineChart"
    x          = "_c_valid_from"
    legend     = { type = "list", visible = true }
    lineConfig = { curve = "Curve", areaFillType = "None" }
    xConfig    = { valueFormat = { notation = "standard" } }
    yConfig    = { show = true, valueFormat = { options = { notation = "standard", maximumFractionDigits = 2 } } }
  }

  portal_cards = [
    {
      key      = "grid-data-api"
      label    = "Grid data load time: the API call that fills the Vendor Portal grid, successful runs (seconds, 15 minute buckets)"
      inputs   = ["Net_HTTP"]
      pipeline = file("${path.module}/dashboards/portal_grid_data_api.opal")
      vega     = merge(local.portal_line_chart, { y = ["p50 (s)", "p95 (s)"] })
    },
    {
      key      = "grid-shown"
      label    = "Grid shown: share of Grid Load runs where the Vendor Portal data grid showed rows (%, 1 hour buckets)"
      inputs   = ["Web_Transactions"]
      pipeline = file("${path.module}/dashboards/portal_grid_shown.opal")
      vega     = merge(local.portal_line_chart, { y = ["Grid shown (%)"] })
    },
    {
      key      = "page-load"
      label    = "Vendor Portal page load in the browser, successful Site Load runs (seconds, 15 minute buckets)"
      inputs   = ["Site_Load"]
      pipeline = file("${path.module}/dashboards/portal_page_load.opal")
      vega     = merge(local.portal_line_chart, { y = ["Contentful paint p50 (s)", "Full load p50 (s)"] })
    },
    {
      key      = "failed-runs"
      label    = "Failed Vendor Portal Scout runs with the ControlUp failure text, newest first"
      inputs   = ["Web_Transactions", "Site_Load", "Net_HTTP"]
      pipeline = file("${path.module}/dashboards/portal_failed_runs.opal")
      vega     = null
    },
  ]

  portal_time_range = {
    display               = "Past 24 hours"
    originalDisplay       = "Past 24 hours"
    startTime             = null
    endTime               = null
    millisFromCurrentTime = 86400000
    timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_24_HOURS" }
  }

  portal_stage_tab_time_range = {
    display               = "Past 4 hours"
    originalDisplay       = "Past 4 hours"
    startTime             = null
    endTime               = null
    millisFromCurrentTime = 14400000
    timeRangeInfo         = { key = "PRESETS", name = "Presets", presetType = "PAST_4_HOURS" }
  }

  portal_stages = [
    for index, card in local.portal_cards : {
      id       = "stage-portal-scouts-${card.key}"
      params   = null
      pipeline = card.pipeline
      input = [
        for name in card.inputs : {
          inputName   = name
          inputRole   = "Data"
          datasetId   = local.portal_dataset_inputs[name]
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
            datasetId   = local.portal_dataset_inputs[name]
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
        hasCustomTimeOverride                   = false
        stageTimeRange                          = local.portal_stage_tab_time_range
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

  portal_grid = [
    { card = "grid-data-api", h = 10, w = 12, x = 0, y = 0 },
    { card = "grid-shown", h = 8, w = 6, x = 0, y = 10 },
    { card = "page-load", h = 8, w = 6, x = 6, y = 10 },
    { card = "failed-runs", h = 12, w = 12, x = 0, y = 18 },
  ]
}

resource "observe_dashboard" "portal_scouts" {
  name        = "ControlUp/Vendor Portal Scouts"
  description = "ControlUp Scouts named \"Vendor Portal - ...\" check the Vendor Portal prod UI every 15 minutes from Custom Hives US-WEST-1, US-WEST-2 and US-CENTRAL-1. Grid data load time: latency_ms of the Grid Data API Scouts (HTTP GET of the summaryTable call that fills the home-page grid). Grid shown: share of Grid Load runs (Web Transactions) where the data grid showed rows. Page load: contentful paint and full load of the Site Load Scouts. Times are in seconds. Failed runs list the ControlUp failure text (fail_reason, fail_reason_details), redacted by the ControlUp service."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages      = jsonencode(local.portal_stages)
  parameters  = jsonencode([])

  layout = jsonencode({
    autoPack = true
    gridLayout = {
      sections = [
        {
          card = { cardType = "section", closed = false, title = "Is Vendor Portal prod up, does its grid load, and how long does it take?" }
          items = [
            for item in local.portal_grid : {
              card   = { cardType = "stage", stageId = "stage-portal-scouts-${item.card}" }
              layout = { h = item.h, w = item.w, x = item.x, y = item.y }
            }
          ]
        },
      ]
    }
    stageListLayout = {
      isModified      = false
      opalVersion     = "v2021_01_01"
      selectedStageId = "stage-portal-scouts-grid-data-api"
      timeRange       = local.portal_time_range
    }
  })

  depends_on = [module.controlup_test]
}
