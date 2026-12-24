locals {
  scout_health_test_inputs = {
    "Citrix_Gateway"    = "citrix_gateway"
    "Citrix_Storefront" = "citrix_storefront"
    "Entra_ID"          = "entra_id"
    "MS_Teams"          = "ms_teams"
    "Mail"              = "mail"
    "Net_DNS"           = "net_dns"
    "Net_HTTP"          = "net_http"
    "Net_Ping"          = "net_ping"
    "Net_Traceroute"    = "net_traceroute"
    "Shell"             = "shell"
    "Site_Load"         = "siteload"
    "Web_Transactions"  = "web_transactions"
  }

  scout_health_dataset_inputs = merge(
    {
      "Scouts" = module.controlup_scout.dataset_id
      "Hive"   = module.controlup_hive.dataset_id
    },
    { for name, key in local.scout_health_test_inputs : name => module.controlup_test[key].dataset_id }
  )

  scout_health_all_inputs  = keys(local.scout_health_dataset_inputs)
  scout_health_test_names  = keys(local.scout_health_test_inputs)
  scout_health_stage_label = "stage-scout-health"

  scout_health_cards = [
    {
      key      = "silent-scouts"
      label    = "Silent Scouts: approved and online Scouts with no Test result in the last 3 hours, with their Hive and the time of the last result"
      inputs   = local.scout_health_all_inputs
      pipeline = file("${path.module}/dashboards/scout_health_silent.opal")
      vega     = null
    },
    {
      key      = "hives"
      label    = "Hives: Scouts per Hive, how many are silent and the newest result"
      inputs   = local.scout_health_all_inputs
      pipeline = file("${path.module}/dashboards/scout_health_hives.opal")
      vega     = null
    },
    {
      key      = "freshness"
      label    = "Test cycle freshness: age of the newest result per Test type (minutes; the service collects hourly and results arrive about 15 minutes later)"
      inputs   = local.scout_health_test_names
      pipeline = file("${path.module}/dashboards/scout_health_freshness.opal")
      vega     = null
    },
    {
      key      = "results-per-hour"
      label    = "Results per hour, all Test types: a drop to zero means ControlUp stopped running Scouts or results stopped arriving"
      inputs   = local.scout_health_test_names
      pipeline = file("${path.module}/dashboards/scout_health_results_per_hour.opal")
      vega     = merge(local.portal_line_chart, { y = ["Results per hour"] })
    },
  ]

  scout_health_stages = [
    for index, card in local.scout_health_cards : {
      id       = "${local.scout_health_stage_label}-${card.key}"
      params   = null
      pipeline = card.pipeline
      input = [
        for name in card.inputs : {
          inputName   = name
          inputRole   = "Data"
          datasetId   = local.scout_health_dataset_inputs[name]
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
            datasetId   = local.scout_health_dataset_inputs[name]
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

  scout_health_grid = [
    { card = "silent-scouts", h = 12, w = 12, x = 0, y = 0 },
    { card = "hives", h = 10, w = 6, x = 0, y = 12 },
    { card = "freshness", h = 10, w = 6, x = 6, y = 12 },
    { card = "results-per-hour", h = 9, w = 12, x = 0, y = 22 },
  ]
}

resource "observe_dashboard" "scout_health" {
  name        = "ControlUp/Scout Health"
  description = "Why a ControlUp Scout alarm fired. Silent Scouts: approved and online Scouts with no Test result in the last 3 hours, with Hive and last result time (the Scouts behind the Platform/ControlUp Scout Without Test Results alarms). Hives: Scouts and silent Scouts per Hive. Test cycle freshness: age of the newest result per Test type. Results per hour: all Test types together, so a vendor-side stop shows as a drop. Use the Past 24 hours time range or longer."
  object_tags = merge(var.production_dataset_object_tags, var.team_object_tags)
  stages      = jsonencode(local.scout_health_stages)
  parameters  = jsonencode([])

  layout = jsonencode({
    autoPack = true
    gridLayout = {
      sections = [
        {
          card = { cardType = "section", closed = false, title = "Which Scouts are silent, in which Hive, and since when?" }
          items = [
            for item in local.scout_health_grid : {
              card   = { cardType = "stage", stageId = "${local.scout_health_stage_label}-${item.card}" }
              layout = { h = item.h, w = item.w, x = item.x, y = item.y }
            }
          ]
        },
      ]
    }
    stageListLayout = {
      isModified      = false
      opalVersion     = "v2021_01_01"
      selectedStageId = "${local.scout_health_stage_label}-silent-scouts"
      timeRange       = local.portal_time_range
    }
  })

  depends_on = [module.controlup_test]
}
