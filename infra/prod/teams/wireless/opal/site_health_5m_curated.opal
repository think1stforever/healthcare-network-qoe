// >> extract records array from FIELDS column
make_col records_array: FIELDS."records"

// >> flatten the array (each element becomes its own row)
// _c_records_array_path = index (0, 1, 2, ...)
// _c_records_array_value = the full JSON object for that record
flatten_single records_array

// >> extract fields from each record object using _c_records_array_value
make_col
  site_id:                              string(_c_records_array_value.id),
  site_hierarchy:                       string(_c_records_array_value.siteHierarchy),
  site_hierarchy_id:                    string(_c_records_array_value.siteHierarchyId),
  site_type:                            string(_c_records_array_value.siteType),
  // site_hierarchy breakdown later
  
  poll_time:                            parse_isotime(string(FIELDS."window_end")),
  cluster_url:                          string(_c_records_array_value.clusterUrl),

  latitude:                             float64(_c_records_array_value.latitude),
  longitude:                            float64(_c_records_array_value.longitude),
  
  issue_count:                          int64(_c_records_array_value.issueCount),
  p1_issue_count:                       int64(_c_records_array_value.p1IssueCount),
  p2_issue_count:                       int64(_c_records_array_value.p2IssueCount),
  p3_issue_count:                       int64(_c_records_array_value.p3IssueCount),
  p4_issue_count:                       int64(_c_records_array_value.p4IssueCount),
  
  client_count:                         int64(_c_records_array_value.clientCount),
  client_good_health_count:             int64(_c_records_array_value.clientGoodHealthCount),
  
  wired_client_count:                   int64(_c_records_array_value.wiredClientCount),
  wired_client_good_health_count:       int64(_c_records_array_value.wiredClientGoodHealthCount),
  
  wireless_client_count:                int64(_c_records_array_value.wirelessClientCount),
  wireless_client_good_health_count:    int64(_c_records_array_value.wirelessClientGoodHealthCount),
  
  wireless_device_count:                int64(_c_records_array_value.wirelessDeviceCount),
  wireless_device_good_health_count:    int64(_c_records_array_value.wirelessDeviceGoodHealthCount),
  
  network_device_count:                 int64(_c_records_array_value.networkDeviceCount),
  network_device_good_health_count:     int64(_c_records_array_value.networkDeviceGoodHealthCount),
  
  ap_device_count:                      int64(_c_records_array_value.apDeviceCount),
  ap_device_good_health_count:          int64(_c_records_array_value.apDeviceGoodHealthCount),
  
  wlc_device_count:                     int64(_c_records_array_value.wlcDeviceCount),
  wlc_device_good_health_count:         int64(_c_records_array_value.wlcDeviceGoodHealthCount),
  
  switch_device_count:                  int64(_c_records_array_value.switchDeviceCount),
  switch_device_good_health_count:      int64(_c_records_array_value.switchDeviceGoodHealthCount),
  
  access_device_count:                  int64(_c_records_array_value.accessDeviceCount),
  access_device_good_health_count:      int64(_c_records_array_value.accessDeviceGoodHealthCount),
  
  core_device_count:                    int64(_c_records_array_value.coreDeviceCount),
  core_device_good_health_count:        int64(_c_records_array_value.coreDeviceGoodHealthCount),
  
  distribution_device_count:            int64(_c_records_array_value.distributionDeviceCount),
  distribution_device_good_health_count:int64(_c_records_array_value.distributionDeviceGoodHealthCount),
  
  router_device_count:                  int64(_c_records_array_value.routerDeviceCount),
  router_device_good_health_count:      int64(_c_records_array_value.routerDeviceGoodHealthCount),
  
  client_data_usage_bytes:              float64(_c_records_array_value.clientDataUsage)

// >> cast percentage fields as float to keep them nullable (no null to 0 conversion)
make_col
  client_health_pct:                    float64(_c_records_array_value.clientGoodHealthPercentage),
  wired_client_health_pct:              float64(_c_records_array_value.wiredClientGoodHealthPercentage),
  wireless_client_health_pct:           float64(_c_records_array_value.wirelessClientGoodHealthPercentage),
  wireless_device_health_pct:           float64(_c_records_array_value.wirelessDeviceGoodHealthPercentage),
  network_device_health_pct:            float64(_c_records_array_value.networkDeviceGoodHealthPercentage),
  ap_device_health_pct:                 float64(_c_records_array_value.apDeviceGoodHealthPercentage),
  wlc_device_health_pct:                float64(_c_records_array_value.wlcDeviceGoodHealthPercentage),
  switch_device_health_pct:             float64(_c_records_array_value.switchDeviceGoodHealthPercentage),
  access_device_health_pct:             float64(_c_records_array_value.accessDeviceGoodHealthPercentage),
  core_device_health_pct:               float64(_c_records_array_value.coreDeviceGoodHealthPercentage),
  distribution_device_health_pct:       float64(_c_records_array_value.distributionDeviceGoodHealthPercentage),
  router_device_health_pct:             float64(_c_records_array_value.routerDeviceGoodHealthPercentage)

// >> calculate fallback percentages when source percentage is null
make_col
  client_health_pct_derived:
    if(client_count > 0,
       100.0 * float64(client_good_health_count) / float64(client_count),
       numeric_null()),
  
  wired_client_health_pct_derived:
    if(wired_client_count > 0,
       100.0 * float64(wired_client_good_health_count) / float64(wired_client_count),
       numeric_null()),
  
  wireless_client_health_pct_derived:
    if(wireless_client_count > 0,
       100.0 * float64(wireless_client_good_health_count) / float64(wireless_client_count),
       numeric_null()),

  network_device_health_pct_derived:
    if(network_device_count > 0,
       100.0 * float64(network_device_good_health_count) / float64(network_device_count),
       numeric_null()),

  wireless_device_health_pct_derived:
    if(wireless_device_count > 0,
       100.0 * float64(wireless_device_good_health_count) / float64(wireless_device_count),
       numeric_null()),

  ap_device_health_pct_derived:
    if(ap_device_count > 0,
       100.0 * float64(ap_device_good_health_count) / float64(ap_device_count),
       numeric_null()),

  wlc_device_health_pct_derived:
    if(wlc_device_count > 0,
       100.0 * float64(wlc_device_good_health_count) / float64(wlc_device_count),
       numeric_null()),

  switch_device_health_pct_derived:
    if(switch_device_count > 0,
       100.0 * float64(switch_device_good_health_count) / float64(switch_device_count),
       numeric_null()),

  access_device_health_pct_derived:
    if(access_device_count > 0,
       100.0 * float64(access_device_good_health_count) / float64(access_device_count),
       numeric_null()),

  core_device_health_pct_derived:
    if(core_device_count > 0,
       100.0 * float64(core_device_good_health_count) / float64(core_device_count),
       numeric_null()),

  distribution_device_health_pct_derived:
    if(distribution_device_count > 0,
       100.0 * float64(distribution_device_good_health_count) / float64(distribution_device_count),
       numeric_null()),

  router_device_health_pct_derived:
    if(router_device_count > 0,
       100.0 * float64(router_device_good_health_count) / float64(router_device_count),
       numeric_null())

// >> use coalesce to prefer the source percentage when available, falling back to the derived one:
make_col
  client_health_pct:                    coalesce(client_health_pct, client_health_pct_derived),
  wired_client_health_pct:              coalesce(wired_client_health_pct, wired_client_health_pct_derived),
  wireless_client_health_pct:           coalesce(wireless_client_health_pct, wireless_client_health_pct_derived),
  wireless_device_health_pct:           coalesce(wireless_device_health_pct, wireless_device_health_pct_derived),
  network_device_health_pct:            coalesce(network_device_health_pct, network_device_health_pct_derived),
  ap_device_health_pct:                 coalesce(ap_device_health_pct, ap_device_health_pct_derived),
  wlc_device_health_pct:                coalesce(wlc_device_health_pct, wlc_device_health_pct_derived),
  switch_device_health_pct:             coalesce(switch_device_health_pct, switch_device_health_pct_derived),
  access_device_health_pct:             coalesce(access_device_health_pct, access_device_health_pct_derived),
  core_device_health_pct:               coalesce(core_device_health_pct, core_device_health_pct_derived),
  distribution_device_health_pct:       coalesce(distribution_device_health_pct, distribution_device_health_pct_derived),
  router_device_health_pct:             coalesce(router_device_health_pct, router_device_health_pct_derived)

// >> parse site_hierarchy into dimensional levels (split by /) using regex; variations
// Global/United States/California/Metro/CAHOSP1
// Global/United States/Washington/Metro/WAHOSP1 - Meridian Clinic Lab
// Global/United States/Mountain/Coastal/MHAR01 - Coastal Regional Pavilion
// Global/United States/Washington/Metro/MEMED01 - North Rehab Campus/Medical Office Building
// Global/United States/California/Metro/CACLIN2 - Westside Medical Building
// Global/United States/Washington/Metro/WAHOSP1 - Urgent Care
make_col
  hierarchy_l2_country:                 split_part(site_hierarchy, "/", 2),
  hierarchy_l3_state:                   split_part(site_hierarchy, "/", 3),
  hierarchy_l4_city:                    split_part(site_hierarchy, "/", 4)
extract_regex site_hierarchy, /\/(?P<site_code>[A-Z][A-Z0-9,]+) - (?P<hierarchy_l5_site>\S.*\S|\S)/

// >> set the timestamp (official event time) using poll_time value; overrides Observe's ingestion time
// reject older data than 4h from Observe's ingestion time; temporarily use #d (i.e. 90d) when backfilling data
set_valid_from options(max_time_diff:4h), poll_time

// >> pick desired columns (instead of dropping unwanted columns) to have control over columns shown
// also prevents any new system / intermediate columns accidentally leaking into the dataset in the future 
pick_col
  // identity & location
  poll_time,
  site_id,
  site_hierarchy,
  site_hierarchy_id,
  site_type,
  cluster_url,
  latitude,
  longitude,

  // hierarchy dimensions
  hierarchy_l2_country,
  hierarchy_l3_state,
  hierarchy_l4_city,
  hierarchy_l5_site,
  site_code,

  // issues
  issue_count,
  p1_issue_count,
  p2_issue_count,
  p3_issue_count,
  p4_issue_count,

  // clients
  client_count,
  client_good_health_count,
  client_health_pct,
  // wired_client_count,
  // wired_client_good_health_count,
  // wired_client_health_pct,
  wireless_client_count,
  wireless_client_good_health_count,
  wireless_client_health_pct,
  client_data_usage_bytes,

  // network devices
  network_device_count,
  network_device_good_health_count,
  network_device_health_pct,

  // wireless devices
  wireless_device_count,
  wireless_device_good_health_count,
  wireless_device_health_pct,

  // AP (access point) devices
  ap_device_count,
  ap_device_good_health_count,
  ap_device_health_pct,

  // WLC (wireless lan control) devices
  wlc_device_count,
  wlc_device_good_health_count,
  wlc_device_health_pct

  // // switch devices
  // switch_device_count,
  // switch_device_good_health_count,
  // switch_device_health_pct,

  // // access devices
  // access_device_count,
  // access_device_good_health_count,
  // access_device_health_pct,

  // // core devices
  // core_device_count,
  // core_device_good_health_count,
  // core_device_health_pct,

  // // distribution devices
  // distribution_device_count,
  // distribution_device_good_health_count,
  // distribution_device_health_pct,

  // // router devices
  // router_device_count,
  // router_device_good_health_count,
  // router_device_health_pct

// >> aggregate and de-duplicate on (poll_time, site_id), and keep the latest ingested record
statsby
  site_hierarchy:                       last_not_null(site_hierarchy),
  hierarchy_l2_country:                 last_not_null(hierarchy_l2_country),
  hierarchy_l3_state:                   last_not_null(hierarchy_l3_state),
  hierarchy_l4_city:                    last_not_null(hierarchy_l4_city),
  hierarchy_l5_site:                    last_not_null(hierarchy_l5_site),
  site_code:                            last_not_null(site_code),
  site_type:                            last_not_null(site_type),
  latitude:                             last_not_null(latitude),
  longitude:                            last_not_null(longitude),
  issue_count:                          last_not_null(issue_count),
  p1_issue_count:                       last_not_null(p1_issue_count),
  p2_issue_count:                       last_not_null(p2_issue_count),
  p3_issue_count:                       last_not_null(p3_issue_count),
  p4_issue_count:                       last_not_null(p4_issue_count),
  client_count:                         last_not_null(client_count),
  client_good_health_count:             last_not_null(client_good_health_count),
  client_health_pct:                    last_not_null(client_health_pct),
  // wired_client_count:                   last_not_null(wired_client_count),
  // wired_client_good_health_count:       last_not_null(wired_client_good_health_count),
  // wired_client_health_pct:              last_not_null(wired_client_health_pct),
  wireless_client_count:                last_not_null(wireless_client_count),
  wireless_client_good_health_count:    last_not_null(wireless_client_good_health_count),
  wireless_client_health_pct:           last_not_null(wireless_client_health_pct),
  wireless_device_count:                last_not_null(wireless_device_count),
  wireless_device_good_health_count:    last_not_null(wireless_device_good_health_count),
  wireless_device_health_pct:           last_not_null(wireless_device_health_pct),
  network_device_count:                 last_not_null(network_device_count),
  network_device_good_health_count:     last_not_null(network_device_good_health_count),
  network_device_health_pct:            last_not_null(network_device_health_pct),
  ap_device_count:                      last_not_null(ap_device_count),
  ap_device_good_health_count:          last_not_null(ap_device_good_health_count),
  ap_device_health_pct:                 last_not_null(ap_device_health_pct),
  wlc_device_count:                     last_not_null(wlc_device_count),
  wlc_device_good_health_count:         last_not_null(wlc_device_good_health_count),
  wlc_device_health_pct:                last_not_null(wlc_device_health_pct),
  // switch_device_count:                  last_not_null(switch_device_count),
  // switch_device_good_health_count:      last_not_null(switch_device_good_health_count),
  // switch_device_health_pct:             last_not_null(switch_device_health_pct),
  // access_device_count:                  last_not_null(access_device_count),
  // access_device_good_health_count:      last_not_null(access_device_good_health_count),
  // access_device_health_pct:             last_not_null(access_device_health_pct),
  // core_device_count:                    last_not_null(core_device_count),
  // core_device_good_health_count:        last_not_null(core_device_good_health_count),
  // core_device_health_pct:               last_not_null(core_device_health_pct),
  // distribution_device_count:            last_not_null(distribution_device_count),
  // distribution_device_good_health_count:last_not_null(distribution_device_good_health_count),
  // distribution_device_health_pct:       last_not_null(distribution_device_health_pct),
  client_data_usage_bytes:              last_not_null(client_data_usage_bytes),
  group_by(poll_time, site_id)

sort asc(hierarchy_l3_state)
