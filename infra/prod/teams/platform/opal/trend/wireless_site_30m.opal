make_col site_code:if(coalesce(site_code, "") = "", "unmapped", site_code)
timechart 30m, polls:count(), clients:sum(client_count), clients_good:sum(client_good_health_count),
  wireless_clients:sum(wireless_client_count), wireless_clients_good:sum(wireless_client_good_health_count),
  aps:sum(ap_device_count), aps_good:sum(ap_device_good_health_count),
  wlcs:sum(wlc_device_count), wlcs_good:sum(wlc_device_good_health_count),
  network_devices:sum(network_device_count), network_devices_good:sum(network_device_good_health_count),
  group_by(site_code)
make_col parts:make_array(make_object(sub_type:"client", tests:clients, good:clients_good),
  make_object(sub_type:"wireless_client", tests:wireless_clients, good:wireless_clients_good),
  make_object(sub_type:"ap", tests:aps, good:aps_good),
  make_object(sub_type:"wlc", tests:wlcs, good:wlcs_good),
  make_object(sub_type:"network_device", tests:network_devices, good:network_devices_good))
flatten_single parts
make_col sub_type:string(_c_parts_value.sub_type), tests:coalesce(int64(_c_parts_value.tests), 0), good:coalesce(int64(_c_parts_value.good), 0)
filter tests > 0
make_col failures:if(tests > good, tests - good, 0)
pick_col _c_valid_from, _c_valid_to, sub_type, site_code, tests, failures, polls
