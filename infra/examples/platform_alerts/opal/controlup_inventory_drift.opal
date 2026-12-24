@scouts <- @"Scouts" {
  make_event
  make_col snap_last:window(max(collected_at), group_by())
  make_col snap_rows:window(count(), group_by(collected_at))
  make_col complete:snap_rows >= window(max(if(collected_at < snap_last, snap_rows, 0)), group_by()) * 0.8
  filter collected_at = snap_last or (collected_at <= snap_last - 150m and complete)
  make_col base_at:window(max(if(collected_at <= snap_last - 150m, collected_at, snap_last - 1000h)), group_by())
  filter base_at > snap_last - 100h and (collected_at = snap_last or collected_at = base_at)
  make_col side:if(collected_at = snap_last, "new", "old")
  make_col rows_new:window(sum(if(side = "new", 1, 0)), group_by()), rows_old:window(sum(if(side = "old", 1, 0)), group_by())
  make_col partial:if(rows_new < rows_old * 0.8, 1, 0)
  make_col hives_key:string(hives), enabled_key:string(enabled), approved_key:string(approved)
  statsby n_new:sum(if(side = "new", 1, 0)), n_old:sum(if(side = "old", 1, 0)), new_name:any_not_null(if(side = "new", scout_name, string_null())), old_name:any_not_null(if(side = "old", scout_name, string_null())), new_type:any_not_null(if(side = "new", sub_type, string_null())), old_type:any_not_null(if(side = "old", sub_type, string_null())), new_hives:any_not_null(if(side = "new", hives_key, string_null())), old_hives:any_not_null(if(side = "old", hives_key, string_null())), new_enabled:any_not_null(if(side = "new", enabled_key, string_null())), old_enabled:any_not_null(if(side = "old", enabled_key, string_null())), new_approved:any_not_null(if(side = "new", approved_key, string_null())), old_approved:any_not_null(if(side = "old", approved_key, string_null())), new_status:any_not_null(if(side = "new", status, string_null())), old_status:any_not_null(if(side = "old", status, string_null())), run_at:max(snap_last), partial:max(partial), group_by(scout_id)
  make_col both_online:new_status = "online" and old_status = "online"
  make_col label:strcat("Scout ", coalesce(new_name, old_name, ""), " (", scout_id, ")")
  make_col details:strcat(
    if(both_online and coalesce(old_name, "") != coalesce(new_name, ""), strcat(", renamed from ", coalesce(old_name, "")), ""),
    if(both_online and coalesce(old_type, "") != coalesce(new_type, ""), strcat(", sub_type ", coalesce(old_type, ""), " -> ", coalesce(new_type, "")), ""),
    if(both_online and coalesce(old_hives, "") != coalesce(new_hives, ""), strcat(", Hives ", coalesce(old_hives, ""), " -> ", coalesce(new_hives, "")), ""),
    if(coalesce(old_enabled, "") != coalesce(new_enabled, ""), strcat(", enabled ", coalesce(old_enabled, ""), " -> ", coalesce(new_enabled, "")), ""),
    if(coalesce(old_approved, "") != coalesce(new_approved, ""), strcat(", approved ", coalesce(old_approved, ""), " -> ", coalesce(new_approved, "")), ""))
  make_col change:case(n_new = 0, strcat(label, " removed"), n_old = 0, strcat(label, " added"), details != "", strcat(label, ": ", replace_regex(details, /^, /, "")), true, string_null())
  pick_col run_at, change, partial
}

make_event
make_col snap_last:window(max(collected_at), group_by())
make_col snap_rows:window(count(), group_by(collected_at))
make_col complete:snap_rows >= window(max(if(collected_at < snap_last, snap_rows, 0)), group_by()) * 0.8
filter collected_at = snap_last or (collected_at <= snap_last - 150m and complete)
make_col base_at:window(max(if(collected_at <= snap_last - 150m, collected_at, snap_last - 1000h)), group_by())
filter base_at > snap_last - 100h and (collected_at = snap_last or collected_at = base_at)
make_col side:if(collected_at = snap_last, "new", "old")
make_col rows_new:window(sum(if(side = "new", 1, 0)), group_by()), rows_old:window(sum(if(side = "old", 1, 0)), group_by())
make_col partial:if(rows_new < rows_old * 0.8, 1, 0)
statsby n_new:sum(if(side = "new", 1, 0)), n_old:sum(if(side = "old", 1, 0)), new_name:any_not_null(if(side = "new", name, string_null())), old_name:any_not_null(if(side = "old", name, string_null())), new_site:any_not_null(if(side = "new", site_code, string_null())), old_site:any_not_null(if(side = "old", site_code, string_null())), run_at:max(snap_last), partial:max(partial), group_by(hive_type, hive_id)
make_col label:strcat("Hive ", coalesce(new_name, old_name, ""), " (", string(hive_id), ")")
make_col details:strcat(
  if(coalesce(old_name, "") != coalesce(new_name, ""), strcat(", renamed from ", coalesce(old_name, "")), ""),
  if(coalesce(old_site, "") != coalesce(new_site, ""), strcat(", site_code ", coalesce(old_site, ""), " -> ", coalesce(new_site, "")), ""))
make_col change:case(n_new = 0, strcat(label, " removed"), n_old = 0, strcat(label, " added"), details != "", strcat(label, ": ", replace_regex(details, /^, /, "")), true, string_null())
pick_col run_at, change, partial
union @scouts
make_col any_partial:window(max(partial), group_by())
filter any_partial = 0 and not is_null(change)
make_col n_changes:window(count(), group_by())
make_col rn:window(row_number(), group_by(), order_by(change))
filter rn <= 15
statsby changes_shown:count(), list:string_agg(change, "; ", order_by(change)), run_at:max(run_at), n_changes:max(n_changes), group_by()
make_col drift_run:format_time(run_at, "YYYY-MM-DD HH24:MI")
make_col all_changes:if(n_changes > changes_shown, strcat(list, "; and ", string(n_changes - changes_shown), " more"), list)
make_col drift_list:if(strlen(all_changes) > 110, strcat(substring(all_changes, 0, 85), "... ", string(n_changes), " changes, see alert data"), all_changes)
filter n_changes > 0
pick_col drift_run, drift_list, n_changes, all_changes
