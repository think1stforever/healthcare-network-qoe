# Call Records OPAL snapshot (rollback baseline)

Byte-faithful copy of the **live** `MS Teams/Call Records` dataset
(`<CALL_RECORDS_DATASET_OID>`, synthetic catalog ID `41000023`) OPAL as it was **before** the QoE + network
classification was externalized to reference tables.

| File | What it is |
|---|---|
| `call_records_stage1_cidrs.opal` | Stage 1 (SDWAN/Sites -> CIDR/site_code lookup), unchanged |
| `call_records_stage2_main.opal` | Stage 2 main pipeline with the original inline QoE + network classification |

## Roll back

If the reference-table refactor misbehaves in Observe:

1. Restore `infra/prod/teams/ms_teams/opal/call_records_stage2_main.opal` from the
   copy here, and drop the `NetClass` / `Thresholds` inputs (and the two reference
   tables) from `infra/prod/teams/ms_teams/`.
2. `terraform plan` then shows the dataset returning to this baseline; the gated
   apply reverts it.
3. Alternatively `git revert` the refactor commit, or restore the live dataset
   from Observe's own dataset version history.

No re-materialization is needed -- dataset-definition changes take effect on the
next query.