# wf-observe-ado-card-sync

Keeps Teams request cards in step with their ADO story. When a story tagged `alert_dispatcher` changes state, it calls `wf-alert-dispatcher` with `kind: request_update`, which edits the original card in place with the new state.

Untested on a host. Not deployed; paste into the portal.

## Flow

1. Trigger `When_a_work_item_is_updated`: Azure DevOps connector (`visualstudioteamservices`), polling every 3 minutes (Pacific Standard Time), `splitOn` per work item. Shape copied from the working host trigger in `wf-ado-sync`: path `/v2/workitemupdated_trigger/YOUR_PROJECT/_apis/wit/wiql`, account `YOUR_ORG`, area path `YOUR_PROJECT\Platform\Observability` (Equals), the same area path the three form flows set on the stories they create.
2. Trigger condition and `Is_tracked_story`: only stories whose `fields.System_Tags` contains `alert_dispatcher` with a non-empty `fields.System_State`. Field keys use underscores (`System_Tags`, `System_State`); the body also has `id`, `rev`, `url`.
3. `Sync_card` scope: `Invoke_AlertDispatcher` (built-in Invoke workflow, no URL or secret) with `{kind, source, ado_id, ado_state}`.
4. `Note_sync_failure` runs on Failed/TimedOut so one story never fails the run or blocks others (each story is its own split run).

State changes only: the trigger does not supply the previous state, so Alert Dispatcher compares the new state to the last state stored on the row and returns `unchanged` for other field edits.

## Notes on the trigger

Only stories created by the automation account sync: the trigger conditions and `Is_tracked_story` both require `fields.System_CreatedBy` (string or object, compared as a string) to contain `automation@example.org` in addition to the tag. Manually created stories with the tag are ignored.

Output shape confirmed from a real run of `wf-ado-sync`. Stories moved out of the IDE area path stop syncing. Known connector limits: not fired by link-only changes.

## Connection

Uses the existing `visualstudioteamservices` connection reference (same as the form flows). No new connection needed if it exists in `connections.json`.

## Behaviour notes

- Cards posted before the mapping row existed (before this change) are skipped (`no_card`).
- Alert Dispatcher writes the row (PK `ado`, RK `ado:<storyId>`) after posting a request card whose `ado_url` is a dev.azure.com work item URL. See the Alert Dispatcher README.

## Verification

1. Submit a form; confirm story has tag `alert_dispatcher` and a card posted.
2. Set the story to Active; within a few minutes the card shows state Active.
3. Resolve or close the story; the card updates again and the "Open in ADO" link still works.
4. Edit only the title: card unchanged (run shows `unchanged`).
5. Untagged story: run does nothing.

## Rollback

Disable the workflow. Cards stay as last posted.
