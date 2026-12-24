# wf-observe-request-form-ado

Microsoft Forms trigger (Observe Request form) -> creates an ADO User Story (parent Feature <YOUR_PARENT_FEATURE_ID>, area IDE) -> processes optional onboarding or access uploads -> posts a card to the appropriate Teams channel through `wf-alert-dispatcher`.

## Routes and cards

| Form route | Card title prefix | Alert Dispatcher channel |
|---|---|---|
| `Intro_to_Observe` | `Observe Intro` | `General Requests` |
| `Onboarding` | `Observe Intake` | `Intake Requests` |
| `Access` | `Observe Access` | `Access Requests` |
| `Support` | `Observe Support` | `General Requests` |

The card title adds the response ID to the route's title prefix. Cards use `kind: request`, `status: New`, and `wf-observe-request-hub` as their source. The requester is the Office 365 profile display name, falling back to `Authenticated requester`. Card fields include the request type and attachment-processing status. The ADO link is built from the created story ID as `https://dev.azure.com/YOUR_ORG/YOUR_PROJECT/_workitems/edit/<id>`.

## Attachments and alert_dispatcher

Onboarding submissions can include files; Access submissions can include an attached user list. The workflow validates upload metadata, processes the files, and reports the attachment outcome. Intro to Observe and Support have no upload branch.

`Post_to_AlertDispatcher` runs after `Report_Attachment_Result`, so the card includes the attachment outcome rather than being sent in parallel with file processing. It invokes `wf-alert-dispatcher` using the built-in Standard workflow action; no callback URL, SAS token, or Key Vault secret is configured for this call. `Report_AlertDispatcher_Result` runs after the invocation succeeds, fails, or times out and records the result against the ADO story.

## Post-deploy verification

1. Submit each form route and confirm that it creates an ADO story under the expected parent Feature.
2. Test Onboarding and Access with and without uploads; confirm attachments and the reported attachment outcome on the story.
3. Confirm the card appears in the route's Teams channel, its ADO link opens the created story, and `Report_AlertDispatcher_Result` records the invocation outcome.

## Rollback

Disable the workflow trigger in `<LOGIC_APP_HOST>` to stop processing new form responses.