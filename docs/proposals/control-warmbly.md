# Control Warmbly: per-workspace feature toggles

**Status:** proposal v4, phase 1 only, accepted by the owner.
**Rule:** nothing is ever deleted, and phase 1 changes no backend behaviour.

## Goal

A lighter Warmbly. A new always-visible **Control Warmbly** page lets a workspace switch dashboard tabs on or off. Phase 1: off means hidden in the sidebar and the page redirects to Control Warmbly. The API, schedulers, webhooks and all data are untouched.

Hiding is not access control. The API and the data stay live while a tab is hidden, and the toggle copy and the guide say so.

## Safety first (real mailboxes, active org)

- The local backend was not running when checked, so live mailboxes and the active org could not be inspected. Check them with the stack up before the migration is applied.
- Default is empty: nothing is disabled until a manager flips a toggle. Existing behaviour is unchanged on deploy.
- No DELETE, no TRUNCATE, no destructive migration. The only schema change adds one column.
- Mailbox sending, sync and warmup are never gated.
- Anything that would remove or reset data is a separate step that is asked about first.

## Tabs

**Toggleable (8):** Lead finder, Forms, Reports, Deliverability, Placement tests, CRM, Integrations, Automations. Keys are stable ids, not labels.

| Key | Sidebar rows | Routes redirected |
| --- | --- | --- |
| `leads` | Lead finder | `/app/leads` |
| `forms` | Forms | `/app/forms` |
| `reports` | Reports | `/app/reports` |
| `deliverability` | Deliverability | `/app/deliverability` |
| `placement` | Placement tests | `/app/placement` |
| `crm` | Pipelines, Deals, Tasks, Meetings | `/app/crm/*` |
| `integrations` | Integrations | `/app/integrations` |
| `automations` | Automations | `/app/automations` |

**Always on:** Inbox, Accounts, Campaigns, Contacts, Templates, Analytics, API Keys, Audit log, Settings and Control Warmbly.

- Contacts, Templates and Analytics are linked from inside Campaigns and the sidebar chips, so hiding them would break campaign setup.
- API Keys and Audit log stay reachable so a leaked key can always be revoked from the dashboard and the audit trail is always readable.

Hiding only narrows what the existing plan, permission and partner gates already allow. It never grants a tab.

## Data model

- `organizations.disabled_features text[] NOT NULL DEFAULT '{}'`. Take the next migration number after the highest on `origin/main`, and renumber at rebase if another branch lands first. Run `make check-migrations` before pushing. The `.down.sql` drops the column and is never run automatically.
- Expand-only. The previous release ignores the column, so a rollback simply shows every tab again. A new web build against an old backend sees no field and shows every tab. Supported window: the release before this one.
- Export/import: `mergeOrganization` copies every writable `organizations` column, so the setting travels with no `spec.go` change. An import overwrites the destination's toggles. The import dialog and `workspace-export-import.mdx` say so.
- Unknown keys are ignored by readers.

## API

- No separate GET: `disabled_features` rides on the organization objects the dashboard already loads (`GET /organization`, `GET /organization/current`).
- `PATCH /v1/organization/current/features` takes one change, `{ "key": "forms", "enabled": false }`. Unknown key is `400`. JWT-only, manage-settings permission, audited with the existing entity type `organization`.
- The write is one SQL statement scoped to the organization: `array_append` guarded by `NOT (key = ANY(...))` to disable and `array_remove` to enable. No read-modify-write in Go, so two admins cannot overwrite each other, and repeating a change is a no-op.
- The audit event drives the realtime spine, so every teammate's sidebar updates live.
- Docs: `api/endpoints.mdx`, a new guide page registered in `guides/meta.json`, and `guides/workspace-export-import.mdx`. No new error code in phase 1.

## Backend (phase 1: none)

- No middleware, no 403, no scheduler or webhook changes. The setting is stored and served, and only the dashboard reads it.
- Phase 2, only if wanted later and each part separately approved: block a tab's own API routes, and pause producers wholly owned by one tab. Review found real hazards there (shared analytics and placement routes, inbound unsubscribe webhooks, campaign placement monitors, form submissions, the API-key contract), so none of it is in this proposal.

## Frontend (`web/`)

- Source of truth: an additive `disabled_features` field on the organization object that `web/src/lib/boot.ts` already fetches. No second round trip, so a hidden tab never flashes. The route loader prefetches it and `beforeLoad` redirects.
- The existing `organization` spine entry invalidates the organizations query, which `AppNav` and the `AppShell` redirect both read.
- `AppNav` filters out rows whose key is disabled. `Control Warmbly` is pinned and cannot be hidden. Before building, list every in-app link into the eight toggleable routes (campaign wizard, Advisor surfaces, sidebar chips, command palette) and keep each one working or hide it with its tab.
- The page: one row per toggleable tab with the shared `Toggle`, optimistic update and rollback on error. Members without manage-settings see the toggles disabled.

## Rollout

1. Migration, repository and the two endpoints.
2. Control Warmbly page, sidebar filter and redirect.
3. Docs, then `make fmt`, `make lint`, `pnpm typecheck` and `pnpm lint` in `web/`.

## Checklist

- [x] Proposal written and accepted by the owner
- [x] Reviewed against `origin/main`, findings folded in (v4)
- [x] Scope cut to phase 1 (hide-only, no backend behaviour change)
- [x] Toggle list narrowed to 8 tabs, with a route map
- [x] Proposal saved as Markdown in `docs/proposals/`
- [x] Backup of the main org: full `pg_dump` plus `.env` and encryption key in `~/warmbly-backups/`, verified (658 entries, 7 orgs, 23 mailboxes, 1 encrypted key)
- [x] Migration `000433` (renumbered after `main` took `000432`) and repository (`disabled_features`, atomic per-key write)
- [x] `PATCH /organization/current/features` (audited as entity `organization`, so the existing realtime spine refreshes sidebars); `disabled_features` returned on the org list the dashboard boots with
- [x] Control Warmbly page (read-only for non-managers), sidebar filter and redirect
- [x] Docs: `api/endpoints.mdx`, new guide page, export/import note
- [x] `gofmt` clean, touched Go packages compile, `tsc` clean on touched web files, eslint clean on touched web files
- [x] `make check-migrations` passes (431 migrations, no duplicates)
- [ ] (not run here) `make lint`: stops at `join-check` (needs util-linux `flock`, absent on macOS) and `golangci-lint` is not installed here; `gofmt` and `go vet` on touched packages are clean
- [ ] (not run here) `pnpm typecheck` once `libphonenumber-js` is installed (missing in `web/node_modules`, unrelated to this change)
- [x] Backend booted on the dev stack: migration 000432 applied clean (not dirty), 7 orgs intact, `/health` 200
- [x] Toggled in the running dashboard (owner confirmed it works)
- [ ] (not run here) `pnpm types:check` and `pnpm lint` in `docs/` (`docs/node_modules` is not installed)
- [x] Committed on `feat/control-warmbly` (not pushed, no PR yet)

## Open points

- Check the live mailboxes and active org with the backend running before the migration is applied. Nothing is deleted at any step.

## Work log: 12 and 13 December 2026

This section supersedes the open point above: the backend was running when the checks below were made, and every step started from a verified backup. Legend: `[x]` done and checked, `[ ]` not done or not checked here, with the reason on the line.

### 12 December: making the event path safe to replay and retry

Backend and events
- [x] NATS dead-letter queue, with `warmblyctl events dlq`, `replay-grant` and `replay`
- [x] Kafka records park in `<topic>.dlq` with their origin, attempts and error headers, and the offset is stored only after the park
- [x] Tracking publish to NATS retries up to four times under one `event_id`, and an event given up on is reported and counted
- [x] An inbound bounce or complaint that reached another mailbox of the sending organization is filed under that organization; one for another organization is refused and counted
- [x] Delay notices become an `INBOUND_DEFERRAL` job event behind the default-off `NDR_DEFERRAL_EVENTS` flag, with the additive branch recorded in the published Avro schema
- [x] Instant automation fires are recorded in the `instant_fire_runs` ledger with a 60 second deadline
- [x] Each durable webhook event id is claimed in `webhook_event_claims` (kept 30 days, excluded from workspace archives)

Database (numbered against `main`, which holds 432)
- [x] 000433 `organization_disabled_features` (Control Warmbly, renumbered)
- [x] 000434 tracking event key, 000435 and 000436 `event_key` indexes on opens and clicks (idempotent writes)
- [x] 000437 `instant_fire_runs`, 000438 `webhook_event_claims`
- [x] The event-key integration test points at the renumbered versions
- [x] Branch `feat/control-warmbly` published to the fork; upstream `main` is not changed

Carried in from earlier sessions
- [x] Final release audit (conditional go) and go-live preparation

### 13 December: local production, audit, and the campaign send switch

Local production deployment (this Mac, no remote host)
- [x] Fresh backup of the main database, test-restored into a throwaway database with matching counts
- [x] Tracking edge rebuilt and recreated, consumer started, workers kept stopped
- [x] Smoke tests across backend, dashboard, tracking, realtime and mail sink
- [x] Data and schema survive a database restart and a backend and consumer restart
- [x] Localhost only: tunnels stopped, a stale backend that held port 8080 replaced

Production readiness audit and test run (read-only audit, then the approved tests)
- [x] Stopped containers no longer restart on their own, so nothing can send by accident
- [x] Blob volume copied read-only, 542 files, SHA256 manifests identical
- [x] Disposable clone (loopback, no worker, mailboxes neutralized): tenant isolation, webhook retry and HMAC, consumer crash recovery, tracking rate limits, controlled load, database and blob restore
- [x] Previous release against the newer schema: boots and serves the same data only with `DB_MIGRATIONS_ON_START=false`; documented in the deployment guide

Campaign send switch (`campaigns.sending_enabled`, migration 000439)
- [x] Off means nothing is dispatched even while the campaign is active; pending and retry tasks hit the same gate
- [x] Enforced twice: an early exit parks the campaign task, and the send reservation re-checks the flag inside its transaction
- [x] Existing campaigns stay on; new campaigns, copies and API or CLI creates start off (owner decision)
- [x] Turning sending on needs `SEND_CAMPAIGNS` on create and update; turning it off needs only edit rights
- [x] Audit entry on every change that carries the field
- [x] Settings toggle (General section), banner with a one-click "Turn sending on", launch review line
- [x] Docs: API reference, endpoints, campaigns guide, rollback window
- [x] Applied to the local live stack after a verified backup: schema 439, all existing campaigns on, counts unchanged, workers stopped
- [ ] Not committed yet

## Checklist by system

| System | Done | Not done or not checked |
| --- | --- | --- |
| Database | 433 to 439 applied locally, idempotent, down migrations work | Hosted rollout order not exercised |
| Backend API | Send switch field, permission gate, audit | Handler-level test of the gate with fakes |
| Consumer and events | DLQ, retries, claims, ledger, deferral flag | Hosted Kafka path not tested |
| Worker | Stopped by design, no change | Start only after sending is verified on purpose |
| Tracking edge | Idempotent events, retry, rate limits tested | None open |
| Web | Toggle, banner, review line, typecheck and lint clean | Not opened in a browser yet |
| Docs | Reference, guide, rollback window | `pnpm build` and link check not run |
| Deploy and ops | Backups, clone tests, local rollout | Native stack is unsupervised |
| Security | Isolation and permission gate tested on a clone | Full CI `make lint` (needs Linux `flock`) |
| Self-host | Defaults unchanged, optional flags only | Fresh install and upgrade path not re-run |

## Future changes (none started, each needs approval)

- [ ] Commit the send switch and push the branch
- [ ] Run the full CI lint on Linux, then open the upstream pull request
- [ ] Set a timezone, start date and guardrails on the active campaign (changes real campaign settings)
- [ ] Decide what to do with unattached Docker volumes left by earlier disposable runs
- [ ] Move the native blob root onto the persistent blob volume (needs a backend and consumer restart)
- [ ] Refuse or warn, instead of crash-looping, when the database is ahead of an older binary
- [ ] Tell CLI users and the `skills/` playbooks that new campaigns start with sending off
- [ ] Show "sending off" on the campaigns list and log an audit entry only when the value changes
- [ ] Supervise the native backend and consumer so they restart on their own
- [ ] Test hosted Kafka, then decide on enabling `NDR_DEFERRAL_EVENTS`
- [ ] Control Warmbly phase 2: block a hidden tab's API routes (each part approved separately)
- [ ] Auto-reply (see `auto-reply.md`)
