# A CRM task without outcome no longer overrules a cancelled calendar meeting
Asana: https://app.asana.com/1/734700742714256/project/1211924185203938/task/1221015926715016

## Problem

A meeting that Outlook shows as cancelled, vanished or rescheduled, with no Teams call at all,
counted as held as soon as a CRM VC-task without a documented outcome hung on it. Measured
30.11.2026: 979 past meetings (74 cancelled, 588 vanished, 317 rescheduled).

- `processed.sales_meetings_unified`: `msgraph_map_calls_events()` drops a cancelled event
  nobody joined (`R/msgraph_map_call_event.R`, the `is_canceled` filters). The task then finds no
  calendar row, becomes a net-new `crm_task` row with status `unbekannt`, and
  `crm_status_flags()` reads `unbekannt` as held.
- Metabase model 660 "Termin-Bewertung" (reference SQL
  `docs/sql/2026-11-12-referenz-termin-bewertung.sql`): for the calendar kinds `abgesagt` and
  `verschoben` any CRM task decided the row alone, and `no_outcome` meant held.
- The model did not show `calendar_status`, `teams_status` or `crm_outcome`, so RevOps saw the
  cancellation and the result "held", but not the task that caused the contradiction.

Evidence leads (OT check, 23.11.2026): CRM leads 28098527 (20.11., rescheduled), 38224239 (16.11.,
vanished), 46641473 (03.11., vanished), all `no_call` and `no_outcome`.

## Solution

**unified (dbconnectorR).** `cancelled_meetings_without_call()` derives, per lead and Berlin
day, the calendar meetings that are cancelled, vanished or rescheduled
(`derive_calendar_state()` with `detect_replaced_events()`, as in `build_sales_meetings()`),
invite an external person, have no call in `mapping.msgraph_call_event` and are no Bookings row.
Leads come from `meeting_leads_ableiten()`, the derivation unified uses for active meetings.
`assemble_unified_meetings()` takes the result as `cancelled_meetings`: a net-new task with
status `unbekannt` that meets such a lead and day is written `excluded = TRUE`,
`exclusion_reason = 'abgesagt'` (or `'verschoben'` when any of the day's rows was rescheduled),
`is_no_show = TRUE`. A task with `show_up`, `no_show` or `storniert` is unchanged. A task that
matches an active calendar row never reaches this rule, and neither does an external-tool task
(Zoom, Webex): a cancelled Teams invite next to it says nothing about it.

**Model 660 (reference SQL).** A new column `crm_entscheidet` in `basis` says when the CRM
outcome alone decides a row. For `abgesagt` and `verschoben` that now needs `held`, `no_show` or
`cancelled`; `no_outcome` falls through to the calendar rule (reason `abgesagt`/`verschoben`,
`is_no_show` from Teams). `crm` rows and `ohne_teams_meeting`/`externer_organisator` keep the
old rule. The final SELECT adds `calendar_status`, `teams_status`, `crm_outcome`.

**kpiR.** `abgesagt` joins the deny list of `ist_eigener_termin()`. The SDR reference SQL
(`docs/sql/2026-11-15-referenz-sdr-termine.sql`) passes the three signal columns through, and
every embedded copy of the blocks `termin_bewertung` and `sdr_termine` is synced (checked by
`test-docs-sql-referenz-kopien.R`).

## Decisions

Round of 30.11.2026, answered "passt alles", so each recommendation holds:

- **Q1 Wie erfährt unified von der Absage?** (a) `update_sales_meetings_unified()` additionally
  loads cancelled, vanished and rescheduled calendar meetings without a call and derives their
  lead as today. A task with `unbekannt` without an active calendar row that meets such a
  meeting (same lead, same day) is excluded instead of net-new. Not (b) reading yesterday's
  `processed.sales_meetings`, not (c) keeping cancelled events in the call-event mapping.
- **Q2 Zählt so ein Termin noch als gelegt?** (a) No, as in model 660: `abgesagt` goes on the
  deny list of `ist_eigener_termin()` in kpiR.
- **Q3 Termine ohne Teams-Meeting und mit externem Organisator:** they stay as they are (ADR
  0015). The model change applies only to `art IN ('abgesagt', 'verschoben')`.
- **Q4 Abgesagt als No-Show in der Show-Up-Quote:** not in this ticket; the rule exists today
  and belongs to Asana 1220346269594123. The effect on the rate is measured alongside.
- **Q5 Signalspalten:** `calendar_status`, `teams_status`, `crm_outcome` under these names at
  the end of the SELECT, in model 660 and in the SDR reference SQL.
- **Q6 Grundnamen in unified:** `abgesagt` and `verschoben`, the same words as in model 660.

Confirmed target picture, 30.11.2026 ("go"): `is_no_show` of the excluded unified row follows
model 660; Q25 of the sales-meetings spec holds (a deleted Bookings copy next to an own AE
invitation is no cancellation).

## Affected

- dbconnectorR: `R/sales_meetings_unified_cancelled.R` (new), `R/sales_meetings_unified.R`
  (`assemble_unified_meetings()`, `update_sales_meetings_unified()`),
  `docs/sql/2026-11-12-referenz-termin-bewertung.sql`, `CONTEXT.md`, tests.
- kpiR: `R/support_termine_helpers.R` (`ist_eigener_termin()`), `CONTEXT.md`,
  `docs/sql/2026-11-15-*.sql`, `docs/sql/2026-11-17-referenz-sdr-faelle-close-ab.sql`, tests.
- Tables: `processed.sales_meetings_unified` (written by msgraph-ingestion in studyflix-apps);
  read tables are already in that job's `needed_tables`.
- Metabase model 660 and the SDR models: RevOps takes over the SQL.

## Out of scope

- Mechanism B (lead 25471357, an ambiguous task match becomes an own CRM row): Asana
  1220162820045709 under 1220346269594123.
- Whether a cancelled meeting belongs in the denominator of the show-up rate (Q4).
- Tasks whose cancelled meeting lies on another day or carries another lead: they stay net-new
  and held as before.
- Bookings rows: left out of the cancellation set entirely (Q25), so a cancelled Bookings
  booking with a task without outcome still counts as held.
- The one-off copy in `studyflix-apps/base-apps/platform-metabase-ingestion/one-off/2026-11-17_metabase_sdr_close_ab/`:
  a frozen snapshot of kpiR main 7c0d9c8 for one run, and that script replaces the copied
  blocks by model references before it writes, so the embedded rule never reaches Metabase from
  there.

## Validation

- After install and the next msgraph-ingestion run: the three evidence leads have no held row
  in `processed.sales_meetings_unified` on their meeting day, and the count of net-new
  `crm_task` rows with `unbekannt` drops by roughly the 979 measured meetings.
- The new model 660 SQL run in DBeaver: the same three leads are not `stattgefunden`, and the
  rows show `calendar_status`, `teams_status`, `crm_outcome`.
- Held and laid SDR meetings per month before and after, shared with RevOps (subtask
  1221015926695008).
