-- Effect of the rule "a CRM task without outcome no longer overrules a cancelled meeting"
-- Asana: https://app.asana.com/0/0/1221015926715016/f
-- Spec:  dbconnectorR docs/specs/2026-11-30-cancelled-meeting-task-without-outcome.md
--
-- Runs on processed.sales_meetings / sales_meeting_leads, independent of the deploy. Per
-- meeting month: the meeting records that the model "Termin-Bewertung" counted as held and
-- as own meeting until 30.11.2026 and that the new rule excludes (abgesagt / verschoben with
-- crm_outcome no_outcome), next to all past meeting records of the month.
-- Meetings count once (count DISTINCT meeting_id), as in the model. The SDR view of the same
-- effect: run kpiR docs/sql/2026-11-15-referenz-sdr-termine.sql from main and from the fix
-- branch and compare stattgefunden per month.

WITH heute AS (
  SELECT (now() AT TIME ZONE 'Europe/Berlin')::date AS tag
),

zeile AS (
  SELECT
    m.id AS meeting_id,
    m.meeting_date,
    m.calendar_status,
    m.teams_status,
    CASE
      WHEN l.crm_outcome IS NOT NULL             THEN l.crm_outcome
      WHEN m.calendar_status = 'not_in_calendar' THEN 'no_outcome'
      ELSE 'no_task'
    END AS crm_outcome,
    m.teams_status IN ('external_joined', 'internal_only') AS mit_call
  FROM processed.sales_meetings m
  LEFT JOIN processed.sales_meeting_leads l ON l.meeting_id = m.id
),

betroffen AS (
  SELECT DISTINCT z.meeting_id
  FROM zeile z
  CROSS JOIN heute h
  WHERE z.calendar_status IN ('cancelled', 'vanished', 'rescheduled')
    AND NOT z.mit_call
    AND z.crm_outcome = 'no_outcome'
    AND z.meeting_date < h.tag
)

SELECT
  date_trunc('month', z.meeting_date)::date                               AS monat,
  count(DISTINCT z.meeting_id) FILTER (WHERE b.meeting_id IS NOT NULL)    AS nicht_mehr_stattgefunden,
  count(DISTINCT z.meeting_id) FILTER (WHERE b.meeting_id IS NOT NULL
                                         AND z.calendar_status = 'rescheduled') AS davon_verschoben,
  count(DISTINCT z.meeting_id)                                           AS termine_gesamt
FROM zeile z
LEFT JOIN betroffen b ON b.meeting_id = z.meeting_id
CROSS JOIN heute h
WHERE z.meeting_date < h.tag
  AND z.meeting_date >= DATE '2025-05-01'
GROUP BY 1
ORDER BY 1 DESC;
