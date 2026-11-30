#' Cancelled calendar meetings without a call, per lead and day (pure, no DB)
#'
#' A CRM task without a documented outcome used to count as a held meeting
#' whenever it found no calendar row: [msgraph_map_calls_events()] drops a
#' cancelled event that nobody joined, so the task became a net-new `crm_task`
#' row with status `unbekannt`. This function returns the cancellations the
#' task would have met, so that [assemble_unified_meetings()] can let Outlook's
#' clear signal stand (Asana 1221015926715016, spec
#' `docs/specs/2026-11-30-cancelled-meeting-task-without-outcome.md`).
#'
#' A row qualifies when
#' - its calendar state from [derive_calendar_state()] is `cancelled`,
#'   `vanished` or `rescheduled`, with replacements found by
#'   [detect_replaced_events()] exactly as in [build_sales_meetings()],
#' - it invites at least one external person,
#' - no Teams call is mapped to it in `mapping.msgraph_call_event`, and
#' - it is neither a Bookings entry nor a Bookings calendar copy. A deleted
#'   Bookings copy is no cancellation when the AE sent an own invitation
#'   (Q25 of the sales-meetings spec), and this function cannot tell those
#'   cases apart, so it leaves all Bookings rows out. They keep today's
#'   behaviour.
#'
#' Leads come from [meeting_leads_ableiten()], the same derivation the unified
#' table uses for active meetings. The day is the Berlin day of `event_start`,
#' like `event_date` of the CRM tasks.
#'
#' @param events data.frame from `raw.msgraph_events`, all rows: id,
#'   msgraph_ical_uid, is_canceled, is_single_instance, event_start,
#'   event_updated_at, vanished_at.
#' @param participants data.frame from `raw.msgraph_event_participants` with the
#'   address from `raw.msgraph_contacts`: event_id, contact_id, is_organizer,
#'   email.
#' @param call_event data.frame from `mapping.msgraph_call_event`: event_id,
#'   call_id.
#' @param lead_mappings data.frame from `mapping.crm_lead_msgraph_contact`:
#'   msgraph_contact_id, crm_lead_id.
#' @param crm_mails data.frame from `raw.crm_lead_mail_address`: lead_id,
#'   mail_address_name, is_deleted.
#' @return data.frame with one row per lead and day: lead_id (character),
#'   event_date (Date), exclusion_reason (`"verschoben"` when any of the day's
#'   rows was rescheduled, otherwise `"abgesagt"`) and event_id (character, the
#'   smallest of the day, for tracing only).
#' @keywords internal
# ---- start ---- #
cancelled_meetings_without_call <- function(events, participants, call_event,
                                            lead_mappings, crm_mails) {
  leer <- data.frame(lead_id = character(0), event_date = as.Date(character(0)),
                     exclusion_reason = character(0), event_id = character(0),
                     stringsAsFactors = FALSE)
  if (nrow(events) == 0) return(leer)

  ev <- as.data.frame(events)
  ev$event_id  <- as.character(ev$id)
  ev$uid       <- as.character(ev$msgraph_ical_uid)
  ev$start_utc <- as.POSIXct(ev$event_start, tz = "UTC")

  pa <- as.data.frame(participants)
  pa$event_id   <- as.character(pa$event_id)
  pa$contact_id <- as.character(pa$contact_id)
  pa$is_external <- !is.na(pa$email) & !(is_internal_email(pa$email) %in% TRUE) &
    !is_synthetic_email(pa$email)

  # Bookings rows stay out entirely, see Q25 above.
  kopie_ids <- unique(pa$event_id[tolower(pa$email) %in% BOOKINGS_MAILBOX])
  ist_bookings <- (startsWith(ev$uid, "booking:") %in% TRUE) | ev$event_id %in% kopie_ids
  mit_extern <- ev$event_id %in% pa$event_id[pa$is_external]

  # Calendar state in two steps, as in build_sales_meetings(): first by ical_uid,
  # then with the replacements of cancelled rows by a new calendar item.
  zustand_ein <- data.frame(
    id = ev$event_id, msgraph_ical_uid = ev$uid, is_canceled = ev$is_canceled,
    is_single_instance = ev$is_single_instance, event_start = ev$start_utc,
    event_updated_at = as.POSIXct(ev$event_updated_at, tz = "UTC"),
    vanished_at = as.POSIXct(ev$vanished_at, tz = "UTC"),
    stringsAsFactors = FALSE)
  stufe1 <- derive_calendar_state(zustand_ein)
  s1 <- stufe1$calendar_status[match(ev$event_id, stufe1$event_id)]
  extern <- unique(data.frame(event_id = pa$event_id[pa$is_external],
                              email_lower = tolower(pa$email[pa$is_external]),
                              stringsAsFactors = FALSE))
  mit_zeit <- function(ids) {
    x <- extern[extern$event_id %in% ids, , drop = FALSE]
    m <- match(x$event_id, ev$event_id)
    x$event_start <- ev$start_utc[m]
    x$msgraph_ical_uid <- ev$uid[m]
    x
  }
  basis <- mit_extern & !ist_bookings
  ersatz <- detect_replaced_events(
    mit_zeit(ev$event_id[basis & s1 %in% c("cancelled", "vanished")]),
    mit_zeit(ev$event_id[basis & s1 %in% "active"]))
  zustand <- derive_calendar_state(zustand_ein, ersatz)
  status <- zustand$calendar_status[match(ev$event_id, zustand$event_id)]

  ce <- as.data.frame(call_event)
  mit_call <- unique(as.character(ce$event_id[!is.na(ce$call_id)]))

  kandidat <- basis & status %in% c("cancelled", "vanished", "rescheduled") &
    !(ev$event_id %in% mit_call)
  if (!any(kandidat)) return(leer)
  kand <- ev[kandidat, , drop = FALSE]
  kand$grund <- ifelse(status[kandidat] == "rescheduled", "verschoben", "abgesagt")
  kand$event_date <- as.Date(kand$start_utc, tz = "Europe/Berlin")

  # meeting_leads_ableiten() groups by call_event_mapping_id; here the event is
  # the unit, so the event id takes that place.
  teilnehmer <- pa[!(pa$is_organizer %in% TRUE) & pa$event_id %in% kand$event_id,
                   c("event_id", "contact_id", "email"), drop = FALSE]
  names(teilnehmer)[names(teilnehmer) == "event_id"] <- "call_event_mapping_id"
  leads <- meeting_leads_ableiten(teilnehmer, lead_mappings, crm_mails)
  if (nrow(leads) == 0) return(leer)

  m <- match(as.character(leads$call_event_mapping_id), kand$event_id)
  paare <- data.frame(lead_id = as.character(leads$lead_id),
                      event_date = kand$event_date[m],
                      grund = kand$grund[m],
                      event_id = kand$event_id[m],
                      stringsAsFactors = FALSE)
  paare <- paare[order(paare$lead_id, paare$event_date, paare$event_id), , drop = FALSE]
  schluessel <- paste(paare$lead_id, paare$event_date)
  verschoben <- tapply(paare$grund == "verschoben", schluessel, any)
  ergebnis <- paare[!duplicated(schluessel), , drop = FALSE]
  ergebnis$exclusion_reason <- ifelse(verschoben[paste(ergebnis$lead_id, ergebnis$event_date)],
                                      "verschoben", "abgesagt")
  ergebnis <- ergebnis[, c("lead_id", "event_date", "exclusion_reason", "event_id")]
  rownames(ergebnis) <- NULL
  ergebnis
}

#' Load the cancelled calendar meetings without a call
#'
#' Reads the inputs of [cancelled_meetings_without_call()] from the database.
#'
#' @param con Pool/DBI connection.
#' @return See [cancelled_meetings_without_call()].
#' @keywords internal
# ---- start ---- #
load_cancelled_meetings_without_call <- function(con) {
  message("  lade abgesagte Kalendertermine ohne Call ...")
  events <- dplyr::tbl(con, I("raw.msgraph_events")) %>%
    dplyr::select(id, msgraph_ical_uid, is_canceled, is_single_instance, event_start,
                  event_updated_at, vanished_at) %>%
    dplyr::collect()
  participants <- dplyr::tbl(con, I("raw.msgraph_event_participants")) %>%
    dplyr::select(event_id, contact_id, is_organizer) %>%
    dplyr::left_join(dplyr::tbl(con, I("raw.msgraph_contacts")) %>% dplyr::select(id, email),
                     by = c("contact_id" = "id")) %>%
    dplyr::collect()
  call_event <- dplyr::tbl(con, I("mapping.msgraph_call_event")) %>%
    dplyr::select(event_id, call_id) %>%
    dplyr::collect()
  lead_mappings <- dplyr::tbl(con, I("mapping.crm_lead_msgraph_contact")) %>%
    dplyr::select(msgraph_contact_id, crm_lead_id) %>%
    dplyr::collect()
  crm_mails <- dplyr::tbl(con, I("raw.crm_lead_mail_address")) %>%
    dplyr::select(lead_id, mail_address_name, is_deleted) %>%
    dplyr::collect()
  ergebnis <- cancelled_meetings_without_call(events, participants, call_event,
                                              lead_mappings, crm_mails)
  message(paste0("  ", nrow(ergebnis), " Lead-Tage mit abgesagtem Termin ohne Call"))
  ergebnis
}
