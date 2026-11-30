# Cancelled calendar meetings without a call, per lead and day
# (Asana 1221015926715016, spec docs/specs/2026-11-30-cancelled-meeting-task-without-outcome.md)

cm_ts <- function(x) as.POSIXct(x, tz = "UTC")

cm_events <- function(...) {
  x <- tibble::tribble(~id, ~msgraph_ical_uid, ~is_canceled, ~event_start,
                       ~event_updated_at, ~vanished_at, ...)
  x$is_single_instance <- TRUE
  x$event_start <- cm_ts(x$event_start)
  x$event_updated_at <- cm_ts(x$event_updated_at)
  x$vanished_at <- cm_ts(x$vanished_at)
  x
}

# Organizer is internal, one external guest per event unless stated otherwise.
cm_participants <- function(event_ids, guest = "kunde@firma-a.de", contact = 900) {
  rbind(
    data.frame(event_id = event_ids, contact_id = 1, is_organizer = TRUE,
               email = "rep@studyflix.de", stringsAsFactors = FALSE),
    data.frame(event_id = event_ids, contact_id = contact, is_organizer = FALSE,
               email = guest, stringsAsFactors = FALSE))
}

cm_mappings <- data.frame(msgraph_contact_id = 900, crm_lead_id = 77)
cm_mails <- data.frame(lead_id = integer(0), mail_address_name = character(0),
                       is_deleted = logical(0))
cm_no_calls <- data.frame(event_id = integer(0), call_id = integer(0))

run_cm <- function(events, participants, call_event = cm_no_calls) {
  cancelled_meetings_without_call(events, participants, call_event, cm_mappings, cm_mails)
}

test_that("a cancelled meeting without a call gives its lead and Berlin day", {
  res <- run_cm(cm_events(
    1, "U1", TRUE, "2026-11-16 23:30:00", "2026-11-10 08:00:00", NA_character_),
    cm_participants(1))
  expect_equal(res$lead_id, "77")
  # 23:30 UTC is already the next day in Berlin.
  expect_equal(res$event_date, as.Date("2026-11-17"))
  expect_equal(res$exclusion_reason, "abgesagt")
  expect_equal(res$event_id, "1")
})

test_that("a vanished meeting counts as abgesagt, a rescheduled one as verschoben", {
  van <- run_cm(cm_events(
    1, "U1", TRUE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", "2026-11-12 02:00:00"),
    cm_participants(1))
  expect_equal(van$exclusion_reason, "abgesagt")
  res <- run_cm(cm_events(
    1, "U1", TRUE,  "2026-11-16 10:00:00", "2026-11-10 08:00:00", "2026-11-12 02:00:00",
    2, "U1", FALSE, "2026-11-20 10:00:00", "2026-11-11 08:00:00", NA_character_),
    cm_participants(c(1, 2)))
  expect_equal(nrow(res), 1)
  expect_equal(res$exclusion_reason, "verschoben")
  expect_equal(res$event_date, as.Date("2026-11-16"))
})

test_that("an active meeting is never returned", {
  res <- run_cm(cm_events(
    1, "U1", FALSE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", NA_character_),
    cm_participants(1))
  expect_equal(nrow(res), 0)
})

test_that("a cancelled meeting with a mapped call is left out", {
  res <- run_cm(cm_events(
    1, "U1", TRUE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", NA_character_),
    cm_participants(1), data.frame(event_id = 1, call_id = 5))
  expect_equal(nrow(res), 0)
  # A mapping row without a call does not count as a call.
  res <- run_cm(cm_events(
    1, "U1", TRUE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", NA_character_),
    cm_participants(1), data.frame(event_id = 1, call_id = NA))
  expect_equal(nrow(res), 1)
})

test_that("Q25: Bookings entries and Bookings calendar copies are left out", {
  kopie <- rbind(cm_participants(1),
                 data.frame(event_id = 1, contact_id = 2, is_organizer = FALSE,
                            email = BOOKINGS_MAILBOX, stringsAsFactors = FALSE))
  res <- run_cm(cm_events(
    1, "U1", TRUE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", "2026-11-12 02:00:00"),
    kopie)
  expect_equal(nrow(res), 0)
  res <- run_cm(cm_events(
    1, "booking:abc", TRUE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", NA_character_),
    cm_participants(1))
  expect_equal(nrow(res), 0)
})

test_that("an internal-only meeting and a guest without lead give no row", {
  res <- run_cm(cm_events(
    1, "U1", TRUE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", NA_character_),
    cm_participants(1, guest = "kollege@studyflix.de"))
  expect_equal(nrow(res), 0)
  res <- run_cm(cm_events(
    1, "U1", TRUE, "2026-11-16 10:00:00", "2026-11-10 08:00:00", NA_character_),
    cm_participants(1, contact = 901))
  expect_equal(nrow(res), 0)
})

test_that("two cancellations of one lead and day give one row, verschoben wins", {
  res <- run_cm(cm_events(
    1, "U1", TRUE,  "2026-11-16 09:00:00", "2026-11-10 08:00:00", NA_character_,
    2, "U2", TRUE,  "2026-11-16 14:00:00", "2026-11-10 08:00:00", "2026-11-12 02:00:00",
    3, "U2", FALSE, "2026-11-25 14:00:00", "2026-11-11 08:00:00", NA_character_),
    cm_participants(c(1, 2, 3)))
  expect_equal(nrow(res), 1)
  expect_equal(res$exclusion_reason, "verschoben")
  expect_equal(res$event_id, "1")
})

test_that("no events give an empty result with the right columns", {
  res <- run_cm(cm_events()[0, ], cm_participants(1)[0, ])
  expect_equal(names(res), c("lead_id", "event_date", "exclusion_reason", "event_id"))
  expect_equal(nrow(res), 0)
})
