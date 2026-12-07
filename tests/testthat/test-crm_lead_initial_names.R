# Tests for build_initial_lead_names(): the daily run of crm_update_lead_names() only
# sees renames, so a lead that was never renamed got no row in raw.crm_lead_names.
# Case: lead 20037617 (created 15.07.2026) had no name, so the CRM-Billomat matching never
# found its name in a document label. IDs are made up.

mk_leads <- function() {
  tibble::tibble(
    id              = c(1, 2, 3, 4),
    lead_first_name = c("Martin", "Anna", NA, ""),
    lead_name       = c("Schoenwitz", "Link", "Barth", ""),
    lead_created_at = as.POSIXct(c("2026-07-15 08:29:44", "2022-05-12 07:50:22",
                                   "2026-01-10 10:00:00", "2026-02-01 09:00:00"), tz = "UTC")
  )
}

test_that("a lead without any name row gets its current name from its creation on", {
  out <- build_initial_lead_names(mk_leads(), named_lead_ids = 2L)

  row <- out[out$lead_id == 1L, ]
  expect_equal(nrow(row), 1)
  expect_equal(row$name_new, "Schoenwitz")
  expect_equal(row$first_name_new, "Martin")
  expect_equal(row$name_added_at, as.POSIXct("2026-07-15 08:29:44", tz = "UTC"))
  expect_true(is.na(row$name_removed_at))
})

test_that("a lead that already has a name row is left alone", {
  out <- build_initial_lead_names(mk_leads(), named_lead_ids = 2L)
  expect_false(2L %in% out$lead_id)
})

test_that("a lead with only a last name is kept, a lead without any name is dropped", {
  out <- build_initial_lead_names(mk_leads(), named_lead_ids = integer())
  expect_true(3L %in% out$lead_id)
  expect_false(4L %in% out$lead_id)
})

test_that("the output has the columns and types of raw.crm_lead_names", {
  out <- build_initial_lead_names(mk_leads(), named_lead_ids = integer())
  expect_named(out, c("lead_id", "first_name_new", "name_new", "name_added_at", "name_removed_at"))
  expect_type(out$lead_id, "integer")
  expect_s3_class(out$name_removed_at, "POSIXct")
})

test_that("integer64 lead ids from raw.crm_leads match integer ids from raw.crm_lead_names", {
  skip_if_not_installed("bit64")
  leads <- mk_leads()
  leads$id <- bit64::as.integer64(c(20037617, 14614, 3, 4))
  out <- build_initial_lead_names(leads, named_lead_ids = 14614L)

  expect_type(out$lead_id, "integer")
  expect_equal(sort(out$lead_id), c(3L, 20037617L))
})

test_that("no lead without a name row gives an empty table", {
  out <- build_initial_lead_names(mk_leads(), named_lead_ids = c(1L, 2L, 3L, 4L))
  expect_equal(nrow(out), 0)
})
