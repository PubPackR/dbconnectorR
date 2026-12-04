# Unit tests for graph_get(): stall detection and retry on transport errors.
# httr is mocked, so these run offline with no credentials or network.

# --- fakes -------------------------------------------------------------------
# Each GET pops the next step; a step that is a condition is raised, anything
# else is returned as the response. `state$n` counts the calls, `state$args` keeps
# what each GET received.
make_graph_get_fake <- function(steps) {
  state <- new.env(parent = emptyenv())
  state$n <- 0
  state$args <- list()
  get <- function(url, ...) {
    state$n <- state$n + 1
    state$args[[state$n]] <- list(...)
    step <- steps[[min(state$n, length(steps))]]
    if (inherits(step, "condition")) stop(step)
    step
  }
  list(get = get, state = state)
}
stalled <- simpleError(paste0(
  "Timeout was reached [graph.microsoft.com]:\n",
  "Operation too slow. Less than 1 bytes/sec transferred the last 600 seconds"))
ok <- list(status_code = 200L, payload = list(value = list(list(id = "a"))))

run_graph_get <- function(fake, ...) {
  testthat::with_mocked_bindings(
    graph_get("https://graph.microsoft.com/v1.0/me/calendars?$top=5", token = "TOKEN", delay = 0, ...),
    GET = fake$get,
    status_code = function(x) x$status_code,
    content = function(x, ...) x$payload,
    .package = "httr"
  )
}

# --- tests -------------------------------------------------------------------

test_that("a stalled request is repeated and the next response is returned", {
  fake <- make_graph_get_fake(list(stalled, ok))
  expect_message(res <- run_graph_get(fake), "attempt 1 of 3 failed")
  expect_equal(fake$state$n, 2)
  expect_equal(res$status, 200L)
  expect_equal(res$content$value[[1]]$id, "a")
})

test_that("it stops after max_tries failed attempts and names the endpoint without its query", {
  fake <- make_graph_get_fake(list(stalled))
  err <- suppressMessages(expect_error(run_graph_get(fake), "failed after 3 attempts"))
  expect_equal(fake$state$n, 3)
  expect_match(conditionMessage(err), "Timeout was reached")
  expect_match(conditionMessage(err), "/me/calendars)", fixed = TRUE)
  expect_no_match(conditionMessage(err), "top=5", fixed = TRUE)
})

test_that("an HTTP error response is returned to the caller without a retry", {
  for (status in c(403L, 429L, 503L)) {
    fake <- make_graph_get_fake(list(list(status_code = status, payload = list(error = list(code = "x")))))
    res <- run_graph_get(fake)
    expect_equal(fake$state$n, 1)
    expect_equal(res$status, status)
    expect_equal(res$content$error$code, "x")
  }
})

test_that("every request aborts on a stall but carries no total timeout", {
  fake <- make_graph_get_fake(list(ok))
  run_graph_get(fake, stall_seconds = 7)
  configs <- Filter(function(a) inherits(a, "request"), fake$state$args[[1]])
  options <- do.call(c, lapply(configs, function(cfg) cfg$options))
  expect_equal(options$low_speed_time, 7)
  expect_equal(options$low_speed_limit, 1)
  expect_equal(options$connecttimeout, 7)
  # A total timeout would also cut off a slow response that still delivers data.
  expect_null(options$timeout_ms)
  expect_null(options$timeout)
})

test_that("an R time limit is passed on instead of being retried", {
  fake <- make_graph_get_fake(list(simpleError("reached elapsed time limit")))
  expect_error(run_graph_get(fake), "reached elapsed time limit")
  expect_equal(fake$state$n, 1)
})

test_that("a translated R time limit is passed on as well", {
  withr::local_envvar(LANGUAGE = "de")
  translated <- gettext("reached elapsed time limit", domain = "R")
  skip_if(identical(translated, "reached elapsed time limit"), "R has no German message catalogue here")
  fake <- make_graph_get_fake(list(simpleError(translated)))
  expect_error(run_graph_get(fake), translated, fixed = TRUE)
  expect_equal(fake$state$n, 1)
})

test_that("max_tries below 1 is rejected before any request", {
  fake <- make_graph_get_fake(list(ok))
  expect_error(run_graph_get(fake, max_tries = 0), "max_tries must be at least 1")
  expect_equal(fake$state$n, 0)
})

test_that("a token provider is asked again for each attempt", {
  asked <- 0
  provider <- function() { asked <<- asked + 1; "TOKEN" }
  fake <- make_graph_get_fake(list(stalled, ok))
  suppressMessages(testthat::with_mocked_bindings(
    graph_get("https://graph.microsoft.com/v1.0/me", token = provider, delay = 0),
    GET = fake$get, status_code = function(x) x$status_code, content = function(x, ...) x$payload,
    .package = "httr"
  ))
  expect_equal(asked, 2)
})
