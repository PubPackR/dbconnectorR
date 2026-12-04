`%||%` <- function(a, b) if (is.null(a)) b else a

#' Single Graph GET that aborts a stalled request and retries transport errors
#'
#' A request that gets no HTTP response (stalled connection, connection reset,
#' DNS failure) is repeated with exponential backoff. A request counts as
#' stalled when no connection is established within `stall_seconds` or when no
#' data arrives for `stall_seconds`; a slow response that keeps delivering data
#' is not cut off. Any HTTP response, including 4xx and 5xx, is returned to the
#' caller unchanged and is not retried here. When every attempt fails, the
#' function stops, so an unattended job still fails loudly.
#'
#' @param url Full URL.
#' @param token Provider closure or string.
#' @param query Optional query list.
#' @param stall_seconds Seconds without a connection or without incoming data
#'   after which one request is aborted. curl's own default is 600.
#' @param max_tries Number of attempts before the function stops, at least 1.
#' @param delay Seconds to wait before the second attempt, doubled for each
#'   further one.
#' @return list(status, content)
#' @export
graph_get <- function(url, token, query = NULL, stall_seconds = 60, max_tries = 3, delay = 2) {
  # ---- start ---- #
  stopifnot("max_tries must be at least 1" = is.numeric(max_tries) && length(max_tries) == 1 && max_tries >= 1)
  # An R time limit (setTimeLimit, e.g. a job's hard timeout) is not a transport
  # error. R translates its message, so compare against the session's wording too.
  limit_messages <- c("reached elapsed time limit", "reached CPU time limit")
  limit_messages <- unique(c(limit_messages, gettext(limit_messages, domain = "R")))
  stall_guard <- httr::config(connecttimeout = stall_seconds, low_speed_limit = 1,
                              low_speed_time = stall_seconds)
  resp <- NULL
  for (attempt in seq_len(max_tries)) {
    bearer <- if (is.function(token)) token() else token
    headers <- httr::add_headers(Authorization = paste("Bearer", bearer))
    resp <- tryCatch(
      if (is.null(query)) httr::GET(url, headers, stall_guard)
      else httr::GET(url, query = query, headers, stall_guard),
      error = function(e) e)
    if (!inherits(resp, "error")) break
    failure <- trimws(conditionMessage(resp))
    # Pass a time limit on instead of retrying against a limit that already expired.
    if (any(vapply(limit_messages, grepl, logical(1), x = failure, fixed = TRUE))) stop(resp)
    endpoint <- sub("\\?.*$", "", url)
    if (attempt == max_tries) {
      stop(sprintf("Graph request failed after %d attempts: %s (%s)", max_tries, failure, endpoint),
           call. = FALSE)
    }
    wait <- delay * 2 ^ (attempt - 1)
    message(sprintf("Graph request attempt %d of %d failed: %s (%s). Retrying in %s seconds.",
                    attempt, max_tries, failure, endpoint, wait))
    Sys.sleep(wait)
  }
  list(status = httr::status_code(resp),
       content = httr::content(resp, as = "parsed", type = "application/json"))
}

#' Graph-GET mit Paging (@odata.nextLink)
#' @inheritParams graph_get
#' @return list(status, error, value)
#' @export
graph_collect <- function(url, token, query = NULL) {
  # ---- start ---- #
  values <- list(); status_first <- NA_integer_
  repeat {
    res <- graph_get(url, token, query)
    if (is.na(status_first)) status_first <- res$status
    if (res$status != 200) return(list(status = res$status, error = res$content$error, value = list()))
    if (!is.null(res$content$value)) values <- c(values, res$content$value)
    nxt <- res$content$`@odata.nextLink`
    if (is.null(nxt)) break
    url <- nxt; query <- NULL
  }
  list(status = status_first, error = NULL, value = values)
}

#' UPN -> ObjectId (List-Endpoint mit $filter)
#' @param upn userPrincipalName.
#' @param token Provider/String.
#' @return list(status, id)
#' @export
resolve_user_id <- function(upn, token) {
  # ---- start ---- #
  res <- graph_get("https://graph.microsoft.com/v1.0/users", token,
                   query = list(`$filter` = paste0("userPrincipalName eq '", upn, "'"), `$select` = "id"))
  v <- res$content$value
  list(status = res$status,
       id = if (!is.null(v) && length(v) > 0) v[[1]]$id %||% NA_character_ else NA_character_)
}

#' Gesperrte PII in Teilnehmern tombstonen (DSGVO), no-op ohne Pepper/Zeilen
#'
#' Laedt die Sperrliste und ersetzt gesperrte E-Mails durch den stabilen Tombstone
#' (Name -> NA). Reine Durchleitung an die Billomatics-Primitive; zentralisiert die
#' zuvor in calls/events/bookings duplizierte Logik, damit alle Ingest-Pfade
#' identisch suppressen (kein Drift).
#'
#' @param participants tibble mit den Spalten `email` und `ms_name`.
#' @param con DB-Pool (fuer die Sperrliste config.privacy_deletion_log).
#' @param suppression_pepper Pepper-Geheimnis; NULL -> keine Suppression.
#' @return participants (ggf. mit getombstoneten Zeilen), unveraendert bei NULL/0 Zeilen.
#' @keywords internal
dsgvo_suppress_participants <- function(participants, con, suppression_pepper) {
  # ---- start ---- #
  if (is.null(suppression_pepper) || nrow(participants) == 0) return(participants)
  sup <- Billomatics::dsgvo_load_suppression(con)
  Billomatics::dsgvo_suppress_msgraph_record(
    participants, sup$email_hashes, suppression_pepper, mail_col = "email", name_col = "ms_name")
}
