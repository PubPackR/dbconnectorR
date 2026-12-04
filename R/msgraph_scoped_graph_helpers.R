`%||%` <- function(a, b) if (is.null(a)) b else a

#' Single Graph GET with a request timeout and retries on transport errors
#'
#' A request that gets no HTTP response (stalled connection, connection reset,
#' DNS failure) is aborted after `timeout_seconds` and repeated with exponential
#' backoff. Any HTTP response, including 4xx and 5xx, is returned to the caller
#' unchanged and is not retried here. When every attempt fails, the function
#' stops, so an unattended job still fails loudly.
#'
#' @param url Full URL.
#' @param token Provider closure or string.
#' @param query Optional query list.
#' @param timeout_seconds Maximum seconds for one request before it is aborted.
#' @param max_tries Number of attempts before the function stops.
#' @param delay Seconds to wait before the second attempt, doubled for each
#'   further one.
#' @return list(status, content)
#' @export
graph_get <- function(url, token, query = NULL, timeout_seconds = 60, max_tries = 3, delay = 2) {
  # ---- start ---- #
  resp <- NULL
  for (attempt in seq_len(max_tries)) {
    bearer <- if (is.function(token)) token() else token
    headers <- httr::add_headers(Authorization = paste("Bearer", bearer))
    resp <- tryCatch(
      if (is.null(query)) httr::GET(url, headers, httr::timeout(timeout_seconds))
      else httr::GET(url, query = query, headers, httr::timeout(timeout_seconds)),
      error = function(e) e)
    if (!inherits(resp, "error")) break
    # An R time limit (setTimeLimit, e.g. a job's hard timeout) is not a transport
    # error: pass it on instead of retrying against a limit that already expired.
    if (grepl("time limit", conditionMessage(resp), fixed = TRUE)) stop(resp)
    endpoint <- sub("\\?.*$", "", url)
    if (attempt == max_tries) {
      stop(sprintf("Graph request failed after %d attempts: %s (%s)",
                   max_tries, trimws(conditionMessage(resp)), endpoint), call. = FALSE)
    }
    wait <- delay * 2 ^ (attempt - 1)
    message(sprintf("Graph request attempt %d of %d failed: %s (%s). Retrying in %s seconds.",
                    attempt, max_tries, trimws(conditionMessage(resp)), endpoint, wait))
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
