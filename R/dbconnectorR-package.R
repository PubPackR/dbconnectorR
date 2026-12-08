# Package-level imports.
#
# Every function and object the package code takes from another package without a `::`
# prefix is imported here, so it resolves through the package namespace and not through
# whatever the calling script has attached. Before these imports the code only worked
# when the caller had attached dplyr, lubridate and Billomatics, and a package attached
# later (MASS with its own select(), for instance) could take over a call.

#' @importFrom dplyr %>% across distinct filter group_by if_else lead mutate n pull
#'   select slice_max
#' @importFrom tidyselect all_of
#' @importFrom rlang := sym
#' @importFrom stats na.omit setNames
#' @importFrom utils capture.output flush.console head tail URLdecode
#' @importFrom lubridate ymd_hms
#' @importFrom Billomatics replace_external_ids_with_internal
#'   replace_internal_ids_with_external
NULL

# Objects used as values, not called. R CMD check reports them under "no visible binding
# for global variable", but they fail the same way when the caller has not attached the
# package: last is passed to summarise_all() in import_task_comments(), NA_Date_ and
# NA_POSIXct_ are lubridate's typed missing values (download_and_enrich_leads(),
# create_changelog()).

#' @importFrom dplyr last
#' @importFrom lubridate NA_Date_ NA_POSIXct_
NULL
