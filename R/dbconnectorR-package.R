# Package-level imports.
#
# The package code pipes with %>% in 35 files but imported it from nowhere, so it only
# worked when the calling script had attached dplyr. dplyr re-exports magrittr's pipe
# and is already in Imports. The other functions the code calls without a namespace
# prefix are left for their own change.

#' @importFrom dplyr %>%
NULL
