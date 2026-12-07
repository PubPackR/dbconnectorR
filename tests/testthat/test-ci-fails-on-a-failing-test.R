# Temporary: proves that a failing test turns the R-CMD-check run red. Reverted before the merge.
test_that("CI fails on a failing test", {
  expect_true(FALSE)
})
