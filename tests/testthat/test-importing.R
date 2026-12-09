test_that("import structure", {
  local_mocked_bindings(
    readline = function(prompt = "") {
      return("")
    },
    .package = "base"
  )
  dittodb::with_mock_db({
    con_test <- make_test_connection()
    fix_ecb_url()
    out <- ECB_import_structure("ICP.M.HU.N.XEF000.4.ANR", con_test)
    expect_true(is.list(out))
    print(out)
    expect_true(length(out) == 1)
  })
})

test_that("import structure", {
  local_mocked_bindings(
    readline = function(prompt = "") {
      return("")
    },
    .package = "base"
  )
  dittodb::with_mock_db({
    con_test <- make_test_connection()
    fix_ecb_url()
    out <- ECB_import_structure("BSI.M.AT.N.A.T00.A.1.Z5.0000.Z01.E", con_test)
    expect_true(is.list(out))
    expect_true(length(out) == 1)
  })
})

test_that("import structure", {
  local_mocked_bindings(
    readline = function(prompt = "") {
      return("")
    },
    .package = "base"
  )
  dittodb::with_mock_db({
    con_test <- make_test_connection()
    fix_ecb_url()
    out <- ECB_import_structure("ECS.Q.I9.N.4D1.CNS051_50.A1", con_test)
    expect_true(is.list(out))
    print(out)
    expect_true(length(out) == 4)
  })
})

test_that("import data points", {
  dittodb::with_mock_db({
    con_test <- make_test_connection()
    fix_ecb_url()
    result <- ECB_import_data_points("ECS.Q.I9.N.4D1.CNS051_50.A1", con_test)
    expect_named(result, c("new_vintages", "new_datapoints"))
    expect_equal(result$new_datapoints, 88)
  })
})



test_that("ECB_import_data_points returns zero counts when nothing is new", {
  inserted <- FALSE
  local_mocked_bindings(prepare_vintage_table = function(...) stop(structure(
    class = c("ecb_not_new", "error", "condition"),
    list(message = "not new", call = NULL))))
  local_mocked_bindings(
    insert_new_vintage = function(...) { inserted <<- TRUE; data.frame(count = 1L) },
    .package = "UMARimportR")
  x <- ECB_import_data_points("X", con = NULL)
  expect_equal(x, list(new_vintages = 0L, new_datapoints = 0L))
  expect_false(inserted)
})

test_that("ECB_import_data_points raises API errors", {
  local_mocked_bindings(prepare_vintage_table = function(...) stop("ECB API: HTTP failure: 503"))
  expect_error(ECB_import_data_points("X", con = NULL), "HTTP failure: 503")
})

test_that("ECB_import_data_points removes empty vintages when the data insert fails", {
  removed <- FALSE
  local_mocked_bindings(
    prepare_vintage_table = function(...) data.frame(series_id = 1, published = Sys.time()),
    prepare_ecb_data_for_insert = function(...) stop("boom"))
  local_mocked_bindings(
    insert_new_vintage = function(...) data.frame(count = 1L),
    remove_empty_vintages = function(...) removed <<- TRUE,
    .package = "UMARimportR")
  expect_error(ECB_import_data_points("X", con = NULL),
               "X: data import failed \\(boom\\); empty vintages removed")
  expect_true(removed)
})
