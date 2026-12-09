
source("tests/testthat/helper-connection.R")
con_test <- make_test_connection()

# start_db_capturing()
# con_test <- make_test_connection()
# out <- prepare_source_table(con_test, schema = "platform")
# UMARimportR::insert_new_source(con_test, out)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# table_table <- prepare_table_table("ICP", 8, con_test)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# table_table <- prepare_table_table("AGR", 8, con_test)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# table_dimensions <- ECBfetchR:::prepare_table_dimensions_table(
#   "ICO.A.AT.S128.L.W0.A.EUR",  con_test)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# dim_list <- ecb::get_dimensions("ICP.M.U2.N.000000.4.ANR")
# dimensions_levels <- ECBfetchR:::prepare_dimension_levels_table("ICP", dim_list, con_test)
# stop_db_capturing()

# con_test <- make_test_connection()
# ECBfetchR::fix_ecb_url()
# UMARimportR::delete_table(con_test, 406)
# tt <- prepare_table_table("ICP", 8, con_test)
# UMARimportR::insert_new_table_table(con_test, tt)
# td <- prepare_table_dimensions_table("ICP.M.U2.N.000000.4.ANR", con_test)
# UMARimportR::insert_new_table_dimensions(con_test, td)
# # ============================================================================
# # Record Series 1: ICP.M.U2.N.000000.4.ANR - levels DON'T exist
# # ============================================================================
#
# # Clear dimension levels for this specific series
# table_id <- UMARaccessR::sql_get_table_id_from_table_code(con_test, "ICP", "platform")
# tab_dims <- DBI::dbGetQuery(
#   con_test,
#   "SELECT id FROM platform.table_dimensions WHERE table_id = $1",
#   params = list(table_id)
# )
#
# # Delete levels with values M, U2, N, 000000, 4, ANR
# # Delete ALL dimension levels for ICP
# for (tab_dim_id in tab_dims$id) {
#   DBI::dbExecute(
#     con_test,
#     "DELETE FROM platform.dimension_levels WHERE tab_dim_id = $1",
#     params = list(as.integer(tab_dim_id))
#   )
# }
#
# cat("Recording fixtures for ICP.M.U2... (will prompt you)\n")
# fix_ecb_url()
# start_db_capturing()
# con_test <- make_test_connection()
# result1 <- ECBfetchR:::prepare_dimension_levels_table(
#   series_key = "ICP.M.U2.N.000000.4.ANR",
#   con = con_test
# )
# # Type: Monthly, Euro area, Not seasonally adjusted, Overall index, Eurostat, Annual rate of change
# stop_db_capturing()
#
# # Insert those levels
# if (!is.null(result1)) {
# UMARimportR::insert_new_dimension_levels(con_test, result1)
#   cat("Inserted U2 levels\n")
# }
#
# # ============================================================================
# # Record Series 2: ICP.M.DE.N.000000.4.ANR - levels DO exist
# # ============================================================================
# result2 <- result1[2,] |>
#   dplyr::mutate(level_value = "DE", level_text = "Germany")
# UMARimportR::insert_new_dimension_levels(con_test, result2)
#
#
# start_db_capturing()
# con_test <- make_test_connection()
# result2 <- ECBfetchR:::prepare_dimension_levels_table(
#   series_key = "ICP.M.DE.N.000000.4.ANR",
#   con = con_test)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# series_table <- prepare_series_table("ICP.M.DE.N.000000.4.ANR", con_test, schema = "platform")
# stop_db_capturing()
#

# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# # result1 <- ECBfetchR:::prepare_dimension_levels_table(
# #   series_key = "ICP.M.SI.N.000000.4.ANR",
# #   con = con_test)
# # UMARimportR::insert_new_dimension_levels(con_test, result1)
# series_table <- prepare_series_table("ICP.M.SI.N.000000.4.ANR", con_test, schema = "platform")
# # UMARimportR::insert_new_series(con_test, series_table)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# prepare_series_levels_table("ICP.M.SI.N.000000.4.ANR", con_test, schema = "platform")
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# prepare_series_levels_table("ICP.M.GR.N.000000.4.ANR", con_test, schema = "platform")
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# ECB_import_structure("ICP.M.HU.N.XEF000.4.ANR", con_test)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# ECB_import_structure("BSI.M.AT.N.A.T00.A.1.Z5.0000.Z01.E", con_test)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# ECB_import_structure("ECS.Q.I9.N.4D1.CNS051_50.A1", con_test)
#
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# UMARaccessR::sql_get_series_id_from_series_code("ECB--ECS--I9--N--4D1--CNS051_50--A1--Q", con_test)
# stop_db_capturing()
#
# start_db_capturing()
# con_test <- make_test_connection()
# fix_ecb_url()
# prepare_vintage_table("ECS.Q.I9.N.4D1.CNS051_50.A1", con_test)
# stop_db_capturing()

start_db_capturing()
con_test <- make_test_connection()
fix_ecb_url()
vintage_table <- prepare_vintage_table("BSI.M.AT.N.A.T00.A.1.Z5.0000.Z01.E", con_test)
stop_db_capturing()

start_db_capturing()
con_test <- make_test_connection()
fix_ecb_url()
ECB_import_data_points("ECS.Q.I9.N.4D1.CNS051_50.A1", con_test)
stop_db_capturing()

#' Get codelist values and descriptions from ECB API
#'
#' Retrieves all codes and descriptions for a specific ECB codelist.
#'
#' @param codelist_id Character. The codelist identifier (e.g., "CL_PROVIDER_FM_ID").
#'
#' @return Data frame with columns `code` and `description`.
#' @export
get_ecb_codelist <- function(codelist_id) {

  codelist_url <- sprintf(
    "https://data-api.ecb.europa.eu/service/codelist/ECB/%s",
    codelist_id
  )

  resp <- httr::GET(codelist_url)

  if (httr::status_code(resp) != 200) {
    stop("Failed to retrieve codelist: ", httr::status_code(resp))
  }

  content <- httr::content(resp, as = "text", encoding = "UTF-8")

  # Parse XML
  xml_doc <- xml2::read_xml(content)

  # Define namespaces
  ns <- c(
    str = "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure",
    com = "http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common"
  )

  # Find all Code elements
  codes <- xml2::xml_find_all(xml_doc, ".//str:Code", ns = ns)

  # Extract code IDs and descriptions
  code_data <- data.frame(
    code = xml2::xml_attr(codes, "id"),
    description = xml2::xml_text(xml2::xml_find_first(codes, ".//com:Name", ns = ns)),
    stringsAsFactors = FALSE
  )

  message(sprintf("Retrieved %d codes from %s", nrow(code_data), codelist_id))

  code_data
}


# Get the huge provider list
providers <- get_ecb_codelist("CL_DATA_TYPE_FM")

# Look up a specific code
providers[providers$code == "HSTA", ]
