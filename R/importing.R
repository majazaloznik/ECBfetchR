#' Import structure for a single ECB series (dimensions, levels, series etc)
#'
#' NB: we are not using categories for the ECB dataflows since the website doesn't
#' have a clean hierarchy.
#'
#' @param series_key Character. An ECB series key (e.g., "ICP.M.U2.N.000000.4.ANR").
#' @param con Database connection object
#' @param source_id Integer source ID, default 8 for ECB
#' @param schema defautls to "platform"
#' @param keep_vintage logical indicating whether to keep vintages, defaults to F
#'
#' @export
ECB_import_structure <- function(series_key, con,  source_id = 8, schema = "platform",
                                    keep_vintage = FALSE) {
  message("Importing structure data for ", series_key)

  # Create list to store all results
  insert_results <- list()

  # prepare and insert table if needed
  dataflow_code <- regmatches(series_key, regexpr("^[[:alnum:]]+", series_key))
  table_table <- prepare_table_table(dataflow_code, source_id, con, schema,
                                     keep_vintage)
  if(!is.null(table_table)){
  insert_results$table <- UMARimportR::insert_new_table_table(con, table_table, schema)
  message("Table insert: ", insert_results$table$count, " rows")} else {
    message("No table inserted.")}

  # prepare and insert table dimension table
  table_dimension_table <- prepare_table_dimensions_table(series_key, con, schema)
  if(!is.null(table_dimension_table)){
  insert_results$table_dimensions <- UMARimportR::insert_new_table_dimensions(
    con, table_dimension_table, schema)
  message("Table dimensions insert: ", insert_results$table_dimensions$count, " rows")} else {
    message("No table dimensions inserted.")}

  # prepare and select dimension levels before inserting them
  dimension_levels_table <- prepare_dimension_levels_table(series_key, con, schema)
  if(!is.null(dimension_levels_table)){
  insert_results$dimension_levels <- UMARimportR::insert_new_dimension_levels(
    con, dimension_levels_table, schema)
  message("Dimension levels insert: ", insert_results$dimension_levels$count, " rows")} else {
    message("No dimensions levels inserted.")}

  # prepare and insert series table
  series_table <- prepare_series_table(series_key, con, schema)
  if(!is.null(series_table)){
  insert_results$series <- UMARimportR::insert_new_series(con, series_table, schema)
  message("Series insert: ", insert_results$series$count, " rows")} else {
    message("No series inserted.")}

  # prepare and insert series levels table
  series_levels_table <- prepare_series_levels_table(series_key, con, schema)
  if(!is.null(series_levels_table)){
  insert_results$series_levels <- UMARimportR::insert_new_series_levels(
    con, series_levels_table, schema)
  message("Series levels insert: ", insert_results$series_levels$count, " rows")} else {
    message("No series levels inserted.")}

  invisible(insert_results)
}





#' Insert data points for one ECB series
#'
#' Prepares and inserts the vintage, then the data points, for one series.
#' "Nothing new" is not an error: it returns zero counts. Any other failure
#' (including the ECB API being down) is raised, so callers can't mistake it
#' for "nothing new". If the data import fails after the vintage was
#' inserted, the empty vintages are removed first, otherwise the next run
#' would see "not new" and never retry.
#'
#' Follow with `UMARimportR::vintage_cleanup()` for the series' table.
#'
#' @param series_key Character. An ECB series key.
#' @param con Database connection
#' @param schema Schema name
#'
#' @return list(new_vintages, new_datapoints) (invisibly), both zero if
#'   there was nothing new.
#' @export
ECB_import_data_points <- function(series_key, con, schema = "platform") {
  message("Importing data points for: ", series_key, " into schema ", schema)

  vintages <- tryCatch(
    prepare_vintage_table(series_key, con, schema),
    ecb_not_new = function(e) {
      message(conditionMessage(e))
      NULL
    })
  if (is.null(vintages)) return(invisible(list(new_vintages = 0L, new_datapoints = 0L)))

  new_vintages <- sum(UMARimportR::insert_new_vintage(con, vintages, schema)$count)

  inserted <- tryCatch({
    prep_data <- prepare_ecb_data_for_insert(series_key, con, schema)
    UMARimportR::insert_prepared_data_points(prep_data, con, schema)
  }, error = function(e) {
    UMARimportR::remove_empty_vintages(con, schema)
    stop(sprintf("%s: data import failed (%s); empty vintages removed",
                 series_key, conditionMessage(e)), call. = FALSE)
  })

  invisible(list(new_vintages = new_vintages,
                 new_datapoints = inserted$datapoints_inserted))
}

