////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/formats/csv/sniffer/sniffer.hpp"

namespace duckdb {

void CSVSniffer::RefineTypes() {
  const auto& dialect = best_candidate->GetStateMachine().dialect_options;
  // if data types were provided, exit here if the number of columns does not
  // match
  detected_types.assign(dialect.num_cols, LogicalType::VARCHAR);
  if (options.all_varchar) {
    // return all types varchar
    return;
  }
  const auto context =
    StrictParseContext(dialect, options.decimal_separator[0]);
  for (idx_t i = 1;
       i < options.sample_size_chunks && !best_candidate->FinishedFile(); i++) {
    std::vector<CsvSniffColumn> columns(
      best_candidate->ToChunk().ColumnCount());
    for (idx_t col = 0; col < columns.size(); col++) {
      columns[col] =
        SniffColumnOf(best_sql_types_candidates_per_column_idx[col].back());
    }
    best_candidate->SniffColumns(std::move(columns), context);
    auto& parse_chunk = best_candidate->ParseChunk().ToChunk();

    for (idx_t col = 0; col < parse_chunk.ColumnCount(); col++) {
      if (best_candidate->SniffPassed(col)) {
        continue;
      }
      std::vector<LogicalType>& col_type_candidates =
        best_sql_types_candidates_per_column_idx[col];
      bool is_bool_type = col_type_candidates.back() == LogicalType::BOOLEAN;
      while (col_type_candidates.size() > 1) {
        const auto& sql_type = col_type_candidates.back();
        if (TryCastVector(parse_chunk.data[col], parse_chunk.size(), sql_type,
                          dialect)) {
          break;
        }
        if (col_type_candidates.back() == LogicalType::BOOLEAN &&
            is_bool_type) {
          // If we thought this was a boolean value (i.e., T,F, True, False) and
          // it is not, we immediately pop to varchar.
          while (col_type_candidates.back() != LogicalType::VARCHAR) {
            col_type_candidates.pop_back();
          }
          break;
        }
        col_type_candidates.pop_back();
      }
    }
    // reset parse chunk for the next iteration
    parse_chunk.Reset();
  }
  detected_types.clear();
  // set sql types
  for (idx_t column_idx = 0;
       column_idx < best_sql_types_candidates_per_column_idx.size();
       column_idx++) {
    const auto& column_candidates =
      best_sql_types_candidates_per_column_idx[column_idx];
    LogicalType d_type = column_candidates.back();
    if (column_candidates.size() == best_candidate->GetStateMachine()
                                      .options.auto_type_candidates.size() &&
        default_null_to_varchar && !best_candidate->FinishedFile()) {
      // We only default SQLNull to Varchar if we haven't finished the file yet.
      d_type = LogicalType::VARCHAR;
    }
    detected_types.push_back(d_type);
  }
}

}  // namespace duckdb
