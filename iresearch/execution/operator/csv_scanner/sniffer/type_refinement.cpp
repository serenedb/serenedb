////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/execution/operator/csv_scanner/sniffer/csv_sniffer.hpp"
#include "iresearch/formats/value_parsers.hpp"

namespace duckdb {

bool CSVSniffer::TryCastVector(Vector& parse_chunk_col, idx_t size,
                               const LogicalType& sql_type) const {
  auto& state_machine = best_candidate->GetStateMachine();
  const auto values = FlatVector::GetData<string_t>(parse_chunk_col);
  const auto& validity = FlatVector::Validity(parse_chunk_col);
  return FirstUncastValue(buffer_manager->context, values, validity, 0, size,
                          sql_type, state_machine.dialect_options,
                          state_machine.options.decimal_separator[0],
                          state_machine.options.thousands_separator) == size;
}

void CSVSniffer::RefineTypes() {
  auto& sniffing_state_machine = best_candidate->GetStateMachine();
  // if data types were provided, exit here if the number of columns does not
  // match
  detected_types.assign(sniffing_state_machine.dialect_options.num_cols,
                        LogicalType::VARCHAR);
  if (sniffing_state_machine.options.all_varchar) {
    // return all types varchar
    return;
  }
  const char thousands_separator =
    sniffing_state_machine.options.thousands_separator;
  const auto context =
    StrictParseContext(sniffing_state_machine.dialect_options,
                       sniffing_state_machine.options.decimal_separator[0]);
  for (idx_t i = 1; i < sniffing_state_machine.options.sample_size_chunks;
       i++) {
    bool finished_file = best_candidate->FinishedFile();
    if (finished_file) {
      // we finished the file: stop
      // set sql types
      detected_types.clear();
      for (idx_t column_idx = 0;
           column_idx < best_sql_types_candidates_per_column_idx.size();
           column_idx++) {
        LogicalType d_type =
          best_sql_types_candidates_per_column_idx[column_idx].back();
        detected_types.push_back(d_type);
      }
      return;
    }
    std::vector<CsvSniffColumn> columns(
      best_candidate->ToChunk().ColumnCount());
    for (idx_t col = 0; col < columns.size(); col++) {
      const auto& col_type_candidates =
        best_sql_types_candidates_per_column_idx[col];
      if (col_type_candidates.size() <= 1) {
        columns[col].decode = CsvSniffDecode::SKIP;
      } else if (ParsesTextDirectly(col_type_candidates.back(),
                                    thousands_separator, true)) {
        columns[col].decode = CsvSniffDecode::CHECK;
        columns[col].type = col_type_candidates.back();
      }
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
        if (TryCastVector(parse_chunk.data[col], parse_chunk.size(),
                          sql_type)) {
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
    LogicalType d_type =
      best_sql_types_candidates_per_column_idx[column_idx].back();
    if (best_sql_types_candidates_per_column_idx[column_idx].size() ==
          best_candidate->GetStateMachine()
            .options.auto_type_candidates.size() &&
        default_null_to_varchar && !best_candidate->FinishedFile()) {
      // We only default SQLNull to Varchar if we haven't finished the file yet.
      d_type = LogicalType::VARCHAR;
    }
    detected_types.push_back(d_type);
  }
}

}  // namespace duckdb
