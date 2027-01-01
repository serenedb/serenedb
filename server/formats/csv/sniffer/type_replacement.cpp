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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"

namespace duckdb {

void CSVSniffer::ReplaceTypes() {
  auto& sniffing_state_machine = best_candidate->GetStateMachine();
  manually_set = std::vector<bool>(detected_types.size(), false);
  if (sniffing_state_machine.options.sql_type_list.empty() ||
      sniffing_state_machine.options.columns_set) {
    return;
  }
  // user-defined types were supplied for certain columns
  // override the types
  if (!sniffing_state_machine.options.sql_types_per_column.empty()) {
    // types supplied as name -> value map
    const auto types = sniffing_state_machine.options.TypesByName(names);
    for (idx_t i = 0; i < names.size(); i++) {
      if (types[i].IsValid()) {
        const auto& type =
          sniffing_state_machine.options.sql_type_list[types[i].GetIndex()];
        best_sql_types_candidates_per_column_idx[i] = {type};
        detected_types[i] = type;
        manually_set[i] = true;
      }
    }
    if (!file_options.union_by_name) {
      auto error_msg =
        CSVError::ColumnTypesError(options.sql_types_per_column, names);
      if (!error_msg.error_message.empty()) {
        error_handler->Error(error_msg);
      }
    }
    return;
  }
  // types supplied as list
  if (names.size() < sniffing_state_machine.options.sql_type_list.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("read_csv: ", sniffing_state_machine.options.sql_type_list.size(),
              " types were provided, but CSV file only has ", names.size(),
              " columns"));
  }
  for (idx_t i = 0; i < sniffing_state_machine.options.sql_type_list.size();
       i++) {
    detected_types[i] = sniffing_state_machine.options.sql_type_list[i];
    manually_set[i] = true;
  }
}

}  // namespace duckdb
