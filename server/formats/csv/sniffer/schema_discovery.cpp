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

#include "server/formats/csv/sniffer/schema_discovery.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/csv/reader/buffer.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"

namespace duckdb {

//! Function to do schema discovery over one CSV file or a list/glob of CSV
//! files
CSVSchema CSVSchemaDiscovery::SchemaDiscovery(
  ClientContext& context, std::shared_ptr<CSVBufferManager>& buffer_manager,
  CSVReaderOptions& options, const MultiFileOptions& file_options,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names,
  MultiFileList& multi_file_list, bool replace_null_with_varchar) {
  irs::TrackedVector<CSVSchema> schemas;
  const auto option_og = options;

  const auto file_paths = multi_file_list.GetAllFiles();

  // Here what we want to do is to sniff a given number of lines, if we have
  // many files, we might go through them to reach the number of lines.
  const idx_t required_number_of_lines =
    options.sniff_size * options.sample_size_chunks;

  idx_t total_number_of_rows = 0;
  idx_t current_file = 0;
  options.file_path = file_paths[current_file].path;

  buffer_manager =
    CSVBufferManager::Open(context, options, file_paths[current_file], false);
  idx_t only_header_or_empty_files = 0;

  {
    CSVSniffer sniffer(options, file_options, buffer_manager);
    auto sniffer_result = sniffer.SniffCSV();
    idx_t rows_read =
      sniffer.LinesSniffed() - (options.dialect_options.skip_rows.GetValue() +
                                options.dialect_options.header.GetValue());

    schemas.emplace_back(sniffer_result.names, sniffer_result.return_types,
                         file_paths[0].path, rows_read,
                         buffer_manager->GetBuffer(0)->actual_size == 0);
    total_number_of_rows += sniffer.LinesSniffed();
    current_file++;
    if (sniffer.EmptyOrOnlyHeader()) {
      only_header_or_empty_files++;
    }
  }

  // We do a copy of the options to not pollute the options of the first file.
  idx_t max_files_to_sniff = static_cast<idx_t>(options.files_to_sniff == -1)
                               ? std::numeric_limits<idx_t>::max()
                               : static_cast<idx_t>(options.files_to_sniff);
  idx_t files_to_sniff = file_paths.size() > max_files_to_sniff
                           ? max_files_to_sniff
                           : file_paths.size();
  while (total_number_of_rows < required_number_of_lines &&
         current_file < files_to_sniff) {
    auto option_copy = option_og;
    option_copy.file_path = file_paths[current_file].path;
    auto file_buffer_manager = CSVBufferManager::Open(
      context, option_copy, file_paths[current_file], false);
    // TODO: We could cache the sniffer to be reused during scanning. Currently
    // that's an exercise left to the reader
    CSVSniffer sniffer(option_copy, file_options, file_buffer_manager);
    auto sniffer_result = sniffer.SniffCSV();
    idx_t rows_read = sniffer.LinesSniffed() -
                      (option_copy.dialect_options.skip_rows.GetValue() +
                       option_copy.dialect_options.header.GetValue());
    if (file_buffer_manager->GetBuffer(0)->actual_size == 0) {
      schemas.emplace_back(true);
    } else {
      schemas.emplace_back(sniffer_result.names, sniffer_result.return_types,
                           option_copy.file_path, rows_read);
    }
    total_number_of_rows += sniffer.LinesSniffed();
    if (sniffer.EmptyOrOnlyHeader()) {
      only_header_or_empty_files++;
    }
    current_file++;
  }

  // We might now have multiple schemas, we need to go through them to define
  // the one true schema
  CSVSchema best_schema;
  for (auto& schema : schemas) {
    if (best_schema.Empty()) {
      // A schema is bettah than no schema
      best_schema = schema;
    } else if (best_schema.GetRowsRead() == 0) {
      // If the best-schema has no data-rows, that's easy; we just take the new
      // schema
      best_schema = schema;
    } else if (schema.GetRowsRead() != 0) {
      // We might have conflicting-schemas, we must merge them
      best_schema.MergeSchemas(schema, options.null_padding);
    }
  }

  // At this point, replace a sqlnull with varchar for the type
  if (replace_null_with_varchar) {
    best_schema.ReplaceNullWithVarchar();
  }

  if (names.empty()) {
    names = StringsToIdentifiers(best_schema.GetNames());
    return_types = best_schema.GetTypes();
  }
  if (names.empty() && return_types.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("No columns found in CSV files. Provide the columns option or "
              "ensure at least one file contains a header or data row."));
  }
  if (replace_null_with_varchar && only_header_or_empty_files == current_file &&
      !options.columns_set) {
    const auto types = options.TypesByName(names);
    for (idx_t i = 0; i < return_types.size(); i++) {
      if (options.sql_types_per_column.empty()
            ? i < options.sql_type_list.size()
            : types[i].IsValid()) {
        continue;
      }
      // we default to varchar if all files are empty or only have a header
      // after all the sniffing
      return_types[i] = LogicalType::VARCHAR;
    }
  }
  return best_schema;
}

}  // namespace duckdb
