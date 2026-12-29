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

#include "server/formats/csv/reader/file_scanner.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/csv/read_csv.hpp"
#include "server/formats/csv/sniffer/sniffer.hpp"
#include "server/formats/multi_file/reader.hpp"

namespace duckdb {

CSVFileScan::CSVFileScan(ClientContext& context, const OpenFileInfo& file_p,
                         CSVReaderOptions options_p,
                         const MultiFileOptions& file_options,
                         std::span<const Identifier> names,
                         const std::vector<LogicalType>& types,
                         CSVSchema& file_schema, bool per_file_single_threaded,
                         std::shared_ptr<CSVBufferManager> buffer_manager_p,
                         bool fixed_schema)
  : file(file_p),
    buffer_manager(std::move(buffer_manager_p)),
    error_handler(std::make_shared<CSVErrorHandler>(
      options_p.ignore_errors.GetValue(), options_p.RejectTolerance())),
    options(std::move(options_p)) {
  // Initialize Buffer Manager
  if (!buffer_manager) {
    buffer_manager =
      CSVBufferManager::Open(context, options, file, per_file_single_threaded);
  }
  // Initialize On Disk and Size of file
  on_disk_file = buffer_manager->file_handle->OnDiskFile();
  file_size = buffer_manager->file_handle->FileSize();
  SetNamesAndTypes(names, types);
  if (options.auto_detect) {
    if (fixed_schema) {
      // schema of the file is fixed - only run the sniffer
      CSVSniffer sniffer(options, file_options, buffer_manager);
      sniffer.SniffCSV();
    } else if (file_schema.Empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("CSV File Scanner cannot be created without a schema"));
    } else if (buffer_manager->file_handle->FileSize() > 0) {
      options.file_path = file.path;
      CSVSniffer sniffer(options, file_options, buffer_manager, false);
      auto result = sniffer.AdaptiveSniff(file_schema);
      SetNamesAndTypes(result.names, result.return_types);
    }
  }
  if (options.dialect_options.num_cols == 0) {
    // We need to define the number of columns, if the sniffer is not running
    // this must be in the sql_type_list
    options.dialect_options.num_cols = options.sql_type_list.size();
  }
  if (options.dialect_options.state_machine_options.new_line ==
      NewLineIdentifier::NOT_SET) {
    options.dialect_options.state_machine_options.new_line =
      CSVSniffer::DetectNewLineDelimiter(*buffer_manager, options);
  }
  state_machine = std::make_shared<CSVStateMachine>(options);
}

void CSVFileScan::SetNamesAndTypes(std::span<const Identifier> names_p,
                                   const std::vector<LogicalType>& types_p) {
  names = IdentifiersToStrings(names_p);
  types = types_p;
  columns = MultiFileColumnDefinition::ColumnsFromNamesAndTypes(names_p, types);
}

void CSVFileScan::InitializeFileNamesTypes() {
  if (column_ids.empty()) {
    // This means that the columns from this file are irrelevant.
    // just read the first column
    file_types.emplace_back(LogicalType::VARCHAR);
    projected_columns.insert(0);
    projection_ids.emplace_back(0, 0);
    return;
  }

  for (idx_t i = 0; i < column_ids.size(); i++) {
    if (i == file_row_number_idx) {
      file_types.emplace_back(LogicalType::BIGINT);
      continue;
    }
    auto col_idx = MultiFileLocalIndex(i);
    auto column_id = column_ids[col_idx];
    file_types.emplace_back(types[column_id.GetId()]);
    projected_columns.insert(column_id.GetId());
    projection_ids.emplace_back(column_id.GetId(), col_idx);
  }

  if (column_ids.empty()) {
    file_types = types;
  }

  // We need to be sure that our types are also following the cast_map
  if (!cast_map.empty()) {
    for (idx_t i = 0; i < column_ids.size(); i++) {
      if (i == file_row_number_idx) {
        continue;
      }
      auto local_idx = MultiFileLocalIndex(i);
      auto entry = cast_map.find(column_ids[local_idx].GetId());
      if (entry != cast_map.end()) {
        file_types[i] = entry->second;
      }
    }
  }

  // We sort the types on the order of the parsed chunk
  absl::c_sort(projection_ids);
  std::vector<LogicalType> sorted_types;
  for (idx_t i = 0; i < projection_ids.size(); ++i) {
    sorted_types.push_back(file_types[projection_ids[i].second]);
  }
  file_types = sorted_types;
}

const std::vector<std::string>& CSVFileScan::GetNames() { return names; }
const std::vector<LogicalType>& CSVFileScan::GetTypes() { return types; }

void CSVFileScan::AddVirtualColumn(column_t virtual_column_id) {
  if (virtual_column_id != MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "CSV reader only supports file_row_number as a virtual column (got id ",
        virtual_column_id, ")"));
  }
  file_row_number_idx = column_ids.size() - 1;
}

void CSVFileScan::Finish() { buffer_manager.reset(); }

double CSVFileScan::GetProgressInFile(ClientContext& context) {
  auto manager = buffer_manager;
  if (!manager) {
    // We are done with this file, so it's 100%
    return 100.0;
  }
  if (file_size == 0) {
    // empty file
    return 100.0;
  }
  auto& file_handle = *manager->file_handle;
  if (file_handle.compression_type == FileCompressionType::GZIP ||
      file_handle.compression_type == FileCompressionType::ZSTD) {
    // compressed file: the file is decompressed ahead of parsing - the progress
    // is the fraction of the file that was decompressed, times the fraction of
    // the decompressed bytes that was parsed
    auto decompressed_fraction =
      file_handle.GetProgress() / static_cast<double>(file_size);
    auto decompressed_bytes = file_handle.UncompressedBytesRead();
    double parsed_fraction = 0;
    if (decompressed_bytes > 0) {
      parsed_fraction = std::min<double>(
        1.0, static_cast<double>(bytes_read.load(std::memory_order_relaxed)) /
               static_cast<double>(decompressed_bytes));
    }
    auto progress = compressed_progress.Update(ProgressData{
      std::min<double>(1.0, decompressed_fraction) * parsed_fraction, 1.0,
      false});
    return progress.done * 100.0;
  }
  return static_cast<double>(bytes_read.load(std::memory_order_relaxed)) /
         static_cast<double>(file_size) * 100.0;
}

}  // namespace duckdb
