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

#pragma once

#include <span>

#include "iresearch/common/multi_file/multi_file_data.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_error.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_schema.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_state_machine.hpp"
#include "iresearch/execution/progress_data.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

struct ReadCSVData;
class CSVFileScan;

//! Struct holding information over a CSV File we will scan
class CSVFileScan {
 public:
  //! Constructor for new CSV Files, we must initialize the buffer manager and
  //! the state machine Path to this file
  CSVFileScan(ClientContext& context, const OpenFileInfo& file,
              CSVReaderOptions options, const MultiFileOptions& file_options,
              std::span<const Identifier> names,
              const std::vector<LogicalType>& types, CSVSchema& file_schema,
              bool per_file_single_threaded,
              std::shared_ptr<CSVBufferManager> buffer_manager = nullptr,
              bool fixed_schema = false);

 public:
  void SetNamesAndTypes(std::span<const Identifier> names,
                        const std::vector<LogicalType>& types);

 public:
  //! How far along we are in reading this file
  double GetProgressInFile(ClientContext& context);

  const std::string& GetFileName() const { return file.path; }
  void AddVirtualColumn(column_t virtual_column_id);

  idx_t GetFileIndex() const { return file_list_idx.GetIndex(); }
  const std::vector<std::string>& GetNames();
  const std::vector<LogicalType>& GetTypes();
  void Finish();

  //! Initialize the actual names and types to be scanned from the file
  void InitializeFileNamesTypes();

 public:
  //! The file that is read
  OpenFileInfo file;
  //! The index of this file within the scan it is part of - it identifies the
  //! file in the rejects tables
  optional_idx file_list_idx;
  //! The columns of this file
  std::vector<MultiFileColumnDefinition> columns;
  //! The columns that are read from this file, in the order they are emitted
  MultiFileLocalColumnIds<MultiFileLocalColumnId> column_ids;
  //! The types the columns must be read as, when they differ from the types
  //! this file has
  irs::containers::FlatHashMap<column_t, LogicalType> cast_map;
  //! Buffer Manager for the CSV File
  std::shared_ptr<CSVBufferManager> buffer_manager;
  //! State Machine for this file
  std::shared_ptr<CSVStateMachine> state_machine;
  //! How many bytes were read up to this point
  std::atomic<idx_t> bytes_read{0};
  //! The progress of a compressed file is estimated - keeps it monotonic
  MonotonicProgress compressed_progress;
  //! Size of this file
  idx_t file_size;
  //! Line Info used in error messages
  std::shared_ptr<CSVErrorHandler> error_handler;
  //! Whether or not this is an on-disk file
  bool on_disk_file = true;

  std::vector<LogicalType> file_types;

  //! Variables to handle projection pushdown
  std::set<idx_t> projected_columns;
  std::vector<std::pair<idx_t, idx_t>> projection_ids;

  //! Options for this CSV Reader
  CSVReaderOptions options;

  idx_t file_row_number_idx = DConstants::INVALID_INDEX;

 private:
  std::vector<std::string> names;
  std::vector<LogicalType> types;
};

}  // namespace duckdb
