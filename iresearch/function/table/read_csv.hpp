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

#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_file_handle.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_file_scanner.hpp"
#include "iresearch/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/scalar/strftime_format.hpp"
#include "iresearch/function/table_function.hpp"

namespace duckdb {

class ReadCSV {
 public:
  static std::unique_ptr<CSVFileHandle> OpenCSV(const OpenFileInfo& file,
                                                const CSVReaderOptions& options,
                                                ClientContext& context);
};

struct BaseCSVData : public TableFunctionData {
  //! The CSV reader options
  CSVReaderOptions options;
  //! Offsets for generated columns
  idx_t filename_col_idx{};
  idx_t hive_partition_col_idx{};

  void Finalize() { Validate(options); }
  static void Validate(CSVReaderOptions& options);
};

struct ReadCSVData : public BaseCSVData {
  ReadCSVData();
  //! If the sql types from the file were manually set
  std::vector<bool> manually_set;
  //! The buffer manager (if any): this is used when automatic detection is used
  //! during binding. In this case, some CSV buffers have already been read and
  //! can be reused.
  std::shared_ptr<CSVBufferManager> buffer_manager;
  //! The CSV schema, in case there is a unified schema that all files must read
  CSVSchema csv_schema;
};

struct CSVCopyFunction {
  static void RegisterFunction(BuiltinFunctions& set);
};

struct ReadCSVTableFunction {
  static TableFunction GetFunction();
  static TableFunction GetAutoFunction();
  //! The CSV reader that reads a single file - this is what the multi-file CSV
  //! reader wraps
  static TableFunction GetSingleFileFunction();
  //! The single-file CSV reader wrapped into a multi-file function
  static TableFunction GetMultiFileFunction(Identifier name);
  static void ReadCSVAddNamedParameters(TableFunction& table_function);
  static void RegisterFunction(BuiltinFunctions& set);
};

}  // namespace duckdb
