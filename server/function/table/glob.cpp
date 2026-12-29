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

#include <cmath>
#include <tuple>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/progress_data.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/function/set.hpp"
#include "server/function/table/range.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct GlobFunctionBindData : public TableFunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<GlobFunctionBindData>(*this);
  }

  Value patterns;
};

static std::shared_ptr<MultiFileList> FilesOf(ClientContext& context,
                                              const Value& patterns) {
  return MultiFileReader::CreateDefault("glob")->CreateFileList(
    context, patterns, FileGlobOptions::ALLOW_EMPTY);
}

static std::unique_ptr<FunctionData> GlobFunctionBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto result = std::make_unique<GlobFunctionBindData>();
  result->patterns = input.inputs[0];
  std::ignore = FilesOf(context, result->patterns);
  return_types.emplace_back(LogicalType::VARCHAR);
  names.emplace_back("file");
  return std::move(result);
}

struct GlobFunctionState : public GlobalTableFunctionState {
  explicit GlobFunctionState(std::shared_ptr<MultiFileList> files)
    : file_list(std::move(files)), files_returned(0) {
    file_list->InitializeScan(file_list_scan);
  }

  std::shared_ptr<MultiFileList> file_list;
  MultiFileListScanData file_list_scan;
  std::atomic<idx_t> files_returned;
  //! The progress is estimated while the glob is being expanded - keeps it
  //! monotonic
  MonotonicProgress progress;
};

static std::unique_ptr<GlobalTableFunctionState> GlobFunctionInit(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& bind_data = downCast<GlobFunctionBindData>(*input.bind_data);
  return std::make_unique<GlobFunctionState>(
    FilesOf(context, bind_data.patterns));
}

static void GlobFunction(ClientContext& context, TableFunctionInput& data_p,
                         DataChunk& output) {
  auto& state = downCast<GlobFunctionState>(*data_p.global_state);

  state.file_list_scan.scan_type = MultiFileListScanType::ALWAYS_FETCH;
  idx_t count = 0;
  auto& file_column = output.data[0];
  while (count < STANDARD_VECTOR_SIZE) {
    OpenFileInfo file;
    if (!state.file_list->Scan(state.file_list_scan, file)) {
      break;
    }
    file_column.Append(Value(file.path));
    count++;
    state.file_list_scan.scan_type = MultiFileListScanType::FETCH_IF_AVAILABLE;
  }
  state.files_returned.fetch_add(count, std::memory_order_relaxed);
}

static double GlobFunctionProgress(
  ClientContext& context, const FunctionData* bind_data_p,
  const GlobalTableFunctionState* global_state) {
  auto& state = downCast<GlobFunctionState>(*global_state);
  auto files_returned =
    static_cast<double>(state.files_returned.load(std::memory_order_relaxed));
  // only look at the files that have been expanded so far - expanding the glob
  // here would perform I/O
  auto file_count = state.file_list->GetFileCount(0);
  double fraction;
  if (file_count.type == FileExpansionType::ALL_FILES_EXPANDED) {
    fraction = file_count.count == 0
                 ? 1.0
                 : files_returned / static_cast<double>(file_count.count);
  } else {
    // the number of files is not known yet - converge towards 100% as files are
    // returned
    fraction =
      1 - 1 / (1 + std::log2(1 + files_returned /
                                   static_cast<double>(STANDARD_VECTOR_SIZE)));
    fraction = std::min<double>(0.99, fraction);
  }
  auto result = state.progress.Update(
    ProgressData{std::min<double>(1.0, fraction), 1.0, false});
  return 100.0 * result.done;
}

void GlobTableFunction::RegisterFunction(BuiltinFunctions& set) {
  TableFunction glob_function(
    "glob",
    FunctionSignature().AddPositionalOnly("pattern", LogicalType::VARCHAR),
    GlobFunction, GlobFunctionBind, GlobFunctionInit);
  glob_function.table_scan_progress = GlobFunctionProgress;
  set.AddFunction(MultiFileReader::CreateFunctionSet(glob_function));
}

}  // namespace duckdb
