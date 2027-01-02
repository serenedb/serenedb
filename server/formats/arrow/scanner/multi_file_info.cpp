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

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/arrow/scanner/file_scan.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/single_file.hpp"

namespace duckdb::ext_arrow {
namespace {

struct ReadArrowFileData final : public TableFunctionData {
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ReadArrowFileData>(*this);
  }

  bool Equals(const FunctionData& other) const override {
    auto& data = downCast<ReadArrowFileData>(other);
    return path.path == data.path.path &&
           utf8_validation == data.utf8_validation &&
           path.ReadCompression() == data.path.ReadCompression();
  }

  OpenFileInfo path;
  idx_t estimated_rows = 0;
  bool has_footer = false;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;
  OpenedAtBind<std::shared_ptr<ArrowFile>> file;
};

struct ReadArrowFileGlobalState final : public GlobalTableFunctionState {
  explicit ReadArrowFileGlobalState(std::shared_ptr<ArrowFile> file_p)
    : file(std::move(file_p)) {}

  idx_t MaxThreads() const override { return file->ClaimCount(); }

  std::shared_ptr<ArrowFile> file;
  ScanProjection projection;
};

std::unique_ptr<FunctionData> ReadArrowFileBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& file_input = TableFunctionFileBindInput::Get(input);
  auto result = std::make_unique<ReadArrowFileData>();
  result->path = TableFunctionFileBindInput::GetFile(context, input);
  result->utf8_validation =
    TableFunctionFileBindInput::GetUtf8Validation(input);
  std::shared_ptr<ArrowFile> file;
  if (file_input.file_bind_data) {
    file = downCast<ReadArrowFileData>(*file_input.file_bind_data).file.Take();
  }
  if (!file) {
    file = std::make_shared<ArrowFile>(context, result->path);
  }
  names.append_range(file->GetNames());
  return_types = file->GetTypes();
  result->estimated_rows = file->EstimatedRowCount();
  result->has_footer = file->HasFooter();
  result->file.Set(std::move(file));
  return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> ReadArrowFileInitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& data = downCast<ReadArrowFileData>(*input.bind_data);
  auto file = data.file.Take();
  if (!file) {
    file = std::make_shared<ArrowFile>(context, data.path);
  }
  file->utf8_validation = data.utf8_validation;
  file->InitializeScan(input);
  auto result = std::make_unique<ReadArrowFileGlobalState>(std::move(file));
  if (input.CanRemoveFilterColumns()) {
    result->projection = ScanProjection(input, result->file->GetTypes());
  }
  return std::move(result);
}

std::unique_ptr<LocalTableFunctionState> ReadArrowFileInitLocal(
  ExecutionContext& context, TableFunctionInitInput&,
  GlobalTableFunctionState* global_state) {
  auto result = std::make_unique<ArrowFileLocalState>();
  downCast<ReadArrowFileGlobalState>(*global_state)
    .projection.InitializeScanned(context.client, result->scanned);
  return std::move(result);
}

ArrowFile& FileOf(TableFunctionInput& input) {
  return *downCast<ReadArrowFileGlobalState>(*input.global_state).file;
}

bool ReadArrowFileClaim(ClientContext&, TableFunctionInput& input) {
  auto& lstate = downCast<ArrowFileLocalState>(*input.local_state);
  lstate.claimed_externally = true;
  return FileOf(input).Claim(lstate);
}

AsyncResult ReadArrowFileScheduleIO(ClientContext& context,
                                    TableFunctionInput& input) {
  auto& file = FileOf(input);
  auto& lstate = downCast<ArrowFileLocalState>(*input.local_state);
  if (!lstate.prepared) {
    file.PrepareScan(context, lstate);
  }
  return file.ScheduleIO(lstate);
}

void ReadArrowFileScan(ClientContext& context, TableFunctionInput& input,
                       DataChunk& output) {
  auto& gstate = downCast<ReadArrowFileGlobalState>(*input.global_state);
  auto& lstate = downCast<ArrowFileLocalState>(*input.local_state);
  auto& target = gstate.projection.Target(lstate.scanned, output);
  while (true) {
    if (!lstate.claimed_externally && !lstate.claimed) {
      if (!gstate.file->Claim(lstate)) {
        return;
      }
      lstate.claimed = true;
    }
    gstate.file->Scan(context, lstate, input.filter_order, target);
    if (target.size() != 0) {
      gstate.projection.Emit(target, output);
      return;
    }
    if (lstate.claimed_externally) {
      return;
    }
    lstate.claimed = false;
  }
}

void ReadArrowFileLookup(ClientContext& context, TableFunctionInput& input,
                         DataChunk& output) {
  FileOf(input).Lookup(
    context, downCast<ArrowFileLocalState>(*input.local_state),
    input.filter_order, input.pk_lookups, input.pk_survivors, output);
}

}  // namespace

TableFunction ReadArrowSingleFileFunction() {
  TableFunction function(
    "read_single_arrow_file",
    FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
    ReadArrowFileScan, ReadArrowFileBind, ReadArrowFileInitGlobal,
    ReadArrowFileInitLocal);
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("utf8_validation", LogicalType::VARCHAR)
      .Add("file_compression", LogicalType::VARCHAR);
  });
  function.projection_pushdown = true;
  function.filter_pushdown = true;
  function.filter_prune = true;
  function.get_virtual_columns = MultiFileReader::FileRowNumberColumns;
  function.table_scan_progress = [](ClientContext&, const FunctionData*,
                                    const GlobalTableFunctionState* state) {
    return state ? downCast<ReadArrowFileGlobalState>(*state).file->Progress()
                 : 0.0;
  };
  function.cardinality = [](ClientContext&, const FunctionData* bind_data) {
    const auto rows = downCast<ReadArrowFileData>(*bind_data).estimated_rows;
    return rows == 0 ? std::make_unique<NodeStatistics>()
                     : std::make_unique<NodeStatistics>(rows);
  };
  return function;
}

TableFunctionMultiFileSettings ReadArrowMultiFileSettings() {
  TableFunctionMultiFileSettings settings;
  settings.reader_type = "ARROW";
  settings.claim_batch = ReadArrowFileClaim;
  settings.supports_expression_map = true;
  settings.schedule_io = ReadArrowFileScheduleIO;
  settings.supports_read_ahead = [](optional_ptr<const FunctionData>) {
    return true;
  };
  settings.lookup = ReadArrowFileLookup;
  settings.supports_lookup = [](optional_ptr<const FunctionData> bind_data) {
    return bind_data && downCast<ReadArrowFileData>(*bind_data).has_footer;
  };
  settings.row_id_names = {"file_index", "file_row_number"};
  return settings;
}

}  // namespace duckdb::ext_arrow
