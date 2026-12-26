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

#include "iresearch/arrow/table_function/arrow_kv_metadata.hpp"

#include <absl/synchronization/mutex.h>

#include "iresearch/arrow/ipc/stream_factory.hpp"
#include "iresearch/arrow/ipc/stream_reader/ipc_file_stream_reader.hpp"
#include "iresearch/common/arrow/arrow_schema_util.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {
namespace ext_arrow {
namespace {

struct ArrowKvMetadataRow {
  Value field_path;
  std::string key;
  std::string value;
};

struct ArrowKvMetadataBindData : public TableFunctionData {
  std::shared_ptr<MultiFileList> files;
};

struct ArrowKvMetadataGlobalState : public GlobalTableFunctionState {
  explicit ArrowKvMetadataGlobalState(idx_t file_count)
    : file_count(file_count) {}
  idx_t MaxThreads() const override { return file_count; }

  absl::Mutex lock;
  MultiFileListScanData scan;
  idx_t file_count;
};

struct ArrowKvMetadataLocalState : public LocalTableFunctionState {
  std::string file_name;
  std::vector<ArrowKvMetadataRow> rows;
  idx_t next_row = 0;
};

// Collects the metadata of a schema node and of its children, addressed by
// field path
void CollectMetadata(const ArrowSchema* schema, std::vector<Value>& path,
                     std::vector<ArrowKvMetadataRow>& rows) {
  auto field_path = path.empty()
                      ? Value(LogicalType::LIST(LogicalType::VARCHAR))
                      : Value::LIST(LogicalType::VARCHAR, path);
  auto metadata = ArrowMetadataRead(schema->metadata);
  irs::containers::ReserveMore(rows, metadata.size());
  for (auto& entry : metadata) {
    rows.push_back(
      {field_path, std::move(entry.first), std::move(entry.second)});
  }
  // Dictionary values keep the path of the field so their children read as
  // nested fields
  if (schema->dictionary) {
    CollectMetadata(schema->dictionary, path, rows);
  }
  for (int64_t i = 0; i < schema->n_children; i++) {
    auto child = schema->children[i];
    std::string name = child->name ? child->name : "";
    name.resize(irs::utf8_utils::MakeValid(&name[0], name.size()));
    path.emplace_back(name);
    CollectMetadata(child, path, rows);
    path.pop_back();
  }
}

std::unique_ptr<FunctionData> Bind(ClientContext& context,
                                   TableFunctionBindInput& input,
                                   std::vector<LogicalType>& return_types,
                                   std::vector<Identifier>& names) {
  auto result = std::make_unique<ArrowKvMetadataBindData>();
  auto multi_file_reader = MultiFileReader::CreateDefault("arrow_kv_metadata");
  result->files = multi_file_reader->CreateFileList(context, input.inputs[0]);
  names = {"file_name", "field_path", "key", "value"};
  return_types = {LogicalType::VARCHAR, LogicalType::LIST(LogicalType::VARCHAR),
                  LogicalType::BLOB, LogicalType::BLOB};
  return std::move(result);
}

std::unique_ptr<GlobalTableFunctionState> InitGlobal(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& bind_data = downCast<ArrowKvMetadataBindData>(*input.bind_data);
  auto result = std::make_unique<ArrowKvMetadataGlobalState>(
    bind_data.files->GetTotalFileCount());
  bind_data.files->InitializeScan(result->scan);
  return std::move(result);
}

std::unique_ptr<LocalTableFunctionState> InitLocal(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  return std::make_unique<ArrowKvMetadataLocalState>();
}

void Function(ClientContext& context, TableFunctionInput& input,
              DataChunk& output) {
  auto& bind_data = downCast<ArrowKvMetadataBindData>(*input.bind_data);
  auto& global_state =
    downCast<ArrowKvMetadataGlobalState>(*input.global_state);
  auto& state = downCast<ArrowKvMetadataLocalState>(*input.local_state);
  while (state.next_row == state.rows.size()) {
    OpenFileInfo file;
    {
      absl::MutexLock guard(global_state.lock);
      if (!bind_data.files->Scan(global_state.scan, file)) {
        return;
      }
    }
    state.file_name = file.path;
    state.rows.clear();
    state.next_row = 0;
    FileIPCStreamFactory factory(context, file);
    factory.InitReader();
    // The footer is the schema of record of a file, which the scan reads first
    // too
    static_cast<IPCFileStreamReader&>(*factory.reader).TryReadFooter();
    std::vector<Value> path;
    CollectMetadata(factory.reader->GetBaseSchema(), path, state.rows);
  }
  idx_t count =
    std::min<idx_t>(STANDARD_VECTOR_SIZE, state.rows.size() - state.next_row);
  output.data[0].Reference(Value(state.file_name), count_t(count));
  auto keys = FlatVector::Writer<string_t>(output.data[2], count);
  auto values = FlatVector::Writer<string_t>(output.data[3], count);
  for (idx_t i = 0; i < count; i++) {
    auto& row = state.rows[state.next_row + i];
    output.data[1].Append(row.field_path);
    keys.WriteValue(string_t(row.key));
    values.WriteValue(string_t(row.value));
  }
  state.next_row += count;
  output.CheckCardinality(count);
}

}  // namespace

void RegisterArrowKvMetadata(BuiltinFunctions& loader) {
  TableFunction function("arrow_kv_metadata", {LogicalType::VARCHAR}, Function,
                         Bind, InitGlobal, InitLocal);
  loader.AddFunction(MultiFileReader::CreateFunctionSet(function));
}

}  // namespace ext_arrow
}  // namespace duckdb
