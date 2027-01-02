////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/synchronization/mutex.h>

#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/formats/copy/file_writer.hpp"
#include "server/formats/copy/option_mode.hpp"
#include "server/formats/flatgeobuf/feature.hpp"
#include "server/formats/flatgeobuf/output.hpp"
#include "server/formats/flatgeobuf/read_flatgeobuf.hpp"
#include "server/function/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {
namespace {

namespace fgb = irs::flatgeobuf;

struct WriteData final : TableFunctionData {
  fgb::Header header;
  std::vector<uint16_t> properties;
  idx_t geometry = 0;
  bool with_index = true;
};

std::optional<LogicalType> WrittenType(ClientContext&, const LogicalType& type,
                                       CopyToType copy_to_type) {
  if (GeoType::IsGeo(type) || fgb::HasColumnType(type)) {
    return std::nullopt;
  }
  return copy_to_type == CopyToType::EXPORT_DATABASE
           ? LogicalType{LogicalTypeId::INVALID}
           : fgb::WrittenAs(type);
}

std::unique_ptr<FunctionData> BindWriter(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names, const std::vector<LogicalType>& types) {
  auto data = std::make_unique<WriteData>();
  for (const auto& [name, values] : input.info.options) {
    if (name == "index") {
      data->with_index = values.empty() || BooleanValue::Get(values[0].CastAs(
                                             context, LogicalType::BOOLEAN));
    } else if (name == "name") {
      data->header.name =
        values.empty()
          ? std::string{}
          : StringValue::Get(values[0].CastAs(context, LogicalType::VARCHAR));
    }
  }
  size_t geometries = 0;
  const auto count = fgb::CountColumns(types.size());
  for (uint16_t at = 0; at != count; ++at) {
    if (GeoType::IsGeo(types[at])) {
      ++geometries;
      data->geometry = at;
      continue;
    }
    data->properties.push_back(at);
    data->header.columns.push_back({.name = names[at].GetIdentifierName(),
                                    .type = fgb::ColumnTypeOf(types[at])});
  }
  if (geometries != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("a FlatGeobuf file has one geometry column, not ", geometries));
  }
  fgb::SetSystem(types[data->geometry], data->header);
  return data;
}

std::vector<BoundOrderByNode> OrderFeatures(
  ClientContext& context, const FunctionData& bind_data,
  std::vector<std::unique_ptr<Expression>> columns) {
  const auto& data = downCast<WriteData>(bind_data);
  std::vector<BoundOrderByNode> orders;
  if (data.with_index) {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.push_back(BoundCastExpression::AddCastToType(
      context, std::move(columns[data.geometry]), LogicalType::GEOMETRY()));
    orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
                        FunctionBinder{context}.BindScalarFunction(
                          "st_hilbert", std::move(arguments)));
  }
  return orders;
}

struct Block {
  std::shared_ptr<BlockHandle> memory;
  size_t size;
};

struct EncodedRows final : PreparedBatchData {
  void Take(EncodedRows& other) {
    output.Add(other.output);
    for (auto& block : other.blocks) {
      blocks.push_back(std::move(block));
    }
    bytes += other.bytes;
    other.output = {};
    other.blocks.clear();
    other.bytes = 0;
  }

  fgb::Output output;
  std::vector<Block> blocks;
  idx_t bytes = 0;
};

class Encoder {
 public:
  Encoder(ClientContext& context, const WriteData& data) noexcept
    : _manager{BufferManager::GetBufferManager(context)}, _data{data} {}

  void Add(const DataChunk& chunk, EncodedRows& rows) {
    constexpr size_t kBlockBytes = 1 << 20;
    _encoder.SetColumns(chunk.data, _data.properties);
    const irs::geo::GeometryRows shapes{chunk.data[_data.geometry]};
    for (idx_t row = 0; row != chunk.size(); ++row) {
      const irs::geo::GeometryRow shape{shapes, row};
      rows.output.AddRow(_encoder, shapes.IsValid(row) ? &shape : nullptr, row,
                         _bytes);
      if (_bytes.size() >= kBlockBytes) {
        Flush(rows);
      }
    }
  }

  void Flush(EncodedRows& rows) {
    if (_bytes.empty()) {
      return;
    }
    auto pin = _manager.Allocate(MemoryTag::EXTENSION, _bytes.size(),
                                 /*can_destroy=*/false);
    std::memcpy(pin.GetDataMutable(), _bytes.data(), _bytes.size());
    rows.blocks.push_back(
      {.memory = pin.GetBlockHandle(), .size = _bytes.size()});
    rows.bytes += _bytes.size();
    _bytes.clear();
  }

 private:
  BufferManager& _manager;
  const WriteData& _data;
  fgb::FeatureEncoder _encoder;
  irs::ScratchVector<std::byte> _bytes;
};

struct WriterState final : CopyFileGlobalState {
  CopyFileWriter& File() final { return *file; }

  std::unique_ptr<CopyFileWriter> file;
  absl::Mutex lock;
  EncodedRows rows ABSL_GUARDED_BY(lock);
};

struct SinkState final : LocalFunctionData {
  SinkState(ClientContext& context, const WriteData& data)
    : encoder{context, data} {}

  Encoder encoder;
  EncodedRows rows;
};

std::unique_ptr<GlobalFunctionData> StartWriter(ClientContext& context,
                                                FunctionData&,
                                                const std::string& path) {
  auto state = std::make_unique<WriterState>();
  state->file = std::make_unique<CopyFileWriter>(
    context, path, FileCompressionType::AUTO_DETECT, std::string{});
  return state;
}

std::unique_ptr<LocalFunctionData> StartSink(ExecutionContext& context,
                                             FunctionData& bind_data) {
  return std::make_unique<SinkState>(context.client,
                                     downCast<WriteData>(bind_data));
}

void Sink(ExecutionContext&, FunctionData&, GlobalFunctionData& global,
          LocalFunctionData& local, DataChunk& input) {
  auto& state = downCast<SinkState>(local);
  state.encoder.Add(input, state.rows);
  downCast<WriterState>(global).file->AddRows(input.size());
}

void Append(WriterState& state, EncodedRows& rows) {
  absl::MutexLock guard{state.lock};
  state.rows.Take(rows);
}

void Combine(ExecutionContext&, FunctionData&, GlobalFunctionData& global,
             LocalFunctionData& local) {
  auto& state = downCast<SinkState>(local);
  state.encoder.Flush(state.rows);
  Append(downCast<WriterState>(global), state.rows);
}

std::unique_ptr<PreparedBatchData> PrepareBatch(
  ClientContext& context, FunctionData& bind_data, GlobalFunctionData&,
  std::unique_ptr<ColumnDataCollection> collection) {
  auto rows = std::make_unique<EncodedRows>();
  Encoder encoder{context, downCast<WriteData>(bind_data)};
  for (auto& chunk : collection->Chunks()) {
    encoder.Add(chunk, *rows);
  }
  encoder.Flush(*rows);
  return rows;
}

idx_t SizeSoFar(GlobalFunctionData& global) {
  auto& state = downCast<WriterState>(global);
  absl::MutexLock guard{state.lock};
  return state.rows.bytes;
}

void FlushBatch(ClientContext&, FunctionData&, GlobalFunctionData& global,
                PreparedBatchData& batch) {
  auto& state = downCast<WriterState>(global);
  auto& rows = downCast<EncodedRows>(batch);
  state.file->AddRows(rows.output.summary.count);
  Append(state, rows);
}

void Finish(ClientContext& context, FunctionData& bind_data,
            GlobalFunctionData& global) {
  const auto& data = downCast<WriteData>(bind_data);
  auto& state = downCast<WriterState>(global);
  auto& manager = BufferManager::GetBufferManager(context);
  absl::MutexLock guard{state.lock};
  fgb::WriteStart(data.header, state.rows.output, data.with_index,
                  [&](std::string_view bytes) {
                    state.file->WriteFrame(std::string{bytes});
                  });
  for (auto& block : state.rows.blocks) {
    {
      const auto pin = manager.Pin(block.memory);
      state.file->WriteFrame(
        std::string{const_char_ptr_cast(pin.Ptr()), block.size});
    }
    block.memory.reset();
  }
  state.file->Close();
}

optional_idx DesiredBatchSize(ClientContext&, FunctionData&) {
  return 8 * STANDARD_VECTOR_SIZE;
}

void ListCopyOptions(ClientContext&, CopyOptionsInput& input) {
  auto& options = input.options;
  options["index"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
  options["name"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  options["filename"] = CopyOption(LogicalType::ANY, CopyOptionMode::READ_ONLY);
  options["hive_types"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_ONLY);
  for (const auto* name :
       {"hive_partitioning", "union_by_name", "hive_types_autocast",
        "file_row_number", "allow_empty"}) {
    options[name] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  }
}

}  // namespace

void SetFlatGeobufWriter(CopyFunction& function) {
  function.copy_options = ListCopyOptions;
  function.written_type = WrittenType;
  function.copy_to_bind = BindWriter;
  function.copy_to_order = OrderFeatures;
  function.copy_to_initialize_global = StartWriter;
  function.copy_to_initialize_local = StartSink;
  function.copy_to_sink = Sink;
  function.copy_to_combine = Combine;
  function.copy_to_finalize = Finish;
  function.execution_mode = CopyFunction::ParallelUnlessOrdered;
  function.prepare_batch = PrepareBatch;
  function.flush_batch = FlushBatch;
  function.desired_batch_size = DesiredBatchSize;
  SetCopyFileCallbacks(function);
  function.file_size_bytes = SizeSoFar;
  function.parallel_sink = true;
}

}  // namespace duckdb
