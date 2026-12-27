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

#include "iresearch/formats/column/codecs/compression_function.hpp"

#include <algorithm>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/formats/column/filter_selection.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::codecs {
namespace {

using enum duckdb::CompressionType;

bool CompressAs(duckdb::CompressionType type, ColumnDataCheckpointData& data) {
  const auto* codec = GetCodec(type, data.type.InternalType());
  return codec && CompressAs(*codec, data);
}

}  // namespace

duckdb::BufferHandle ColumnSegment::Pin() const {
  auto handle = block;
  return Runtime::Get().Buffers().Pin(handle);
}

duckdb::BufferHandle& ColumnFetchState::GetOrInsertHandle(
  const ColumnSegment& segment) {
  if (!handle.IsValid()) {
    handle = segment.Pin();
  }
  return handle;
}

void CompressUncompressed(ColumnDataCheckpointData& data) {
  SDB_ENSURE(CompressAs(COMPRESSION_UNCOMPRESSED, data),
             "column writer: no codec writes the physical type ",
             magic_enum::enum_name(data.type.InternalType()));
}

void Compress(duckdb::CompressionType method, ColumnDataCheckpointData& data) {
  if (CompressAs(COMPRESSION_EMPTY, data) ||
      (!data.disabled.test(std::to_underlying(COMPRESSION_CONSTANT)) &&
       CompressAs(COMPRESSION_CONSTANT, data))) {
    return;
  }
  ++data.tuning.row_group;
  if (method == COMPRESSION_AUTO) {
    CompressAuto(data);
  } else if (!CompressAs(method, data)) {
    CompressUncompressed(data);
  }
}

void ThrowCorrupted(std::string_view codec, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG("Corrupted ", codec, " segment: ", what));
}

duckdb::idx_t FilterRows(duckdb::SelectionVector& sel, duckdb::Vector& values,
                         duckdb::TableFilterState& filter_state,
                         duckdb::idx_t count, duckdb::idx_t& sel_count) {
  if (values.GetVectorType() == duckdb::VectorType::FLAT_VECTOR) {
    duckdb::FlatVector::SetSize(values, count);
  }
  if (sel_count != count && !filter_state.speculative) {
    return FilterSelection(sel, values, filter_state, count, sel_count);
  }
  duckdb::SelectionVector rows;
  if (sel_count != count) {
    rows.Initialize(sel);
  }
  auto approved = sel_count;
  const auto filter = [&] {
    FilterSelection(rows, values, filter_state, count, approved);
  };
  if (!filter_state.speculative) {
    filter();
  } else if (!duckdb::ExpressionExecutor::Speculate(filter)) {
    filter_state.failed = true;
    return sel_count;
  }
  if (approved != sel_count) {
    sel = std::move(rows);
  }
  sel_count = approved;
  return sel_count;
}

CompressedSegment::CompressedSegment(const Codec& codec,
                                     const duckdb::LogicalType& type)
  : stats{duckdb::BaseStatistics::CreateEmpty(type)},
    _codec{codec},
    _type{type},
    _buffer{std::make_unique_for_overwrite<duckdb::data_t[]>(kBlockSize)} {}

void CompressedSegment::Reset() {
  count = 0;
  stats = duckdb::BaseStatistics::CreateEmpty(_type);
}

void CompressedSegment::Flush(ColumnDataCheckpointData& checkpoint_data,
                              uint64_t size) {
  SDB_ASSERT(size <= kBlockSize);
  const auto physical = _type.InternalType();
  if (_type.id() == duckdb::LogicalTypeId::VALIDITY && !stats.CanHaveNull()) {
    checkpoint_data.flush(*EmptyCodec(physical), std::move(stats), count, {},
                          {});
  } else if (const auto* constant = ConstantCodec(physical);
             constant && stats.IsConstant()) {
    checkpoint_data.flush(*constant, std::move(stats), count, {}, {});
  } else {
    stored += size;
    checkpoint_data.flush(_codec, std::move(stats), count,
                          {reinterpret_cast<const char*>(_buffer.get()), size},
                          {});
  }
  Reset();
}

}  // namespace irs::codecs
