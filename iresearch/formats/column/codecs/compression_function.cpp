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
#include <cmath>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"

namespace irs::codecs {
namespace {

using enum duckdb::CompressionType;

bool HoldsOneValue(const duckdb::BaseStatistics& stats) {
  if (!stats.IsConstant()) {
    return false;
  }
  switch (stats.GetType().InternalType()) {
    case duckdb::PhysicalType::FLOAT:
      return !std::isnan(duckdb::NumericStats::GetMinUnsafe<float>(stats));
    case duckdb::PhysicalType::DOUBLE:
      return !std::isnan(duckdb::NumericStats::GetMinUnsafe<double>(stats));
    default:
      return true;
  }
}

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
    return filter_state.executor->FilterSelection(sel, values, count,
                                                  sel_count);
  }
  duckdb::SelectionVector rows;
  if (sel_count != count) {
    rows.Initialize(sel);
  }
  auto approved = sel_count;
  const auto filter = [&] {
    filter_state.executor->FilterSelection(rows, values, count, approved);
  };
  if (!filter_state.Run(filter)) {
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
             constant && HoldsOneValue(stats)) {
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
