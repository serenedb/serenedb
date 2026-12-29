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

#include "server/execution/index_scan/small_batches.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace sdb::connector {
namespace {

constexpr uint32_t kFirstBatches = 256;
constexpr uint32_t kFirstPerColumn = 16;
constexpr uint32_t kBatchGrowth = 32;
constexpr uint32_t kFewBatches = 16;
constexpr duckdb::idx_t kMostText = duckdb::idx_t{1} << 17;

}  // namespace

SmallBatches::SmallBatches(const std::vector<bool>& columns)
  : _first{kFirstBatches + kFirstPerColumn * static_cast<uint32_t>(
                                               absl::c_count(columns, true))},
    _columns{&columns} {}

bool SmallBatches::Collect(duckdb::DataChunk& batch, duckdb::idx_t rows) {
  SDB_ASSERT(rows == batch.size());
  if (rows > kSmallBatch) {
    Swap(batch);
    _held = rows;
    _large = true;
    return false;
  }
  if (_held == 0) {
    _before = _seen - 1;
  }
  const auto texts = Append(batch);
  const auto batches = _seen - _before;
  if (texts <= kMostText) {
    if (batches < _before / kBatchGrowth &&
        _held <= STANDARD_VECTOR_SIZE - kSmallBatch) {
      return true;
    }
  } else if (batches < kFewBatches) {
    _columns = nullptr;
  }
  Release(batch);
  return false;
}

bool SmallBatches::Release(duckdb::DataChunk& batch) {
  if (_held == 0) {
    return false;
  }
  Swap(batch);
  _rows.Reset();
  _held = 0;
  _large = false;
  return true;
}

duckdb::idx_t SmallBatches::Append(duckdb::DataChunk& batch) {
  if (_rows.ColumnCount() == 0) {
    _rows.Initialize(duckdb::Allocator::DefaultAllocator(), batch.GetTypes());
  }
  duckdb::idx_t texts = 0;
  for (duckdb::idx_t column = 0; column != batch.ColumnCount(); ++column) {
    if (!(*_columns)[column]) {
      continue;
    }
    auto& all = _rows.data[column];
    all.Append(batch.data[column], batch.size(),
               duckdb::VectorAppendMode::ERROR_ON_NO_SPACE);
    if (all.GetType().InternalType() == duckdb::PhysicalType::VARCHAR) {
      texts += all.GetDataSize();
    }
  }
  _held += batch.size();
  batch.Reset();
  return texts;
}

void SmallBatches::Swap(duckdb::DataChunk& batch) {
  _rows.SetChildCardinality(_held);
  duckdb::DataChunk rows;
  rows.Move(_rows);
  _rows.Move(batch);
  batch.Move(rows);
}

}  // namespace sdb::connector
