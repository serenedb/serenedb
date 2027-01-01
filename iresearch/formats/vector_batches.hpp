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

#pragma once

#include <algorithm>
#include <cstdint>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/size.hpp"

namespace irs {

inline void SeekVectors(const ColumnReader& vectors, ReadContext& ctx,
                        ColumnReader::ScanState& scan, uint64_t row) {
  if (row < vectors.GatherCursor(scan)) {
    scan = vectors.InitScan(ctx);
  }
  if (const uint64_t cur = vectors.GatherCursor(scan); row > cur) {
    vectors.Skip(scan, static_cast<duckdb::idx_t>(row - cur));
  }
}

// Streams the vector column row-batch by row-batch. `vectors` is the parent
// ARRAY(FLOAT,d) reader; each batch is materialized through the modern reader
// API (Scan resets its own scratch, so no cross-batch segment accumulation) and
// the sink receives the batch's flat float child plus the per-row validity
// mask. The sink returns false to stop.
class VectorBatches {
 public:
  VectorBatches(const ColumnReader& vectors, ReadContext& ctx)
    : _vectors{vectors},
      _ctx{ctx},
      _scratch{vectors.Type()},
      _scan{vectors.InitScan(ctx)} {}

  template<typename Sink>
  void Read(uint64_t first, uint64_t end, Sink&& sink) {
    if (first >= end) {
      return;
    }
    SeekVectors(_vectors, _ctx, _scan, first);
    while (first != end) {
      const auto n = static_cast<duckdb::idx_t>(
        std::min<uint64_t>(STANDARD_VECTOR_SIZE, end - first));
      auto& batch = _scratch.Reset();
      _vectors.Scan(_scan, batch, n);
      if (!sink(first, n,
                duckdb::FlatVector::GetData<float>(
                  duckdb::ArrayVector::GetChild(batch)),
                duckdb::FlatVector::Validity(batch))) {
        return;
      }
      first += n;
    }
  }

 private:
  const ColumnReader& _vectors;
  ReadContext& _ctx;
  ColumnReader::VectorScratch _scratch;
  ColumnReader::ScanState _scan;
};

}  // namespace irs
