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

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/hnsw/hnsw_graph.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

class ColumnReader;
class IndexWriter;
class ReadContext;

class HnswWriter final {
 public:
  HnswWriter(AnnInfo info, HnswBases& bases, TrackedAllocator<> alloc);
  ~HnswWriter();

  void Compute(const ColumnReader& col, ReadContext& ctx,
               std::span<const MergeSource> donors, const Workers& workers);

  void Flush(IndexWriter& index, const Workers& workers);

 private:
  std::shared_ptr<const QuantizerStats> SerializeStats();

  std::shared_ptr<const QuantizerStats> EncodeRotated(
    std::span<const float> vectors, std::span<const uint8_t> valid,
    const Workers& workers);

  bool TrainQuantizer(const ColumnReader& col, ReadContext& ctx, bool normalize,
                      TrackedVector<float>& batch_buf, const Workers& workers);

  TrackedAllocator<> _alloc;
  AnnInfo _info;
  HnswBases& _bases;
  HnswGraphWriter _graph;
  TrackedVector<float> _vectors;
  HnswBases::Basis _rotation;
  TrackedVector<float> _norms;
  TrackedVector<float> _tails;
  TrackedVector<byte_type> _codes;
  TrackedUniquePtr<QuantizerWriter> _qw;
  TrackedVector<float> _centroid;
  uint32_t _d = 0;
  uint32_t _record_size = 0;
  uint64_t _rows = 0;
};

}  // namespace irs
