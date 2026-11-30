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

#include <span>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/parallel_for.hpp"

namespace irs {

struct BasicTermReader;
class SegmentColumns;
class ColumnReader;
class IndexWriter;
struct MergeSource;

class AnnWriter {
 public:
  virtual ~AnnWriter() = default;

  virtual AnnKind Kind() const noexcept = 0;

  virtual bool Empty() const noexcept = 0;

  virtual void Compute(const ColumnReader& col, ReadContext& ctx,
                       std::span<const MergeSource> donors,
                       const Workers& workers) = 0;

  virtual void Flush(IndexWriter& index, const Workers& workers) = 0;

  virtual const BasicTermReader* ClusterReader(ReadContext&,
                                               const SegmentColumns&) {
    return nullptr;
  }
};

}  // namespace irs
