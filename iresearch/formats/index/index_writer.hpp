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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/serializer/buffered_file_writer.hpp>
#include <iresearch/common/serializer/write_stream.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/hnsw/hnsw_bases.hpp"
#include "iresearch/formats/index/index_meta.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment_meta.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/containers/stable_vector.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/utils/tracked.hpp"

#ifndef IRESEARCH_NO_VECTOR
#include "iresearch/formats/hnsw/hnsw_writer.hpp"
#include "iresearch/formats/ivf/ivf_writer.hpp"
#endif

namespace irs {

class IndexWriter final {
 public:
  explicit IndexWriter(FileTracker& tracker, TrackedAllocator<> alloc);
  ~IndexWriter();

  IndexWriter(const IndexWriter&) = delete;
  IndexWriter& operator=(const IndexWriter&) = delete;

  duckdb::WriteStream& BlocksOut();

#ifndef IRESEARCH_NO_VECTOR
  void AddIvf(field_id id, const IvfMeta& meta);

  void AddHnsw(field_id id, HnswMeta&& meta);
#endif

  ArenaAllocator& FrameSizes() noexcept { return _meta.arena; }

  void SetTerms(term_dict::TermsMeta&& terms);

  bool BuildVectors(const SegmentReader& columns,
                    const IndexFieldOptions* options,
                    std::span<const MergeSource> donors, HnswBases& bases,
                    const Workers& workers, absl::FunctionRef<bool()> progress);

  std::span<const BasicTermReader* const> Clusters() const noexcept {
    return _clusters;
  }

  IndexInputs Commit(PostingsInputs postings, WrittenNorms norms);

 private:
  bool Empty() const noexcept;

  TrackedAllocator<> _alloc;
  format_utils::LazyOutput _out{kIdxFile, _alloc};
  SegmentMeta _meta{_alloc};
#ifndef IRESEARCH_NO_VECTOR
  containers::StableVector<IvfWriter> _ivf{_alloc};
  containers::StableVector<HnswWriter> _hnsw{_alloc};
#endif
  std::optional<ReadContext> _ctx;
  TrackedVector<const BasicTermReader*> _clusters{_alloc};
  const Workers* _workers = nullptr;
};

}  // namespace irs
