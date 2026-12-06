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
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/hnsw/bases.hpp"
#include "iresearch/formats/index_meta.hpp"
#include "iresearch/formats/norm/segment_writer.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/formats/term_dict/meta.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/meta.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace irs {

class HnswWriter;
class IvfWriter;

class IndexWriter final {
 public:
  explicit IndexWriter(FileTracker& tracker);
  ~IndexWriter();

  IndexWriter(const IndexWriter&) = delete;
  IndexWriter& operator=(const IndexWriter&) = delete;

  duckdb::WriteStream& BlocksOut() { return _out.Get(); }

#ifndef IRESEARCH_NO_VECTOR
  void AddIvf(field_id id, const IvfMeta& meta);

  void AddHnsw(field_id id, HnswMeta&& meta);
#endif

  void SetTerms(term_dict::TermsMeta&& terms) {
    _meta.terms = std::move(terms);
  }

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

  format_utils::LazyOutput _out{kIdxFile};
  SegmentMeta _meta;
  std::optional<ReadContext> _ctx;
#ifndef IRESEARCH_NO_VECTOR
  std::vector<std::unique_ptr<IvfWriter>> _ivf;
  std::vector<std::unique_ptr<HnswWriter>> _hnsw;
#endif
  std::vector<const BasicTermReader*> _clusters;
  const Workers* _workers = nullptr;
};

}  // namespace irs
