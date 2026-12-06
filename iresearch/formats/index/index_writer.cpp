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

#include "iresearch/formats/index/index_writer.hpp"

#include <absl/algorithm/container.h>

#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/write_stream.hpp>
#include <duckdb/common/types.hpp>
#include <utility>
#include <vector>

#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#ifndef IRESEARCH_NO_VECTOR
#include "iresearch/formats/hnsw/hnsw_writer.hpp"
#include "iresearch/formats/ivf/ivf_writer.hpp"
#endif

namespace irs {

IndexWriter::IndexWriter(FileTracker& tracker) : _tracker{tracker} {
  _out.Prepare(tracker);
}

IndexWriter::~IndexWriter() = default;

bool IndexWriter::BuildVectors(const SegmentColumns& columns,
                               const IndexFieldOptions* options,
                               std::span<const MergeSource> donors,
                               HnswBases& bases, const Workers& workers,
                               absl::FunctionRef<bool()> progress) {
  _workers = &workers;
  if (!options) {
    return true;
  }
  for (const auto* column : columns.Columns()) {
    for ([[maybe_unused]] const auto ann : options->AnnFields(column->Id())) {
#ifdef IRESEARCH_NO_VECTOR
      SDB_UNREACHABLE();
#else
      if (!progress()) {
        return false;
      }
      if (!_ctx) {
        _ctx.emplace(columns);
      }
      auto info = *options->GetColumnOptions(ann).ann_info;
      if (info.kind == AnnKind::Hnsw) {
        auto& hnsw = *_hnsw.emplace_back(
          std::make_unique<HnswWriter>(std::move(info), bases));
        hnsw.Compute(*column, *_ctx, donors, workers);
        continue;
      }
      SDB_ASSERT(info.kind == AnnKind::Ivf);
      auto& ivf =
        *_ivf.emplace_back(std::make_unique<IvfWriter>(std::move(info)));
      ivf.Compute(*column, *_ctx);
      if (const auto* clusters = ivf.ClusterReader(*_ctx, columns)) {
        _clusters.push_back(clusters);
      }
#endif
    }
  }
  return true;
}

duckdb::WriteStream& IndexWriter::BlocksOut() { return _out.Get(); }

#ifndef IRESEARCH_NO_VECTOR
void IndexWriter::AddIvf(field_id id, CentroidsTree tree) {
  _meta.ivf.push_back({.id = id, .tree = std::move(tree)});
}

void IndexWriter::AddHnsw(field_id id, HnswMeta meta) {
  _meta.hnsw.push_back(HnswEntry{.id = id, .meta = std::move(meta)});
}
#endif

void IndexWriter::SetTerms(term_dict::TermsMeta terms) {
  _meta.terms = std::move(terms);
}

bool IndexWriter::Empty() const noexcept {
  return _meta.hnsw.empty() && _meta.ivf.empty() && _meta.terms.fields.empty();
}

IndexInputs IndexWriter::Commit(PostingsInputs postings, WrittenNorms norms) {
#ifndef IRESEARCH_NO_VECTOR
  for (const auto& ivf : _ivf) {
    ivf->Flush(*this);
  }
  for (const auto& hnsw : _hnsw) {
    hnsw->Flush(*this, *_workers);
  }
#endif
  if (Empty() && !_out.Opened() && norms.specs.empty()) {
    return {.postings = std::move(postings), .norms = std::move(norms.norms)};
  }

  _meta.norms = std::move(norms.specs);
  _tracker.Meta().index = format_utils::Serialized(
    [&](duckdb::BinarySerializer& out) { WriteSegmentIndex(out, _meta); });
  auto file = _out.Opened() ? _out.Close() : nullptr;
  return {
    .file = std::move(file),
    .meta = std::move(_meta),
    .postings = std::move(postings),
    .norms = std::move(norms.norms),
  };
}

}  // namespace irs
