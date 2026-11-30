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
namespace {

void WriteGraphFrames(duckdb::BinarySerializer& graph,
                      const HnswGraphFrames& frames) {
  graph.WriteObject(kHnswGraphLevels, "levels",
                    [&](duckdb::BinarySerializer& object) {
                      compression::WriteFrames(object, frames.levels);
                    });
  graph.WriteObject(kHnswGraphBase, "base",
                    [&](duckdb::BinarySerializer& object) {
                      compression::WriteFrames(object, frames.base);
                    });
  graph.WriteObject(kHnswGraphUpper, "upper",
                    [&](duckdb::BinarySerializer& object) {
                      compression::WriteFrames(object, frames.upper);
                    });
}

}  // namespace

IndexWriter::IndexWriter(FileTracker& tracker) : _tracker{tracker} {}

IndexWriter::~IndexWriter() = default;

bool IndexWriter::BuildVectors(const SegmentColumns& columns,
                               const IndexFieldOptions* options,
                               std::span<const MergeSource> donors,
                               HnswBases* bases, const Workers& workers,
                               absl::FunctionRef<bool()> progress) {
  SDB_ASSERT(_vectors.empty());
  _workers = &workers;
  if (!options) {
    return true;
  }
  for (const auto* column : columns.Columns()) {
    for (const auto ann : options->AnnFields(column->Id())) {
      auto info = *options->GetColumnOptions(ann).ann_info;
      switch (info.kind) {
#ifndef IRESEARCH_NO_VECTOR
        case AnnKind::Ivf:
          _vectors.push_back(std::make_unique<IvfWriter>(std::move(info)));
          break;
        case AnnKind::Hnsw:
          _vectors.push_back(
            std::make_unique<HnswWriter>(std::move(info), bases));
          break;
#endif
        default:
          SDB_UNREACHABLE();
      }
      if (!progress()) {
        return false;
      }
      if (!_ctx) {
        _ctx.emplace(columns);
      }
      _vectors.back()->Compute(*column, *_ctx, donors, workers);
      if (const auto* clusters =
            _vectors.back()->ClusterReader(*_ctx, columns)) {
        _clusters.push_back(clusters);
      }
    }
  }
  return true;
}

void IndexWriter::EnsureOut() {
  if (!_out) {
    _out = format_utils::PrepareOutput(_tracker, kIdxFile);
  }
}

duckdb::WriteStream& IndexWriter::BlocksOut() {
  EnsureOut();
  return *_out;
}

void IndexWriter::AddIvf(field_id id, IvfCentroidMeta meta) {
  _footer.ivf.push_back(IvfCentroidEntry{.id = id, .meta = std::move(meta)});
}

void IndexWriter::AddHnsw(field_id id, HnswMeta meta) {
  _footer.hnsw.push_back(HnswEntry{.id = id, .meta = std::move(meta)});
}

void IndexWriter::SetTerms(term_dict::TermsMeta terms) noexcept {
  _footer.terms = std::move(terms);
}

bool IndexWriter::Empty() const noexcept {
  return _footer.ivf.empty() && _footer.hnsw.empty() &&
         _footer.terms.fields.empty();
}

IndexInputs IndexWriter::Commit(PostingsInputs postings, WrittenNorms norms) {
  for (const auto& vectors : _vectors) {
    vectors->Flush(*this, *_workers);
  }
  if (Empty() && !_out && norms.specs.empty()) {
    return {.postings = std::move(postings), .norms = std::move(norms.norms)};
  }

  EnsureOut();

  const auto& written = _footer;
  const auto footer_len =
    format_utils::WriteFooter(*_out, [&](duckdb::BinarySerializer& footer) {
      footer.WriteOptionalList(
        kIdxFieldIvf, "ivf", written.ivf.size(),
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
          const auto& e = written.ivf[i];
          list.WriteObject([&](duckdb::BinarySerializer& obj) {
            obj.WriteProperty<uint64_t>(0, "id", e.id);
            obj.WriteProperty<uint64_t>(1, "tree_offset", e.meta.tree_offset);
            obj.WriteProperty<uint64_t>(3, "stats_offset", e.meta.stats_offset);
            obj.WriteProperty<uint64_t>(5, "root_byte_size",
                                        e.meta.root_byte_size);
          });
        });
      footer.WriteOptionalList(
        kIdxFieldHnsw, "hnsw", written.hnsw.size(),
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
          const auto& e = written.hnsw[i];
          list.WriteObject([&](duckdb::BinarySerializer& obj) {
            obj.WriteProperty<uint64_t>(0, "id", e.id);
            obj.WriteProperty<uint64_t>(1, "offset", e.meta.offset);
            const auto& h = e.meta.header;
            obj.WriteProperty<uint32_t>(3, "d", h.d);
            obj.WriteProperty<uint8_t>(4, "metric",
                                       static_cast<uint8_t>(h.metric));
            obj.WriteProperty<uint8_t>(5, "quant",
                                       static_cast<uint8_t>(h.quant));
            obj.WriteProperty<uint32_t>(6, "ef_construction",
                                        h.ef_construction);
            obj.WriteProperty<uint32_t>(7, "record_size", h.record_size);
            obj.WriteProperty<uint64_t>(8, "rows", h.rows);
            obj.WriteProperty<bool>(9, "rotated", h.rotated);
            obj.WriteOptionalObject(
              kHnswMetaGraphCompression, "graph_compression",
              e.meta.graph_compression.Packed(),
              [&](duckdb::BinarySerializer& graph) {
                WriteGraphFrames(graph, e.meta.graph_compression);
              });
          });
        });
      footer.WriteOptionalObject(kIdxFieldTerms, "terms",
                                 !written.terms.fields.empty(),
                                 [&](duckdb::BinarySerializer& terms) {
                                   term_dict::WriteTerms(terms, written.terms);
                                 });
      footer.WriteOptionalList(
        kIdxFieldNorms, "norms", norms.specs.size(),
        [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
          list.WriteObject([&](duckdb::BinarySerializer& obj) {
            SerializeNormColumn(obj, norms.specs[i]);
          });
        });
    });
  auto file = format_utils::CloseOutput(*_out, _tracker, kIdxFile, footer_len);
  _out.reset();
  return {
    .file = std::move(file),
    .footer = std::move(_footer),
    .postings = std::move(postings),
    .norms = std::move(norms.norms),
  };
}

}  // namespace irs
