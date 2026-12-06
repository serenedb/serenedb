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

#include "iresearch/formats/index/index_meta.hpp"

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/write_stream.hpp>

#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

#ifndef IRESEARCH_NO_VECTOR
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

void ReadGraphFrames(duckdb::BinaryDeserializer& graph,
                     HnswGraphFrames& frames) {
  graph.ReadObject(kHnswGraphLevels, "levels",
                   [&](duckdb::BinaryDeserializer& object) {
                     frames.levels = compression::ReadFrames(object);
                   });
  graph.ReadObject(kHnswGraphBase, "base",
                   [&](duckdb::BinaryDeserializer& object) {
                     frames.base = compression::ReadFrames(object);
                   });
  graph.ReadObject(kHnswGraphUpper, "upper",
                   [&](duckdb::BinaryDeserializer& object) {
                     frames.upper = compression::ReadFrames(object);
                   });
  if (!frames.Packed()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                    ERR_MSG("HNSW graph of a segment has no levels"));
  }
}
#endif

}  // namespace

void WriteIndexMeta(duckdb::BinarySerializer& out, const IndexMeta& meta) {
#ifndef IRESEARCH_NO_VECTOR
  out.WriteOptionalList(
    kSegHnsw, "hnsw", meta.hnsw.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      const auto& e = meta.hnsw[i];
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        obj.WriteProperty<uint64_t>(0, "id", e.id);
        obj.WriteProperty<uint64_t>(1, "offset", e.meta.offset);
        const auto& h = e.meta.header;
        obj.WriteProperty<uint32_t>(3, "d", h.d);
        obj.WriteProperty<uint8_t>(4, "metric", static_cast<uint8_t>(h.metric));
        obj.WriteProperty<uint8_t>(5, "quant", static_cast<uint8_t>(h.quant));
        obj.WriteProperty<uint32_t>(6, "ef_construction", h.ef_construction);
        obj.WriteProperty<uint32_t>(7, "record_size", h.record_size);
        obj.WriteProperty<uint64_t>(8, "rows", h.rows);
        obj.WriteProperty<bool>(9, "rotated", h.rotated);
        obj.WriteOptionalObject(kHnswMetaGraphCompression, "graph_compression",
                                e.meta.graph_compression.Packed(),
                                [&](duckdb::BinarySerializer& graph) {
                                  WriteGraphFrames(graph,
                                                   e.meta.graph_compression);
                                });
      });
    });
#endif
  out.WriteOptionalObject(kSegTerms, "terms", !meta.terms.fields.empty(),
                          [&](duckdb::BinarySerializer& terms) {
                            term_dict::WriteTerms(terms, meta.terms);
                          });
  out.WriteOptionalList(
    kSegNorms, "norms", meta.norms.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        SerializeNormColumn(obj, meta.norms[i]);
      });
    });
#ifndef IRESEARCH_NO_VECTOR
  out.WriteOptionalList(
    kSegIvf, "ivf", meta.ivf.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      const auto& e = meta.ivf[i];
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        obj.WriteProperty<uint64_t>(0, "id", e.id);
        obj.WriteProperty<uint64_t>(1, "offset", e.tree.NextLevelOffset());
        obj.WriteProperty<uint64_t>(2, "stats", e.tree.QuantStatsOffset());
        format_utils::WriteEncoded(
          obj, 3, "root",
          [&](duckdb::WriteStream& root) { e.tree.SerializeRoot(root); });
      });
    });
#endif
}

IndexMeta ReadIndexMeta(duckdb::BinaryDeserializer& in,
                        duckdb::InputFileReader& stream,
                        const SegmentFileSizes& sizes) {
  IndexMeta meta;
#ifndef IRESEARCH_NO_VECTOR
  in.ReadOptionalList(
    kSegHnsw, "hnsw",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list
        .ReadObject(
          [&](duckdb::BinaryDeserializer& obj) {
            auto& entry = meta.hnsw.emplace_back(HnswEntry{
          .id = obj.ReadProperty<uint64_t>(0, "id"),
          .meta =
            {
              .offset = obj.ReadProperty<uint64_t>(1, "offset"),
              .header =
                {
                  .d = obj.ReadProperty<uint32_t>(3, "d"),
                  .metric = static_cast<VectorMetric>(
                    obj.ReadProperty<uint8_t>(4, "metric")),
                  .quant = static_cast<VectorQuantization>(
                    obj.ReadProperty<uint8_t>(5, "quant")),
                  .ef_construction =
                    obj.ReadProperty<uint32_t>(6, "ef_construction"),
                  .record_size = obj.ReadProperty<uint32_t>(7, "record_size"),
                  .rows = obj.ReadProperty<uint64_t>(8, "rows"),
                  .rotated = obj.ReadProperty<bool>(9, "rotated"),
                },
            },
        });
            obj.ReadOptionalObject(
              kHnswMetaGraphCompression, "graph_compression",
              [&](duckdb::BinaryDeserializer& graph) {
                ReadGraphFrames(graph, entry.meta.graph_compression);
              });
          });
    });
#endif
  in.ReadOptionalObject(
    kSegTerms, "terms", [&](duckdb::BinaryDeserializer& terms) {
      meta.terms =
        term_dict::ReadTerms(terms, stream, sizes[KindIndex(kIdxFile)]);
    });
  in.ReadOptionalList(
    kSegNorms, "norms",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        meta.norms.push_back(
          DeserializeNormColumn(obj, sizes[KindIndex(kNrmFile)]));
      });
    });
#ifndef IRESEARCH_NO_VECTOR
  in.ReadOptionalList(
    kSegIvf, "ivf", [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        const auto id = obj.ReadProperty<uint64_t>(0, "id");
        const auto offset = obj.ReadProperty<uint64_t>(1, "offset");
        const auto stats = obj.ReadProperty<uint64_t>(2, "stats");
        auto tree = CentroidsTree::Deserialize(
          format_utils::ReadBytes(obj, stream, 3, "root"), offset);
        tree.SetQuantStatsOffset(stats);
        meta.ivf.push_back({.id = id, .tree = std::move(tree)});
      });
    });
#endif
  return meta;
}

}  // namespace irs
