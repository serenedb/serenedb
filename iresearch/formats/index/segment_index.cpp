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

#include "iresearch/formats/index/segment_index.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <ranges>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#ifndef IRESEARCH_NO_VECTOR
#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#endif

namespace irs {
namespace {

#ifndef IRESEARCH_NO_VECTOR
void ReadGraphFrames(duckdb::BinaryDeserializer& graph,
                     std::string_view filename, HnswGraphFrames& frames) {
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
                    ERR_MSG("HNSW graph in ", filename, " has no levels"));
  }
}
#endif

}  // namespace

IdxFooter ReadIdxMeta(duckdb::BinaryDeserializer& in, std::string_view filename,
                      uint64_t norms_size) {
  IdxFooter footer;
#ifndef IRESEARCH_NO_VECTOR
  in.ReadOptionalList(
    kIdxFieldHnsw, "hnsw",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list
        .ReadObject(
          [&](duckdb::BinaryDeserializer& obj) {
            auto& entry = footer.hnsw.emplace_back(HnswEntry{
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
                      .record_size =
                        obj.ReadProperty<uint32_t>(7, "record_size"),
                      .rows = obj.ReadProperty<uint64_t>(8, "rows"),
                      .rotated = obj.ReadProperty<bool>(9, "rotated"),
                    },
                },
            });
            obj.ReadOptionalObject(
              kHnswMetaGraphCompression, "graph_compression",
              [&](duckdb::BinaryDeserializer& graph) {
                ReadGraphFrames(graph, filename, entry.meta.graph_compression);
              });
          });
    });
#endif
  in.ReadOptionalObject(kIdxFieldTerms, "terms",
                        [&](duckdb::BinaryDeserializer& terms) {
                          footer.terms = term_dict::ReadTerms(terms);
                        });
  in.ReadOptionalList(
    kIdxFieldNorms, "norms",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        footer.norms.push_back(DeserializeNormColumn(obj, norms_size));
      });
    });
  return footer;
}

SegmentIndex::SegmentIndex(duckdb::DatabaseInstance& db, IndexInputs inputs,
                           HnswBases& hnsw) {
  Adopt(db, std::move(inputs), hnsw);
}

SegmentIndex::SegmentIndex() = default;

SegmentIndex::~SegmentIndex() = default;

void SegmentIndex::Adopt(duckdb::DatabaseInstance& db, IndexInputs inputs,
                         HnswBases& hnsw) {
  _terms = std::move(inputs.terms);
  _vectors = std::move(inputs.vectors);
  OpenNorms(std::move(inputs.norms));
  auto& footer = inputs.footer;
#ifndef IRESEARCH_NO_VECTOR
  for (auto& [id, meta] : footer.hnsw) {
    SDB_ENSURE(_vectors, "HNSW of field ", id, " but no vector stream");
    _hnsw.emplace(
      id, std::make_unique<HnswIndex>(std::move(meta), id, hnsw, *_vectors));
  }
#else
  SDB_ASSERT(footer.hnsw.empty());
#endif
  OpenPostings(std::move(inputs.postings));
  auto& terms = footer.terms;
  SDB_ASSERT(inputs.bases.size() == terms.groups.size());
  auto& buffers = duckdb::BufferManager::GetBufferManager(db);
  size_t keyed = 0;
  for (const auto& head : terms.fields) {
    keyed += head.term_count == 1 ? 0 : 1 + head.levels.size();
  }
  _keyed.reserve(keyed);
  _by_id.reserve(terms.fields.size());
  _dicts.reserve(terms.fields.size());
  bstring prefix;
  for (size_t g = 0; g != terms.groups.size(); ++g) {
    const auto& meta = terms.groups[g];
    const auto& bases = inputs.bases[g];
    auto& group = _groups.emplace_back();
    group.postings = bases.postings;
    const auto heads = term_dict::HeadsOf(terms.fields, meta.id);
    std::optional<duckdb::InputFileReader> in;
    if (meta.blocks != 0) {
      SDB_ENSURE(_terms, "term dictionary of field ", meta.id,
                 " but no terms stream");
      group.store.Open(_terms.get(), buffers);
      group.store.Bind(meta, bases.terms);
      in.emplace(*_terms);
      in->Seek(bases.terms + meta.separators.offset);
      term_dict::ReadArray(*in, group.separators.offsets);
      term_dict::ReadArray(*in, group.separators.arena);
      group.store.Account(term_dict::SeparatorBytes(group.separators));
    }
    uint32_t ordinal = 0;
    for (const auto& head : heads) {
      if (head.ivf) {
#ifndef IRESEARCH_NO_VECTOR
        SDB_ENSURE(_vectors, "IVF of field ", head.id, " but no vector stream");
        duckdb::InputFileReader body{*_vectors};
        body.Seek(head.ivf->tree);
        auto tree = CentroidsTree::Deserialize(body, head.ivf->root_size);
        tree.SetQuantStatsOffset(head.ivf->stats);
        _centroids.emplace(head.id,
                           std::make_unique<CentroidsTree>(std::move(tree)));
#else
        SDB_ASSERT(false);
#endif
      }
      if (head.term_count == 1) {
        AddDict(head.id, _singles.emplace_back(*this, group.postings, head));
        continue;
      }
      if (!in) {
        term_dict::Corrupted("dictionary without blocks", head.id);
      }
      const uint32_t own = ordinal++;
      const auto first = _keyed.size();
      for (const auto& level : head.levels) {
        prefix.clear();
        term_dict::AppendOrdinal(prefix, ordinal++, meta.ordinal_bytes);
        in->Seek(bases.terms + level.index.offset);
        _keyed.emplace_back(*this, group.store, group.postings, level, prefix,
                            group.separators, *in);
      }
      const std::span<const term_dict::TermReaderImpl> levels{
        _keyed.data() + first, head.levels.size()};
      prefix.clear();
      term_dict::AppendOrdinal(prefix, own, meta.ordinal_bytes);
      in->Seek(bases.terms + head.index.offset);
      AddDict(head.id,
              _keyed.emplace_back(*this, group.store, group.postings, head,
                                  prefix, group.separators, *in, levels));
    }
    if (meta.blocks != 0) {
      group.store.Finish();
    }
  }
}

void SegmentIndex::AddDict(field_id field, const TermReader& dict) {
  _dicts.push_back(&dict);
  ++_by_id
      .try_emplace(
        field, FieldDicts{.first = static_cast<uint32_t>(_dicts.size() - 1)})
      .first->second.count;
  if (_ids.empty() || _ids.back() != field) {
    _ids.push_back(field);
  }
}

std::span<const TermReader* const> SegmentIndex::Fields(field_id field) const {
  const auto it = _by_id.find(field);
  if (it == _by_id.end()) {
    return {};
  }
  return std::span{_dicts}.subspan(it->second.first, it->second.count);
}

const HnswIndex* SegmentIndex::Hnsw(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _hnsw.find(field);
  return it == _hnsw.end() ? nullptr : it->second.get();
#endif
}

const CentroidsTree* SegmentIndex::Centroids(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _centroids.find(field);
  return it == _centroids.end() ? nullptr : it->second.get();
#endif
}

PieceTermReader& SegmentIndex::AddPiece(FieldMeta meta, uint32_t width) {
  return _pieces.emplace_back(*this, std::move(meta), width);
}

void SegmentIndex::SealPiece(PieceTermReader& reader, uint64_t docs,
                             uint64_t total_freq) {
  SDB_ASSERT(&reader == &_pieces.back());
  if (reader.size() == 0) {
    _pieces.pop_back();
    return;
  }
  reader.Seal(docs, total_freq);
  AddDict(reader.meta().id, reader);
}

size_t SegmentIndex::PieceBytes() const noexcept {
  size_t bytes = _dicts.capacity() * sizeof(const TermReader*);
  for (const auto& reader : _pieces) {
    bytes += sizeof(PieceTermReader) + reader.Bytes();
  }
  return bytes;
}

}  // namespace irs
