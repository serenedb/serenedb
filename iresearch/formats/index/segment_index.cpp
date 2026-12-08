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

#include <absl/strings/str_cat.h>

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <span>
#include <string_view>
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

std::span<const byte_type> IndexBytes(const term_dict::FieldHead& head) {
  return std::span{ViewCast<byte_type>(std::string_view{head.index})};
}

void CheckConsumed(const duckdb::InputFileReader& in,
                   const term_dict::FieldHead& head) {
  if (in.Available() != 0) {
    term_dict::Corrupted("dictionary index", head.id);
  }
}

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

IdxFooter ReadIdxFooter(const duckdb::InputFile& file,
                        std::string_view filename, FileSizes sizes,
                        uint64_t norms_size) {
  IdxFooter footer;
  format_utils::ReadFooter(
    file, filename, sizes,
    [&](duckdb::BinaryDeserializer& in, uint64_t data_size) {
#ifndef IRESEARCH_NO_VECTOR
      in.ReadOptionalList(
        kIdxFieldHnsw, "hnsw",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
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
      in.ReadOptionalObject(
        kIdxFieldTerms, "terms", [&](duckdb::BinaryDeserializer& terms) {
          footer.terms = term_dict::ReadTerms(terms, data_size);
        });
      in.ReadOptionalList(
        kIdxFieldNorms, "norms",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
            footer.norms.push_back(DeserializeNormColumn(obj, norms_size));
          });
        });
    });
  return footer;
}

}  // namespace

SegmentIndex::SegmentIndex(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                           std::string_view root, std::string_view segment,
                           const SegmentFileSizes& sizes, HnswBases& hnsw) {
  const auto open = [&](uint8_t kind) {
    return sizes[KindIndex(kind)].file == 0
             ? nullptr
             : fs.OpenInputFile(fs.JoinPath(root, FileName(segment, kind)),
                                duckdb::MappedFileAccess::RANDOM);
  };
  IndexInputs inputs{
    .file = open(kIdxFile),
    .postings =
      {
        .doc = open(kDocFile),
        .pos = open(kPosFile),
        .pay = open(kPayFile),
      },
  };
  if (inputs.file) {
    inputs.footer = ReadIdxFooter(*inputs.file, FileName(segment, kIdxFile),
                                  sizes[KindIndex(kIdxFile)],
                                  sizes[KindIndex(kNrmFile)].file);
    inputs.norms = SegmentNorms{open(kNrmFile), inputs.footer.norms};
  }
  Adopt(db, std::move(inputs), hnsw);
}

SegmentIndex::SegmentIndex(duckdb::DatabaseInstance& db, IndexInputs inputs,
                           HnswBases& hnsw) {
  Adopt(db, std::move(inputs), hnsw);
}

SegmentIndex::SegmentIndex() = default;

SegmentIndex::~SegmentIndex() = default;

void SegmentIndex::Adopt(duckdb::DatabaseInstance& db, IndexInputs inputs,
                         HnswBases& hnsw) {
  _file = std::move(inputs.file);
  OpenNorms(std::move(inputs.norms));
  auto& footer = inputs.footer;
#ifndef IRESEARCH_NO_VECTOR
  for (auto& [id, meta] : footer.hnsw) {
    _hnsw.emplace(
      id, std::make_unique<HnswIndex>(std::move(meta), id, hnsw, *_file));
    _ann.try_emplace(id);
  }
#else
  SDB_ASSERT(footer.hnsw.empty());
#endif
  const auto& terms = footer.terms;
  _store.Open(_file.get(), duckdb::BufferManager::GetBufferManager(db));
  if (!_store.Opened()) {
    SDB_ENSURE(terms.fields.empty(),
               "term dictionary: fields but no `.idx` stream");
    return;
  }
  const auto& heads = terms.fields;
  if (!heads.empty()) {
    _store.Bind(terms);
  }
  OpenPostings(std::move(inputs.postings));
  _by_id.reserve(heads.size());
  _dicts.reserve(heads.size());
  size_t keyed = 0;
  for (const auto& head : heads) {
    keyed += head.term_count == 1 ? 0 : 1 + head.levels.size();
  }
  _keyed.reserve(keyed);
  bstring prefix;
  uint32_t ordinal = 0;
  for (const auto& head : heads) {
    if (head.ivf) {
#ifndef IRESEARCH_NO_VECTOR
      duckdb::InputFileReader body{*_file};
      body.Seek(head.ivf->tree);
      auto tree = CentroidsTree::Deserialize(body, head.ivf->root_size);
      tree.SetQuantStatsOffset(head.ivf->stats);
      _centroids.emplace(head.id,
                         std::make_unique<CentroidsTree>(std::move(tree)));
      _ann.try_emplace(head.id);
#else
      SDB_ASSERT(false);
#endif
    }
    if (head.term_count == 1) {
      AddDict(head.id, _singles.emplace_back(*this, head));
      continue;
    }
    const uint32_t own = ordinal++;
    const auto first = _keyed.size();
    for (const auto& level : head.levels) {
      prefix.clear();
      term_dict::AppendOrdinal(prefix, ordinal++, terms.ordinal_bytes);
      duckdb::InputFileReader in{IndexBytes(level)};
      _keyed.emplace_back(*this, level, prefix, in);
      CheckConsumed(in, level);
    }
    const std::span<const term_dict::TermReaderImpl> levels{
      _keyed.data() + first, head.levels.size()};
    prefix.clear();
    term_dict::AppendOrdinal(prefix, own, terms.ordinal_bytes);
    duckdb::InputFileReader in{IndexBytes(head)};
    AddDict(head.id, _keyed.emplace_back(*this, head, prefix, in, levels));
    CheckConsumed(in, head);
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

const SegmentIndex::AnnCache* SegmentIndex::Cache(
  [[maybe_unused]] field_id ann) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _ann.find(ann);
  return it == _ann.end() ? nullptr : &it->second;
#endif
}

const AnnEntries* SegmentIndex::Entries(field_id ann, const ColumnReader& list,
                                        const SegmentColumns& columns) const {
  const auto* cache = Cache(ann);
  if (!cache || list.Type().id() != duckdb::LogicalTypeId::LIST) {
    return nullptr;
  }
  return cache->entries
    .Get([&] {
      ReadContext ctx{columns};
      return std::make_unique<const AnnEntries>(list, ctx);
    })
    .get();
}

std::shared_ptr<const QuantizerStats> SegmentIndex::QuantStats(
  field_id ann, VectorQuantization quant, VectorMetric metric) const {
  const auto* cache = Cache(ann);
  const auto* tree = Centroids(ann);
  if (!cache || !tree) {
    return nullptr;
  }
  {
    absl::ReaderMutexLock lock{&cache->stats_mutex};
    if (cache->stats && cache->stats_quant == quant &&
        cache->stats_metric == metric) {
      return cache->stats;
    }
  }
  duckdb::InputFileReader in{*_file};
  in.Seek(tree->QuantStatsOffset());
  auto stats =
    ReadQuantizerStats(in, quant, static_cast<uint32_t>(tree->Dim()), metric);
  absl::MutexLock lock{&cache->stats_mutex};
  cache->stats = stats;
  cache->stats_quant = quant;
  cache->stats_metric = metric;
  return stats;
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
