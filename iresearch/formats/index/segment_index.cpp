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

#include <cstring>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <span>
#include <string_view>
#include <tuple>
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
  return std::span<const byte_type>{head.index.AsBytesView()};
}

void CheckConsumed(const duckdb::InputFileReader& in,
                   const term_dict::FieldHead& head) {
  if (in.Available() != 0) {
    term_dict::Corrupted("dictionary index", head.id);
  }
}

#ifndef IRESEARCH_NO_VECTOR
void ReadGraphFrames(duckdb::BinaryDeserializer& graph,
                     std::string_view filename, HnswGraphFrames& frames,
                     ArenaAllocator& sizes) {
  graph.ReadObject(kHnswGraphLevels, "levels",
                   [&](duckdb::BinaryDeserializer& object) {
                     frames.levels = compression::ReadFrames(object, sizes);
                   });
  graph.ReadObject(kHnswGraphBase, "base",
                   [&](duckdb::BinaryDeserializer& object) {
                     frames.base = compression::ReadFrames(object, sizes);
                   });
  graph.ReadObject(kHnswGraphUpper, "upper",
                   [&](duckdb::BinaryDeserializer& object) {
                     frames.upper = compression::ReadFrames(object, sizes);
                   });
  if (!frames.Packed()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                    ERR_MSG("HNSW graph in ", filename, " has no levels"));
  }
}
#endif

IdxFooter ReadIdxFooter(const duckdb::InputFile& file,
                        std::string_view filename, FileSizes sizes,
                        uint64_t norms_size, TrackedAllocator<> alloc,
                        ArenaAllocator& regions) {
  IdxFooter footer{alloc};
  ArenaAppender<NormColumnSpec> norms{regions};
  format_utils::ReadFooter(
    file, filename, sizes, alloc,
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
                ReadGraphFrames(graph, filename, entry.meta.graph_compression,
                                footer.frame_sizes);
              });
          });
        });
#endif
      in.ReadOptionalObject(
        kIdxFieldTerms, "terms", [&](duckdb::BinaryDeserializer& terms) {
          footer.terms.emplace(term_dict::ReadTerms(terms, data_size, alloc));
        });
      in.ReadOptionalList(
        kIdxFieldNorms, "norms",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
            norms.push_back(DeserializeNormColumn(obj, norms_size, regions));
          });
        });
    });
  footer.norms = norms.Finish();
  return footer;
}

}  // namespace

SegmentIndex::SegmentIndex(TrackedAllocator<> alloc,
                           duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                           std::string_view root, std::string_view segment,
                           const SegmentFileSizes& sizes, HnswBases& hnsw)
  : _budget{alloc} {
  const auto open = [&](uint8_t kind) {
    return sizes[KindIndex(kind)].file == 0
             ? nullptr
             : fs.OpenInputFile(fs.JoinPath(root, FileName(segment, kind)),
                                duckdb::MappedFileAccess::RANDOM);
  };
  IndexInputs inputs{
    .file = open(kIdxFile),
    .footer = IdxFooter{Allocator()},
    .postings =
      {
        .doc = open(kDocFile),
        .pos = open(kPosFile),
        .pay = open(kPayFile),
      },
  };
  ArenaAllocator regions{_budget};
  if (inputs.file) {
    inputs.footer = ReadIdxFooter(
      *inputs.file, FileName(segment, kIdxFile), sizes[KindIndex(kIdxFile)],
      sizes[KindIndex(kNrmFile)].file, Allocator(), regions);
    inputs.norms = {.file = open(kNrmFile), .specs = inputs.footer.norms};
  }
  Adopt(std::move(inputs), hnsw);
}

SegmentIndex::SegmentIndex(TrackedAllocator<> alloc,
                           duckdb::DatabaseInstance& db, IndexInputs inputs,
                           HnswBases& hnsw)
  : _budget{alloc} {
  Adopt(std::move(inputs), hnsw);
}

SegmentIndex::SegmentIndex(TrackedAllocator<> alloc) : _budget{alloc} {}

SegmentIndex::~SegmentIndex() = default;

void SegmentIndex::Adopt(IndexInputs inputs, HnswBases& hnsw) {
  _file = std::move(inputs.file);
  OpenNorms(std::move(inputs.norms));
  auto& footer = inputs.footer;
#ifndef IRESEARCH_NO_VECTOR
  auto& entries = footer.hnsw;
  _frame_sizes.Adopt(std::move(footer.frame_sizes));
  const auto alloc = Allocator();
  _hnsw = containers::Fixed<HnswIndex>{
    _arena, entries.size(), std::piecewise_construct, [&](size_t i) {
      return std::forward_as_tuple(std::move(entries[i].meta), entries[i].id,
                                   hnsw, *_file, alloc);
    }};
  _hnsw_by_field.reserve(_hnsw.size());
  for (size_t i = 0; i != _hnsw.size(); ++i) {
    _hnsw_by_field.try_emplace(entries[i].id, &_hnsw[i]);
  }
#else
  SDB_ASSERT(footer.hnsw.empty());
#endif
  const auto* terms = footer.terms ? &*footer.terms : nullptr;
  const auto heads = terms
                       ? std::span<const term_dict::FieldHead>{terms->fields}
                       : std::span<const term_dict::FieldHead>{};
  _store.Open(_file.get());
  if (!_store.Opened()) {
    SDB_ENSURE(heads.empty(), "term dictionary: fields but no `.idx` stream");
    return;
  }
  if (!heads.empty()) {
    _store.Bind(*terms);
  }
  OpenPostings(std::move(inputs.postings));
  _by_id.reserve(heads.size());
  _dicts.reserve(heads.size());
  uint32_t ordinal = 0;
  for (const auto& head : heads) {
    if (head.ivf) {
#ifndef IRESEARCH_NO_VECTOR
      duckdb::InputFileReader body{*_file};
      body.Seek(head.ivf->tree);
      auto tree =
        CentroidsTree::Deserialize(body, head.ivf->root_size, Allocator());
      tree.SetQuantStatsOffset(head.ivf->stats);
      _centroids.try_emplace(head.id, std::move(tree));
#else
      SDB_ASSERT(false);
#endif
    }
    if (head.term_count == 1) {
      AddDict(head.id, MakeArenaUnique<term_dict::SingleTermReader>(
                         _arena, *this, head));
      continue;
    }
    const uint32_t own = ordinal++;
    std::span<const term_dict::TermReaderImpl*> levels;
    if (!head.levels.empty()) {
      levels =
        _arena.Span<const term_dict::TermReaderImpl*>(head.levels.size());
    }
    for (size_t i = 0; i != levels.size(); ++i) {
      const auto& level = head.levels[i];
      const term_dict::OrdinalPrefix prefix{ordinal++, terms->ordinal_bytes};
      duckdb::InputFileReader in{IndexBytes(level)};
      auto reader = MakeArenaUnique<term_dict::TermReaderImpl>(
        _arena, *this, level, prefix.View(), in);
      CheckConsumed(in, level);
      levels[i] = reader.get();
      _readers.push_back(std::move(reader));
    }
    const term_dict::OrdinalPrefix prefix{own, terms->ordinal_bytes};
    duckdb::InputFileReader in{IndexBytes(head)};
    AddDict(head.id, MakeArenaUnique<term_dict::TermReaderImpl>(
                       _arena, *this, head, prefix.View(), in, levels));
    CheckConsumed(in, head);
  }
}

void SegmentIndex::AddDict(field_id field,
                           ArenaUniquePtr<const TermReader> dict) {
  const auto* raw = dict.get();
  _readers.push_back(std::move(dict));
  _dicts.push_back(raw);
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
  const auto it = _hnsw_by_field.find(field);
  return it == _hnsw_by_field.end() ? nullptr : it->second;
#endif
}

const CentroidsTree* SegmentIndex::Centroids(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _centroids.find(field);
  return it == _centroids.end() ? nullptr : &it->second;
#endif
}

void SegmentIndex::AddPiece(FieldMeta meta, uint32_t width,
                            TrackedScratchVector<byte_type>&& terms,
                            TrackedVector<PieceTermReader::Entry>&& entries,
                            uint64_t docs, uint64_t total_freq) {
  if (entries.empty()) {
    return;
  }
  auto reader = MakeArenaUnique<PieceTermReader>(
    _arena, *this, std::move(meta), width, std::move(terms), std::move(entries),
    docs, total_freq);
  _piece_bytes += reader->Bytes();
  const auto id = reader->meta().id;
  AddDict(id, std::move(reader));
}

size_t SegmentIndex::ReaderBytes() const noexcept {
  return _dicts.capacity() * sizeof(const TermReader*) +
         _arena.AllocationSize() + _piece_bytes;
}

}  // namespace irs
