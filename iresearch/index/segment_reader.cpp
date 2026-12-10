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

#include "iresearch/index/segment_reader.hpp"

#include <atomic>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#ifndef IRESEARCH_NO_VECTOR
#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#endif

namespace irs {
namespace {

constinit std::atomic<uint64_t> gNextCacheId{1};

}  // namespace

SegmentReader::SegmentReader(TrackedAllocator<> alloc,
                             duckdb::DatabaseInstance& db,
                             duckdb::FileSystem& fs, std::string_view root,
                             const SegmentFiles& files, SegmentMeta&& meta,
                             HnswBases& hnsw)
  : SegmentReader{alloc, db,
                  format_utils::OpenInput(
                    fs, root, FileName(FileName(files.Id(kColFile)), kColFile),
                    files.Size(kColFile), duckdb::MappedFileAccess::RANDOM),
                  std::move(meta)} {
  const auto open = [&](uint8_t kind) {
    return format_utils::OpenInput(
      fs, root, FileName(FileName(files.Id(kind)), kind), files.Size(kind),
      duckdb::MappedFileAccess::RANDOM);
  };
  Adopt(open(kIdxFile), _meta,
        PostingsInputs{
          .doc = open(kDocFile),
          .pos = open(kPosFile),
          .pay = open(kPayFile),
        },
        WrittenNorms{.file = open(kNrmFile), .specs = _meta.norms}, hnsw,
        FileName(files.id));
}

SegmentReader::SegmentReader(TrackedAllocator<> alloc,
                             duckdb::DatabaseInstance& db,
                             duckdb::shared_ptr<duckdb::InputFile>&& file,
                             SegmentMeta&& meta)
  : _budget{alloc},
    _db{&db},
    _file{std::move(file)},
    _ctx{db, _file.get(), Account()},
    _meta{std::move(meta)} {
  MakeReaders();
}

SegmentReader::SegmentReader(TrackedAllocator<> alloc,
                             duckdb::DatabaseInstance& db, Build build)
  : _budget{alloc}, _db{&db}, _ctx{db, nullptr, Account()}, _meta{alloc} {
  AddColumns(build(_arena));
}

SegmentReader::~SegmentReader() = default;

void SegmentReader::MakeReaders() {
  const std::span<const ColumnMeta> metas = _meta.columns;
  if (metas.empty()) {
    return;
  }
  const auto cache_id = gNextCacheId.fetch_add(1, std::memory_order_relaxed);
  AddColumns(Readers{_arena, metas.size(), [&](auto& reader, size_t i) {
                       reader = ColumnReader::Make(metas[i], cache_id, _arena);
                     }});
}

void SegmentReader::AddColumns(Readers readers) {
  _column_readers = std::move(readers);
  const std::span<const ColumnReader*> columns =
    _arena.Span<const ColumnReader*>(_column_readers.size());
  _by_id.reserve(columns.size());
  for (size_t i = 0; i != columns.size(); ++i) {
    const auto* column = _column_readers[i].get();
    columns[i] = column;
    const bool ok = _by_id.try_emplace(column->Id(), column).second;
    SDB_ENSURE(ok, "columns: duplicate column field_id ", column->Id());
  }
  _columns = columns;
}

const ColumnReader* SegmentReader::Column(field_id id) const noexcept {
  const auto it = _by_id.find(id);
  return it == _by_id.end() ? nullptr : it->second;
}

void WriteSegmentColumns(duckdb::BinarySerializer& out,
                         const SegmentReader& columns) {
  const auto metas = columns.ColumnMetas();
  SDB_ASSERT(metas.size() == columns.Columns().size());
  out.WriteOptionalList(
    kSegColumns, "columns", metas.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        SerializeColumnMeta(obj, metas[i]);
      });
    });
  const auto starts = columns.RowGroupStarts();
  out.WriteOptionalList(kSegRowGroupStarts, "row_group_starts", starts.size(),
                        [&](duckdb::BinarySerializer::List& list,
                            duckdb::idx_t i) { list.WriteElement(starts[i]); });
}

void SegmentReader::OpenIndex(IndexInputs inputs, HnswBases& hnsw) {
  auto& meta = _index_meta.emplace(std::move(inputs.meta));
  Adopt(std::move(inputs.file), meta, std::move(inputs.postings),
        std::move(inputs.norms), hnsw, {});
}

void SegmentReader::Adopt(duckdb::shared_ptr<duckdb::InputFile> file,
                          SegmentMeta& meta, PostingsInputs postings,
                          WrittenNorms norms, HnswBases& hnsw,
                          std::string_view name) {
  _index_file = std::move(file);
  OpenNorms(std::move(norms));
  const auto missing = [&] {
    if (!_index_file) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                      ERR_MSG("the index metadata of segment '", name,
                              "' refers to a missing `.idx` file"));
    }
  };
#ifndef IRESEARCH_NO_VECTOR
  auto& entries = meta.hnsw;
  if (!entries.empty()) {
    missing();
  }
  const auto alloc = Allocator();
  _hnsw = containers::Fixed<HnswIndex>{
    _arena, entries.size(), std::piecewise_construct, [&](size_t i) {
      return std::forward_as_tuple(std::move(entries[i].meta), entries[i].id,
                                   hnsw, *_index_file, alloc);
    }};
  _hnsw_by_field.reserve(_hnsw.size());
  for (size_t i = 0; i != _hnsw.size(); ++i) {
    _hnsw_by_field.try_emplace(entries[i].id, &_hnsw[i]);
  }
  for (const auto& [id, ivf] : meta.ivf) {
    missing();
    _centroids.try_emplace(id, ivf, id, *_index_file, Account());
  }
#else
  SDB_ASSERT(meta.hnsw.empty() && meta.ivf.empty());
#endif
  const auto& terms = meta.terms;
  _store.Open(_index_file.get());
  const std::span<const term_dict::FieldHead> heads{terms.fields};
  if (terms.blocks != 0) {
    missing();
  }
  if (!heads.empty()) {
    _store.Bind(terms);
  }
  OpenPostings(std::move(postings));
  _by_field.reserve(heads.size());
  _dicts.reserve(heads.size());
  uint32_t ordinal = 0;
  for (const auto& head : heads) {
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
      const term_dict::OrdinalPrefix prefix{ordinal++, terms.ordinal_bytes};
      auto reader = MakeArenaUnique<term_dict::TermReaderImpl>(
        _arena, *this, head.levels[i], prefix.View());
      levels[i] = reader.get();
      _readers.push_back(std::move(reader));
    }
    const term_dict::OrdinalPrefix prefix{own, terms.ordinal_bytes};
    AddDict(head.id, MakeArenaUnique<term_dict::TermReaderImpl>(
                       _arena, *this, head, prefix.View(), levels));
  }
}

void SegmentReader::AddDict(field_id field,
                            ArenaUniquePtr<const TermReader> dict) {
  const auto* raw = dict.get();
  _readers.push_back(std::move(dict));
  _dicts.push_back(raw);
  ++_by_field
      .try_emplace(
        field, FieldDicts{.first = static_cast<uint32_t>(_dicts.size() - 1)})
      .first->second.count;
  if (_ids.empty() || _ids.back() != field) {
    _ids.push_back(field);
  }
}

std::span<const TermReader* const> SegmentReader::Fields(field_id field) const {
  const auto it = _by_field.find(field);
  if (it == _by_field.end()) {
    return {};
  }
  return std::span{_dicts}.subspan(it->second.first, it->second.count);
}

const HnswIndex* SegmentReader::Hnsw(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _hnsw_by_field.find(field);
  return it == _hnsw_by_field.end() ? nullptr : it->second;
#endif
}

const CentroidsTree* SegmentReader::Centroids(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _centroids.find(field);
  return it == _centroids.end() ? nullptr : &it->second;
#endif
}

void SegmentReader::AddPiece(FieldMeta meta, uint32_t width,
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

size_t SegmentReader::ReaderBytes() const noexcept {
  return _dicts.capacity() * sizeof(const TermReader*) +
         _arena.AllocationSize() + _piece_bytes;
}

}  // namespace irs
