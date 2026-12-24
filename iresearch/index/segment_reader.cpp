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
#include <iresearch/common/allocator.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/hot_column_reader.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#ifndef IRESEARCH_NO_VECTOR
#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#endif

namespace irs {
namespace {

constinit std::atomic<uint64_t> gNextCacheId{1};

}  // namespace

SegmentReader::SegmentReader(duckdb::DatabaseInstance& db,
                             duckdb::FileSystem& fs, std::string_view root,
                             const SegmentFiles& files, SegmentMeta&& meta,
                             HnswBases& hnsw)
  : SegmentReader{db, OpenSegmentFile(fs, root, files, kColFile),
                  SegmentMeta{
                    .columns = std::move(meta.columns),
                    .row_group_starts = std::move(meta.row_group_starts),
                  }} {
  const auto open = [&](uint8_t kind) {
    return OpenSegmentFile(fs, root, files, kind);
  };
  Adopt(
    {
      .file = open(kIdxFile),
      .meta = std::move(meta),
      .postings =
        {
          .doc = open(kDocFile),
          .pos = open(kPosFile),
          .pay = open(kPayFile),
        },
      .norms = open(kNrmFile),
    },
    hnsw, FileName(files.id));
}

SegmentReader::SegmentReader(duckdb::DatabaseInstance& db,
                             std::shared_ptr<duckdb::InputFile>&& file,
                             SegmentMeta&& meta)
  : _db{&db},
    _file{std::move(file)},
    _ctx{db, _file.get()},
    _row_group_starts{std::move(meta.row_group_starts)},
    _column_metas{std::move(meta.columns)} {
  MakeReaders();
}

SegmentReader::SegmentReader(duckdb::DatabaseInstance& db,
                             std::vector<std::unique_ptr<ColumnReader>> columns)
  : _db{&db}, _ctx{db, nullptr} {
  _columns.reserve(columns.size());
  for (auto& column : columns) {
    AddColumn(std::move(column));
  }
}

SegmentReader::~SegmentReader() = default;

void SegmentReader::MakeReaders() {
  const auto cache_id = gNextCacheId.fetch_add(1, std::memory_order_relaxed);
  _columns.reserve(_column_metas.size());
  for (const auto& column : _column_metas) {
    AddColumn(ColumnReader::Make(column, cache_id));
  }
}

void SegmentReader::AddColumn(std::unique_ptr<const ColumnReader> column) {
  const auto* added = column.get();
  const bool ok = _by_id.try_emplace(added->Id(), std::move(column)).second;
  SDB_ENSURE(ok, "columns: duplicate column field_id ", added->Id());
  _columns.push_back(added);
}

const ColumnReader* SegmentReader::Column(field_id id) const noexcept {
  const auto it = _by_id.find(id);
  return it == _by_id.end() ? nullptr : it->second.get();
}

uint64_t NullRowBytes(const duckdb::LogicalType& type) {
  if (type.InternalType() == duckdb::PhysicalType::STRUCT &&
      type.id() != duckdb::LogicalTypeId::VARIANT) {
    uint64_t bytes = 0;
    for (const auto& [name, child] : duckdb::StructType::GetChildTypes(type)) {
      bytes += NullRowBytes(child);
    }
    return bytes;
  }
  if (type.InternalType() == duckdb::PhysicalType::ARRAY) {
    return duckdb::ArrayType::GetSize(type) *
           NullRowBytes(duckdb::ArrayType::GetChildType(type));
  }
  return duckdb::GetTypeIdSize(type.InternalType());
}

uint64_t SegmentReader::DecodedBytes(field_id id) const noexcept {
  const auto* column = Column(id);
  return column && column->InMemory()
           ? utils::downCast<HotColumnReader>(*column).Bytes()
           : 0;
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

void SegmentReader::Adopt(IndexInputs inputs, HnswBases& hnsw,
                          std::string_view name) {
  _index_file = std::move(inputs.file);
  auto& meta = inputs.meta;
  _norms = SegmentNorms{std::move(inputs.norms), std::move(meta.norms.ids),
                        StoredGroups{meta.file, meta.groups + meta.norms.offset,
                                     std::move(meta.norms.ends)}};
  const auto missing = [&] {
    if (!_index_file) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                      ERR_MSG("the index metadata of segment '", name,
                              "' refers to a missing `.idx` file"));
    }
  };
#ifndef IRESEARCH_NO_VECTOR
  for (auto& [id, entry] : meta.hnsw) {
    missing();
    _hnsw.emplace(id, std::make_unique<HnswIndex>(std::move(entry), id, hnsw,
                                                  *_index_file));
  }
  for (const auto& [id, ivf] : meta.ivf) {
    missing();
    _centroids.emplace(id,
                       std::make_unique<CentroidsTree>(ivf, id, *_index_file));
  }
#else
  SDB_ASSERT(meta.hnsw.empty() && meta.ivf.empty());
#endif
  auto& terms = meta.terms;
  _store.Open(_index_file.get(), duckdb::BufferManager::GetBufferManager(*_db));
  if (terms.blocks != 0) {
    missing();
  }
  if (!terms.fields.ids.empty()) {
    _store.Bind(terms);
  }
  OpenPostings(std::move(inputs.postings));
  _ordinal_bytes = terms.ordinal_bytes;
  _fields = {
    std::move(terms.fields.ids),
    StoredGroups{std::move(meta.file), meta.groups + terms.fields.offset,
                 std::move(terms.fields.ends)}};
}

uint64_t SegmentReader::FieldGroup::MemoryBytes() const noexcept {
  uint64_t bytes =
    sizeof(FieldGroup) + singles.size() * sizeof(term_dict::SingleTermReader) +
    dicts.size() * sizeof(const TermReader*) + ends.size() * sizeof(uint32_t);
  for (const auto& reader : keyed) {
    bytes += reader.MemoryBytes();
  }
  return bytes;
}

std::unique_ptr<SegmentReader::FieldGroup> SegmentReader::LoadFields(
  duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
  size_t first) const {
  auto [ordinal, heads] = term_dict::ReadHeads(in, stream);
  size_t keyed = 0;
  size_t singles = 0;
  for (const auto& head : heads) {
    keyed += term_dict::OrdinalsOf(head);
    singles += head.term_count == 1;
  }
  if (uint64_t{ordinal} + keyed > term_dict::OrdinalLimit(_ordinal_bytes)) {
    term_dict::Corrupted("ordinal width");
  }
  auto group = std::make_unique<FieldGroup>();
  group->keyed.reserve(keyed);
  group->singles.reserve(singles);
  group->dicts.reserve(heads.size());
  const auto& ids = _fields.Ids();
  const auto fields = std::min(kFieldsPerGroup, ids.size() - first);
  group->ends.reserve(fields);
  auto id = ids.From(first);
  bstring prefix;
  for (auto& head : heads) {
    if (group->dicts.empty() || group->dicts.back()->meta().id != head.id) {
      if (group->ends.size() == fields || *id++ != head.id) {
        term_dict::Corrupted("field order", head.id);
      }
      group->ends.push_back(0);
    }
    if (head.term_count == 1) {
      group->dicts.push_back(
        &group->singles.emplace_back(*this, std::move(head)));
    } else {
      const uint32_t own = ordinal++;
      const auto levels = group->keyed.size();
      for (auto& level : head.levels) {
        prefix.clear();
        term_dict::AppendOrdinal(prefix, ordinal++, _ordinal_bytes);
        group->keyed.emplace_back(*this, std::move(level), prefix);
      }
      prefix.clear();
      term_dict::AppendOrdinal(prefix, own, _ordinal_bytes);
      group->dicts.push_back(&group->keyed.emplace_back(
        *this, std::move(head), prefix,
        std::span{group->keyed.data() + levels, head.levels.size()}));
    }
    group->ends.back() = static_cast<uint32_t>(group->dicts.size());
  }
  if (group->ends.size() != fields) {
    term_dict::Corrupted("field order", *id);
  }
  group->reservation = {duckdb::BufferAllocator::Get().Budget(),
                        duckdb::MemoryTag::EXTENSION};
  group->reservation.Resize(group->MemoryBytes());
  return group;
}

std::span<const TermReader* const> SegmentReader::Fields(field_id field) const {
  const auto [group, at] = _fields.Find(
    field, [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
               size_t first) { return LoadFields(in, stream, first); });
  if (!group) {
    return {};
  }
  const auto begin = at == 0 ? 0 : group->ends[at - 1];
  return std::span{group->dicts}.subspan(begin, group->ends[at] - begin);
}

const HnswIndex* SegmentReader::Hnsw(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _hnsw.find(field);
  return it == _hnsw.end() ? nullptr : it->second.get();
#endif
}

const CentroidsTree* SegmentReader::Centroids(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  const auto it = _centroids.find(field);
  return it == _centroids.end() ? nullptr : it->second.get();
#endif
}

PieceTermReader& SegmentReader::AddPiece(FieldMeta meta, uint32_t width) {
  return _pieces.emplace_back(*this, std::move(meta), width);
}

void SegmentReader::SealPiece(PieceTermReader& reader, uint64_t docs,
                              uint64_t total_freq) {
  SDB_ASSERT(&reader == &_pieces.back() && reader.size() != 0);
  reader.Seal(docs, total_freq);
  auto& group = _fields.Append(reader.meta().id);
  group.dicts.push_back(&reader);
  group.ends.resize(_fields.Ids().size());
  group.ends.back() = static_cast<uint32_t>(group.dicts.size());
}

size_t SegmentReader::PieceBytes() const noexcept {
  size_t bytes = _pieces.size() * sizeof(const TermReader*);
  for (const auto& reader : _pieces) {
    bytes += sizeof(PieceTermReader) + reader.Bytes();
  }
  return bytes;
}

}  // namespace irs
