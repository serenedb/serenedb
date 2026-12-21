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
  : SegmentReader{db,
                  format_utils::OpenInput(
                    fs, root, FileName(FileName(files.Id(kColFile)), kColFile),
                    files.Size(kColFile), files.Tag(kColFile),
                    duckdb::MappedFileAccess::RANDOM),
                  SegmentMeta{
                    .columns = std::move(meta.columns),
                    .row_group_starts = std::move(meta.row_group_starts),
                  }} {
  const auto open = [&](uint8_t kind) {
    return format_utils::OpenInput(
      fs, root, FileName(FileName(files.Id(kind)), kind), files.Size(kind),
      files.Tag(kind), duckdb::MappedFileAccess::RANDOM);
  };
  IndexInputs inputs{
    .file = open(kIdxFile),
    .meta =
      {
        .terms = std::move(meta.terms),
        .norms = std::move(meta.norms),
        .hnsw = std::move(meta.hnsw),
        .ivf = std::move(meta.ivf),
      },
    .postings =
      {
        .doc = open(kDocFile),
        .pos = open(kPosFile),
        .pay = open(kPayFile),
      },
  };
  inputs.norms = SegmentNorms{open(kNrmFile), inputs.meta.norms};
  Adopt(std::move(inputs), hnsw, FileName(files.id));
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
  OpenNorms(std::move(inputs.norms));
  auto& meta = inputs.meta;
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
    _ann.try_emplace(id);
  }
  for (const auto& [id, ivf] : meta.ivf) {
    missing();
    _centroids.emplace(id,
                       std::make_unique<CentroidsTree>(ivf, id, *_index_file));
    _ann.try_emplace(id);
  }
#else
  SDB_ASSERT(meta.hnsw.empty() && meta.ivf.empty());
#endif
  auto& terms = meta.terms;
  _store.Open(_index_file.get(), duckdb::BufferManager::GetBufferManager(*_db));
  auto& heads = terms.fields;
  if (terms.blocks != 0) {
    missing();
  }
  if (!heads.empty()) {
    _store.Bind(terms);
  }
  OpenPostings(std::move(inputs.postings));
  _by_field.reserve(heads.size());
  _dicts.reserve(heads.size());
  size_t keyed = 0;
  for (const auto& head : heads) {
    keyed += head.term_count == 1 ? 0 : 1 + head.levels.size();
  }
  _keyed.reserve(keyed);
  bstring prefix;
  uint32_t ordinal = 0;
  for (auto& head : heads) {
    const auto id = head.id;
    if (head.term_count == 1) {
      AddDict(id, _singles.emplace_back(*this, std::move(head)));
      continue;
    }
    const uint32_t own = ordinal++;
    const auto first = _keyed.size();
    for (auto& level : head.levels) {
      prefix.clear();
      term_dict::AppendOrdinal(prefix, ordinal++, terms.ordinal_bytes);
      _keyed.emplace_back(*this, std::move(level), prefix);
    }
    const std::span<const term_dict::TermReaderImpl> levels{
      _keyed.data() + first, head.levels.size()};
    prefix.clear();
    term_dict::AppendOrdinal(prefix, own, terms.ordinal_bytes);
    AddDict(id, _keyed.emplace_back(*this, std::move(head), prefix, levels));
  }
}

void SegmentReader::AddDict(field_id field, const TermReader& dict) {
  _dicts.push_back(&dict);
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

#ifndef IRESEARCH_NO_VECTOR
const SegmentReader::AnnCache* SegmentReader::Cache(
  field_id ann) const noexcept {
  const auto it = _ann.find(ann);
  return it == _ann.end() ? nullptr : &it->second;
}

const AnnEntries* SegmentReader::Entries(field_id ann,
                                         const ColumnReader& list) const {
  if (list.Type().id() != duckdb::LogicalTypeId::LIST) {
    return nullptr;
  }
  const auto* cache = Cache(ann);
  if (!cache) {
    return nullptr;
  }
  return cache->entries
    .Get([&] {
      ReadContext ctx{*this};
      return std::make_unique<const AnnEntries>(list, ctx);
    })
    .get();
}

std::shared_ptr<const QuantizerStats> SegmentReader::QuantStats(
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
  duckdb::InputFileReader in{tree->File()};
  in.Seek(tree->QuantStatsOffset());
  auto stats =
    ReadQuantizerStats(in, quant, static_cast<uint32_t>(tree->Dim()), metric);
  absl::MutexLock lock{&cache->stats_mutex};
  cache->stats = stats;
  cache->stats_quant = quant;
  cache->stats_metric = metric;
  return stats;
}
#endif

PieceTermReader& SegmentReader::AddPiece(FieldMeta meta, uint32_t width) {
  return _pieces.emplace_back(*this, std::move(meta), width);
}

void SegmentReader::SealPiece(PieceTermReader& reader, uint64_t docs,
                              uint64_t total_freq) {
  SDB_ASSERT(&reader == &_pieces.back() && reader.size() != 0);
  reader.Seal(docs, total_freq);
  AddDict(reader.meta().id, reader);
}

size_t SegmentReader::PieceBytes() const noexcept {
  size_t bytes = _dicts.capacity() * sizeof(const TermReader*);
  for (const auto& reader : _pieces) {
    bytes += sizeof(PieceTermReader) + reader.Bytes();
  }
  return bytes;
}

}  // namespace irs
