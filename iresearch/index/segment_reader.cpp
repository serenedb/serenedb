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
#include <duckdb/storage/buffer_manager.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <span>
#include <string_view>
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

constinit std::atomic<uint64_t> gNextFileId{1};

std::span<const byte_type> IndexBytes(const term_dict::FieldHead& head) {
  return std::span{ViewCast<byte_type>(std::string_view{head.index})};
}

void CheckConsumed(const duckdb::InputFileReader& in,
                   const term_dict::FieldHead& head) {
  if (in.Available() != 0) {
    term_dict::Corrupted("dictionary index", head.id);
  }
}

}  // namespace

SegmentReader::SegmentReader(duckdb::DatabaseInstance& db,
                             duckdb::FileSystem& fs, std::string_view root,
                             const SegmentFiles& files, SegmentMeta meta,
                             HnswBases& hnsw)
  : SegmentReader{db,
                  fs,
                  root,
                  FileName(files.Id(kColFile)),
                  files.Size(kColFile),
                  std::move(meta.columns),
                  duckdb::MappedFileAccess::RANDOM} {
  const auto open = [&](uint8_t kind) {
    return format_utils::OpenInput(
      fs, root, FileName(FileName(files.Id(kind)), kind), files.Size(kind),
      duckdb::MappedFileAccess::RANDOM);
  };
  IndexInputs inputs{
    .file = open(kIdxFile),
    .meta = std::move(meta.index),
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
                             duckdb::FileSystem& fs, std::string_view root,
                             std::string_view segment_name, uint64_t size,
                             ColumnsMeta meta, duckdb::MappedFileAccess access)
  : _db{&db},
    _file{format_utils::OpenInput(fs, root, FileName(segment_name, kColFile),
                                  size, access)},
    _ctx{db, _file.get()},
    _meta{std::move(meta)} {
  MakeReaders();
}

SegmentReader::SegmentReader(duckdb::DatabaseInstance& db,
                             duckdb::shared_ptr<duckdb::InputFile> file,
                             ColumnsMeta meta)
  : _db{&db},
    _file{std::move(file)},
    _ctx{db, _file.get()},
    _meta{std::move(meta)} {
  MakeReaders();
}

SegmentReader::SegmentReader(duckdb::DatabaseInstance& db,
                             std::vector<std::unique_ptr<ColumnReader>> columns)
  : _db{&db}, _ctx{db, nullptr}, _owned{std::move(columns)} {
  for (const auto& col : _owned) {
    AddColumn(*col);
  }
}

SegmentReader::SegmentReader(duckdb::DatabaseInstance& db, IndexInputs inputs,
                             HnswBases& hnsw)
  : SegmentReader{db, std::vector<std::unique_ptr<ColumnReader>>{}} {
  Adopt(std::move(inputs), hnsw, {});
}

SegmentReader::~SegmentReader() = default;

void SegmentReader::MakeReaders() {
  const auto file_id = gNextFileId.fetch_add(1, std::memory_order_relaxed);
  _owned.reserve(_meta.columns.size());
  for (const auto& column : _meta.columns) {
    AddColumn(*_owned.emplace_back(ColumnReader::Make(column, file_id)));
  }
}

void SegmentReader::AddColumn(const ColumnReader& column) {
  const bool ok = _by_id.emplace(column.Id(), &column).second;
  SDB_ENSURE(ok, "columns: duplicate column field_id ", column.Id());
  _columns.push_back(&column);
}

const ColumnReader* SegmentReader::Column(field_id id) const noexcept {
  auto it = _by_id.find(id);
  return it == _by_id.end() ? nullptr : it->second;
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
  }
  for (const auto& [id, ivf] : meta.ivf) {
    missing();
    _centroids.emplace(id, std::make_unique<CentroidsTree>(ivf));
  }
#else
  SDB_ASSERT(meta.hnsw.empty() && meta.ivf.empty());
#endif
  auto& terms = meta.terms;
  _store.Open(_index_file.get(), duckdb::BufferManager::GetBufferManager(*_db));
  const auto& heads = terms.fields;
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
  for (const auto& head : heads) {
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

PieceTermReader& SegmentReader::AddPiece(FieldMeta meta, uint32_t width) {
  return _pieces.emplace_back(*this, std::move(meta), width);
}

void SegmentReader::SealPiece(PieceTermReader& reader, uint64_t docs,
                              uint64_t total_freq) {
  SDB_ASSERT(&reader == &_pieces.back());
  if (reader.size() == 0) {
    _pieces.pop_back();
    return;
  }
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
