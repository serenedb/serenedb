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

IdxFooter ReadIdxMeta(duckdb::BinaryDeserializer& in, std::string_view filename,
                      uint64_t data_size, uint64_t norms_size) {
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
                          footer.terms = term_dict::ReadTerms(terms, data_size);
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

IdxFooter ReadIdxFooter(const duckdb::InputFile& file,
                        std::string_view filename, FileSizes sizes,
                        uint64_t norms_size) {
  IdxFooter footer;
  format_utils::ReadFooter(
    file, filename, sizes,
    [&](duckdb::BinaryDeserializer& in, uint64_t data_size) {
      footer = ReadIdxMeta(in, filename, data_size, norms_size);
    });
  return footer;
}

void RebaseFields(std::vector<term_dict::FieldHead>& heads, uint64_t base) {
  for (auto& head : heads) {
    head.index.offset += base;
    if (head.ivf) {
      head.ivf->tree += base;
      head.ivf->stats += base;
    }
    RebaseFields(head.levels, base);
  }
}

}  // namespace

void RebaseIndex(IdxFooter& footer, const SegmentStreams& streams) {
  const auto idx = streams[KindIndex(kIdxFile)].offset;
  SDB_ASSERT(idx % term_dict::kPage == 0);
#ifndef IRESEARCH_NO_VECTOR
  for (auto& entry : footer.hnsw) {
    entry.meta.offset += idx;
  }
#endif
  auto& terms = footer.terms;
  terms.first_page += idx / term_dict::kPage;
  terms.blocks_end += idx;
  terms.separators.offset += idx;
  RebaseFields(terms.fields, idx);
  const auto nrm = streams[KindIndex(kNrmFile)].offset;
  for (auto& spec : footer.norms) {
    for (auto& region : spec.meta.regions) {
      if (region.bits != 0) {
        region.file_offset += nrm;
      }
      if (region.exceptions != 0) {
        region.table_offset += nrm;
      }
    }
  }
}

IndexInputs OpenIndexPart(duckdb::shared_ptr<duckdb::InputFile> file,
                          std::string_view blob, const SegmentStreams& streams,
                          std::string_view filename) {
  IndexInputs inputs;
  format_utils::ReadMetaBlob(blob, [&](duckdb::BinaryDeserializer& in) {
    inputs.footer = ReadIdxMeta(in, filename, streams[KindIndex(kIdxFile)].size,
                                streams[KindIndex(kNrmFile)].size);
  });
  RebaseIndex(inputs.footer, streams);
  inputs.bases = {
    .doc = streams[KindIndex(kDocFile)].offset,
    .pos = streams[KindIndex(kPosFile)].offset,
    .pay = streams[KindIndex(kPayFile)].offset,
  };
  inputs.norms = SegmentNorms{file, inputs.footer.norms};
  const auto end = [&](uint8_t kind) {
    return streams[KindIndex(kind)].offset + streams[KindIndex(kind)].size;
  };
  const auto present = [&](uint8_t kind) {
    return streams[KindIndex(kind)].size != 0 ? file : nullptr;
  };
  inputs.postings = {
    .doc = file,
    .pos = present(kPosFile),
    .pay = present(kPayFile),
    .ends = {.doc = end(kDocFile), .pos = end(kPosFile), .pay = end(kPayFile)},
  };
  inputs.file = std::move(file);
  return inputs;
}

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

SegmentIndex::SegmentIndex(
  std::vector<std::shared_ptr<const SegmentIndex>> parts) {
  for (auto& part : parts) {
    if (part->_parts.empty()) {
      _parts.push_back(std::move(part));
    } else {
      _parts.insert(_parts.end(), part->_parts.begin(), part->_parts.end());
    }
  }
  for (const auto& part : _parts | std::views::reverse) {
    const auto own = [&](field_id id) {
      return _owners.try_emplace(id, part.get()).second;
    };
    for (const auto id : part->_ids) {
      if (own(id)) {
        for (const auto* dict : part->Fields(id)) {
          AddDict(id, *dict);
        }
      }
    }
#ifndef IRESEARCH_NO_VECTOR
    for (const auto& [id, hnsw] : part->_hnsw) {
      own(id);
    }
#endif
  }
  absl::c_sort(_ids);
}

SegmentIndex::SegmentIndex() = default;

SegmentIndex::~SegmentIndex() = default;

void SegmentIndex::Adopt(duckdb::DatabaseInstance& db, IndexInputs inputs,
                         HnswBases& hnsw) {
  _bases = inputs.bases;
  _file = std::move(inputs.file);
  OpenNorms(std::move(inputs.norms));
  auto& footer = inputs.footer;
#ifndef IRESEARCH_NO_VECTOR
  for (auto& [id, meta] : footer.hnsw) {
    _hnsw.emplace(
      id, std::make_unique<HnswIndex>(std::move(meta), id, hnsw, *_file));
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
  duckdb::InputFileReader in{_store.Input()};
  if (!heads.empty()) {
    _store.Bind(terms);
    in.Seek(terms.separators.offset);
    term_dict::ReadArray(in, _separators.offsets);
    term_dict::ReadArray(in, _separators.arena);
    _store.Account(term_dict::SeparatorBytes(_separators));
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
      in.Seek(level.index.offset);
      _keyed.emplace_back(*this, level, prefix, _separators, in);
    }
    const std::span<const term_dict::TermReaderImpl> levels{
      _keyed.data() + first, head.levels.size()};
    prefix.clear();
    term_dict::AppendOrdinal(prefix, own, terms.ordinal_bytes);
    in.Seek(head.index.offset);
    AddDict(head.id,
            _keyed.emplace_back(*this, head, prefix, _separators, in, levels));
  }
  _store.Finish();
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
  if (!_parts.empty()) {
    const auto it = _owners.find(field);
    return it == _owners.end() ? nullptr : it->second->Hnsw(field);
  }
  const auto it = _hnsw.find(field);
  return it == _hnsw.end() ? nullptr : it->second.get();
#endif
}

const CentroidsTree* SegmentIndex::Centroids(
  [[maybe_unused]] field_id field) const noexcept {
#ifdef IRESEARCH_NO_VECTOR
  return nullptr;
#else
  if (!_parts.empty()) {
    const auto it = _owners.find(field);
    return it == _owners.end() ? nullptr : it->second->Centroids(field);
  }
  const auto it = _centroids.find(field);
  return it == _centroids.end() ? nullptr : it->second.get();
#endif
}

const SegmentIndex& SegmentIndex::PartOf(field_id field) const noexcept {
  const auto it = _owners.find(field);
  return it == _owners.end() ? *this : *it->second;
}

const SegmentNorms& SegmentIndex::NormsOf(field_id norm) const noexcept {
  for (const auto& part : _parts | std::views::reverse) {
    if (part->_norms.Column(norm)) {
      return part->_norms;
    }
  }
  return _norms;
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
