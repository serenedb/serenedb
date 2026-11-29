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
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/search/detail/ann_index.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#ifndef IRESEARCH_NO_VECTOR
#include "iresearch/formats/hnsw/hnsw_reader.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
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

IdxFooter ReadIdxFooter(const duckdb::InputFile& file,
                        std::string_view filename, FileSizes sizes) {
  IdxFooter footer;
  format_utils::ReadFooter(
    file, filename, sizes,
    [&](duckdb::BinaryDeserializer& in, uint64_t data_size) {
#ifndef IRESEARCH_NO_VECTOR
      in.ReadOptionalList(
        kIdxFieldIvf, "ivf",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
            footer.ivf.push_back({
              .id = obj.ReadProperty<uint64_t>(0, "id"),
              .meta =
                {
                  .tree_offset = obj.ReadProperty<uint64_t>(1, "tree_offset"),
                  .stats_offset = obj.ReadProperty<uint64_t>(3, "stats_offset"),
                  .root_byte_size =
                    obj.ReadProperty<uint64_t>(5, "root_byte_size"),
                },
            });
          });
        });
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
    });
  return footer;
}

}  // namespace

SegmentIndex::SegmentIndex(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                           std::string_view root, std::string_view segment,
                           const SegmentFileSizes& sizes, HnswBases* hnsw) {
  const auto open = [&](std::string_view ext, uint8_t kind) {
    return sizes[KindIndex(kind)].file == 0
             ? nullptr
             : fs.OpenInputFile(fs.JoinPath(root, FileName(segment, ext)),
                                duckdb::MappedFileAccess::RANDOM);
  };
  IndexInputs inputs{
    .file = open(kIdxFormatExt, kIdxFile),
    .postings =
      {
        .doc = open(PostingsWriter::kDocExt, kDocFile),
        .pos = open(PostingsWriter::kPosExt, kPosFile),
        .pay = open(PostingsWriter::kPayExt, kPayFile),
      },
  };
  if (inputs.file) {
    inputs.footer =
      ReadIdxFooter(*inputs.file, FileName(segment, kIdxFormatExt),
                    sizes[KindIndex(kIdxFile)]);
  }
  Adopt(db, root, segment, std::move(inputs), hnsw);
}

SegmentIndex::SegmentIndex(duckdb::DatabaseInstance& db, std::string_view root,
                           std::string_view segment, IndexInputs inputs,
                           HnswBases* hnsw) {
  Adopt(db, root, segment, std::move(inputs), hnsw);
}

SegmentIndex::SegmentIndex() = default;

SegmentIndex::~SegmentIndex() = default;

void SegmentIndex::Adopt(duckdb::DatabaseInstance& db, std::string_view root,
                         std::string_view segment, IndexInputs inputs,
                         HnswBases* hnsw) {
  _file = std::move(inputs.file);
  auto& footer = inputs.footer;
#ifndef IRESEARCH_NO_VECTOR
  for (const auto& [id, meta] : footer.ivf) {
    duckdb::InputFileReader body{*_file};
    body.Seek(meta.tree_offset);
    auto entry = CentroidsTree::Deserialize(body, meta.root_byte_size);
    entry.SetQuantStatsOffset(meta.stats_offset);
    _anns.emplace(id, std::make_unique<IvfIndex>(std::move(entry), *_file));
  }
  for (auto& [id, meta] : footer.hnsw) {
    _anns.emplace(
      id, std::make_unique<HnswIndex>(std::move(meta), id, hnsw, *_file));
  }
#else
  SDB_ASSERT(footer.ivf.empty() && footer.hnsw.empty());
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
  OpenPostings(db, root, segment, std::move(inputs.postings));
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

void SegmentIndex::OpenPostings(duckdb::DatabaseInstance& db,
                                std::string_view root, std::string_view segment,
                                PostingsInputs postings) {
  if (!postings.doc) {
    postings.doc = format_utils::EmptyInput(
      db, absl::StrCat(root, "/", FileName(segment, PostingsWriter::kDocExt)),
      postings.pos ? postings.pos.get() : postings.pay.get());
  }
  _postings.Open(std::move(postings));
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

const AnnIndex* SegmentIndex::Ann(field_id field) const noexcept {
  const auto it = _anns.find(field);
  return it == _anns.end() ? nullptr : it->second.get();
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
