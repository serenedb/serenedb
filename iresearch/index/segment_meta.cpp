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

#include "iresearch/index/segment_meta.hpp"

#include <absl/base/internal/endian.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <bit>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/serializer/write_stream.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <string>

#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/index/storage_versions.hpp"
#include "iresearch/utils/log.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr size_t kChecksumBytes = sizeof(uint32_t);
constexpr uint8_t kPartFiles = kColumnFiles | kIndexFiles;

std::string SegFileName(uint64_t id) { return FileName(FileName(id), kSegExt); }

std::string SegFile(uint64_t id) {
  return absl::StrCat("segment file '", SegFileName(id), "'");
}

[[noreturn]] void Corrupted(uint64_t id, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG(SegFile(id), " ", what));
}

template<typename... Parts>
[[noreturn]] void ThrowCorruptedMeta(const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED), ERR_MSG(parts...));
}

uint8_t NextKind(uint8_t& kinds) noexcept {
  const auto kind = static_cast<uint8_t>(std::countr_zero(kinds));
  kinds = static_cast<uint8_t>(kinds & (kinds - 1));
  return kind;
}

std::string_view Fields(std::string_view object) noexcept {
  if (object.empty()) {
    return object;
  }
  constexpr auto kEnd = sizeof(duckdb::field_id_t);
  SDB_ASSERT(object.size() >= kEnd && absl::little_endian::Load16(
                                        object.data() + object.size() - kEnd) ==
                                        duckdb::MESSAGE_TERMINATOR_FIELD_ID);
  return object.substr(0, object.size() - kEnd);
}

bool InRange(uint64_t offset, uint64_t size, uint64_t end) noexcept {
  return size <= end && offset <= end - size;
}

void CheckBlockRange(const ColumnBlockMeta& m, field_id id,
                     uint64_t data_size) {
  if (!(InRange(m.file_offset, m.byte_size, data_size) &&
        InRange(m.shared_offset, m.shared_size, data_size))) [[unlikely]] {
    ThrowCorruptedMeta(".col reader: column data on column id ", id,
                       " out of range (offset ", m.file_offset, ", size ",
                       m.byte_size, ")");
  }
}

void CheckColumnRanges(const ColumnMeta& meta, uint64_t data_size) {
  for (const auto& m : meta.data) {
    CheckBlockRange(m, meta.id, data_size);
  }
  for (const auto& m : meta.validity) {
    CheckBlockRange(m, meta.id, data_size);
  }
  for (const auto& c : meta.children) {
    CheckColumnRanges(c, data_size);
  }
  for (const auto& rg : meta.variant_rgs) {
    CheckColumnRanges(*rg.unshredded, data_size);
    if (rg.shredded) {
      CheckColumnRanges(*rg.shredded, data_size);
    }
  }
}

void ReadColumns(duckdb::BinaryDeserializer& in, duckdb::DatabaseInstance& db,
                 SegmentMeta& meta) {
  const auto size = meta.files.Size(kColFile);
  in.Set<duckdb::DatabaseInstance&>(db);
  in.ReadOptionalList(
    kSegColumns, "columns",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        CheckColumnRanges(meta.columns.emplace_back(DeserializeColumnMeta(obj)),
                          size);
      });
    });
  in.ReadOptionalList(
    kSegRowGroupStarts, "row_group_starts",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      const auto start = list.ReadElement<uint64_t>();
      if (!(meta.row_group_starts.empty()
              ? start == 0
              : start > meta.row_group_starts.back())) [[unlikely]] {
        ThrowCorruptedMeta(
          ".col metadata: row group starts are not increasing from 0");
      }
      meta.row_group_starts.push_back(start);
    });
  in.Unset<duckdb::DatabaseInstance>();
}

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

void ReadIndex(duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
               SegmentMeta& meta) {
  const auto& sizes = meta.files.sizes;
#ifndef IRESEARCH_NO_VECTOR
  in.ReadOptionalList(
    kSegHnsw, "hnsw",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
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
        obj.ReadOptionalObject(kHnswMetaGraphCompression, "graph_compression",
                               [&](duckdb::BinaryDeserializer& graph) {
                                 ReadGraphFrames(graph,
                                                 entry.meta.graph_compression);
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
}

std::string ReadBytes(duckdb::FileSystem& fs, std::string_view root,
                      uint64_t id) {
  const auto path = fs.JoinPath(root, SegFileName(id));
  std::string bytes;
  if (const auto blocks = fs.OpenBlockFile(path)) {
    bytes.resize_and_overwrite(blocks->GetSize(), [&](char* data, size_t size) {
      blocks->ReadOnce(0, reinterpret_cast<duckdb::data_ptr_t>(data), size);
      return size;
    });
    return bytes;
  }
  const auto handle = fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ);
  bytes.resize_and_overwrite(
    handle->GetFileSize(), [&](char* data, size_t size) {
      handle->Read(duckdb::QueryContext{}, data, size, 0);
      return size;
    });
  return bytes;
}

}  // namespace

void WriteSegmentColumns(duckdb::BinarySerializer& out,
                         const SegmentMeta& meta) {
  out.WriteOptionalList(
    kSegColumns, "columns", meta.columns.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        SerializeColumnMeta(obj, meta.columns[i]);
      });
    });
  out.WriteOptionalList(
    kSegRowGroupStarts, "row_group_starts", meta.row_group_starts.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      list.WriteElement(meta.row_group_starts[i]);
    });
}

void WriteSegmentIndex(duckdb::BinarySerializer& out, const SegmentMeta& meta) {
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

std::string SealSegment(const SegmentFiles& files, std::string_view columns,
                        std::string_view index) {
  duckdb::MemoryStream raw;
  {
    duckdb::BinarySerializer out{raw};
    out.Begin();
    out.WritePropertyWithDefault<uint64_t>(kSegColumnFile, "column_file",
                                           files.columns, files.id);
    out.WritePropertyWithDefault<uint64_t>(kSegIndexFile, "index_file",
                                           files.index, files.id);
    const auto kinds = static_cast<uint8_t>(files.kinds & kPartFiles);
    out.WritePropertyWithDefault<uint8_t>(kSegKinds, "kinds", kinds, 0);
    auto rest = kinds;
    out.WriteOptionalList(
      kSegSizes, "sizes", static_cast<duckdb::idx_t>(std::popcount(kinds)),
      [&](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
        list.WriteElement<uint64_t>(files.sizes[NextKind(rest)]);
      });
    for (const auto part : {Fields(columns), Fields(index)}) {
      raw.WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(part.data()),
                    part.size());
    }
    out.End();
  }
  auto bytes =
    format_utils::PackMeta({reinterpret_cast<const char*>(raw.GetData()),
                            static_cast<size_t>(raw.GetPosition())});
  const auto checksum = absl::little_endian::FromHost32(
    static_cast<uint32_t>(absl::ComputeCrc32c(bytes)));
  bytes.append(reinterpret_cast<const char*>(&checksum), sizeof(checksum));
  return bytes;
}

SegmentMeta ParseSegmentMeta(duckdb::DatabaseInstance& db, uint64_t id,
                             std::string_view bytes) {
  if (bytes.size() < kChecksumBytes) {
    Corrupted(id, absl::StrCat("of ", bytes.size(), " bytes is truncated"));
  }
  const auto body = bytes.substr(0, bytes.size() - kChecksumBytes);
  if (static_cast<uint32_t>(absl::ComputeCrc32c(body)) !=
      absl::little_endian::Load32(bytes.data() + body.size())) {
    Corrupted(id, "does not match its checksum");
  }
  SegmentMeta meta;
  auto& files = meta.files;
  files.id = id;
  format_utils::UnpackMeta(
    [&] { return SegFile(id); }, body,
    [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream) {
      files.columns = in.ReadPropertyWithExplicitDefault<uint64_t>(
        kSegColumnFile, "column_file", id);
      files.index = in.ReadPropertyWithExplicitDefault<uint64_t>(
        kSegIndexFile, "index_file", id);
      files.kinds =
        in.ReadPropertyWithExplicitDefault<uint8_t>(kSegKinds, "kinds", 0);
      if ((files.kinds & ~kPartFiles) != 0) {
        Corrupted(id, "lists unknown files");
      }
      auto rest = files.kinds;
      in.ReadOptionalList(
        kSegSizes, "sizes",
        [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
          const auto size = list.ReadElement<uint64_t>();
          if (rest == 0) {
            Corrupted(id, "lists more sizes than files");
          }
          if (size == 0) {
            Corrupted(id, "lists an empty file");
          }
          files.sizes[NextKind(rest)] = size;
        });
      if (rest != 0) {
        Corrupted(id, "lists fewer sizes than files");
      }
      ReadColumns(in, db, meta);
      ReadIndex(in, stream, meta);
    });
  files.kinds |= kSegFile;
  files.sizes[KindIndex(kSegFile)] = bytes.size();
  return meta;
}

std::string WriteSegment(FileTracker& tracker, const SegmentFiles& files,
                         std::string_view columns, std::string_view index) {
  auto bytes = SealSegment(files, columns, index);
  auto out = format_utils::PrepareOutput(tracker, kSegFile);
  out->WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()),
                 bytes.size());
  tracker.Closed(kSegFile, out->Position());
  out->Close();
  return bytes;
}

SegmentMeta ReadSegment(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                        std::string_view root, uint64_t id,
                        duckdb::StorageVersion version) {
  CheckStorageVersion(SegFile(id), version);
  return ParseSegmentMeta(db, id, ReadBytes(fs, root, id));
}

void ListReleased(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                  std::string_view root,
                  std::vector<ReleasedSegment>& segments) {
  const auto end = segments.size();
  for (size_t i = 0; i != end; ++i) {
    if ((segments[i].kinds & kListedFiles) == 0) {
      continue;
    }
    uint64_t id = 0;
    if (!ParseSegmentId(segments[i].name, id)) {
      segments[i].kinds &= ~kListedFiles;
      continue;
    }
    SegmentFiles files;
    try {
      files = ParseSegmentMeta(db, id, ReadBytes(fs, root, id)).files;
    } catch (const std::exception& e) {
      SDB_WARN(IRESEARCH, "Removing the files of segment ", id,
               " by their kinds: ", duckdb::ErrorData{e}.RawMessage());
      segments[i].kinds = static_cast<uint8_t>((1U << kFileKinds) - 1);
      continue;
    }
    uint8_t own = kSegFile;
    for (const auto [number, mask] : {std::pair{files.columns, kColumnFiles},
                                      std::pair{files.index, kIndexFiles}}) {
      const auto kinds = static_cast<uint8_t>(files.kinds & mask);
      if (number == id) {
        own |= kinds;
      } else if (kinds != 0) {
        segments.push_back(
          {.name = FileName(number), .kinds = kinds, .owner = id});
      }
    }
    segments[i].kinds = own;
  }
}

void RemoveReleased(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                    std::string_view root, ReleasedSegments& released) {
  auto segments = released.Take();
  ListReleased(db, fs, root, segments);
  std::vector<std::string> names;
  for (const auto& segment : segments) {
    for (auto& name : SegmentFileNames(segment.name, segment.kinds)) {
      names.push_back(std::move(name));
    }
  }
  if (!RemoveIndexFiles(fs, root, names)) {
    released.Return(std::move(segments));
  }
}

}  // namespace irs
