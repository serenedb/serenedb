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
#include <absl/cleanup/cleanup.h>
#include <absl/crc/crc32c.h>
#include <absl/strings/str_cat.h>

#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <string>

#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr size_t kChecksumBytes = sizeof(uint32_t);

#ifndef IRESEARCH_NO_VECTOR
constexpr duckdb::field_id_t kHnswId = 0;
constexpr duckdb::field_id_t kHnswOffset = 1;
constexpr duckdb::field_id_t kHnswSize = 2;
constexpr duckdb::field_id_t kHnswD = 3;
constexpr duckdb::field_id_t kHnswMetric = 4;
constexpr duckdb::field_id_t kHnswQuant = 5;
constexpr duckdb::field_id_t kHnswRecordSize = 6;
constexpr duckdb::field_id_t kHnswRows = 7;
constexpr duckdb::field_id_t kHnswRotated = 8;
constexpr duckdb::field_id_t kHnswGraph = 9;

constexpr duckdb::field_id_t kIvfId = 0;
constexpr duckdb::field_id_t kIvfOffset = 1;
constexpr duckdb::field_id_t kIvfSize = 2;
constexpr duckdb::field_id_t kIvfStats = 3;
constexpr duckdb::field_id_t kIvfD = 4;
constexpr duckdb::field_id_t kIvfMetric = 5;
constexpr duckdb::field_id_t kIvfLevel = 6;
#endif

std::string SegFileName(const SegmentFiles& files) {
  return FileName(FileName(files.Id(kSegFile)), kSegExt);
}

std::string SegFile(const SegmentFiles& files) {
  return absl::StrCat("segment file '", SegFileName(files), "'");
}

[[noreturn]] void Corrupted(const SegmentFiles& files, std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG(SegFile(files), " ", what));
}

template<typename... Parts>
[[noreturn]] void ThrowCorruptedMeta(const Parts&... parts) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED), ERR_MSG(parts...));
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
                 uint64_t size, SegmentMeta& meta) {
  in.Set<duckdb::DatabaseInstance&>(db);
  meta.columns =
    DeserializeColumnMetas(in, kSegColumns, "columns", meta.arena, meta.arena);
  for (const auto& column : meta.columns) {
    CheckColumnRanges(column, size);
  }
  ArenaAppender<uint64_t> starts{meta.arena};
  in.ReadOptionalList(
    kSegRowGroupStarts, "row_group_starts",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      const auto start = list.ReadElement<uint64_t>();
      if (!(starts.empty() ? start == 0 : start > starts.back())) [[unlikely]] {
        ThrowCorruptedMeta(
          ".col metadata: row group starts are not increasing from 0");
      }
      starts.push_back(start);
    });
  meta.row_group_starts = starts.Finish();
  in.Unset<duckdb::DatabaseInstance>();
}

#ifndef IRESEARCH_NO_VECTOR
void CheckIndexRange(std::string_view what, field_id id, uint64_t offset,
                     uint64_t size, uint64_t idx_size) {
  if (!InRange(offset, size, idx_size)) [[unlikely]] {
    ThrowCorruptedMeta(".idx metadata: ", what, " of field ", id,
                       " out of range (offset ", offset, ", size ", size, ")");
  }
}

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

void ReadGraphFrames(duckdb::BinaryDeserializer& graph, HnswGraphFrames& frames,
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
                    ERR_MSG("HNSW graph of a segment has no levels"));
  }
}

template<typename Enum>
Enum ReadKnown(duckdb::BinaryDeserializer& obj, duckdb::field_id_t property,
               const char* tag, std::string_view index, field_id id) {
  const auto value = obj.ReadProperty<uint8_t>(property, tag);
  if (!magic_enum::enum_contains<Enum>(value)) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(index, " of field ", id, " has ", tag, " ", uint32_t{value},
              ", which this release of SereneDB does not have; it was written "
              "by a newer release"));
  }
  return static_cast<Enum>(value);
}

HnswEntry ReadHnsw(duckdb::BinaryDeserializer& obj, uint64_t idx_size,
                   ArenaAllocator& sizes) {
  const auto id = obj.ReadProperty<uint64_t>(kHnswId, "id");
  HnswEntry entry{
    .id = id,
    .meta =
      {
        .offset = obj.ReadProperty<uint64_t>(kHnswOffset, "offset"),
        .size = obj.ReadProperty<uint64_t>(kHnswSize, "size"),
        .header =
          {
            .d = obj.ReadProperty<uint32_t>(kHnswD, "d"),
            .metric = ReadKnown<VectorMetric>(obj, kHnswMetric, "metric",
                                              "HNSW index", id),
            .quant = ReadKnown<VectorQuantization>(obj, kHnswQuant, "quant",
                                                   "HNSW index", id),
            .record_size =
              obj.ReadProperty<uint32_t>(kHnswRecordSize, "record_size"),
            .rows = obj.ReadProperty<uint64_t>(kHnswRows, "rows"),
            .rotated = obj.ReadProperty<bool>(kHnswRotated, "rotated"),
          },
      },
  };
  obj.ReadOptionalObject(
    kHnswGraph, "graph", [&](duckdb::BinaryDeserializer& graph) {
      ReadGraphFrames(graph, entry.meta.graph_compression, sizes);
    });
  CheckIndexRange("HNSW index", entry.id, entry.meta.offset, entry.meta.size,
                  idx_size);
  return entry;
}

IvfEntry ReadIvf(duckdb::BinaryDeserializer& obj, uint64_t idx_size) {
  const auto id = obj.ReadProperty<uint64_t>(kIvfId, "id");
  IvfEntry entry{
    .id = id,
    .meta =
      {
        .offset = obj.ReadProperty<uint64_t>(kIvfOffset, "offset"),
        .size = obj.ReadProperty<uint64_t>(kIvfSize, "size"),
        .stats = obj.ReadProperty<uint64_t>(kIvfStats, "stats"),
        .d = obj.ReadProperty<uint32_t>(kIvfD, "d"),
        .metric =
          ReadKnown<VectorMetric>(obj, kIvfMetric, "metric", "IVF index", id),
        .level = obj.ReadProperty<uint32_t>(kIvfLevel, "level"),
      },
  };
  CheckIndexRange("IVF root", entry.id, entry.meta.offset, entry.meta.size,
                  idx_size);
  CheckIndexRange("IVF statistics", entry.id, entry.meta.stats, 0, idx_size);
  return entry;
}
#endif

void ReadIndex(duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream,
               const SegmentFiles& files, SegmentMeta& meta,
               TrackedAllocator<> account) {
  in.ReadOptionalObject(
    kSegTerms, "terms", [&](duckdb::BinaryDeserializer& terms) {
      meta.terms =
        term_dict::ReadTerms(terms, stream, files.Size(kIdxFile), account);
    });
  ArenaAppender<NormColumnSpec> norms{meta.arena};
  in.ReadOptionalList(
    kSegNorms, "norms",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        norms.push_back(
          DeserializeNormColumn(obj, files.Size(kNrmFile), meta.arena));
      });
    });
  meta.norms = norms.Finish();
#ifndef IRESEARCH_NO_VECTOR
  in.ReadOptionalList(
    kSegHnsw, "hnsw",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        meta.hnsw.push_back(ReadHnsw(obj, files.Size(kIdxFile), meta.arena));
      });
    });
  in.ReadOptionalList(
    kSegIvf, "ivf", [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        meta.ivf.push_back(ReadIvf(obj, files.Size(kIdxFile)));
      });
    });
#endif
}

void CheckSegSize(const SegmentFiles& files, uint64_t size) {
  if (size != files.Size(kSegFile)) {
    Corrupted(files, absl::StrCat("is ", size,
                                  " bytes, but its segment recorded it as ",
                                  files.Size(kSegFile), " bytes"));
  }
}

}  // namespace

void WriteSegmentIndex(duckdb::BinarySerializer& out, const SegmentMeta& meta) {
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
    kSegHnsw, "hnsw", meta.hnsw.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      const auto& e = meta.hnsw[i];
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        const auto& h = e.meta.header;
        obj.WriteProperty<uint64_t>(kHnswId, "id", e.id);
        obj.WriteProperty<uint64_t>(kHnswOffset, "offset", e.meta.offset);
        obj.WriteProperty<uint64_t>(kHnswSize, "size", e.meta.size);
        obj.WriteProperty<uint32_t>(kHnswD, "d", h.d);
        obj.WriteProperty<uint8_t>(kHnswMetric, "metric",
                                   static_cast<uint8_t>(h.metric));
        obj.WriteProperty<uint8_t>(kHnswQuant, "quant",
                                   static_cast<uint8_t>(h.quant));
        obj.WriteProperty<uint32_t>(kHnswRecordSize, "record_size",
                                    h.record_size);
        obj.WriteProperty<uint64_t>(kHnswRows, "rows", h.rows);
        obj.WriteProperty<bool>(kHnswRotated, "rotated", h.rotated);
        obj.WriteOptionalObject(
          kHnswGraph, "graph", e.meta.graph_compression.Packed(),
          [&](duckdb::BinarySerializer& graph) {
            WriteGraphFrames(graph, e.meta.graph_compression);
          });
      });
    });
  out.WriteOptionalList(
    kSegIvf, "ivf", meta.ivf.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      const auto& [id, ivf] = meta.ivf[i];
      list.WriteObject([&](duckdb::BinarySerializer& obj) {
        obj.WriteProperty<uint64_t>(kIvfId, "id", id);
        obj.WriteProperty<uint64_t>(kIvfOffset, "offset", ivf.offset);
        obj.WriteProperty<uint64_t>(kIvfSize, "size", ivf.size);
        obj.WriteProperty<uint64_t>(kIvfStats, "stats", ivf.stats);
        obj.WriteProperty<uint32_t>(kIvfD, "d", ivf.d);
        obj.WriteProperty<uint8_t>(kIvfMetric, "metric",
                                   static_cast<uint8_t>(ivf.metric));
        obj.WriteProperty<uint32_t>(kIvfLevel, "level", ivf.level);
      });
    });
#endif
}

SegmentMeta ParseSegmentBody(duckdb::DatabaseInstance& db,
                             const SegmentFiles& files, std::string_view body,
                             TrackedAllocator<> alloc) {
  const TrackedAllocator<> account{alloc.Budget().Account()};
  SegmentMeta meta{account};
  format_utils::UnpackMeta(
    [&] { return SegFile(files); }, body, alloc,
    [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader& stream) {
      ReadColumns(in, db, files.Size(kColFile), meta);
      ReadIndex(in, stream, files, meta, account);
    });
  return meta;
}

SegmentMeta ParseSegmentMeta(duckdb::DatabaseInstance& db,
                             const SegmentFiles& files, std::string_view bytes,
                             TrackedAllocator<> alloc) {
  if (bytes.size() < kChecksumBytes) {
    Corrupted(files, absl::StrCat("of ", bytes.size(), " bytes is truncated"));
  }
  const auto body = bytes.substr(0, bytes.size() - kChecksumBytes);
  if (static_cast<uint32_t>(absl::ComputeCrc32c(body)) !=
      absl::little_endian::Load32(bytes.data() + body.size())) {
    Corrupted(files, "does not match its checksum");
  }
  return ParseSegmentBody(db, files, body, alloc);
}

duckdb::MemoryStream WriteSegment(FileTracker& tracker,
                                  format_utils::MetaWriter parts,
                                  TrackedAllocator<> alloc,
                                  duckdb::Allocator& buffers) {
  auto body = format_utils::Serialized(parts, buffers);
  auto out = format_utils::PrepareOutput(tracker, kSegFile, alloc);
  format_utils::PackMeta(*out, body, alloc);
  out->Write(absl::little_endian::FromHost32(out->Checksum()));
  tracker.Closed(kSegFile, out->Position());
  out->Close();
  return body;
}

SegmentMeta ReadSegment(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                        std::string_view root, const SegmentFiles& files,
                        TrackedAllocator<> alloc) {
  const auto path = fs.JoinPath(root, SegFileName(files));
  const auto size = files.Size(kSegFile);
  if (const auto blocks = fs.OpenBlockFile(path)) {
    CheckSegSize(files, blocks->GetSize());
    blocks->Prefetch(0, size);
    absl::Cleanup evict = [&] { blocks->Evict(0, size); };
    const auto pin = blocks->Pin(0, size);
    return ParseSegmentMeta(
      db, files, {reinterpret_cast<const char*>(pin.Ptr()), pin.Size()}, alloc);
  }
  const auto handle = fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_READ);
  CheckSegSize(files, handle->GetFileSize());
  const auto bytes = MakeTrackedUniqueForOverwrite<char[]>(alloc, size);
  handle->Read(duckdb::QueryContext{}, bytes.get(), size, 0);
  return ParseSegmentMeta(db, files, {bytes.get(), size}, alloc);
}

}  // namespace irs
