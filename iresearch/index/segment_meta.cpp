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

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <string>

#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/format_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

constexpr size_t kChecksumBytes = sizeof(uint32_t);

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

void CheckIndexRange(std::string_view what, field_id id, uint64_t offset,
                     uint64_t size, uint64_t idx_size) {
  if (!InRange(offset, size, idx_size)) [[unlikely]] {
    ThrowCorruptedMeta(".idx metadata: ", what, " of field ", id,
                       " out of range (offset ", offset, ", size ", size, ")");
  }
}

void ReadColumns(duckdb::BinaryDeserializer& in, duckdb::DatabaseInstance& db,
                 uint64_t size, ColumnsMeta& meta) {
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

HnswEntry ReadHnsw(duckdb::BinaryDeserializer& obj, uint64_t idx_size) {
  HnswEntry entry{
    .id = obj.ReadProperty<uint64_t>(kHnswId, "id"),
    .meta =
      {
        .offset = obj.ReadProperty<uint64_t>(kHnswOffset, "offset"),
        .size = obj.ReadProperty<uint64_t>(kHnswSize, "size"),
        .header =
          {
            .d = obj.ReadProperty<uint32_t>(kHnswD, "d"),
            .metric = static_cast<VectorMetric>(
              obj.ReadProperty<uint8_t>(kHnswMetric, "metric")),
            .quant = static_cast<VectorQuantization>(
              obj.ReadProperty<uint8_t>(kHnswQuant, "quant")),
            .record_size =
              obj.ReadProperty<uint32_t>(kHnswRecordSize, "record_size"),
            .rows = obj.ReadProperty<uint64_t>(kHnswRows, "rows"),
            .rotated = obj.ReadProperty<bool>(kHnswRotated, "rotated"),
          },
      },
  };
  obj.ReadOptionalObject(kHnswGraph, "graph",
                         [&](duckdb::BinaryDeserializer& graph) {
                           ReadGraphFrames(graph, entry.meta.graph_compression);
                         });
  CheckIndexRange("HNSW index", entry.id, entry.meta.offset, entry.meta.size,
                  idx_size);
  return entry;
}

IvfEntry ReadIvf(duckdb::BinaryDeserializer& obj, uint64_t idx_size) {
  IvfEntry entry{
    .id = obj.ReadProperty<uint64_t>(kIvfId, "id"),
    .meta =
      {
        .offset = obj.ReadProperty<uint64_t>(kIvfOffset, "offset"),
        .size = obj.ReadProperty<uint64_t>(kIvfSize, "size"),
        .stats = obj.ReadProperty<uint64_t>(kIvfStats, "stats"),
        .d = obj.ReadProperty<uint32_t>(kIvfD, "d"),
        .metric = static_cast<VectorMetric>(
          obj.ReadProperty<uint8_t>(kIvfMetric, "metric")),
        .level = obj.ReadProperty<uint32_t>(kIvfLevel, "level"),
      },
  };
  CheckIndexRange("IVF root", entry.id, entry.meta.offset, entry.meta.size,
                  idx_size);
  CheckIndexRange("IVF statistics", entry.id, entry.meta.stats, 0, idx_size);
  return entry;
}
#endif

void ReadIndex(duckdb::BinaryDeserializer& in, const SegmentFiles& files,
               IndexMeta& meta) {
#ifndef IRESEARCH_NO_VECTOR
  in.ReadOptionalList(
    kSegHnsw, "hnsw",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        meta.hnsw.push_back(ReadHnsw(obj, files.Size(kIdxFile)));
      });
    });
#endif
  in.ReadOptionalObject(
    kSegTerms, "terms", [&](duckdb::BinaryDeserializer& terms) {
      meta.terms = term_dict::ReadTerms(terms, files.Size(kIdxFile));
    });
  in.ReadOptionalList(
    kSegNorms, "norms",
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        meta.norms.push_back(DeserializeNormColumn(obj, files.Size(kNrmFile)));
      });
    });
#ifndef IRESEARCH_NO_VECTOR
  in.ReadOptionalList(
    kSegIvf, "ivf", [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& obj) {
        meta.ivf.push_back(ReadIvf(obj, files.Size(kIdxFile)));
      });
    });
#endif
}

std::string ReadBytes(duckdb::FileSystem& fs, std::string_view root,
                      const SegmentFiles& files) {
  const auto path = fs.JoinPath(root, SegFileName(files));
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
                         const ColumnsMeta& meta) {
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

void WriteSegmentIndex(duckdb::BinarySerializer& out, const IndexMeta& meta) {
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

std::string SealSegment(format_utils::MetaWriter parts) {
  auto bytes = format_utils::PackMeta(format_utils::Serialized(parts));
  const auto checksum = absl::little_endian::FromHost32(
    static_cast<uint32_t>(absl::ComputeCrc32c(bytes)));
  bytes.append(reinterpret_cast<const char*>(&checksum), sizeof(checksum));
  return bytes;
}

SegmentMeta ParseSegmentMeta(duckdb::DatabaseInstance& db,
                             const SegmentFiles& files,
                             std::string_view bytes) {
  if (bytes.size() < kChecksumBytes) {
    Corrupted(files, absl::StrCat("of ", bytes.size(), " bytes is truncated"));
  }
  const auto body = bytes.substr(0, bytes.size() - kChecksumBytes);
  if (static_cast<uint32_t>(absl::ComputeCrc32c(body)) !=
      absl::little_endian::Load32(bytes.data() + body.size())) {
    Corrupted(files, "does not match its checksum");
  }
  SegmentMeta meta;
  format_utils::UnpackMeta(
    [&] { return SegFile(files); }, body,
    [&](duckdb::BinaryDeserializer& in, duckdb::InputFileReader&) {
      ReadColumns(in, db, files.Size(kColFile), meta.columns);
      ReadIndex(in, files, meta.index);
    });
  return meta;
}

std::string WriteSegment(FileTracker& tracker, format_utils::MetaWriter parts) {
  auto bytes = SealSegment(parts);
  auto out = format_utils::PrepareOutput(tracker, kSegFile);
  out->WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()),
                 bytes.size());
  tracker.Closed(kSegFile, out->Position());
  out->Close();
  return bytes;
}

SegmentMeta ReadSegment(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                        std::string_view root, const SegmentFiles& files) {
  const auto bytes = ReadBytes(fs, root, files);
  if (bytes.size() != files.Size(kSegFile)) {
    Corrupted(files, absl::StrCat("is ", bytes.size(),
                                  " bytes, but its segment recorded it as ",
                                  files.Size(kSegFile), " bytes"));
  }
  return ParseSegmentMeta(db, files, bytes);
}

}  // namespace irs
