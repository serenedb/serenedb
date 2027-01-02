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

#include "iresearch/formats/column/writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/stable_hash.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <memory>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/codecs/text/values.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/geometry_reader.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/shredding_stats.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/kept_hash.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/geo/statistics.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs {
namespace {

using enum duckdb::CompressionType;

uint64_t AppendBytes(ReadContext& source, uint64_t offset, uint64_t size,
                     ColFileWriter& out) {
  if (const auto* bytes = source.TryReadStable(offset, size)) {
    const std::string_view part{reinterpret_cast<const char*>(bytes), size};
    return out.AppendAligned({&part, 1});
  }
  const auto* file = source.File();
  SDB_ASSERT(file);
  const auto& blocks = file->Blocks();
  std::vector<duckdb::FilePin> pins;
  std::vector<std::string_view> parts;
  for (const auto end = offset + size; offset != end;) {
    const auto piece =
      std::min<uint64_t>(end, blocks.BlockStart(blocks.BlockOf(offset) + 1)) -
      offset;
    const auto& pin = pins.emplace_back(file->Pin(offset, piece));
    parts.emplace_back(reinterpret_cast<const char*>(pin.Ptr()), piece);
    offset += piece;
  }
  return out.AppendAligned(parts);
}

void ZeroNullArrays(duckdb::Vector& arrays, duckdb::idx_t from,
                    duckdb::idx_t count) {
  const auto& validity = duckdb::FlatVector::Validity(arrays);
  auto& child = duckdb::ArrayVector::GetChildMutable(arrays);
  const auto child_type = child.GetType().InternalType();
  if (!duckdb::TypeIsConstantSize(child_type)) {
    return;
  }
  const auto bytes = duckdb::ArrayType::GetSize(arrays.GetType()) *
                     duckdb::GetTypeIdSize(child_type);
  auto* data = duckdb::FlatVector::GetDataMutable(child);
  for (auto row = from; row != from + count; ++row) {
    if (!validity.RowIsValid(row)) {
      std::memset(data + row * bytes, 0, bytes);
    }
  }
}

duckdb::CompressionType ForcedBySetting(const duckdb::RuntimeConfig& config) {
  const auto type =
    duckdb::Settings::Get<duckdb::ForceCompressionSetting>(config);
  return codecs::IsCodec(type) ? type : COMPRESSION_AUTO;
}

template<typename MinimumSize>
uint64_t LeastToShred() {
  return static_cast<uint64_t>(
    duckdb::Settings::Get<MinimumSize>(Runtime::Get().Config()));
}

struct SharedBlock {
  uint64_t offset = 0;
  uint64_t size = 0;
};

void CaptureBlock(const codecs::Codec& codec, duckdb::BaseStatistics stats,
                  uint64_t tuple_count, std::string_view bytes,
                  SharedBlock shared, ColFileWriter& blocks,
                  std::vector<ColumnBlockMeta>& sink) {
  if (tuple_count == 0) {
    return;
  }
  ColumnBlockMeta m{
    .statistics = std::move(stats),
    .tuple_count = tuple_count,
    .codec = &codec,
  };
  if (!bytes.empty()) {
    SDB_ASSERT(bytes.size() <= std::numeric_limits<uint32_t>::max());
    m.file_offset = blocks.AppendAligned({&bytes, 1});
    m.byte_size = bytes.size();
    m.shared_offset = shared.offset;
    m.shared_size = shared.size;
  }
  sink.push_back(std::move(m));
}

duckdb::CompressionType CodesCodec(const ListParts& parts,
                                   uint64_t rows) noexcept {
  uint64_t runs = 0;
  uint64_t run = 0;
  uint64_t longest_run = 0;
  int64_t least_step = std::numeric_limits<int64_t>::max();
  int64_t largest_step = std::numeric_limits<int64_t>::min();
  for (size_t i = 0; i < parts.codes.size(); ++i) {
    if (i != 0) {
      const auto step =
        static_cast<int64_t>(parts.codes[i] - parts.codes[i - 1]);
      least_step = std::min(least_step, step);
      largest_step = std::max(largest_step, step);
      if (step == 0) {
        ++run;
        continue;
      }
    }
    longest_run = std::max(longest_run, run);
    run = 1;
    ++runs;
  }
  longest_run = std::max(longest_run, run);
  const uint64_t width =
    duckdb::BitpackingPrimitives::MinimumBitWidth<uint64_t>(
      parts.distinct == 0 ? 0 : parts.distinct - 1);
  const uint64_t run_width =
    duckdb::BitpackingPrimitives::MinimumBitWidth<uint64_t>(longest_run);
  const uint64_t bitpacked = rows * width;
  const uint64_t run_bits = runs * (width + run_width);
  if (run_bits < bitpacked) {
    return COMPRESSION_RLE;
  }
  const uint64_t step_width =
    parts.codes.size() < 2
      ? 0
      : duckdb::BitpackingPrimitives::MinimumBitWidth<uint64_t>(
          static_cast<uint64_t>(largest_step) -
          static_cast<uint64_t>(least_step));
  return step_width < width ? COMPRESSION_COL_DELTA : COMPRESSION_BITPACKING;
}

bool SelfContained(const ColumnBlockMeta& block) noexcept {
  return block.codec->type != COMPRESSION_UNCOMPRESSED ||
         block.statistics.GetType().InternalType() !=
           duckdb::PhysicalType::VARCHAR;
}

bool CopyableType(const duckdb::LogicalType& type) noexcept {
  return !type.IsNested() && type.id() != duckdb::LogicalTypeId::VARIANT;
}

bool CopyableWithoutNulls(const ColumnReader& column) {
  return !column.InMemory() && !column.Patched() &&
         !column.MergedStatistics().CanHaveNull();
}

bool EmptyValidity(const ColumnBlockMeta& block) noexcept {
  return block.byte_size == 0 && block.codec->type == COMPRESSION_EMPTY;
}

bool InCodec(duckdb::CompressionType forced,
             const ColumnBlockMeta& block) noexcept {
  return forced == COMPRESSION_AUTO || block.codec->type == forced ||
         block.codec->type == COMPRESSION_CONSTANT;
}

void RestartLists(ColumnWriteState& state) noexcept {
  state.list_running = 0;
  state.list_distinct = 0;
  for (auto& child : state.children) {
    RestartLists(child);
  }
}

void EmitEmptyValidity(uint64_t rows, std::vector<ColumnBlockMeta>& sink) {
  const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
  ColumnBlockMeta m{duckdb::BaseStatistics::CreateEmpty(type)};
  m.statistics.AddCounts(0, rows);
  m.tuple_count = rows;
  m.codec = codecs::GetCodec(COMPRESSION_EMPTY, type.InternalType());
  sink.push_back(std::move(m));
}

ColumnWriteState& NextState(ColumnWriteState& state, const ColumnMeta* last,
                            const duckdb::LogicalType& type) {
  if (last && last->type == type) {
    RestartLists(state);
  } else {
    state = {};
  }
  return state;
}

constexpr uint64_t kGeometryZoneRows = 4 * uint64_t{STANDARD_VECTOR_SIZE};

std::vector<RowGroupZone> ShapeZones(
  const duckdb::LogicalType& type, const WriteRows& rows,
  std::span<const geo::ShreddedRows> shapes) {
  std::vector<RowGroupZone> zones;
  zones.reserve(rows.count / kGeometryZoneRows + 1);
  for (size_t i = 0; i != shapes.size(); ++i) {
    const auto count = rows.chunks[i].count;
    auto chunk = geo::StatisticsOf(type, shapes[i], count);
    if (zones.empty() || zones.back().row_count >= kGeometryZoneRows) {
      zones.push_back({std::move(chunk), count});
    } else {
      zones.back().statistics.Merge(chunk);
      zones.back().row_count += count;
    }
  }
  return zones;
}

bool HoldsShapes(const WriteChunk& chunk) {
  return chunk.data.GetType().InternalType() == duckdb::PhysicalType::STRUCT;
}

bool HasVertices(const WriteRows& rows, uint64_t least) {
  uint64_t vertices = 0;
  return rows.count >= least ||
         absl::c_any_of(rows.chunks, [&](const WriteChunk& chunk) {
           vertices += HoldsShapes(chunk)
                         ? geo::CountVertices(geo::ShreddedRows{chunk.data})
                         : geo::CountVertices(chunk.data);
           return vertices >= least;
         });
}

class ShapeSample {
 public:
  void Add(const duckdb::Vector& shapes, duckdb::idx_t count) {
    _hashes.clear();
    geo::HashShapes(shapes, count, _hashes);
    for (const auto hash : _hashes) {
      _seen.insert({hash});
    }
    if (_hashes.size() != count) {
      _seen.insert({0});
    }
    _rows += count;
  }

  bool IsEnough() const noexcept { return _rows >= kEnoughRows; }

  bool Repeats() const noexcept {
    return _seen.size() * codecs::text::Values::kMinRepeat <= _rows;
  }

 private:
  static constexpr uint64_t kEnoughRows = 8 * STANDARD_VECTOR_SIZE;

  containers::FlatHashSet<containers::HashKey, containers::KeptHash> _seen;
  std::vector<uint64_t> _hashes;
  uint64_t _rows = 0;
};

bool RepeatsShapes(const WriteRows& rows) {
  constexpr size_t kPasses = 8;
  ShapeSample sample;
  for (size_t pass = 0; pass != kPasses; ++pass) {
    for (size_t i = pass; i < rows.chunks.size() && !sample.IsEnough();
         i += kPasses) {
      sample.Add(rows.chunks[i].data, rows.chunks[i].count);
    }
  }
  return sample.Repeats();
}

std::vector<geo::ShreddedRows> ShredChunks(const WriteRows& rows,
                                           geo::ShapeCensus& census) {
  for (const auto& c : rows.chunks) {
    if (HoldsShapes(c)) {
      census.Add(geo::ShreddedRows{c.data}, c.count);
    } else {
      census.Add(c.data, c.count);
    }
  }
  std::vector<geo::ShreddedRows> chunks;
  if (census.codes == 0) {
    return chunks;
  }
  const auto layout = census.Layout();
  chunks.reserve(rows.chunks.size());
  for (const auto& c : rows.chunks) {
    if (!HoldsShapes(c)) {
      const auto& shapes =
        chunks.emplace_back(geo::Shred(c.data, c.count, layout));
      census.others |= shapes.HasOthers();
      continue;
    }
    geo::ShreddedRows shapes{c.data};
    chunks.push_back(geo::LayoutOf(shapes.shapes.GetType()) == layout
                       ? std::move(shapes)
                       : geo::Shred(shapes, c.count, layout));
  }
  return chunks;
}

std::vector<WriteChunk> BlobChunks(const WriteRows& rows,
                                   const duckdb::LogicalType& type) {
  std::vector<WriteChunk> chunks;
  chunks.reserve(rows.chunks.size());
  for (const auto& c : rows.chunks) {
    if (!HoldsShapes(c)) {
      chunks.push_back(RefChunk(c.data, c.count));
      continue;
    }
    auto& chunk = chunks.emplace_back(duckdb::Vector{type, c.count}, c.count);
    geo::Unshred(geo::ShreddedRows{c.data}, c.count, chunk.data, 0);
  }
  return chunks;
}

void DropAllValidMask(WriteChunk& chunk) {
  auto& validity = duckdb::FlatVector::ValidityMutable(chunk.data);
  if (validity.CheckAllValid(chunk.count)) {
    validity.Reset();
  }
}

}  // namespace

WriteContext& ColumnWriter::WriteCtx() const noexcept {
  return _owner->WriteCtx();
}

bool ColumnWriter::Compress(const duckdb::LogicalType& type,
                            const WriteRows& rows,
                            duckdb::CompressionType method,
                            codecs::ColumnTuning& tuning,
                            std::vector<ColumnBlockMeta>& sink, bool has_sum) {
  SDB_ASSERT(absl::c_accumulate(rows.chunks, uint64_t{0},
                                [](uint64_t sum, const WriteChunk& chunk) {
                                  return sum + chunk.data.size();
                                }) == rows.count);
  auto& ctx = WriteCtx();
  bool flushed = false;
  bool needs_validity = false;
  std::string shared;
  SharedBlock staged;
  const auto flush = [&](const codecs::Codec& codec,
                         duckdb::BaseStatistics stats, uint64_t block_rows,
                         std::string_view bytes,
                         std::string_view shared_bytes) {
    flushed = true;
    needs_validity =
      needs_validity || codec.decompression.validity ==
                          codecs::CompressionValidity::RequiresValidity;
    if (!shared_bytes.empty() && shared != shared_bytes) {
      staged = {ctx.Blocks().AppendAligned({&shared_bytes, 1}),
                shared_bytes.size()};
      shared = shared_bytes;
    }
    CaptureBlock(codec, std::move(stats), block_rows, bytes,
                 shared_bytes.empty() ? SharedBlock{} : staged, ctx.Blocks(),
                 sink);
  };
  codecs::ColumnDataCheckpointData data{
    .type = type,
    .ctx = &ctx,
    .flush = flush,
    .params = _options.codec_params,
    .tuning = tuning,
    .disabled = _disabled,
    .rows = rows,
    .has_sum = has_sum,
  };
  codecs::Compress(Enabled(method, type) ? method : COMPRESSION_AUTO, data);
  return flushed && !needs_validity;
}

bool ColumnWriter::Enabled(duckdb::CompressionType method,
                           const duckdb::LogicalType& type) const noexcept {
  return !_disabled.test(std::to_underlying(method)) &&
         codecs::Writes(method, type.InternalType());
}

void ColumnWriter::SealValidity(const WriteRows& rows,
                                std::vector<ColumnBlockMeta>& sink) {
  if (rows.count == 0) {
    EmitEmptyValidity(rows.count, sink);
    return;
  }
  codecs::ColumnTuning tuning;
  Compress(duckdb::LogicalType{duckdb::LogicalTypeId::VALIDITY}, rows,
           _global_method, tuning, sink);
}

void ColumnWriter::Claim(ColumnMeta& meta,
                         const duckdb::LogicalType& type) const {
  if (meta.type.id() == duckdb::LogicalTypeId::INVALID) {
    meta.id = _id;
    meta.type = type;
  }
}

void ColumnWriter::SealNestedValidity(const WriteRows& rows, bool skip_validity,
                                      size_t child_count, ColumnMeta& meta,
                                      ColumnWriteState& state) {
  if (!skip_validity) {
    SealValidity(rows, meta.validity);
  }
  meta.children.resize(child_count);
  state.children.resize(child_count);
}

void ColumnWriter::SealStruct(
  const duckdb::LogicalType& type, const WriteRows& rows, bool skip_validity,
  bool skip_field_validity, ColumnMeta& meta, ColumnWriteState& state,
  std::span<const std::unique_ptr<ListIngest>> ingest) {
  const auto& child_types = duckdb::StructType::GetChildTypes(type);
  SealNestedValidity(rows, skip_validity, child_types.size(), meta, state);
  for (size_t i = 0; i < child_types.size(); ++i) {
    std::vector<WriteChunk> field_chunks;
    field_chunks.reserve(rows.chunks.size());
    for (auto& c : rows.chunks) {
      field_chunks.push_back(
        RefChunk(duckdb::StructVector::GetEntries(c.data)[i], c.count));
    }
    SealColumn(child_types[i].second, {field_chunks, rows.count},
               skip_field_validity, meta.children[i], state.children[i],
               i < ingest.size() && ingest[i] ? ingest.subspan(i, 1)
                                              : decltype(ingest){});
  }
}

void ColumnWriter::SealArray(const duckdb::LogicalType& type,
                             const WriteRows& rows, bool skip_validity,
                             ColumnMeta& meta, ColumnWriteState& state) {
  SealNestedValidity(rows, skip_validity, 1, meta, state);
  const auto array_size =
    static_cast<uint64_t>(duckdb::ArrayType::GetSize(type));
  std::vector<WriteChunk> elem_chunks;
  for (auto& c : rows.chunks) {
    SliceChunks(elem_chunks, duckdb::ArrayVector::GetChild(c.data), 0,
                c.count * array_size);
  }
  SealColumn(duckdb::ArrayType::GetChildType(type),
             {elem_chunks, rows.count * array_size}, /*skip_validity=*/false,
             meta.children[0], state.children[0]);
}

void ColumnWriter::SealList(const duckdb::LogicalType& type,
                            const WriteRows& rows, bool skip_validity,
                            ColumnMeta& meta, ColumnWriteState& state) {
  ListIngest ingest{type, /*borrow=*/true, state.list_distinct,
                    state.list_running};
  for (const auto& c : rows.chunks) {
    ingest.Add(c.data, 0, c.count);
  }
  SealListParts(type, rows, skip_validity, ingest, meta, state);
}

void ColumnWriter::SealListParts(const duckdb::LogicalType& type,
                                 const WriteRows& rows, bool skip_validity,
                                 ListIngest& ingest, ColumnMeta& meta,
                                 ColumnWriteState& state) {
  SealNestedValidity(rows, skip_validity, 2, meta, state);
  auto parts = ingest.Take();
  state.list_running = parts.running;
  state.list_distinct = parts.next_code;
  WriteChunk codes{
    duckdb::Vector{duckdb::LogicalType::UBIGINT,
                   reinterpret_cast<duckdb::data_ptr_t>(parts.codes.data()),
                   parts.codes.size()},
    parts.codes.size()};
  CompressPlain(type, CodesCodec(parts, rows.count),
                {{&codes, parts.codes.empty() ? 0U : 1U}, parts.codes.size()},
                meta.data);
  SealColumn(duckdb::ListType::GetChildType(type),
             {parts.elems, parts.elem_count}, /*skip_validity=*/false,
             meta.children[0], state.children[0]);
  auto& ends = meta.children[1];
  Claim(ends, duckdb::LogicalType::UBIGINT);
  WriteChunk end_chunk{
    duckdb::Vector{duckdb::LogicalType::UBIGINT,
                   reinterpret_cast<duckdb::data_ptr_t>(parts.ends.data()),
                   parts.ends.size()},
    parts.ends.size()};
  CompressPlain(duckdb::LogicalType::UBIGINT, COMPRESSION_COL_DELTA,
                {{&end_chunk, parts.ends.empty() ? 0U : 1U}, parts.ends.size()},
                ends.data);
}

void ColumnWriter::CompressPlain(const duckdb::LogicalType& type,
                                 duckdb::CompressionType codec,
                                 const WriteRows& rows,
                                 std::vector<ColumnBlockMeta>& sink) {
  codecs::ColumnTuning tuning;
  Compress(type, rows, Enabled(_global_method, type) ? _global_method : codec,
           tuning, sink);
}

void ColumnWriter::SealVariant(const duckdb::LogicalType& type,
                               const WriteRows& rows, bool skip_validity,
                               ColumnMeta& meta, ColumnWriteState& state) {
  if (!skip_validity) {
    SealValidity(rows, meta.validity);
  }
  duckdb::LogicalType shredded_type;
  if (_type.id() == duckdb::LogicalTypeId::VARIANT &&
      rows.count >=
        LeastToShred<duckdb::VariantMinimumShreddingSizeSetting>()) {
    if (_force_variant_shredding.id() != duckdb::LogicalTypeId::INVALID) {
      shredded_type = _force_variant_shredding;
    } else {
      duckdb::VariantShreddingStats stats;
      for (auto& c : rows.chunks) {
        stats.Update(c.data, c.count);
      }
      shredded_type = stats.GetShreddedType();
    }
  }
  ColumnMeta* prev_unshredded = nullptr;
  ColumnMeta* prev_shredded = nullptr;
  if (!meta.row_groups.empty()) {
    prev_unshredded = meta.row_groups.back().unshredded.get();
    prev_shredded = meta.row_groups.back().shredded.get();
  }
  state.children.resize(2);
  auto& layout = meta.row_groups.emplace_back();
  layout.row_count = rows.count;
  if (shredded_type.id() != duckdb::LogicalTypeId::STRUCT ||
      duckdb::StructType::GetChildCount(shredded_type) != 2) {
    const auto unshredded_type = duckdb::VariantShredding::GetUnshreddedType();
    layout.unshredded = std::make_unique<ColumnMeta>();
    SealColumn(unshredded_type, rows,
               /*skip_validity=*/true, *layout.unshredded,
               NextState(state.children[0], prev_unshredded, unshredded_type));
    return;
  }

  std::vector<duckdb::Vector> shredded_hold;
  shredded_hold.reserve(rows.chunks.size());
  std::vector<WriteChunk> unshredded_chunks;
  std::vector<WriteChunk> shredded_chunks;
  unshredded_chunks.reserve(rows.chunks.size());
  shredded_chunks.reserve(rows.chunks.size());
  for (auto& c : rows.chunks) {
    auto& shredded_out = shredded_hold.emplace_back(shredded_type, c.count);
    duckdb::VariantShredding::ShredVariantData(c.data, shredded_out, c.count);
    auto& shred_entries = duckdb::StructVector::GetEntries(shredded_out);
    SDB_ASSERT(shred_entries.size() == 2);
    unshredded_chunks.push_back(RefChunk(shred_entries[0], c.count));
    shredded_chunks.push_back(RefChunk(shred_entries[1], c.count));
  }

  const auto& shredded_children =
    duckdb::StructType::GetChildTypes(shredded_type);
  const auto& unshredded_type = shredded_children[0].second;
  const auto& typed_type = shredded_children[1].second;
  layout.unshredded = std::make_unique<ColumnMeta>();
  layout.shredded = std::make_unique<ColumnMeta>();
  SealColumn(unshredded_type, {unshredded_chunks, rows.count},
             /*skip_validity=*/false, *layout.unshredded,
             NextState(state.children[0], prev_unshredded, unshredded_type));
  SealColumn(typed_type, {shredded_chunks, rows.count},
             /*skip_validity=*/false, *layout.shredded,
             NextState(state.children[1], prev_shredded, typed_type));
}

void ColumnWriter::SealColumn(
  const duckdb::LogicalType& type, const WriteRows& rows, bool skip_validity,
  ColumnMeta& meta, ColumnWriteState& state,
  std::span<const std::unique_ptr<ListIngest>> ingest) {
  Claim(meta, type);
  if (type.id() == duckdb::LogicalTypeId::VARIANT) {
    SealVariant(type, rows, skip_validity, meta, state);
    return;
  }
  if (duckdb::GeoType::IsGeo(type)) {
    SealGeometry(type, rows, skip_validity, meta, state);
    return;
  }
  if (duckdb::StructType::IsStruct(type) ||
      type.id() == duckdb::LogicalTypeId::UNION) {
    SealStruct(type, rows, skip_validity, /*skip_field_validity=*/false, meta,
               state, ingest);
    return;
  }
  if (type.id() == duckdb::LogicalTypeId::ARRAY) {
    SealArray(type, rows, skip_validity, meta, state);
    return;
  }
  if (type.id() == duckdb::LogicalTypeId::LIST ||
      type.id() == duckdb::LogicalTypeId::MAP) {
    if (ingest.empty()) {
      SealList(type, rows, skip_validity, meta, state);
    } else {
      SealListParts(type, rows, skip_validity, *ingest.front(), meta, state);
    }
    return;
  }
  SealPlain(type, rows, skip_validity, meta, state);
}

void ColumnWriter::SealPlain(const duckdb::LogicalType& type,
                             const WriteRows& rows, bool skip_validity,
                             ColumnMeta& meta, ColumnWriteState& state) {
  const bool nulls_covered_by_data =
    Compress(type, rows, _method, state.tuning, meta.data,
             duckdb::BaseStatistics::CanHaveSum(type));
  if (skip_validity) {
    return;
  }
  if (nulls_covered_by_data) {
    EmitEmptyValidity(rows.count, meta.validity);
    return;
  }
  SealValidity(rows, meta.validity);
}

void MoveBlocksToRowGroup(ColumnMeta& meta) {
  if (!meta.row_groups.empty() || meta.data.empty()) {
    return;
  }
  auto& plain = meta.row_groups.emplace_back();
  plain.row_count = BlockRows(meta.data);
  plain.unshredded = std::make_unique<ColumnMeta>(ColumnMeta{
    .id = meta.id,
    .type = meta.type,
    .data = std::move(meta.data),
    .validity = std::move(meta.validity),
  });
}

ColumnMeta& ColumnWriter::PlainRows(ColumnMeta& meta, uint64_t rows) const {
  auto& rgs = meta.row_groups;
  if (rgs.empty()) {
    return meta;
  }
  if (rgs.back().shredded) {
    rgs.emplace_back().unshredded = std::make_unique<ColumnMeta>();
  }
  auto& blobs = rgs.back();
  blobs.row_count += rows;
  Claim(*blobs.unshredded, meta.type);
  return *blobs.unshredded;
}

void ColumnWriter::SealGeometry(const duckdb::LogicalType& type,
                                const WriteRows& rows, bool skip_validity,
                                ColumnMeta& meta, ColumnWriteState& state) {
  auto& rgs = meta.row_groups;
  if (rows.count == 0 && !rgs.empty()) {
    return;
  }
  state.shape_form =
    !HasVertices(rows,
                 LeastToShred<duckdb::GeometryMinimumShreddingSizeSetting>())
      ? ShapeForm::Undecided
    : RepeatsShapes(rows) ? ShapeForm::Blobs
                          : ShapeForm::Numbers;
  geo::ShapeCensus census;
  const auto shapes = state.shape_form == ShapeForm::Numbers
                        ? ShredChunks(rows, census)
                        : std::vector<geo::ShreddedRows>{};
  if (shapes.empty()) {
    const auto blobs = BlobChunks(rows, type);
    SealPlain(type, {blobs, rows.count}, skip_validity,
              PlainRows(meta, rows.count), state);
    return;
  }
  MoveBlocksToRowGroup(meta);
  const ColumnMeta* last_shapes = nullptr;
  const ColumnMeta* last_kinds = nullptr;
  const ColumnMeta* last_others = nullptr;
  if (!rgs.empty() && rgs.back().shredded) {
    last_shapes = rgs.back().shredded.get();
    last_kinds = rgs.back().kinds.get();
    last_others = rgs.back().unshredded.get();
  }
  state.children.resize(3);
  auto& rg = rgs.emplace_back();
  rg.row_count = rows.count;
  rg.zones = ShapeZones(type, rows, shapes);
  std::vector<WriteChunk> chunks;
  chunks.reserve(shapes.size());
  const auto part = [&](duckdb::Vector geo::ShreddedRows::* values) {
    chunks.clear();
    for (size_t i = 0; i != shapes.size(); ++i) {
      (shapes[i].*values).Flatten();
      chunks.push_back(RefChunk(shapes[i].*values, rows.chunks[i].count));
    }
    return WriteRows{chunks, rows.count};
  };
  const auto& shape_type = shapes.front().shapes.GetType();
  const bool skip_nulls = skip_validity && !census.others;
  auto& own_state = NextState(state.children[0], last_shapes, shape_type);
  rg.shredded = std::make_unique<ColumnMeta>();
  if (duckdb::StructType::IsStruct(shape_type)) {
    Claim(*rg.shredded, shape_type);
    SealStruct(shape_type, part(&geo::ShreddedRows::shapes), skip_nulls,
               /*skip_field_validity=*/true, *rg.shredded, own_state, {});
  } else {
    SealColumn(shape_type, part(&geo::ShreddedRows::shapes), skip_nulls,
               *rg.shredded, own_state);
  }
  const auto kind = static_cast<uint8_t>(std::countr_zero(census.codes));
  if (census.Uniform() && geo::IsLayoutOf(geo::LayoutOf(shape_type), kind)) {
    rg.kind = kind;
  } else {
    const duckdb::LogicalType kind_type{duckdb::LogicalType::UTINYINT};
    rg.kinds = std::make_unique<ColumnMeta>();
    SealColumn(kind_type, part(&geo::ShreddedRows::kinds),
               /*skip_validity=*/true, *rg.kinds,
               NextState(state.children[1], last_kinds, kind_type));
  }
  if (census.others) {
    rg.unshredded = std::make_unique<ColumnMeta>();
    Claim(*rg.unshredded, type);
    SealPlain(type, part(&geo::ShreddedRows::others), /*skip_validity=*/false,
              *rg.unshredded, NextState(state.children[2], last_others, type));
  }
}

bool StagingBudget::Grow(uint64_t staged_bytes, uint64_t chunks) {
  if (!_memory || chunks == 0) {
    return true;
  }
  const auto next = staged_bytes + staged_bytes / chunks;
  if (next <= _admitted + _extra) {
    return true;
  }
  const auto more = next - _admitted - _extra;
  if (!_memory->TryHold(more)) {
    return false;
  }
  _extra += more;
  return true;
}

void StagingBudget::Sealed(uint64_t staged_bytes, uint64_t rows) noexcept {
  if (!_memory) {
    return;
  }
  SDB_ASSERT(rows != 0);
  if (rows >= STANDARD_VECTOR_SIZE) {
    _row_bytes->store(math::DivCeil64(staged_bytes, rows),
                      std::memory_order_relaxed);
  }
  if (_extra != 0) {
    _memory->Release(std::exchange(_extra, 0));
  }
}

ColumnWriter::ColumnWriter(ColWriter& owner, field_id id,
                           duckdb::LogicalType type,
                           const ColumnWriterOptions& options, bool deferred,
                           uint64_t first_row)
  : _owner{&owner},
    _id{id},
    _type{std::move(type)},
    _options{options},
    _deferred{deferred},
    _row_start{first_row} {
  if (_type.id() == duckdb::LogicalTypeId::VARIANT) {
    if (const auto forced = SDB_FAILURE_VALUE("force_variant_shredding")) {
      _force_variant_shredding =
        duckdb::VariantShredding::ForcedShreddingType(*forced);
    }
  }
  _meta.id = _id;
  _meta.type = _type;
  _meta.compression_level = _options.codec_params.compression_level;
  if (_options.distinct != DistinctStats::None) {
    _meta.distinct = std::make_shared<duckdb::DistinctStatistics>();
  }
  OpenRowGroup();
  _staged_type = _type;
  if (options.distinct != DistinctStats::None || deferred) {
    return;
  }
  if (_type.InternalType() == duckdb::PhysicalType::LIST) {
    _ingest.emplace_back(std::make_unique<ListIngest>(_type, /*borrow=*/false));
    _staged_type = duckdb::LogicalType::BOOLEAN;
    return;
  }
  if (_type.id() != duckdb::LogicalTypeId::STRUCT) {
    return;
  }
  const auto& fields = duckdb::StructType::GetChildTypes(_type);
  for (size_t i = 0; i < fields.size(); ++i) {
    if (fields[i].second.InternalType() != duckdb::PhysicalType::LIST) {
      continue;
    }
    _ingest.resize(fields.size());
    _ingest[i] =
      std::make_unique<ListIngest>(fields[i].second, /*borrow=*/false);
  }
}

void ColumnWriter::Reorder(std::span<const uint32_t> new2old) {
  SDB_ASSERT(_deferred && _row_start == 0 && _ingest.empty());
  SDB_ASSERT(new2old.empty() || _staged_rows == new2old.size());
  if (new2old.empty()) {
    return;
  }
  const auto rows = static_cast<duckdb::idx_t>(_staged_rows);
  auto staged = std::exchange(_staged, {});
  auto caches = std::exchange(_staged_caches, {});
  const auto chunks = std::exchange(_staged_chunks, 0);
  _staged_rows = 0;
  _full_chunk_bytes = 0;
  duckdb::Vector all{_type, rows};
  duckdb::idx_t at = 0;
  for (duckdb::idx_t c = 0; c != chunks; ++c) {
    CertifyPayloads(staged[c].data);
    duckdb::ImmutableStrings::Copy(staged[c].data, all, staged[c].count, 0, at);
    at += staged[c].count;
  }
  duckdb::FlatVector::SetSize(all, rows);
  staged.clear();
  caches.clear();
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (duckdb::idx_t first = 0; first < rows; first += STANDARD_VECTOR_SIZE) {
    const auto n = std::min<duckdb::idx_t>(STANDARD_VECTOR_SIZE, rows - first);
    for (duckdb::idx_t i = 0; i != n; ++i) {
      sel.set_index(i, new2old[first + i]);
    }
    const duckdb::Vector slice{all, sel, n};
    Stage(_staged_type, n,
          [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
            duckdb::ImmutableStrings::Copy(slice, back.data, off + take,
                                           /*source_offset=*/off,
                                           /*target_offset=*/back.count);
          });
  }
}

void ColumnWriter::OpenRowGroup() noexcept {
  _rg_rows = _owner->RowGroupRows(_row_start, _options.row_group_size);
}

WriteChunk& ColumnWriter::OpenChunk(const duckdb::LogicalType& type) {
  auto* open = _staged_chunks != 0 && _staged[_staged_chunks - 1].count <
                                        duckdb::idx_t{STANDARD_VECTOR_SIZE}
                 ? &_staged[_staged_chunks - 1]
                 : nullptr;
  if (open && open->data.GetType() == type) {
    return *open;
  }
  if (!_deferred && !_budget.Grow(StagedBytes(), _staged_chunks)) {
    SealRowGroup();
  } else if (open) {
    CloseChunk(*open);
  }
  SDB_ASSERT(!_deferred || _staged_chunks == _staged.size());
  return NextChunk(type);
}

WriteChunk& ColumnWriter::NextChunk(const duckdb::LogicalType& type) {
  if (_staged_chunks != _staged.size() &&
      _staged[_staged_chunks].data.GetType() != type) {
    while (_staged_chunks != _staged.size()) {
      _staged.pop_back();
      _staged_caches.pop_back();
    }
  }
  if (_staged_chunks == _staged.size()) {
    auto& alloc = duckdb::Allocator::DefaultAllocator();
    auto& cache =
      _staged_caches.emplace_back(alloc, type, STANDARD_VECTOR_SIZE);
    _staged.push_back(WriteChunk{duckdb::Vector{cache}, 0});
  }
  auto& chunk = _staged[_staged_chunks];
  chunk.data.ResetFromCache(_staged_caches[_staged_chunks]);
  chunk.count = 0;
  duckdb::FlatVector::ValidityMutable(chunk.data)
    .SetAllValid(STANDARD_VECTOR_SIZE);
  ++_staged_chunks;
  return chunk;
}

void ColumnWriter::CloseChunk(WriteChunk& chunk) {
  DropAllValidMask(chunk);
  _full_chunk_bytes += chunk.data.GetAllocationSize();
}

template<typename Fill>
void ColumnWriter::Stage(const duckdb::LogicalType& type, uint64_t count,
                         Fill&& fill) {
  uint64_t off = 0;
  while (off < count) {
    auto& back = OpenChunk(type);
    const uint64_t rg_room =
      _deferred ? STANDARD_VECTOR_SIZE : _rg_rows - _staged_rows;
    const auto take = static_cast<duckdb::idx_t>(std::min(
      {count - off, STANDARD_VECTOR_SIZE - uint64_t{back.count}, rg_room}));
    fill(back, static_cast<duckdb::idx_t>(off), take);
    back.count += take;
    if (back.count == duckdb::idx_t{STANDARD_VECTOR_SIZE}) {
      CloseChunk(back);
    }
    duckdb::FlatVector::SetSize(back.data, back.count);
    _staged_rows += take;
    off += take;
    if (!_deferred && _staged_rows == _rg_rows) {
      SealRowGroup();
    }
  }
}

void ColumnWriter::AppendList(const duckdb::Vector& vec, duckdb::idx_t count) {
  duckdb::UnifiedVectorFormat rows;
  vec.ToUnifiedFormat(rows);
  Stage(_staged_type, count,
        [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
          duckdb::FlatVector::ValidityMutable(back.data).CopySel(
            rows.validity, *rows.sel, off, back.count, take);
          _ingest.front()->Add(vec, off, take);
        });
}

void ColumnWriter::AppendStruct(const duckdb::Vector& vec,
                                duckdb::idx_t count) {
  duckdb::UnifiedVectorFormat rows;
  vec.ToUnifiedFormat(rows);
  const auto& fields = duckdb::StructVector::GetEntries(vec);
  _field_rows.resize(fields.size());
  for (size_t i = 0; i < fields.size(); ++i) {
    if (_ingest[i]) {
      fields[i].ToUnifiedFormat(_field_rows[i]);
    }
  }
  Stage(_staged_type, count,
        [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
          duckdb::FlatVector::ValidityMutable(back.data).CopySel(
            rows.validity, *rows.sel, off, back.count, take);
          auto& staged = duckdb::StructVector::GetEntries(back.data);
          for (size_t i = 0; i < fields.size(); ++i) {
            if (!_ingest[i]) {
              duckdb::ImmutableStrings::Copy(fields[i], staged[i], off + take,
                                             /*source_offset=*/off,
                                             /*target_offset=*/back.count);
              continue;
            }
            duckdb::FlatVector::ValidityMutable(staged[i]).CopySel(
              _field_rows[i].validity, *_field_rows[i].sel, off, back.count,
              take);
            _ingest[i]->Add(fields[i], off, take);
          }
        });
}

void ColumnWriter::AppendShapes(const duckdb::Vector& vec,
                                duckdb::idx_t count) {
  const geo::ShapeBatch batch{vec, count};
  _staged_vertices += batch.Vertices();
  auto& form = _state.shape_form;
  if (form == ShapeForm::Undecided &&
      std::max(_staged_rows + count, _staged_vertices) >=
        LeastToShred<duckdb::GeometryMinimumShreddingSizeSetting>()) {
    ShapeSample sample;
    for (const auto& chunk : Staged()) {
      sample.Add(chunk.data, chunk.count);
    }
    sample.Add(vec, count);
    form = sample.Repeats() ? ShapeForm::Blobs : ShapeForm::Numbers;
  }
  const auto* open =
    _staged_chunks != 0 ? &_staged[_staged_chunks - 1] : nullptr;
  if (open && open->count == duckdb::idx_t{STANDARD_VECTOR_SIZE}) {
    open = nullptr;
  }
  const bool open_holds_shapes = open && HoldsShapes(*open);
  if (form != ShapeForm::Numbers && !open_holds_shapes &&
      vec.GetVectorType() != duckdb::VectorType::SHREDDED_VECTOR) {
    AppendValues(vec, count);
    return;
  }
  _staged_layout = geo::WidestLayout(_staged_layout, batch.Layout());
  if (open_holds_shapes) {
    _staged_layout = geo::WidestLayout(
      _staged_layout,
      geo::LayoutOf(geo::ShreddedRows{open->data}.shapes.GetType()));
  }
  const auto& type =
    geo::ShreddedType(_type, _staged_layout.lists,
                      duckdb::GeometryAxes::Of(_staged_layout.vertex));
  if (open && open->data.GetType() != type) {
    WidenOpenChunk(type);
  }
  Stage(type, count,
        [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
          batch.AppendTo(back.data, back.count, off, take);
        });
}

void ColumnWriter::WidenOpenChunk(const duckdb::LogicalType& type) {
  const auto narrow = std::move(_staged[--_staged_chunks]);
  const auto narrow_cache = std::move(_staged_caches[_staged_chunks]);
  auto& wide = NextChunk(type);
  geo::ShapeBatch{narrow.data, narrow.count}.AppendTo(wide.data, 0, 0,
                                                      narrow.count);
  wide.count = narrow.count;
  duckdb::FlatVector::SetSize(wide.data, wide.count);
}

void ColumnWriter::Append(const duckdb::Vector& vec, duckdb::idx_t count) {
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  if (IngestsList()) {
    AppendList(vec, count);
    return;
  }
  if (!_ingest.empty()) {
    AppendStruct(vec, count);
    return;
  }
  if (duckdb::GeoType::IsGeo(_type) && !_deferred &&
      _options.distinct == DistinctStats::None) {
    AppendShapes(vec, count);
  } else {
    AppendValues(vec, count);
  }
}

void ColumnWriter::AppendValues(const duckdb::Vector& vec,
                                duckdb::idx_t count) {
  Stage(_staged_type, count,
        [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
          if (_deferred) {
            duckdb::VectorOperations::Copy(vec, back.data, off + take,
                                           /*source_offset=*/off,
                                           /*target_offset=*/back.count);
          } else {
            duckdb::ImmutableStrings::Copy(vec, back.data, off + take,
                                           /*source_offset=*/off,
                                           /*target_offset=*/back.count);
          }
          if (_type.id() == duckdb::LogicalTypeId::ARRAY) {
            ZeroNullArrays(back.data, back.count, take);
          }
        });
}

void ColumnWriter::Append(uint64_t start_row, const duckdb::Vector& vec,
                          duckdb::idx_t count) {
  PadNullsTo(start_row);
  Append(vec, count);
}

void ColumnWriter::PadNullsTo(uint64_t target_row) {
  uint64_t current = _row_start + _staged_rows;
  if (current >= target_row) {
    return;
  }
  if (_type.IsNested()) {
    Stage(_staged_type, target_row - current,
          [&](WriteChunk& back, duckdb::idx_t, duckdb::idx_t take) {
            duckdb::FlatVector::SetNulls(back.data, back.count,
                                         back.count + take);
            for (auto& ingest : _ingest) {
              if (ingest) {
                ingest->AddNulls(take);
              }
            }
          });
    return;
  }
  if (!_null_pad) {
    _null_pad = std::make_unique<duckdb::Vector>(
      _type, STANDARD_VECTOR_SIZE,
      duckdb::VectorDataInitialization::ZERO_INITIALIZE);
    duckdb::FlatVector::ValidityMutable(*_null_pad)
      .SetAllInvalid(STANDARD_VECTOR_SIZE);
  }
  while (current < target_row) {
    const auto n =
      std::min<uint64_t>(target_row - current, STANDARD_VECTOR_SIZE);
    duckdb::FlatVector::SetSize(*_null_pad, static_cast<duckdb::idx_t>(n));
    Append(*_null_pad, static_cast<duckdb::idx_t>(n));
    current += n;
  }
}

bool ColumnWriter::CopiesBlocks(const ColumnReader& column,
                                const duckdb::LogicalType& type,
                                const ColumnWriterOptions& options) {
  if (options.distinct != DistinctStats::None || column.Type() != type ||
      column.CompressionLevel() != options.codec_params.compression_level) {
    return false;
  }
  if (type.id() == duckdb::LogicalTypeId::ARRAY) {
    const auto& elements = *column.Child();
    return CopyableType(elements.Type()) && CopyableWithoutNulls(column) &&
           CopyableWithoutNulls(elements) &&
           absl::c_any_of(elements.DataBlocks(), SelfContained);
  }
  if (const auto* shapes = column.ShreddedGeometry()) {
    SDB_ASSERT(absl::c_any_of(shapes->Metas(), [](const RowGroupMeta& rg) {
      return rg.shredded != nullptr;
    }));
    return !(options.skip_validity && column.MergedStatistics().CanHaveNull());
  }
  return CopyableType(type) && !column.InMemory() && !column.Patched() &&
         !(options.skip_validity && column.HasValidity()) &&
         absl::c_any_of(column.DataBlocks(), SelfContained);
}

duckdb::CompressionType ColumnWriter::ForcedMethod() const {
  return _options.compression == COMPRESSION_AUTO
           ? ForcedBySetting(Runtime::Get().Config())
           : _options.compression;
}

duckdb::CompressionType ColumnWriter::ForcedCodec() const {
  const auto forced = ForcedMethod();
  if (forced == COMPRESSION_AUTO) {
    return forced;
  }
  const auto physical =
    _type.id() == duckdb::LogicalTypeId::ARRAY
      ? duckdb::ArrayType::GetChildType(_type).InternalType()
      : _type.InternalType();
  if (physical == duckdb::PhysicalType::VARCHAR &&
      forced != COMPRESSION_UNCOMPRESSED) {
    return codecs::IsText(forced) ? forced : COMPRESSION_AUTO;
  }
  return codecs::GetCodec(forced, physical) ? forced : COMPRESSION_AUTO;
}

ColumnReader::ScanState& ColumnSource::ScanAt(uint64_t row) {
  if (!_scan || row < _column->GatherCursor(*_scan)) {
    _scan.emplace(_column->InitScan(*_ctx));
  }
  if (const uint64_t cur = _column->GatherCursor(*_scan); row > cur) {
    _column->Skip(*_scan, static_cast<duckdb::idx_t>(row - cur));
  }
  return *_scan;
}

duckdb::Vector& ColumnSource::Batch() {
  if (!_batch) {
    _batch.emplace(_column->Type());
  }
  return _batch->Reset();
}

void ColumnWriter::CopyBlock(const ColumnBlockMeta& block, ReadContext& source,
                             std::vector<ColumnBlockMeta>& sink) {
  ColumnBlockMeta m{
    .statistics = block.statistics.Copy(),
    .tuple_count = block.tuple_count,
    .codec = block.codec,
  };
  auto& out = WriteCtx().Blocks();
  if (block.shared_size != 0) {
    if (_shared_source != &source || _shared_from != block.shared_offset) {
      _shared_to =
        AppendBytes(source, block.shared_offset, block.shared_size, out);
      _shared_source = &source;
      _shared_from = block.shared_offset;
    }
    m.shared_offset = _shared_to;
    m.shared_size = block.shared_size;
  }
  if (block.byte_size != 0) {
    m.file_offset =
      AppendBytes(source, block.file_offset, block.byte_size, out);
    m.byte_size = block.byte_size;
  }
  sink.push_back(std::move(m));
}

bool ColumnWriter::CopyBlocks(std::span<const ColumnBlockMeta> blocks,
                              ReadContext& source,
                              std::vector<ColumnBlockMeta>& sink,
                              absl::FunctionRef<bool()> progress) {
  BlockReadAhead ahead{source, blocks};
  for (size_t i = 0; i != blocks.size(); ++i) {
    if (!progress()) {
      return false;
    }
    ahead.At(i);
    CopyBlock(blocks[i], source, sink);
  }
  return true;
}

bool ColumnWriter::CopyColumn(const ColumnMeta& from, ColumnMeta& to,
                              ReadContext& source,
                              absl::FunctionRef<bool()> progress) {
  SDB_ASSERT(from.row_groups.empty() && from.list_parts.empty());
  Claim(to, from.type);
  if (!CopyBlocks(from.data, source, to.data, progress) ||
      !CopyBlocks(from.validity, source, to.validity, progress)) {
    return false;
  }
  to.children.resize(from.children.size());
  for (size_t i = 0; i != from.children.size(); ++i) {
    if (!CopyColumn(from.children[i], to.children[i], source, progress)) {
      return false;
    }
  }
  return true;
}

bool ColumnWriter::CopyRowGroup(const RowGroupMeta& from, ReadContext& source,
                                absl::FunctionRef<bool()> progress) {
  SealRowGroup();
  MoveBlocksToRowGroup(_meta);
  auto& to = _meta.row_groups.emplace_back();
  to.row_count = from.row_count;
  to.kind = from.kind;
  to.zones.reserve(from.zones.size());
  for (const auto& zone : from.zones) {
    to.zones.push_back({zone.statistics.Copy(), zone.row_count});
  }
  for (const auto part : {&RowGroupMeta::unshredded, &RowGroupMeta::shredded,
                          &RowGroupMeta::kinds}) {
    if (!(from.*part)) {
      continue;
    }
    to.*part = std::make_unique<ColumnMeta>();
    if (!CopyColumn(*(from.*part), *(to.*part), source, progress)) {
      return false;
    }
  }
  _row_start += from.row_count;
  OpenRowGroup();
  return true;
}

void BlockReadAhead::At(size_t block) {
  if (!_file || block < _next || _end == _blocks.size()) {
    return;
  }
  std::vector<duckdb::FileRange> ranges;
  uint64_t bytes = 0;
  auto shared = std::numeric_limits<uint64_t>::max();
  const auto from = std::max(block, _end);
  auto end = from;
  for (; end != _blocks.size() && bytes < kWindow; ++end) {
    const auto& m = _blocks[end];
    if (m.shared_size != 0 && m.shared_offset != shared) {
      shared = m.shared_offset;
      ranges.push_back({.offset = m.shared_offset, .size = m.shared_size});
      bytes += m.shared_size;
    }
    if (m.byte_size != 0) {
      ranges.push_back({.offset = m.file_offset, .size = m.byte_size});
      bytes += m.byte_size;
    }
  }
  _next = from + (end - from) / 2;
  _end = end;
  _file->Prefetch(ranges);
}

bool ColumnWriter::ValidityCopyable(const ColumnReader& column, uint64_t first,
                                    uint64_t end) const noexcept {
  const auto* validity = column.Validity();
  if (_options.skip_validity || !validity) {
    return true;
  }
  const auto blocks = validity->DataBlocks();
  for (auto v = validity->Locate(first).block; v < blocks.size(); ++v) {
    const auto v_first = validity->DataBlockFirstRow(v);
    if (v_first >= end) {
      break;
    }
    const auto v_end = v_first + blocks[v].tuple_count;
    if (!EmptyValidity(blocks[v]) &&
        (v_first < first || v_end > end || !SelfContained(blocks[v]))) {
      return false;
    }
  }
  return true;
}

void ColumnWriter::CopyValidity(const ColumnReader& column, ReadContext& source,
                                uint64_t first, uint64_t end,
                                std::vector<ColumnBlockMeta>& sink) {
  if (_options.skip_validity) {
    return;
  }
  const auto* validity = column.Validity();
  if (!validity) {
    EmitEmptyValidity(end - first, sink);
    return;
  }
  const auto blocks = validity->DataBlocks();
  const auto begin = validity->Locate(first).block;
  auto stop = begin;
  while (stop < blocks.size() && validity->DataBlockFirstRow(stop) < end) {
    ++stop;
  }
  BlockReadAhead ahead{source, blocks.subspan(begin, stop - begin)};
  for (auto v = begin; v < stop; ++v) {
    ahead.At(v - begin);
    const auto v_first = validity->DataBlockFirstRow(v);
    const auto v_end = v_first + blocks[v].tuple_count;
    if (v_first >= first && v_end <= end) {
      CopyBlock(blocks[v], source, sink);
    } else {
      SDB_ASSERT(EmptyValidity(blocks[v]));
      EmitEmptyValidity(std::min(v_end, end) - std::max(v_first, first), sink);
    }
  }
}

bool ColumnWriter::DecodeRows(ColumnSource& from, uint64_t first,
                              uint64_t count,
                              absl::FunctionRef<bool()> progress) {
  const auto& column = from.Column();
  auto& state = from.ScanAt(first);
  for (uint64_t done = 0; done < count;) {
    if (!progress()) {
      return false;
    }
    const auto take = static_cast<duckdb::idx_t>(
      std::min<uint64_t>(count - done, STANDARD_VECTOR_SIZE));
    auto& batch = from.Batch();
    column.Scan(state, batch, take);
    Append(batch, take);
    done += take;
  }
  return true;
}

bool ColumnWriter::CopyRows(uint64_t start_row, ColumnSource& from,
                            uint64_t first, uint64_t count,
                            absl::FunctionRef<bool()> progress) {
  const auto& column = from.Column();
  SDB_ASSERT(_row_start + _staged_rows <= start_row);
  SDB_ASSERT(first + count <= column.RowCount());
  PadNullsTo(start_row);
  _shared_source = nullptr;
  if (count == 0) {
    return true;
  }

  if (_deferred || !CopiesBlocks(column, _type, _options)) {
    return DecodeRows(from, first, count, progress);
  }
  const auto* shapes = column.ShreddedGeometry();
  if (!shapes) {
    return CopyStored(from, column, 0, first, count, progress);
  }
  const bool keeps_codecs = ForcedMethod() == COMPRESSION_AUTO;
  const auto end = first + count;
  while (first != end) {
    const auto rg = shapes->RowGroupSpan(first);
    const auto& meta = shapes->Metas()[rg.block];
    const auto rows = std::min<uint64_t>(end, rg.end) - first;
    const bool done = [&] {
      if (!meta.shredded) {
        return CopyStored(from, shapes->Blobs(rg.block), rg.begin,
                          first - rg.begin, rows, progress);
      }
      if (keeps_codecs && rows == meta.row_count &&
          rows <= _rg_rows - _staged_rows) {
        return CopyRowGroup(meta, from.Context(), progress);
      }
      return DecodeRows(from, first, rows, progress);
    }();
    if (!done) {
      return false;
    }
    first += rows;
  }
  return true;
}

bool ColumnWriter::CopyStored(ColumnSource& from, const ColumnReader& column,
                              uint64_t base, uint64_t first, uint64_t count,
                              absl::FunctionRef<bool()> progress) {
  auto& source = from.Context();
  const auto* elements =
    _type.id() == duckdb::LogicalTypeId::ARRAY ? column.Child() : nullptr;
  const auto& data = elements ? *elements : column;
  const auto blocks = data.DataBlocks();
  const uint64_t row_width = elements ? duckdb::ArrayType::GetSize(_type) : 1;
  const auto forced = ForcedCodec();
  const auto copyable = [&](size_t block) {
    const auto block_first = data.DataBlockFirstRow(block);
    return SelfContained(blocks[block]) && InCodec(forced, blocks[block]) &&
           (elements ||
            ValidityCopyable(column, block_first,
                             block_first + blocks[block].tuple_count));
  };
  const auto end = first + count;
  const auto first_value = first * row_width;
  const auto end_value = end * row_width;
  auto written = first;
  for (auto next = data.Locate(first_value).block; next < blocks.size();) {
    const auto block = next++;
    const auto block_first = data.DataBlockFirstRow(block);
    const auto block_end = block_first + blocks[block].tuple_count;
    if (block_first >= end_value) {
      break;
    }
    if (block_first < first_value || block_end > end_value ||
        block_first % row_width != 0 || !copyable(block)) {
      continue;
    }

    const auto copy_first = block_first / row_width;
    if (written < copy_first) {
      if (!DecodeRows(from, base + written, copy_first - written, progress)) {
        return false;
      }
      written = copy_first;
    }
    const auto limit =
      (written + std::min(end - written, _rg_rows - _staged_rows)) * row_width;
    if (block_end > limit) {
      continue;
    }

    auto copy_end = block_end % row_width == 0 ? block_end : block_first;
    auto stop = copy_end == block_end ? next : block;
    for (auto i = next; i < blocks.size(); ++i) {
      const auto value_end = data.DataBlockFirstRow(i) + blocks[i].tuple_count;
      if (value_end > limit || !copyable(i)) {
        break;
      }
      if (value_end % row_width == 0) {
        copy_end = value_end;
        stop = i + 1;
      }
    }
    if (copy_end == block_first) {
      continue;
    }

    SealRowGroup();
    const auto copy_end_row = copy_end / row_width;
    const auto rows = copy_end_row - copy_first;
    auto& target = PlainRows(_meta, rows);
    auto* sink = &target.data;
    if (elements) {
      target.children.resize(1);
      auto& child = target.children.front();
      child.id = _id;
      child.type = elements->Type();
      sink = &child.data;
    }
    if (!CopyBlocks(blocks.subspan(block, stop - block), source, *sink,
                    progress)) {
      return false;
    }
    if (elements) {
      if (!_options.skip_validity) {
        EmitEmptyValidity(rows, target.validity);
      }
      EmitEmptyValidity(rows * row_width, target.children.front().validity);
    } else {
      CopyValidity(column, source, copy_first, copy_end_row, target.validity);
    }
    _row_start += rows;
    OpenRowGroup();
    written = copy_end_row;
    next = stop;
  }
  return written >= end ||
         DecodeRows(from, base + written, end - written, progress);
}

void ColumnWriter::SealStaged(const WriteRows& rows) {
  SealColumn(_type, rows, _options.skip_validity, _meta, _state, _ingest);
  _row_start += rows.count;
}

void ColumnWriter::SealRowGroup() {
  if (_staged_rows == 0) {
    return;
  }
  _budget.Sealed(StagedBytes(), _staged_rows);
  std::span<WriteChunk> chunks{_staged.data(), _staged_chunks};
  DropAllValidMask(chunks.back());
  if (_options.distinct != DistinctStats::None) {
    for (auto& chunk : chunks) {
      UpdateDistinct(*_meta.distinct, _options.distinct, chunk.data,
                     chunk.count, _distinct_hashes);
    }
  }
  const auto& config = Runtime::Get().Config();
  _global_method = ForcedBySetting(config);
  _method = _options.compression == COMPRESSION_AUTO ? _global_method
                                                     : _options.compression;
  _disabled.reset();
  for (const auto disabled : config.GetDisabledCompressionMethods()) {
    if (codecs::IsCodec(disabled)) {
      _disabled.set(std::to_underlying(disabled));
    }
  }
  if (!_deferred) {
    SealStaged({chunks, _staged_rows});
  } else {
    const size_t per_seal = std::max<size_t>(
      1, size_t{_options.row_group_size} / size_t{STANDARD_VECTOR_SIZE});
    for (size_t begin = 0; begin < chunks.size(); begin += per_seal) {
      WriteRows slice{
        chunks.subspan(begin, std::min(per_seal, chunks.size() - begin))};
      for (const auto& chunk : slice.chunks) {
        slice.count += chunk.count;
      }
      SealStaged(slice);
    }
  }
  for (duckdb::idx_t c = 0; c != _staged_chunks; ++c) {
    _staged[c].data.ResetFromCache(_staged_caches[c]);
  }
  _staged_chunks = 0;
  _staged_rows = 0;
  _full_chunk_bytes = 0;
  _staged_vertices = 0;
  _staged_layout = {};
  OpenRowGroup();
}

std::vector<WriteChunk> ColumnWriter::Snapshot(uint64_t rows) const {
  SDB_ASSERT(_deferred && _row_start == 0);
  std::vector<WriteChunk> chunks;
  auto left = std::min(rows, _staged_rows);
  for (size_t i = 0; i < _staged_chunks && left != 0; ++i) {
    const auto& chunk = _staged[i];
    const auto take =
      static_cast<duckdb::idx_t>(std::min<uint64_t>(left, chunk.count));
    if (take == duckdb::idx_t{STANDARD_VECTOR_SIZE}) {
      chunks.push_back(WriteChunk{duckdb::Vector::Ref(chunk.data), take});
    } else {
      duckdb::Vector copy{_type, take};
      duckdb::VectorOperations::Copy(chunk.data, copy, take, 0, 0);
      duckdb::FlatVector::SetSize(copy, take);
      chunks.push_back(WriteChunk{std::move(copy), take});
    }
    left -= take;
  }
  return chunks;
}

size_t ColumnWriter::StagedBytes() const noexcept {
  size_t bytes = _full_chunk_bytes;
  for (const auto& ingest : _ingest) {
    if (ingest) {
      bytes += ingest->Bytes();
    }
  }
  if (_staged_chunks != 0) {
    const auto& last = _staged[_staged_chunks - 1];
    if (last.count < duckdb::idx_t{STANDARD_VECTOR_SIZE}) {
      bytes += last.data.GetAllocationSize();
    }
  }
  return bytes;
}

void ColumnWriter::SetDistinct(
  std::shared_ptr<duckdb::DistinctStatistics> distinct) {
  _meta.distinct = std::move(distinct);
  _options.distinct = DistinctStats::None;
}

void UpdateDistinct(duckdb::DistinctStatistics& distinct, DistinctStats mode,
                    const duckdb::Vector& values, duckdb::idx_t count,
                    duckdb::Vector& hashes) {
  SDB_ASSERT(mode != DistinctStats::None);
  if (!hashes.GetBufferRef()) {
    hashes.Initialize(duckdb::VectorDataInitialization::UNINITIALIZED,
                      STANDARD_VECTOR_SIZE);
  }
  if (mode == DistinctStats::Exact) {
    distinct.Update(values, count, hashes);
  } else {
    distinct.UpdateSample(values, count, hashes);
  }
}

}  // namespace irs
