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

#include <algorithm>
#include <limits>
#include <memory>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/shredding_stats.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs {
namespace {

constexpr uint64_t kRowsInABox = 16384;

uint64_t MostRowsOfAPart(const duckdb::LogicalType& type) noexcept {
  return type.id() == duckdb::LogicalTypeId::GEOMETRY
           ? kRowsInABox
           : std::numeric_limits<uint64_t>::max();
}

}  // namespace

uint64_t CopyBytes(ReadContext& source, uint64_t offset, uint64_t size,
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

namespace {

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

constexpr size_t kMostPieces = size_t{1} << 17;
constexpr uint64_t kLeastPerPool = 16;

size_t RowGroupsOf(const ColumnMeta& column) {
  if (!column.data.empty()) {
    return column.data.size();
  }
  if (!column.variant_rgs.empty()) {
    return column.variant_rgs.size();
  }
  if (!column.validity.empty()) {
    return column.validity.size();
  }
  return column.children.empty() ? 0 : RowGroupsOf(column.children.front());
}

uint64_t RowsIn(const ColumnMeta& column, size_t group) {
  if (!column.data.empty()) {
    return column.data[group].tuple_count;
  }
  if (!column.variant_rgs.empty()) {
    return column.variant_rgs[group].row_count;
  }
  if (!column.validity.empty()) {
    return column.validity[group].tuple_count;
  }
  const auto rows = RowsIn(column.children.front(), group);
  return column.type.id() == duckdb::LogicalTypeId::ARRAY
           ? rows / duckdb::ArrayType::GetSize(column.type)
           : rows;
}

template<typename F>
void ForEachBlock(const ColumnMeta& column, size_t group, F&& f) {
  if (!column.data.empty()) {
    f(column.data[group]);
  }
  if (!column.validity.empty()) {
    f(column.validity[group]);
  }
  for (const auto& child : column.children) {
    ForEachBlock(child, group, f);
  }
  if (!column.variant_rgs.empty()) {
    const auto& layout = column.variant_rgs[group];
    ForEachBlock(*layout.unshredded, 0, f);
    if (layout.shredded) {
      ForEachBlock(*layout.shredded, 0, f);
    }
  }
}

bool IsNested(const duckdb::LogicalType& type) {
  switch (type.InternalType()) {
    case duckdb::PhysicalType::LIST:
    case duckdb::PhysicalType::STRUCT:
    case duckdb::PhysicalType::ARRAY:
      return true;
    default:
      return false;
  }
}

bool Relates(codecs::Kind kind) noexcept {
  return kind == codecs::Kind::Numbers || kind == codecs::Kind::Texts ||
         kind == codecs::Kind::Plain;
}

void EmitAllValid(uint64_t rows, std::vector<ColumnBlockMeta>& sink) {
  const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
  ColumnBlockMeta m{duckdb::BaseStatistics::CreateEmpty(type)};
  m.statistics.AddCounts(0, rows);
  m.tuple_count = rows;
  m.codec = codecs::GetCodec(codecs::Kind::Nulls, type.InternalType());
  sink.push_back(std::move(m));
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

Compression ColumnWriter::ForStorage() const noexcept {
  return _options.compression.For(_owner->Remote());
}

ColumnBlockMeta& ColumnWriter::PutPart(const duckdb::LogicalType& type,
                                       codecs::WrittenPart written,
                                       uint64_t rows,
                                       const encoding::Buffer& bytes,
                                       const ColumnWriteState& state,
                                       std::vector<ColumnBlockMeta>& sink) {
  auto& block = sink.emplace_back(ColumnBlockMeta{
    .statistics = std::move(written.stats),
    .tuple_count = rows,
    .codec = codecs::GetCodec(written.kind, type.InternalType()),
    .runs = written.kind == codecs::Kind::Constant ? 1 : written.runs,
  });
  SDB_ASSERT(block.codec);
  const size_t front_size =
    written.kind == codecs::Kind::Texts ? written.front_size : bytes.size();
  if (Relates(written.kind) && rows == _related_rows &&
      _options.compression.kind != CompressionKind::None) {
    codecs::EncodedPart part{
      .physical = type.InternalType(),
      .kind = written.kind,
      .compression = ForStorage(),
      .rows = rows,
      .size = bytes.size(),
      .front_size = front_size,
      .bytes = encoding::Buffer(bytes.size() + encoding::kReadSlack),
      .pieces = state.pieces ? state.pieces->Fingerprint() : 0,
      .list = written.list,
    };
    absl::c_copy(bytes, part.bytes.begin());
    codecs::SetBounds(part, block.statistics);
    const uint64_t place =
      _owner->PlaceOf(_id) << 32 |
      _sinks.try_emplace(&sink, _sinks.size()).first->second;
    _column.placed.push_back(
      {&sink, sink.size() - 1,
       &_owner->Parts().Add(_row_group, place, std::move(part))});
  } else if (!bytes.empty()) {
    const std::string_view part{reinterpret_cast<const char*>(bytes.data()),
                                bytes.size()};
    block.file_offset = WriteCtx().Blocks().AppendAligned({&part, 1});
    block.byte_size = part.size();
    block.front_size = front_size;
    block.list = written.list;
  }
  return block;
}

void ColumnWriter::WriteCollected(const duckdb::LogicalType& type,
                                  codecs::RowCollector& collector,
                                  uint64_t rows, ColumnWriteState& state,
                                  std::vector<ColumnBlockMeta>& sink) {
  codecs::EncoderPool::Lease encoder{WriteCtx().Encoders()};
  auto& pool = state.pieces;
  const size_t uses = pool ? pool->Uses() : 0;
  encoder->bytes.clear();
  auto written = collector.Write({
    .compression = ForStorage(),
    .encoder = *encoder,
    .pieces = pool,
  });
  PutPart(type, std::move(written), rows, encoder->bytes, state, sink);
  if (!pool || pool->Uses() == uses) {
    return;
  }
  _pool_uses.push_back({pool.get(), &sink, sink.size() - 1});
  if (pool->Size() > kMostPieces) {
    WritePool(*pool);
    pool.reset();
  }
}

void ColumnWriter::WritePart(const duckdb::LogicalType& type,
                             const WriteRows& rows, ColumnWriteState& state,
                             std::vector<ColumnBlockMeta>& sink, bool has_sum) {
  SDB_ASSERT(absl::c_accumulate(rows.chunks, uint64_t{0},
                                [](uint64_t sum, const WriteChunk& chunk) {
                                  return sum + chunk.data.size();
                                }) == rows.count);
  if (type.InternalType() == duckdb::PhysicalType::BIT) {
    codecs::EncoderPool::Lease encoder{WriteCtx().Encoders()};
    encoder->bytes.clear();
    PutPart(type, codecs::WriteNulls(type, rows, *encoder), rows.count,
            encoder->bytes, state, sink);
    return;
  }
  const auto collector = codecs::CollectorOf(type, has_sum);
  for (const auto& chunk : rows.chunks) {
    collector->Add(chunk.data, 0, chunk.count);
  }
  WriteCollected(type, *collector, rows.count, state, sink);
}

void ColumnWriter::WritePool(encoding::PiecePool& pool) {
  const auto uses = [&](const PoolUse& use) { return use.pool == &pool; };
  if (absl::c_none_of(_pool_uses, uses)) {
    return;
  }
  encoding::Buffer bytes;
  pool.Write(bytes);
  const std::string_view view{reinterpret_cast<const char*>(bytes.data()),
                              bytes.size()};
  const auto offset = WriteCtx().Blocks().AppendAligned({&view, 1});
  for (const auto& use : _pool_uses) {
    if (uses(use)) {
      auto& block = (*use.blocks)[use.block];
      block.shared_offset = offset;
      block.shared_size = bytes.size();
    }
  }
  std::erase_if(_pool_uses, uses);
}

void ColumnWriter::WritePools(ColumnWriteState& state) {
  if (state.pieces) {
    WritePool(*state.pieces);
    state.pieces.reset();
  }
  for (auto& child : state.children) {
    WritePools(child);
  }
}

void ColumnWriter::Finish() {
  SealRowGroup();
  if (_row_group != _row_start) {
    Deliver(_row_start + _rg_rows);
  }
  WritePools(_state);
}

void ColumnWriter::Deliver(uint64_t row) {
  while (_row_group < row) {
    const auto rows = _owner->RowGroupRows(_row_group, _options.row_group_size);
    if (_row_group + rows > row) {
      return;
    }
    _owner->Deliver(_row_group);
    _row_group += rows;
  }
}

void ColumnWriter::SealValidity(const WriteRows& rows,
                                std::vector<ColumnBlockMeta>& sink) {
  ColumnWriteState state;
  WritePart(duckdb::LogicalType{duckdb::LogicalTypeId::VALIDITY}, rows, state,
            sink);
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
  ColumnMeta& meta, ColumnWriteState& state,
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
               /*skip_validity=*/false, meta.children[i], state.children[i],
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
  ListIngest ingest{type, /*borrow=*/true};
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
  WriteChunk codes{
    duckdb::Vector{duckdb::LogicalType::UBIGINT,
                   reinterpret_cast<duckdb::data_ptr_t>(parts.codes.data()),
                   parts.codes.size()},
    parts.codes.size()};
  WritePart(type, {{&codes, parts.codes.empty() ? 0U : 1U}, parts.codes.size()},
            state, meta.data);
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
  WritePart(duckdb::LogicalType::UBIGINT,
            {{&end_chunk, parts.ends.empty() ? 0U : 1U}, parts.ends.size()},
            state.children[1], ends.data);
}

void ColumnWriter::SealVariant(const duckdb::LogicalType& type,
                               const WriteRows& rows, bool skip_validity,
                               ColumnMeta& meta, ColumnWriteState& state) {
  if (!skip_validity) {
    SealValidity(rows, meta.validity);
  }
  duckdb::LogicalType shredded_type;
  if (_variant_min_shred_size != -1 &&
      rows.count >= static_cast<uint64_t>(_variant_min_shred_size)) {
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
  state.children.resize(2);
  const auto next = [this](
                      ColumnWriteState& state,
                      const duckdb::LogicalType& type) -> ColumnWriteState& {
    if (state.type != type) {
      WritePools(state);
      state = {.type = type};
    }
    return state;
  };
  auto& layout = meta.variant_rgs.emplace_back();
  layout.row_count = rows.count;
  if (shredded_type.id() != duckdb::LogicalTypeId::STRUCT ||
      duckdb::StructType::GetChildCount(shredded_type) != 2) {
    const auto unshredded_type = duckdb::VariantShredding::GetUnshreddedType();
    layout.unshredded = std::make_unique<ColumnMeta>();
    SealColumn(unshredded_type, rows,
               /*skip_validity=*/true, *layout.unshredded,
               next(state.children[0], unshredded_type));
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
             next(state.children[0], unshredded_type));
  SealColumn(typed_type, {shredded_chunks, rows.count},
             /*skip_validity=*/false, *layout.shredded,
             next(state.children[1], typed_type));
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
  if (duckdb::StructType::IsStruct(type) ||
      type.id() == duckdb::LogicalTypeId::UNION) {
    SealStruct(type, rows, skip_validity, meta, state, ingest);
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
  WritePart(type, rows, state, meta.data,
            duckdb::BaseStatistics::CanHaveSum(type));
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
    _row_start{first_row},
    _row_group{first_row} {
  if (_type.id() == duckdb::LogicalTypeId::VARIANT) {
    const auto& config = Runtime::Get().Config();
    _variant_min_shred_size =
      duckdb::Settings::Get<duckdb::VariantMinimumShreddingSizeSetting>(config);
    if (const auto forced = SDB_FAILURE_VALUE("force_variant_shredding")) {
      _force_variant_shredding =
        duckdb::VariantShredding::ForcedShreddingType(*forced);
    }
  }
  _column.meta = std::make_unique<ColumnMeta>();
  _column.meta->id = _id;
  _column.meta->type = _type;
  _column.meta->compression = _options.compression;
  if (_options.distinct != DistinctStats::None) {
    _column.meta->distinct = std::make_shared<duckdb::DistinctStatistics>();
  }
  OpenRowGroup();
  if (options.distinct != DistinctStats::None || deferred) {
    return;
  }
  if (!IsNested(_type)) {
    _collector =
      codecs::CollectorOf(_type, duckdb::BaseStatistics::CanHaveSum(_type));
    return;
  }
  if (_type.InternalType() == duckdb::PhysicalType::LIST) {
    _ingest.emplace_back(std::make_unique<ListIngest>(_type, /*borrow=*/false));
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
    Stage(n, [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
      duckdb::ImmutableStrings::Copy(slice, back.data, off + take,
                                     /*source_offset=*/off,
                                     /*target_offset=*/back.count);
    });
  }
}

void ColumnWriter::OpenRowGroup() noexcept {
  _rg_rows = std::min(_owner->RowGroupRows(_row_start, _options.row_group_size),
                      MostRowsOfAPart(_type));
}

WriteChunk& ColumnWriter::OpenChunk() {
  if (_staged_chunks != 0 &&
      _staged[_staged_chunks - 1].count < duckdb::idx_t{STANDARD_VECTOR_SIZE}) {
    return _staged[_staged_chunks - 1];
  }
  if (!_deferred && !_budget.Grow(StagedBytes(), _staged_chunks)) {
    SealRowGroup(/*whole=*/false);
  }
  SDB_ASSERT(!_deferred || _staged_chunks == _staged.size());
  if (_staged_chunks == _staged.size()) {
    auto& alloc = duckdb::Allocator::DefaultAllocator();
    auto& cache = _staged_caches.emplace_back(
      alloc, IngestsList() ? duckdb::LogicalType::BOOLEAN : _type,
      STANDARD_VECTOR_SIZE);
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
void ColumnWriter::Stage(uint64_t count, Fill&& fill) {
  uint64_t off = 0;
  while (off < count) {
    auto& back = OpenChunk();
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
  Stage(count, [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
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
  Stage(count, [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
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
        _field_rows[i].validity, *_field_rows[i].sel, off, back.count, take);
      _ingest[i]->Add(fields[i], off, take);
    }
  });
}

void ColumnWriter::Collect(const duckdb::Vector& vec, duckdb::idx_t count) {
  for (duckdb::idx_t done = 0; done != count;) {
    if (!_budget.Grow(
          _collector->Bytes(),
          math::DivCeil64(_staged_rows, uint64_t{STANDARD_VECTOR_SIZE}))) {
      SealRowGroup(/*whole=*/false);
    }
    const auto take = static_cast<duckdb::idx_t>(
      std::min<uint64_t>(count - done, _rg_rows - _staged_rows));
    _collector->Add(vec, done, take);
    _staged_rows += take;
    done += take;
    if (_staged_rows == _rg_rows) {
      SealRowGroup();
    }
  }
}

void ColumnWriter::Append(const duckdb::Vector& vec, duckdb::idx_t count) {
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  if (_collector) {
    Collect(vec, count);
    return;
  }
  if (IngestsList()) {
    AppendList(vec, count);
    return;
  }
  if (!_ingest.empty()) {
    AppendStruct(vec, count);
    return;
  }
  Stage(count, [&](WriteChunk& back, duckdb::idx_t off, duckdb::idx_t take) {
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

void ColumnWriter::AppendText(uint64_t row, const duckdb::string_t& text) {
  if (!_one_text) {
    _one_text = std::make_unique<duckdb::Vector>(_type, 1);
    duckdb::FlatVector::SetSize(*_one_text, 1);
  }
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(*_one_text)[0] = text;
  Append(row, *_one_text, 1);
}

void ColumnWriter::PadNullsTo(uint64_t target_row) {
  uint64_t current = _row_start + _staged_rows;
  if (current >= target_row) {
    return;
  }
  if (_type.IsNested()) {
    Stage(target_row - current, [&](WriteChunk& back, duckdb::idx_t,
                                    duckdb::idx_t take) {
      duckdb::FlatVector::SetNulls(back.data, back.count, back.count + take);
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

bool ColumnWriter::Copies(const ColumnReader& column,
                          const duckdb::LogicalType& type,
                          const ColumnWriterOptions& options) {
  const auto* const meta = column.Meta();
  return meta && options.distinct == DistinctStats::None &&
         meta->type == type && meta->compression == options.compression &&
         !(options.skip_validity && column.HasValidity());
}

bool ColumnWriter::CopiesCheaply(const ColumnReader& column, uint64_t first,
                                 uint64_t rows) {
  const auto& meta = *column.Meta();
  const auto groups = RowGroupsOf(meta);
  size_t begin = 0;
  uint64_t row = 0;
  for (; begin != groups && row < first; ++begin) {
    row += RowsIn(meta, begin);
  }
  uint64_t parts = 0;
  containers::FlatHashMap<uint64_t, uint64_t> pools;
  for (auto group = begin; group != groups && row < first + rows; ++group) {
    ForEachBlock(meta, group, [&](const ColumnBlockMeta& block) {
      if (block.shared_size != 0) {
        parts += block.byte_size;
        pools.emplace(block.shared_offset, block.shared_size);
      }
    });
    row += RowsIn(meta, group);
  }
  uint64_t pooled = 0;
  for (const auto& [offset, size] : pools) {
    pooled += size;
  }
  return pooled * kLeastPerPool <= parts;
}

uint64_t ColumnSource::RowGroupStart(uint64_t row) {
  const auto& meta = *_column->Meta();
  if (row < _row_group_start) {
    _row_group = 0;
    _row_group_start = 0;
  }
  const auto groups = RowGroupsOf(meta);
  while (_row_group_start < row && _row_group != groups) {
    _row_group_start += RowsIn(meta, _row_group++);
  }
  return _row_group == groups ? std::numeric_limits<uint64_t>::max()
                              : _row_group_start;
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

void ColumnWriter::CopyBlock(const ColumnBlockMeta& block, ColumnSource& source,
                             std::vector<ColumnBlockMeta>& sink) {
  auto& copy = sink.emplace_back(block.Copy());
  auto& from = source.Context();
  auto& out = WriteCtx().Blocks();
  if (block.shared_size != 0) {
    copy.shared_offset = source.CopiedPool(block.shared_offset, [&] {
      return CopyBytes(from, block.shared_offset, block.shared_size, out);
    });
  }
  if (block.byte_size != 0) {
    copy.file_offset = CopyBytes(from, block.file_offset, block.byte_size, out);
    _column.copied.push_back(
      {from.File(), block.file_offset, copy.file_offset});
  }
  if (block.source_size != 0) {
    _column.sources.push_back(
      {from.File(), block.source_offset, &sink, sink.size() - 1});
  }
}

void ColumnSource::ReadAhead() {
  const auto& meta = *_column->Meta();
  const auto groups = RowGroupsOf(meta);
  const auto* const file = _ctx->File();
  if (!file || _row_group < _next_ahead || _ahead_end == groups) {
    return;
  }
  auto row = _row_group_start;
  auto group = _row_group;
  for (; group < _ahead_end; ++group) {
    row += RowsIn(meta, group);
  }
  const auto from = group;
  std::vector<duckdb::FileRange> ranges;
  containers::FlatHashSet<uint64_t> pools;
  uint64_t bytes = 0;
  const auto add = [&](uint64_t offset, uint64_t size) {
    if (size != 0) {
      ranges.push_back({.offset = offset, .size = size});
      bytes += size;
    }
  };
  for (; group != groups && row < _end &&
         bytes < duckdb::ExternalFileCache::MAX_READ_AHEAD;
       ++group) {
    ForEachBlock(meta, group, [&](const ColumnBlockMeta& block) {
      if (!_pools.contains(block.shared_offset) &&
          pools.insert(block.shared_offset).second) {
        add(block.shared_offset, block.shared_size);
      }
      add(block.file_offset, block.byte_size);
    });
    row += RowsIn(meta, group);
  }
  _next_ahead = from + (group - from) / 2;
  _ahead_end = row < _end ? group : groups;
  file->Prefetch(ranges);
}

void ColumnWriter::CopyRowGroup(const ColumnMeta& from, size_t group,
                                bool skip_validity, ColumnSource& source,
                                ColumnMeta& to) {
  Claim(to, from.type);
  if (!from.data.empty()) {
    CopyBlock(from.data[group], source, to.data);
  }
  if (!skip_validity && !from.validity.empty()) {
    CopyBlock(from.validity[group], source, to.validity);
  }
  to.children.resize(from.children.size());
  for (size_t i = 0; i != from.children.size(); ++i) {
    CopyRowGroup(from.children[i], group, false, source, to.children[i]);
  }
  if (from.variant_rgs.empty()) {
    return;
  }
  const auto& layout = from.variant_rgs[group];
  auto& copy = to.variant_rgs.emplace_back();
  copy.row_count = layout.row_count;
  copy.unshredded = std::make_unique<ColumnMeta>();
  CopyRowGroup(*layout.unshredded, 0, false, source, *copy.unshredded);
  if (layout.shredded) {
    copy.shredded = std::make_unique<ColumnMeta>();
    CopyRowGroup(*layout.shredded, 0, false, source, *copy.shredded);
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
  const auto end = first + count;
  if (_deferred || !Copies(column, _type, _options)) {
    return count == 0 || DecodeRows(from, first, count, progress);
  }
  const auto& meta = *column.Meta();
  const bool adds_validity =
    !_options.skip_validity && _type.IsNested() && meta.validity.empty();
  for (auto row = first; row != end;) {
    if (!progress()) {
      return false;
    }
    auto start = from.RowGroupStart(row);
    if (start == row) {
      const auto rows = RowsIn(meta, from.RowGroup());
      if (row + rows <= end && _staged_rows + rows <= _rg_rows) {
        SealRowGroup();
        from.ReadAhead();
        CopyRowGroup(meta, from.RowGroup(), _options.skip_validity, from,
                     *_column.meta);
        if (adds_validity) {
          EmitAllValid(rows, _column.meta->validity);
        }
        _row_start += rows;
        Deliver(_row_start);
        OpenRowGroup();
        row += rows;
        continue;
      }
      start = from.RowGroupStart(row + 1);
    }
    const auto stop = std::min(start, end);
    if (!DecodeRows(from, row, stop - row, progress)) {
      return false;
    }
    row = stop;
  }
  return true;
}

void ColumnWriter::SealStaged(const WriteRows& rows, bool whole) {
  _related_rows = whole && _row_group == _row_start ? rows.count : 0;
  SealColumn(_type, rows, _options.skip_validity, *_column.meta, _state,
             _ingest);
  _related_rows = 0;
  _row_start += rows.count;
  Deliver(_row_start);
}

void ColumnWriter::SealCollected(bool whole) {
  _related_rows = whole && _row_group == _row_start ? _staged_rows : 0;
  Claim(*_column.meta, _type);
  WriteCollected(_type, *_collector, _staged_rows, _state, _column.meta->data);
  _collector->Clear();
  _related_rows = 0;
  _row_start += std::exchange(_staged_rows, 0);
  Deliver(_row_start);
  OpenRowGroup();
}

void ColumnWriter::SealRowGroup(bool whole) {
  if (_staged_rows == 0) {
    return;
  }
  _budget.Sealed(StagedBytes(), _staged_rows);
  if (_collector) {
    SealCollected(whole);
    return;
  }
  std::span<WriteChunk> chunks{_staged.data(), _staged_chunks};
  DropAllValidMask(chunks.back());
  if (_options.distinct != DistinctStats::None) {
    for (auto& chunk : chunks) {
      UpdateDistinct(*_column.meta->distinct, _options.distinct, chunk.data,
                     chunk.count, _distinct_hashes);
    }
  }
  if (!_deferred) {
    SealStaged({chunks, _staged_rows}, whole);
  } else {
    const size_t per_seal = std::max<size_t>(
      1, std::min<uint64_t>(_options.row_group_size, MostRowsOfAPart(_type)) /
           size_t{STANDARD_VECTOR_SIZE});
    for (size_t begin = 0; begin < chunks.size(); begin += per_seal) {
      WriteRows slice{
        chunks.subspan(begin, std::min(per_seal, chunks.size() - begin))};
      for (const auto& chunk : slice.chunks) {
        slice.count += chunk.count;
      }
      SealStaged(slice, whole);
    }
  }
  for (duckdb::idx_t c = 0; c != _staged_chunks; ++c) {
    _staged[c].data.ResetFromCache(_staged_caches[c]);
  }
  _staged_chunks = 0;
  _staged_rows = 0;
  _full_chunk_bytes = 0;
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
  if (_collector) {
    return _collector->Bytes();
  }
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
  _column.meta->distinct = std::move(distinct);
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
