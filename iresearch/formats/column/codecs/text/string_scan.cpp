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

#include "iresearch/formats/column/codecs/text/string_scan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/formats/column/codecs/bytes/codec.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/frame_meta.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::codecs::text {

using duckdb::string_t;

std::shared_ptr<DecodedDictionary> CachedDictionary(
  const ReadContext::CacheSlot& slot) {
  SDB_ASSERT(slot.touched);
  if (!Touched(slot)) {
    return nullptr;
  }
  return duckdb::GlobalObjectCache::Get().Get<DecodedDictionary>(
    slot.cache, SegmentCacheKey(slot.cache_id, slot.file_offset));
}

std::string_view SymbolTable(const ColumnSegment& segment, const Header& h,
                             duckdb::const_data_ptr_t base, std::string& copy) {
  if (h.symtab_size != 0 || segment.shared_size == 0) {
    return {reinterpret_cast<const char*>(base + h.off_symtab), h.symtab_size};
  }
  if (const auto* stable =
        segment.ctx.TryReadStable(segment.shared_offset, segment.shared_size)) {
    return {reinterpret_cast<const char*>(stable), segment.shared_size};
  }
  copy.resize(segment.shared_size);
  segment.ctx.Read(segment.shared_offset, duckdb::data_ptr_cast(copy.data()),
                   segment.shared_size);
  return copy;
}

Header SegmentHeader(duckdb::const_data_ptr_t base,
                     const ColumnSegment& segment, Shape shape,
                     ByteCodec codec) {
  SDB_ASSERT(segment.codec == CodecOf(shape, codec));
  const auto h = Header::Parse(base, segment.size, segment.codec);
  const uint64_t first_entry = shape == Shape::Dictionary ? 1 : 0;
  if (!(h.row_count == segment.count &&
        uint64_t{h.entry_count} <= uint64_t{h.row_count} + first_entry &&
        (shape == Shape::Dictionary || h.entry_count == h.row_count) &&
        (h.entry_count > first_entry ||
         (h.entry_count == first_entry && segment.stats.CanHaveNull()))))
    [[unlikely]] {
    ThrowCorrupted("text", "header is inconsistent");
  }
  return h;
}

uint64_t TouchedBytes(const Header& h, duckdb::const_data_ptr_t base,
                      std::span<const EntryAt> order) {
  const auto* table = base + h.off_frames;
  uint64_t bytes = 0;
  uint32_t counted = h.frame_count;
  for (const auto& [entry, at] : order) {
    if (h.frame_count == 0 || (counted != h.frame_count &&
                               FrameAt(table, counted).first_entry <= entry)) {
      continue;
    }
    counted = FrameOfEntry(table, counted, entry);
    bytes += FrameAt(table, counted).raw_len;
  }
  return bytes;
}

uint64_t DistinctEntries(std::span<const EntryAt> order) noexcept {
  uint64_t distinct = 0;
  for (size_t i = 0; i < order.size(); ++i) {
    distinct += i == 0 || order[i].entry != order[i - 1].entry;
  }
  return distinct;
}

size_t MostInOneVector(std::span<const duckdb::idx_t> rows) noexcept {
  size_t most = 0;
  for (size_t begin = 0, end = 0; begin < rows.size(); begin = end) {
    while (end < rows.size() &&
           rows[end] - rows[begin] < STANDARD_VECTOR_SIZE) {
      ++end;
    }
    most = std::max(most, end - begin);
  }
  return most;
}

void ReferenceOnce(HeapReference& reference, const duckdb::Vector& source,
                   duckdb::Vector& result) {
  const auto& heap = source.GetBufferRef()->GetAuxiliaryData();
  if (const auto& held = result.GetBufferRef()->GetAuxiliaryData();
      heap.get() == reference.source && held &&
      held.get() == reference.target && !reference.target_weak.expired()) {
    return;
  }
  duckdb::StringVector::AddAuxiliaryData(
    result, duckdb::ImmutableStrings::Reference(heap));
  const auto& held = result.GetBufferRef()->GetAuxiliaryData();
  reference.target_weak = held;
  reference.target = held.get();
  reference.source = heap.get();
}

void ReferenceFrame(FrameLink& link,
                    const std::shared_ptr<const FrameBytes>& frame,
                    duckdb::Vector& result) {
  if (const auto& held = result.GetBufferRef()->GetAuxiliaryData();
      frame.get() == link.frame && held && held.get() == link.target &&
      !link.target_weak.expired()) {
    return;
  }
  duckdb::StringVector::AddAuxiliaryData(
    result, std::make_unique<FrameReference>(frame));
  const auto& held = result.GetBufferRef()->GetAuxiliaryData();
  link.target_weak = held;
  link.target = held.get();
  link.frame = frame.get();
}

void EmitDecoded(const DecodedDictionary& decoded,
                 std::span<const EntryAt> order, duckdb::Vector& result,
                 HeapReference& reference) {
  ReferenceOnce(reference, decoded.Dictionary()->data, result);
  ForEachDecoded(decoded, order,
                 [out = duckdb::FlatVector::GetDataMutable<string_t>(result)](
                   duckdb::idx_t at, const string_t& value)
                   IRS_FORCE_INLINE { out[at] = value; });
}

duckdb::InsertionOrderPreservingMap<std::string> SegmentInfo(
  const ColumnSegment& segment) {
  auto handle = segment.Pin();
  const auto* base = handle.Ptr();
  const auto h = Header::Parse(base, segment.size, segment.codec);
  const auto shape = ShapeOf(segment.codec);
  duckdb::InsertionOrderPreservingMap<std::string> info;
  info["shape"] = SnakeCaseName(shape);
  info["codec"] = SnakeCaseName(LeafOf(segment.codec));
  info["level"] = absl::StrCat(static_cast<uint32_t>(h.level));
  if (shape == Shape::Dictionary) {
    info["codes_transform"] =
      TransformName(ShapeOf(h.codes),
                    ParseFrames(base + h.off_codes, h.off_symtab - h.off_codes,
                                h.row_count, h.codes));
    info["sorted"] = h.sorted != 0 ? "true" : "false";
  }
  info["entries"] = absl::StrCat(h.entry_count);
  info["frames"] = absl::StrCat(h.frame_count);
  if (h.flags != FrameDictionary::None) {
    info["dictionary"] = SnakeCaseName(h.flags);
  }
  info["raw_bytes"] = absl::StrCat(h.raw_bytes);
  info["data_bytes"] = absl::StrCat(h.data_size);
  return info;
}

}  // namespace irs::codecs::text
