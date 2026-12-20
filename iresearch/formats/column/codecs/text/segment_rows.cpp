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

#include "iresearch/formats/column/codecs/text/segment_rows.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/common/helper.hpp>
#include <limits>
#include <span>
#include <string_view>

#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::codecs::text {
namespace {

using duckdb::BitpackingPrimitives;
using duckdb::string_t;

constexpr double kEntriesFirstRatio = 0.5;
constexpr double kMispredicted = 2.0;

uint64_t CodesBytes(uint64_t rows, uint64_t entries, double ratio) noexcept {
  return ratio != 0 ? static_cast<uint64_t>(
                        static_cast<double>(rows * sizeof(uint32_t)) * ratio)
                    : Packed(rows, entries);
}

}  // namespace

void CompressCodes(
  std::span<uint32_t> codes, double& ratio,
  absl::FunctionRef<void(duckdb::CompressionType codec, std::string_view bytes)>
    write) {
  uint64_t written = 0;
  CompressAutoCodes(codes,
                    [&](duckdb::CompressionType codec, std::string_view bytes) {
                      written += bytes.size();
                      write(codec, bytes);
                    });
  ratio = static_cast<double>(written) /
          static_cast<double>(codes.size() * sizeof(uint32_t));
}

uint64_t EstimateEntries(const SegmentEntries& rows,
                         const RatioHistory& hist) noexcept {
  return Packed(EntryCount(rows), rows.max_len) +
         (rows.raw / kFsstFrameRawBytes + 1) * kFrameMetaSize +
         static_cast<uint64_t>(static_cast<double>(rows.raw) *
                               Ratio(hist, kEntriesFirstRatio));
}

void RecordRatio(RatioHistory& hist, uint64_t raw, uint64_t comp,
                 uint32_t target) noexcept {
  if (hist.raw != 0 && raw != 0 && comp * kDriftMinFraction >= target) {
    const auto predicted = static_cast<double>(raw) *
                           static_cast<double>(hist.comp) /
                           static_cast<double>(hist.raw);
    const auto actual = static_cast<double>(comp);
    if (actual > predicted * kMispredicted ||
        actual * kMispredicted < predicted) {
      hist = {};
    }
  }
  hist.raw += raw;
  hist.comp += comp;
}

uint64_t PlainRows::Estimate() const noexcept {
  return kHeaderSize + Packed(EntryCount(), _max_len);
}

uint64_t DictionaryRows::Estimate() const noexcept {
  return kHeaderSize + Packed(EntryCount(), _max_len) +
         CodesBytes(_rows, _entries.size(), _codes_ratio);
}

void SortEntries(std::span<const string_t> entries, SortScratch& scratch) {
  const auto n = static_cast<uint32_t>(entries.size());
  auto* const items = RoomFor(scratch.rows, 2 * size_t{n});
  for (uint32_t i = 0; i < n; ++i) {
    items[i].row = i;
  }
  scratch.order = {SortTexts(entries.data(), items, n), n};
  const auto order = scratch.order;
  auto& remap = scratch.remap;
  auto& sorted = scratch.sorted;
  remap.assign(n + 1, 0);
  sorted.resize(n);
  for (uint32_t pos = 0; pos < n; ++pos) {
    remap[order[pos].row + 1] = pos + 1;
    sorted[pos] = entries[order[pos].row];
  }
}

void DictionaryRows::Sort(SortScratch& scratch) {
  SortEntries(_entries, scratch);
  _entries.swap(scratch.sorted);
  SDB_ASSERT((absl::c_adjacent_find(
                _entries, [](const string_t& left, const string_t& right) {
                  return right.AsView() <= left.AsView();
                }) == _entries.end()));
  for (auto& code : _codes) {
    code = scratch.remap[code];
  }
  _sorted = true;
}

void SegmentRows::Assemble(const EncodedFrames& frames,
                           duckdb::CompressionType codes_codec,
                           std::string_view codes, bool sorted, Segment& out) {
  const auto entry_count = EntryCount();
  const auto data_size = out.bytes.Size();
  SDB_ENSURE(_rows <= std::numeric_limits<uint32_t>::max() &&
               entry_count <= std::numeric_limits<uint32_t>::max() &&
               data_size <= std::numeric_limits<uint32_t>::max(),
             "col codec: segment too large");
  Header h{
    .codes = codes_codec,
    .level = _level,
    .sorted = sorted,
    .length_width =
      BitpackingPrimitives::MinimumBitWidth<uint32_t>(frames.max_length),
    .row_count = static_cast<uint32_t>(_rows),
    .entry_count = static_cast<uint32_t>(entry_count),
    .frame_count = static_cast<uint32_t>(frames.frames.size()),
    .dictionary_size = frames.dictionary_size,
    .symtab_size = static_cast<uint32_t>(frames.symtab.size()),
    .data_size = static_cast<uint32_t>(data_size),
    .lcp_width =
      BitpackingPrimitives::MinimumBitWidth<uint32_t>(frames.max_lcp),
    .flags = frames.flags,
    .raw_bytes = _raw,
  };
  const auto total =
    LayOut(h, data_size, frames.frames.size(),
           BitpackingPrimitives::GetRequiredSize(entry_count, h.length_width),
           BitpackingPrimitives::GetRequiredSize(entry_count, h.lcp_width),
           codes.size(), frames.symtab.size());

  out.bytes.Extend(total - data_size);
  auto* base = reinterpret_cast<duckdb::data_ptr_t>(out.bytes.Data());
  std::memmove(base + h.off_data, base, data_size);
  std::memset(base, 0, h.off_data);
  duckdb::Store(h, base);
  for (size_t i = 0; i < frames.frames.size(); ++i) {
    duckdb::Store(frames.frames[i], base + h.off_frames + i * kFrameMetaSize);
  }
  BitpackingPrimitives::PackBuffer<uint32_t, true>(
    base + h.off_lengths, _lengths.data(), _lengths.size(), h.length_width);
  if (!frames.lcps.empty()) {
    BitpackingPrimitives::PackBuffer<uint32_t, true>(
      base + h.off_lcps, frames.lcps.data(), frames.lcps.size(), h.lcp_width);
  }
  if (!codes.empty()) {
    std::memcpy(base + h.off_codes, codes.data(), codes.size());
  }
  if (!frames.symtab.empty()) {
    std::memcpy(base + h.off_symtab, frames.symtab.data(),
                frames.symtab.size());
  }
}

void SegmentRows::Finish(const EncodedFrames& frames, Shape shape,
                         Segment& out) {
  out.stats = duckdb::BaseStatistics::CreateEmpty(_type);
  _stats.Merge(out.stats);
  out.config = {
    .shape = shape,
    .leaf = frames.codec,
    .level = _level,
    .layout = _layout,
    .sorted = _ordered,
  };
  out.begin = _next - _rows;
  out.rows = _rows;
  out.entries = _entries.size();
  out.nulls = _nulls;
  out.input = _input;
  out.max_len = _max_len;
  out.shared = frames.shared;

  _stats.Clear();
  _entries.clear();
  _rows = 0;
  _raw = 0;
  _max_len = 0;
  _nulls = 0;
  _input = 0;
}

void PlainRows::Write(const EncodedFrames& frames, Segment& out) {
  Assemble(frames, duckdb::CompressionType::COMPRESSION_AUTO, {}, false, out);
  Finish(frames, kShape, out);
}

void DictionaryRows::Write(const EncodedFrames& frames, Segment& out) {
  CompressCodes(_codes, _codes_ratio,
                [&](duckdb::CompressionType codec, std::string_view codes) {
                  Assemble(frames, codec, codes, _sorted, out);
                });
  Finish(frames, kShape, out);
  _codes.clear();
  _sorted = false;
}

}  // namespace irs::codecs::text
