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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <iterator>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/distinct_texts.hpp"
#include "iresearch/formats/column/codecs/number_bounds.hpp"
#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/encoding/sampling.hpp"
#include "iresearch/utils/encoding/text_writer.hpp"
#include "iresearch/utils/sort/key_columns.hpp"

namespace irs::codecs {
namespace {

using duckdb::string_t;

inline constexpr size_t kLookedAt = 4096;
inline constexpr size_t kPricedBytes = size_t{64} << 10;
inline constexpr size_t kFewTexts = 64;

std::span<const ordering::WordRow> Sorted(std::span<const string_t> texts,
                                          Encoder& encoder) {
  const auto rows = encoder.sorting.Start(texts.size());
  for (size_t i = 0; i != texts.size(); ++i) {
    rows[i].row = i;
  }
  return SortTexts(texts.data(), encoder.sorting, texts.size());
}

double SharedBytes(std::span<const string_t> texts, size_t looked,
                   Encoder& encoder) {
  std::vector<string_t> some;
  some.reserve(looked);
  const size_t step = texts.size() / looked;
  for (size_t i = 0; i != looked; ++i) {
    some.push_back(texts[encoding::ScatteredAt(i, step)]);
  }
  double shared = 0;
  const auto order = Sorted(some, encoder);
  for (size_t i = 1; i != order.size(); ++i) {
    shared += static_cast<double>(
      absl::FindLongestCommonPrefix(some[order[i - 1].row].AsView(),
                                    some[order[i].row].AsView())
        .size());
  }
  return shared / static_cast<double>(looked);
}

double PriceOfByte(std::span<const string_t> texts, size_t looked) {
  constexpr unsigned kSlotBits = 16;
  std::vector<std::array<uint16_t, 3>> seen(size_t{1} << kSlotBits);
  std::array<size_t, 3> again{};
  size_t places = 0;
  size_t bytes = 0;
  const size_t step = texts.size() / looked;
  size_t taken = 0;
  for (; taken != looked && bytes < kPricedBytes; ++taken) {
    const auto text = texts[encoding::ScatteredAt(taken, step)].AsView();
    bytes += text.size();
    for (size_t at = 0; at + sizeof(uint64_t) <= text.size(); ++at, ++places) {
      const auto word = encoding::ReadAs<uint64_t>(
        reinterpret_cast<const byte_type*>(text.data()) + at);
      const std::array<uint64_t, 3> starts{word & 0xFFFFFF, word & 0xFFFFFFFF,
                                           word};
      for (size_t i = 0; i != starts.size(); ++i) {
        const uint64_t hash = starts[i] * 0x9E3779B97F4A7C15;
        const auto tag = static_cast<uint16_t>(hash >> 16 | 1);
        auto& known = seen[hash >> (64 - kSlotBits)][i];
        again[i] += known == tag ? 1 : 0;
        known = tag;
      }
    }
  }
  const auto share = [&](size_t some) {
    return places == 0
             ? 0
             : static_cast<double>(some) / static_cast<double>(places);
  };
  const double size = static_cast<double>(bytes) / static_cast<double>(taken);
  return std::max(0.03, 0.85 - 0.41 * share(again[0]) - 0.15 * share(again[1]) -
                          0.25 * share(again[2]) + 0.58 / std::max(size, 4.0));
}

bool PaysDictionary(const DistinctTexts& values, double ns_per_bit,
                    Encoder& encoder) {
  const auto texts = values.Texts();
  const auto rows = static_cast<double>(values.Rows() - values.Nulls());
  const auto entries = static_cast<double>(texts.size());
  if (entries * 2 <= rows) {
    return true;
  }
  const auto repeated =
    static_cast<double>(values.RowBytes() - values.TextBytes());
  if (entries < kFewTexts) {
    return 8 * repeated > rows * std::log2(entries);
  }
  const size_t looked = std::min(texts.size(), kLookedAt);
  const double byte_bits = 8 * PriceOfByte(texts, looked);
  const double by_many =
    SharedBytes(texts, std::max<size_t>(looked / 4, 1), encoder);
  const double by_fewer =
    std::max(0.0, SharedBytes(texts, looked, encoder) - by_many) *
    (1 + std::log2(entries / static_cast<double>(looked)) / 2);
  const double saved =
    repeated * byte_bits + entries * (std::min(0.5 * by_many * byte_bits, 6.0) +
                                      0.6 * by_fewer * byte_bits);
  size_t rising = 0;
  for (size_t i = 0; i != looked; ++i) {
    const auto at =
      std::max<size_t>(encoding::ScatteredAt(i, texts.size() / looked), 1);
    rising += texts[at - 1] < texts[at] ? 1 : 0;
  }
  const double in_order =
    static_cast<double>(rising) / static_cast<double>(looked);
  constexpr double kEntryNanos = 0.4;
  const double code_bits =
    std::log2(entries) * std::min(1.0, 2 * (1 - in_order)) +
    kEntryNanos / ns_per_bit;
  return saved > rows * code_bits;
}

struct RowCodes {
  std::vector<uint8_t> any;
  std::vector<uint32_t> nulls;
};

RowCodes NullRows(std::span<const uint32_t> codes, uint64_t count) {
  RowCodes rows;
  if (count == 0) {
    return rows;
  }
  rows.any.resize(codes.size());
  rows.nulls.reserve(count);
  for (size_t row = 0; row != codes.size(); ++row) {
    if (codes[row] == 0) {
      rows.any[row] = 1;
      rows.nulls.push_back(static_cast<uint32_t>(row));
    }
  }
  return rows;
}

struct Stored {
  PartHead head;
  size_t front_size;
  size_t list_begin = 0;
};

Stored WriteDictionary(DistinctTexts& values, std::span<uint32_t> codes,
                       const RowCodes& rows, const encoding::TextConfig& config,
                       Encoder& encoder, encoding::PiecePool& pool) {
  auto& out = encoder.bytes;
  auto& sorted = encoder.sorted;
  values.Sort(sorted);
  ScratchVector<uint32_t> ranks(sorted.ids.size() + 1);
  for (uint32_t rank = 0; rank != sorted.ids.size(); ++rank) {
    ranks[sorted.ids[rank] + 1] = rank;
  }
  WriteVarint(sorted.ids.size(), [&](byte_type byte) { out.push_back(byte); });
  if (rows.nulls.empty()) {
    for (auto& code : codes) {
      code = ranks[code];
    }
  } else {
    uint32_t last =
      ranks[*absl::c_find_if(codes, [](uint32_t code) { return code != 0; })];
    for (auto& code : codes) {
      last = code == 0 ? last : ranks[code];
      code = last;
    }
  }
  const size_t null_bytes =
    rows.nulls.empty() ? 0 : encoding::RowSetBytes(rows.nulls, codes.size());
  const size_t begin = out.size();
  const auto written = encoder.numbers.Write<uint32_t>(
    {
      .values = codes,
      .any = rows.any,
      .any_bits = 8 * static_cast<double>(null_bytes),
      .dense = true,
    },
    out);
  auto nulls_in = NullsIn::Nowhere;
  if (written.holds_any) {
    nulls_in = NullsIn::Values;
  } else if (!rows.nulls.empty()) {
    nulls_in = NullsIn::RowSet;
    encoding::WriteRowSet(rows.nulls, codes.size(), out);
  }
  const bool bounds =
    AppendBounds<uint32_t>(encoder.numbers, codes.size(), begin, out);
  encoding::Align(out);
  const size_t list_begin = out.size();
  return {
    .head = {.nulls = nulls_in, .bounds = bounds, .dictionary = true},
    .front_size = encoder.texts.Write({.texts = sorted.texts,
                                       .shared = sorted.shared,
                                       .bytes = values.TextBytes(),
                                       .holds_ends = values.HoldsEnds()},
                                      config, pool, out),
    .list_begin = list_begin,
  };
}

Stored WriteInOrder(const DistinctTexts& values,
                    std::span<const uint32_t> codes, const RowCodes& rows,
                    const encoding::TextConfig& config, Encoder& encoder,
                    encoding::PiecePool& pool) {
  auto& out = encoder.bytes;
  if (!rows.nulls.empty()) {
    encoding::WriteRowSet(rows.nulls, codes.size(), out);
  }
  std::vector<std::string_view> texts;
  texts.reserve(codes.size() - values.Nulls());
  for (const uint32_t code : codes) {
    if (code != 0) {
      texts.push_back(values.Texts()[code - 1].AsView());
    }
  }
  return {
    .head = {.nulls = rows.nulls.empty() ? NullsIn::Nowhere : NullsIn::RowSet},
    .front_size = encoder.texts.Write({.texts = texts,
                                       .bytes = values.RowBytes(),
                                       .holds_ends = values.HoldsEnds()},
                                      config, pool, out),
  };
}

class TextCollector final : public RowCollector {
 public:
  explicit TextCollector(const duckdb::LogicalType& type) : _values{type} {}

  void Add(const duckdb::Vector& rows, duckdb::idx_t from,
           duckdb::idx_t count) final {
    _values.Add(rows, from, count);
  }

  size_t Bytes() const noexcept final { return _values.Bytes(); }

  WrittenPart Write(const PartTarget& target) final;

  void Clear() final { _values.Clear(); }

 private:
  DistinctTexts _values;
};

WrittenPart TextCollector::Write(const PartTarget& target) {
  auto& encoder = target.encoder;
  auto& bytes = encoder.bytes;
  const auto texts = _values.Texts();
  if (texts.empty() || (texts.size() == 1 && _values.Nulls() == 0)) {
    for (const auto& text : texts) {
      absl::c_copy(text.AsView(), std::back_inserter(bytes));
    }
    return {Kind::Constant, _values.Stats()};
  }
  auto& pool = target.pieces;
  if (!pool) {
    pool = std::make_unique<encoding::PiecePool>();
  }
  const auto config = TextConfigFor(target.compression);
  encoder.numbers.Configure(NumberConfigFor(target.compression));
  const auto codes = encoder.Values<uint32_t>(_values.Rows());
  _values.ReadCodes(codes.data());
  const auto runs = CountRuns<uint32_t>(codes);
  const auto rows = NullRows(codes, _values.Nulls());
  bytes.push_back(byte_type{0});
  const bool dictionary =
    PaysDictionary(_values, target.compression.ns_per_bit, encoder);
  const auto stored =
    dictionary ? WriteDictionary(_values, codes, rows, config, encoder, *pool)
               : WriteInOrder(_values, codes, rows, config, encoder, *pool);
  bytes.front() = stored.head.Byte();
  WrittenPart part{
    .kind = Kind::Texts,
    .stats = _values.Stats(),
    .front_size = stored.front_size,
    .runs = runs,
  };
  if (dictionary) {
    part.list = {
      .size = texts.size(), .begin = stored.list_begin, .end = bytes.size()};
  }
  return part;
}

}  // namespace

std::unique_ptr<RowCollector> CollectTexts(const duckdb::LogicalType& type) {
  return std::make_unique<TextCollector>(type);
}

}  // namespace irs::codecs
