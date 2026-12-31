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
#include <limits>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/number_config.hpp"
#include "iresearch/formats/column/codecs/text_column.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/utils/encoding/text_writer.hpp"
#include "iresearch/utils/sort/key_columns.hpp"

namespace irs::codecs {
namespace {

using duckdb::string_t;

inline constexpr size_t kLookedAt = 4096;
inline constexpr double kCodedShare = 0.35;
inline constexpr double kNodeBytes = 6;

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
  const size_t stride = texts.size() / looked;
  for (size_t i = 0; some.size() != looked; i += stride) {
    some.push_back(texts[i]);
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

bool PaysDictionary(const DistinctTexts& values, Encoder& encoder) {
  const auto rows = static_cast<double>(values.Rows() - values.null_count);
  const auto entries = static_cast<double>(values.distinct.size());
  if (entries * 2 <= rows || entries < 64) {
    return true;
  }
  uint64_t bytes = 0;
  for (const auto& text : values.distinct) {
    bytes += text.GetSize();
  }
  const size_t looked = std::min(values.distinct.size(), kLookedAt);
  const double shared = SharedBytes(values.distinct, looked, encoder);
  const double shared_by_fewer =
    SharedBytes(values.distinct, std::max<size_t>(looked / 4, 1), encoder);
  const double growth =
    (shared - shared_by_fewer) *
    std::log2(entries / static_cast<double>(looked)) / 2;
  const double saved_by_sharing =
    entries * std::max(0.0, shared + growth - kNodeBytes);
  const double saved =
    static_cast<double>(values.raw - bytes) + saved_by_sharing;
  size_t rising = 0;
  size_t pairs = 0;
  for (size_t i = 1; i < values.distinct.size();
       i += values.distinct.size() / looked) {
    rising += values.distinct[i - 1] < values.distinct[i] ? 1 : 0;
    ++pairs;
  }
  const double in_order = static_cast<double>(rising) /
                          static_cast<double>(std::max<size_t>(pairs, 1));
  const double code_bits =
    std::log2(entries) * std::min(1.0, 2 * (1 - in_order)) + 1;
  return saved * 8 * kCodedShare > rows * code_bits;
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

duckdb::BaseStatistics StatsOf(const DistinctTexts& values,
                               const duckdb::LogicalType& type) {
  duckdb::StatsWriter<string_t> writer{type};
  uint64_t bytes = 0;
  for (const auto& text : values.distinct) {
    writer.Update(text);
    bytes += text.GetSize();
  }
  writer.AddRepeated(
    values.Rows() - values.null_count - values.distinct.size(),
    values.raw - bytes);
  writer.AddNulls(values.null_count);
  auto stats = duckdb::BaseStatistics::CreateEmpty(type);
  writer.Merge(stats);
  return stats;
}

NullsIn WriteDictionary(const DistinctTexts& values, const RowCodes& rows,
                        const encoding::TextConfig& config, Encoder& encoder,
                        encoding::PiecePool& pool) {
  auto& out = encoder.bytes;
  const auto& distinct = values.distinct;
  const auto order = Sorted(distinct, encoder);
  std::vector<std::string_view> texts(distinct.size());
  std::vector<uint32_t> ranks(distinct.size() + 1);
  for (uint32_t rank = 0; rank != order.size(); ++rank) {
    const auto row = order[rank].row;
    texts[rank] = distinct[row].AsView();
    ranks[row + 1] = rank;
  }
  WriteVarint(texts.size(),
              [&](byte_type byte) { out.push_back(byte); });
  std::vector<uint32_t> codes(values.codes.size());
  const auto first = absl::c_find_if(values.codes,
                                     [](uint32_t code) { return code != 0; });
  uint32_t last = ranks[*first];
  for (size_t row = 0; row != codes.size(); ++row) {
    last = values.codes[row] == 0 ? last : ranks[values.codes[row]];
    codes[row] = last;
  }
  const size_t null_bytes =
    rows.nulls.empty() ? 0 : encoding::RowSetBytes(rows.nulls, codes.size());
  const auto written = encoder.numbers.Write<uint32_t>(
    {
      .values = codes,
      .any = rows.any,
      .any_bits = 8 * static_cast<double>(null_bytes),
    },
    out);
  auto nulls_in = NullsIn::Nowhere;
  if (written.holds_any) {
    nulls_in = NullsIn::Values;
  } else if (!rows.nulls.empty()) {
    nulls_in = NullsIn::RowSet;
    encoding::WriteRowSet(rows.nulls, codes.size(), out);
  }
  encoding::Align(out);
  encoder.texts.Write(texts, true, config, pool, out);
  return nulls_in;
}

NullsIn WriteInOrder(const DistinctTexts& values, const RowCodes& rows,
                     const encoding::TextConfig& config, Encoder& encoder,
                     encoding::PiecePool& pool) {
  auto& out = encoder.bytes;
  if (!rows.nulls.empty()) {
    encoding::WriteRowSet(rows.nulls, values.codes.size(), out);
  }
  std::vector<std::string_view> texts;
  texts.reserve(values.Rows() - values.null_count);
  for (const uint32_t code : values.codes) {
    if (code != 0) {
      texts.push_back(values.distinct[code - 1].AsView());
    }
  }
  encoder.texts.Write(texts, false, config, pool, out);
  return rows.nulls.empty() ? NullsIn::Nowhere : NullsIn::RowSet;
}

}  // namespace

WrittenPart WriteTexts(const PartRows& part, Encoder& encoder,
                       encoding::PiecePool& pool) {
  auto& values = encoder.distinct;
  values.Take(part.rows);
  SDB_ASSERT(!values.distinct.empty());
  const auto config = part.compression == Compression::Compact
                        ? encoding::kCompactTexts
                        : encoding::TextConfig{};
  encoder.numbers.Configure(NumberConfigFor(part.compression));
  const auto rows = NullRows(values.codes, values.null_count);
  auto& bytes = encoder.bytes;
  bytes.push_back(byte_type{0});
  TextHead head{.dictionary = PaysDictionary(values, encoder), .nulls = {}};
  head.nulls = head.dictionary
                 ? WriteDictionary(values, rows, config, encoder, pool)
                 : WriteInOrder(values, rows, config, encoder, pool);
  bytes.front() = head.Byte();
  return {Kind::Texts, StatsOf(values, part.type)};
}

}  // namespace irs::codecs
