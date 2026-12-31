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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"

namespace tests::text {

using Value = std::function<std::optional<std::string>(uint64_t)>;

inline constexpr irs::field_id kField = 7;
inline constexpr std::string_view kSeg = "seg";

inline std::string Pseudo(uint64_t g, size_t len) {
  std::mt19937_64 rng{g * 0x9E3779B97F4A7C15ULL + 1};
  std::string s;
  s.reserve(len);
  static constexpr char kAlphabet[] =
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 -_/";
  for (size_t i = 0; i < len; ++i) {
    s.push_back(kAlphabet[rng() % (sizeof(kAlphabet) - 1)]);
  }
  return s;
}

inline std::string Clustered(uint64_t k) {
  return absl::StrCat(Pseudo(k / 4, 200), "/", k % 4);
}

inline uint64_t Scattered(uint64_t g, uint64_t distinct) {
  uint64_t z = g + 0x9E3779B97F4A7C15ULL;
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  return (z ^ (z >> 31)) % distinct;
}

inline void AppendValues(irs::ColumnWriter& cw, uint64_t rows,
                         const Value& value) {
  uint64_t pos = 0;
  while (pos < rows) {
    const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector vec{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
    auto& validity = duckdb::FlatVector::ValidityMutable(vec);
    validity.Reset(STANDARD_VECTOR_SIZE);
    for (uint64_t k = 0; k < take; ++k) {
      if (const auto v = value(pos + k)) {
        d[k] = duckdb::StringVector::AddString(vec, *v);
      } else {
        validity.SetInvalid(k);
      }
    }
    duckdb::FlatVector::SetSize(vec, take);
    cw.Append(vec, take);
    pos += take;
  }
}

inline void Write(const tests::IndexDir& dir, uint64_t rows, uint32_t rg_size,
                  const Value& value,
                  irs::Compression compression = irs::Compression::Default) {
  irs::ColWriter w{dir.Tracker(kSeg)};
  auto& cw =
    w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                 {.row_group_size = rg_size, .compression = compression});
  AppendValues(cw, rows, value);
  w.Commit(0);
  dir.Seal(kSeg, *w.TakeReader());
}

using Offered = std::function<bool(uint64_t)>;
using Passes = std::function<bool(const std::optional<std::string>&)>;

inline bool EveryRow(uint64_t) { return true; }

inline bool Satisfies(duckdb::ExpressionType cmp, std::string_view v,
                      std::string_view key) {
  switch (cmp) {
    case duckdb::ExpressionType::COMPARE_EQUAL:
      return v == key;
    case duckdb::ExpressionType::COMPARE_NOTEQUAL:
      return v != key;
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
      return v < key;
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return v <= key;
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
      return v > key;
    default:
      return v >= key;
  }
}

inline void ExpectFilteredSpan(const irs::ColumnReader& col,
                               irs::ColumnReader::ScanState& state,
                               uint64_t anchor, uint64_t span,
                               duckdb::TableFilterState& filter_state,
                               const Offered& offered, const Value& value,
                               const Passes& passes) {
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  duckdb::idx_t count = 0;
  for (duckdb::idx_t i = 0; i < span; ++i) {
    if (offered(anchor + i)) {
      sel.set_index(count++, i);
    }
  }
  duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
  const auto kept =
    col.GatherFilter(state, anchor, span, sel, count, filter_state,
                     irs::NullCheckKind::None, out);
  duckdb::idx_t next = 0;
  for (duckdb::idx_t i = 0; i < span; ++i) {
    const auto g = anchor + i;
    const auto v = value(g);
    const bool expected = offered(g) && passes(v);
    const bool got = next < kept && sel.get_index(next) == i;
    ASSERT_EQ(got, expected) << "row " << g;
    if (got) {
      const auto held = out.GetValue(i);
      ASSERT_EQ(held.IsNull(), !v) << "row " << g;
      if (v) {
        EXPECT_EQ(duckdb::StringValue::Get(held), *v) << "row " << g;
      }
      ++next;
    }
  }
  EXPECT_EQ(next, kept);
}

inline void ExpectFilterKeeps(irs::SegmentReader& r,
                              const irs::ColumnReader& col,
                              duckdb::TableFilterState& filter_state,
                              uint64_t rows, const Offered& offered,
                              const Value& value, const Passes& passes) {
  auto state = col.InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < rows; anchor += STANDARD_VECTOR_SIZE) {
    ExpectFilteredSpan(col, state, anchor,
                       std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE),
                       filter_state, offered, value, passes);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
  }
}

inline std::vector<std::string> DescribedBlocks(const irs::SegmentReader& reader,
                                                const irs::ColumnReader& col) {
  irs::ReadContext ctx{reader};
  std::vector<std::string> described;
  for (size_t block = 0; block != col.DataBlocks().size(); ++block) {
    const auto segment = col.OpenSegment(block, ctx);
    segment->function.describe(*segment, described.emplace_back());
  }
  return described;
}

inline bool EveryBlockIsADictionary(const irs::SegmentReader& reader,
                                    const irs::ColumnReader& col) {
  return absl::c_all_of(DescribedBlocks(reader, col), [](const auto& block) {
    return absl::StrContains(block, "dict");
  });
}

}  // namespace tests::text
