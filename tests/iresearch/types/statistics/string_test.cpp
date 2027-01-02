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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"

namespace {

using duckdb::BaseStatistics;
using duckdb::ExpressionType;
using duckdb::FilterPropagateResult;
using duckdb::LogicalType;
using duckdb::string_t;
using duckdb::StringStats;
using duckdb::StringStatsType;

constexpr size_t kMost = duckdb::StringStatsData::MAX_BOUND_SIZE;

using Texts = std::vector<std::string>;

BaseStatistics StatisticsOf(const Texts& texts) {
  duckdb::StatsWriter<string_t> writer{LogicalType::VARCHAR};
  for (const auto& text : texts) {
    writer.Update(string_t{text});
  }
  auto stats = StringStats::CreateEmpty(LogicalType::VARCHAR);
  writer.Merge(stats);
  return stats;
}

void ExpectBound(std::string_view value, std::string_view bound,
                 StringStatsType type) {
  EXPECT_EQ(value.substr(0, kMost), bound);
  EXPECT_EQ(value.size() <= kMost ? StringStatsType::EXACT_STATS
                                  : StringStatsType::TRUNCATED_STATS,
            type);
}

void ExpectBounds(const Texts& texts, const BaseStatistics& stats) {
  const auto [least, most] = std::minmax_element(texts.begin(), texts.end());
  ASSERT_TRUE(StringStats::HasMinMax(stats));
  ExpectBound(*least, StringStats::Min(stats), StringStats::GetMinType(stats));
  ExpectBound(*most, StringStats::Max(stats), StringStats::GetMaxType(stats));
}

BaseStatistics ReadBack(const BaseStatistics& stats) {
  duckdb::MemoryStream stream;
  duckdb::BinarySerializer::Serialize(stats, stream);
  stream.Rewind();
  duckdb::BinaryDeserializer in{stream};
  const LogicalType type = stats.GetType();
  in.Set<const LogicalType&>(type);
  in.Begin();
  auto read = BaseStatistics::Deserialize(in);
  in.End();
  in.Unset<LogicalType>();
  return read;
}

std::string RandomText(std::mt19937_64& gen) {
  constexpr std::array<size_t, 11> kSizes{0,  1,  11, 12, 13, 20,
                                          31, 32, 33, 64, 300};
  std::string text(kSizes[gen() % kSizes.size()], 'a');
  for (size_t left = gen() % 3; left != 0 && !text.empty(); --left) {
    text[gen() % text.size()] = static_cast<char>('a' + gen() % 3);
  }
  return text;
}

Texts RandomTexts(std::mt19937_64& gen) {
  Texts texts(1 + gen() % 5);
  for (auto& text : texts) {
    text = RandomText(gen);
  }
  return texts;
}

TEST(StringStatisticsTest, BoundsAreCutWhereverTheyComeFrom) {
  const std::string shorter(kMost, 'x');
  const std::string longer(100000, 'x');
  for (const auto& value :
       {std::string{}, std::string{"a word"}, shorter, shorter + "y", longer}) {
    SCOPED_TRACE(value.size());
    ExpectBounds({value}, StatisticsOf({value}));
    auto set = StringStats::CreateUnknown(LogicalType::VARCHAR);
    StringStats::SetMin(set, string_t{value}, StringStatsType::EXACT_STATS);
    StringStats::SetMax(set, string_t{value}, StringStatsType::EXACT_STATS);
    ExpectBounds({value}, set);
    auto constant = StringStats::CreateEmpty(LogicalType::VARCHAR);
    StringStats::FromConstant(constant, string_t{value});
    ExpectBounds({value}, constant);
    ExpectBounds({value}, ReadBack(set));
    ExpectBounds({value}, set.Copy());
  }
}

TEST(StringStatisticsTest, BoundsOfManyTexts) {
  std::mt19937_64 gen{1};
  for (int i = 0; i != 20000; ++i) {
    const auto texts = RandomTexts(gen);
    const auto stats = StatisticsOf(texts);
    SCOPED_TRACE(stats.ToString());
    ASSERT_NO_FATAL_FAILURE(ExpectBounds(texts, stats));
    ASSERT_NO_FATAL_FAILURE(ExpectBounds(texts, ReadBack(stats)));
    ASSERT_FALSE(HasFailure());
  }
}

bool Passes(ExpressionType comparison, std::string_view text,
            std::string_view constant) {
  switch (comparison) {
    case ExpressionType::COMPARE_EQUAL:
      return text == constant;
    case ExpressionType::COMPARE_NOTEQUAL:
      return text != constant;
    case ExpressionType::COMPARE_GREATERTHAN:
      return text > constant;
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return text >= constant;
    case ExpressionType::COMPARE_LESSTHAN:
      return text < constant;
    default:
      return text <= constant;
  }
}

TEST(StringStatisticsTest, NoRowIsLostToACutBound) {
  std::mt19937_64 gen{2};
  for (int i = 0; i != 20000; ++i) {
    auto texts = RandomTexts(gen);
    auto stats = StatisticsOf(texts);
    if (i % 2 == 0) {
      const auto others = RandomTexts(gen);
      stats.Merge(StatisticsOf(others));
      texts.insert(texts.end(), others.begin(), others.end());
    }
    const auto constant =
      i % 3 == 0 ? texts[gen() % texts.size()] : RandomText(gen);
    for (const auto comparison :
         {ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_NOTEQUAL,
          ExpressionType::COMPARE_GREATERTHAN,
          ExpressionType::COMPARE_GREATERTHANOREQUALTO,
          ExpressionType::COMPARE_LESSTHAN,
          ExpressionType::COMPARE_LESSTHANOREQUALTO}) {
      const auto passing = std::count_if(
        texts.begin(), texts.end(),
        [&](const auto& text) { return Passes(comparison, text, constant); });
      const auto verdict =
        StringStats::CheckZonemap(stats, comparison, string_t{constant});
      SCOPED_TRACE(absl::StrCat(stats.ToString(), " against ", constant));
      if (verdict == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
        ASSERT_EQ(0, passing);
      } else if (verdict == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
        ASSERT_EQ(texts.size(), passing);
      }
    }
  }
}

}  // namespace
