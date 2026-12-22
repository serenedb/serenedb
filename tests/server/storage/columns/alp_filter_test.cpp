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

#include <cstdint>
#include <cstring>
#include <iresearch/common/enums/compression_type.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "formats/column/support/flushed_blocks.hpp"
#include "host.hpp"
#include "tests_shared.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::flushed_blocks;
using enum duckdb::CompressionType;

class ColAlpFilterTest : public ::testing::Test {
 protected:
  ::tests::Host _host{{.threads = 1}};
  duckdb::DatabaseInstance& _db = irs::Runtime::Get().Db();
};

TEST_F(ColAlpFilterTest,
       AnAlpVectorPackedAtSixtyFourBitsAnswersFiltersByItsValues) {
  constexpr uint32_t kCount = 32;
  constexpr uint32_t kVectorHeader = 13;
  constexpr uint32_t kPacked = kCount * sizeof(uint64_t);
  const duckdb::LogicalType type = duckdb::LogicalType::DOUBLE;
  std::vector<duckdb::Value> values;
  std::string vector(kVectorHeader, '\0');
  vector[12] = 64;
  for (uint32_t i = 0; i < kCount; ++i) {
    const uint64_t digit = i * 3 % kCount;
    values.push_back(duckdb::Value::DOUBLE(static_cast<double>(digit)));
    vector.append(reinterpret_cast<const char*>(&digit), sizeof(digit));
  }
  ASSERT_EQ(vector.size(), kVectorHeader + kPacked);
  const uint32_t start =
    sizeof(uint32_t) +
    (sizeof(uint32_t) - (sizeof(uint32_t) + kVectorHeader) % sizeof(uint32_t)) %
      sizeof(uint32_t);
  std::string segment(start, '\0');
  segment.append(vector);
  segment.append(reinterpret_cast<const char*>(&start), sizeof(start));
  const auto metadata_end = static_cast<uint32_t>(segment.size());
  std::memcpy(segment.data(), &metadata_end, sizeof(metadata_end));
  auto stats = duckdb::NumericStats::CreateEmpty(type);
  duckdb::NumericStats::SetMin<double>(stats, 0);
  duckdb::NumericStats::SetMax<double>(stats, kCount - 1);
  stats.SetHasNoNullFast();
  const Rows rows{type, values};
  FlushedBlocks blocks{type};
  blocks.Add(*irs::codecs::GetCodec(COMPRESSION_ALP, type.InternalType()),
             std::move(stats), kCount, segment, {});
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
  auto r = blocks.Open(dir);
  ASSERT_NO_FATAL_FAILURE(rows.ExpectReadBack(r));
  const auto* col = r.Column(kField);
  duckdb::Connection con{_db};
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_LESSTHAN,
      std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::DOUBLE(10)))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (duckdb::idx_t i = 0; i < kCount; ++i) {
    sel.set_index(i, i);
  }
  duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
  const auto kept =
    col->GatherFilter(state, 0, kCount, sel, kCount, *filter_state,
                      irs::NullCheckKind::None, out);
  std::vector<duckdb::idx_t> want;
  for (uint32_t i = 0; i < kCount; ++i) {
    if (values[i].GetValue<double>() < 10) {
      want.push_back(i);
    }
  }
  ASSERT_EQ(kept, want.size());
  for (duckdb::idx_t k = 0; k < kept; ++k) {
    EXPECT_EQ(sel.get_index(k), want[k]);
    EXPECT_EQ(out.GetValue(want[k]).GetValue<double>(),
              values[want[k]].GetValue<double>());
  }
}

}  // namespace
}  // namespace sdb::test
