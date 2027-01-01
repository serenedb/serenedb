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

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/base_table.hpp"

namespace {

TEST(QuotedNameTest, EveryKeywordReadsBackAsTheNameItStandsFor) {
  const auto keywords = duckdb::Parser::KeywordList();
  ASSERT_LT(400, keywords.size());
  for (const auto& keyword : keywords) {
    SCOPED_TRACE(keyword.name);
    const auto name = duckdb::SQLIdentifier::ToString(keyword.name);
    auto parser = duckdb::Parser::GetBuiltinParser();
    const auto column = parser.ParseSingleExpression(name);
    ASSERT_EQ(duckdb::ExpressionType::COLUMN_REF, column->GetExpressionType());
    EXPECT_EQ(keyword.name,
              irs::utils::downCast<duckdb::ColumnRefExpression>(*column)
                .GetColumnName());
    const auto query = parser.ParseSelectNode(
      absl::StrCat("SELECT 1 FROM ", name, " AS ", name));
    const auto& from =
      *irs::utils::downCast<duckdb::SelectNode>(*query).from_table;
    ASSERT_EQ(duckdb::TableReferenceType::BASE_TABLE, from.type);
    EXPECT_EQ(keyword.name,
              irs::utils::downCast<duckdb::BaseTableRef>(from).Table());
    EXPECT_EQ(keyword.name, from.alias);
  }
}

}  // namespace
