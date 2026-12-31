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

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/join_ref_type.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/session/connection.hpp"
#include "tests/server/test_functions.hpp"

namespace {

using duckdb::ClientContext;
using duckdb::ConstantExpression;
using duckdb::Identifier;
using duckdb::LogicalType;
using duckdb::ParsedExpression;
using duckdb::TableFunction;
using duckdb::TableFunctionBindInput;
using duckdb::TableFunctionRef;
using duckdb::TableRef;
using duckdb::Value;
using irs::utils::downCast;

struct LeafData final : duckdb::TableFunctionData {
  int64_t depth;
  std::string name;
};

struct LeafState final : duckdb::GlobalTableFunctionState {
  bool emitted = false;
};

std::unique_ptr<duckdb::FunctionData> BindLeaf(ClientContext&,
                                               TableFunctionBindInput& input,
                                               std::vector<LogicalType>& types,
                                               std::vector<Identifier>& names) {
  auto leaf = std::make_unique<LeafData>();
  leaf->depth = input.inputs[0].GetValue<int64_t>();
  leaf->name = input.inputs[1].GetValue<std::string>();
  types = {LogicalType::BIGINT, LogicalType::VARCHAR};
  names.emplace_back(absl::StrCat("depth_", leaf->name));
  names.emplace_back(absl::StrCat("col_", leaf->name));
  return leaf;
}

void ReadLeaf(ClientContext&, duckdb::TableFunctionInput& input,
              duckdb::DataChunk& output) {
  auto& state = downCast<LeafState>(*input.global_state);
  if (state.emitted) {
    output.SetChildCardinality(0);
    return;
  }
  const auto& leaf = downCast<LeafData>(*input.bind_data);
  output.data[0].Append(Value::BIGINT(leaf.depth));
  output.data[1].Append(Value{leaf.name});
  output.SetChildCardinality(1);
  state.emitted = true;
}

std::unique_ptr<TableRef> ExpandTree(ClientContext&,
                                     TableFunctionBindInput& input) {
  const auto depth = input.inputs[0].GetValue<int64_t>();
  if (depth <= 0) {
    return nullptr;
  }
  const auto name = input.inputs[1].GetValue<std::string>();
  const auto branch = [&](const char* side) {
    std::vector<std::unique_ptr<ParsedExpression>> args;
    args.reserve(2);
    args.push_back(ConstantExpression::Integer(depth - 1));
    args.push_back(ConstantExpression::String(absl::StrCat(name, side)));
    auto ref = std::make_unique<TableFunctionRef>();
    ref->alias = Identifier{absl::StrCat("inner_table_", name, side)};
    ref->function = std::make_unique<duckdb::FunctionExpression>(
      "bind_replace_demo", std::move(args));
    return ref;
  };
  auto join = std::make_unique<duckdb::JoinRef>(duckdb::JoinRefType::CROSS);
  join->left = branch("L");
  join->right = branch("R");
  return join;
}

void RegisterTree(duckdb::BuiltinFunctions& loader) {
  TableFunction tree{"bind_replace_demo",
                     {LogicalType::BIGINT, LogicalType::VARCHAR},
                     ReadLeaf,
                     BindLeaf,
                     [](ClientContext&, duckdb::TableFunctionInitInput&)
                       -> std::unique_ptr<duckdb::GlobalTableFunctionState> {
                       return std::make_unique<LeafState>();
                     }};
  tree.bind_replace = ExpandTree;
  loader.AddFunction(std::move(tree));
}

SDB_TEST_FUNCTIONS kTree{"bind replace tree", &RegisterTree};

TEST(TableBindReplaceTest, RecursiveReplacementFallsBackToRegularBindAtLeaves) {
  duckdb::Connection con;
  auto description =
    con.Query("DESCRIBE SELECT * FROM bind_replace_demo(2, 'hello_')");
  description->ThrowIfError();
  constexpr std::array kNames{
    "depth_hello_LL", "col_hello_LL", "depth_hello_LR", "col_hello_LR",
    "depth_hello_RL", "col_hello_RL", "depth_hello_RR", "col_hello_RR"};
  ASSERT_EQ(description->RowCount(), kNames.size());
  const auto& columns = description->Collection();
  for (size_t i = 0; i < kNames.size(); ++i) {
    EXPECT_EQ(columns.GetValue(0, i).GetValue<std::string>(), kNames[i]);
  }
  auto result = con.Query(
    "SELECT depth_hello_LL, col_hello_LL FROM bind_replace_demo(2, 'hello_')");
  result->ThrowIfError();
  ASSERT_EQ(result->RowCount(), 1);
  const auto& row = result->Collection();
  EXPECT_EQ(row.GetValue(0, 0).GetValue<int64_t>(), 0);
  EXPECT_EQ(row.GetValue(1, 0).GetValue<std::string>(), "hello_LL");
}

std::unique_ptr<TableRef> ReplaceWithRange(ClientContext&,
                                           TableFunctionBindInput& input) {
  const auto value = input.inputs[0].GetValue<int64_t>();
  if (value < 0) {
    return nullptr;
  }
  std::vector<std::unique_ptr<ParsedExpression>> args;
  args.push_back(ConstantExpression::FromValue(Value::BIGINT(value)));
  auto ref = std::make_unique<TableFunctionRef>();
  ref->function =
    std::make_unique<duckdb::FunctionExpression>("range", std::move(args));
  return ref;
}

void RegisterAlias(duckdb::BuiltinFunctions& loader) {
  TableFunction alias{
    "bind_replace_demo2", {LogicalType::BIGINT}, nullptr, nullptr};
  alias.bind_replace = ReplaceWithRange;
  loader.AddFunction(std::move(alias));
}

SDB_TEST_FUNCTIONS kAlias{"bind replace alias", &RegisterAlias};

TEST(TableBindReplaceTest, ReplacementRequiredWithoutRegularBind) {
  duckdb::Connection con;
  auto result = con.Query("SELECT * FROM bind_replace_demo2(3)");
  result->ThrowIfError();
  ASSERT_EQ(result->RowCount(), 3);
  const auto& rows = result->Collection();
  for (int64_t i = 0; i < 3; ++i) {
    EXPECT_EQ(rows.GetValue(0, i).GetValue<int64_t>(), i);
  }

  auto error = con.Query("SELECT * FROM bind_replace_demo2(-3)");
  EXPECT_THROW(error->Fetch(), irs::FeatureNotSupported);
  ASSERT_TRUE(error->HasError());
  EXPECT_TRUE(absl::StrContains(error->GetError(), "for internal use only"))
    << error->GetError();
}

}  // namespace
