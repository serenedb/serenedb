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

#include "tests/server/function/search/sql_oracle.hpp"

#include <gtest/gtest.h>

#include <format>
#include "server/database/engine.hpp"
#include "server/database/runtime.hpp"
#include <unordered_map>

namespace sdb::test {

struct SqlOracle::Impl {
  Impl() : con{irs::Runtime::Get().Db()} {
    auto result = con.Query(
      "SET disabled_optimizers = "
      "'expression_rewriter,statistics_propagation,in_clause,regex_range'");
    if (result->HasError()) {
      throw std::runtime_error{result->GetError()};
    }
  }

  duckdb::PreparedStatement* Statement(const std::string& expression,
                                       std::string& error) {
    auto it = prepared.find(expression);
    if (it == prepared.end()) {
      auto stmt = con.Prepare(std::format(
        "FROM (VALUES ($1::VARCHAR)) AS sql_oracle(input) SELECT {}",
        expression));
      it = prepared.emplace(expression, std::move(stmt)).first;
    }
    if (it->second->HasError()) {
      error = it->second->GetError();
      return nullptr;
    }
    return it->second.get();
  }

  duckdb::Connection con;
  std::unordered_map<std::string, std::unique_ptr<duckdb::PreparedStatement>>
    prepared;
};

SqlOracle::SqlOracle() : _impl{std::make_unique<Impl>()} {}

SqlOracle::~SqlOracle() = default;

namespace {

thread_local std::unique_ptr<SqlOracle> gSharedOracle;

struct SharedOracleRelease final : ::testing::Environment {
  void TearDown() final { gSharedOracle.reset(); }
};

[[maybe_unused]] auto* const kSharedOracleRelease =
  ::testing::AddGlobalTestEnvironment(new SharedOracleRelease);

}  // namespace

SqlOracle& SqlOracle::Shared() {
  if (!gSharedOracle) {
    gSharedOracle = std::make_unique<SqlOracle>();
  }
  return *gSharedOracle;
}

std::optional<std::string> SqlOracle::Prepare(const std::string& expression) {
  std::string error;
  if (_impl->Statement(expression, error) == nullptr) {
    return error;
  }
  return std::nullopt;
}

SqlVerdict SqlOracle::Evaluate(const std::string& expression,
                               std::string_view value) {
  SqlVerdict out;
  auto* stmt = _impl->Statement(expression, out.error);
  if (stmt == nullptr) {
    return out;
  }
  try {
    std::vector<duckdb::Value> params;
    params.emplace_back(std::string{value});
    auto result = stmt->Execute(params);
    if (result->HasError()) {
      out.error = result->GetError();
      return out;
    }
    if (result->RowCount() != 1 || result->ColumnCount() != 1) {
      out.error = std::format("oracle query returned {} rows x {} columns",
                              result->RowCount(), result->ColumnCount());
      return out;
    }
    const auto cell = result->Collection().GetValue(0, 0);
    if (cell.IsNull()) {
      out.kind = SqlVerdict::Kind::Rejected;
      return out;
    }
    const auto text = [](const duckdb::Value& v) {
      const auto id = v.type().id();
      return id == duckdb::LogicalTypeId::VARCHAR ||
                 id == duckdb::LogicalTypeId::BLOB
               ? duckdb::StringValue::Get(v)
               : duckdb::StringValue::Get(
                   v.DefaultCastAs(duckdb::LogicalType::VARCHAR));
    };
    const auto id = cell.type().id();
    if (id == duckdb::LogicalTypeId::LIST ||
        id == duckdb::LogicalTypeId::ARRAY) {
      const auto& elements = id == duckdb::LogicalTypeId::LIST
                               ? duckdb::ListValue::GetChildren(cell)
                               : duckdb::ArrayValue::GetChildren(cell);
      for (const auto& element : elements) {
        if (!element.IsNull()) {
          out.terms.push_back(text(element));
        }
      }
    } else {
      out.terms.push_back(text(cell));
    }
    out.kind = SqlVerdict::Kind::Tokens;
  } catch (const std::exception& e) {
    out.error = e.what();
    out.kind = SqlVerdict::Kind::Error;
  }
  return out;
}

std::string_view SqlVerdictName(SqlVerdict::Kind kind) noexcept {
  switch (kind) {
    case SqlVerdict::Kind::Rejected:
      return "rejected";
    case SqlVerdict::Kind::Tokens:
      return "tokens";
    case SqlVerdict::Kind::Error:
      return "error";
  }
  return "unknown";
}

}  // namespace sdb::test
