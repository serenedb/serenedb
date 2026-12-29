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

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/scope.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/index_vector.hpp"

namespace sdb::connector {

struct RowRules {
  struct NotNull {
    uint32_t column = 0;
    std::string name;
  };
  struct Computed {
    std::unique_ptr<duckdb::Expression> value;
    std::string name;
    uint32_t next_stored = 0;
  };

  RowRules(duckdb::ClientContext& context, const catalog::RunScope* scope,
           const catalog::Object& table,
           std::span<const duckdb::PhysicalIndex> assigned = {});

  bool IsParallelUnsafe() const;

  std::string schema;
  std::string table;
  std::vector<std::unique_ptr<duckdb::Expression>> domains;
  std::vector<NotNull> not_null;
  std::vector<Computed> generated;
  std::vector<Computed> checks;
  bool shows_rows = false;
};

[[noreturn]] void ThrowNullValue(std::string_view table,
                                 std::string_view column,
                                 std::string_view detail = {},
                                 std::string_view schema = {});
[[noreturn]] void ThrowCheckFailed(std::string_view table,
                                   std::string_view check,
                                   std::string_view detail = {},
                                   std::string_view schema = {});

class RowChecker final {
 public:
  RowChecker(duckdb::ClientContext& context, const RowRules& rules);

  void Check(duckdb::DataChunk& rows);

 private:
  duckdb::ClientContext& _context;
  const RowRules& _rules;
  duckdb::ExpressionExecutor _executor;
  duckdb::DataChunk _results;
};

}  // namespace sdb::connector
