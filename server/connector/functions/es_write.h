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

#include <iresearch/catalog/role_graph.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/parser/statement/delete_statement.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/planner/expression/bound_parameter_data.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/task.hpp>

#include "connector/functions/es.h"

namespace sdb::connector {

enum class EsInsertMode : uint8_t {
  Insert,
  Ignore,
  Replace,
};

struct EsInsert {
  std::string_view index;
  EsInsertMode mode;
  bool parallel;

  std::string Key() const;
  std::unique_ptr<duckdb::InsertStatement> Statement(
    const EsBulkInput* input = nullptr) const;
};

struct EsGroupedSource final : duckdb::TableFunctionInfo {
  explicit EsGroupedSource(const EsBulkInput& input) : input{input} {}
  const EsBulkInput& input;
};

struct EsBulkResult {
  std::string index;
  std::vector<std::vector<EsBulkItem>> created;
  EsBatch batch;
};

class EsWriter {
 public:
  using Args = duckdb::identifier_map_t<duckdb::BoundParameterData>;
  using Query = yaclib::Task<std::unique_ptr<duckdb::QueryResult>>;

  explicit EsWriter(duckdb::ClientContext& context, bool retry)
    : _context{context}, _retry{retry} {}
  virtual ~EsWriter() = default;

  yaclib::Task<> ApplyBulk(std::string_view index, std::string_view body,
                           size_t capacity, EsBulkResult& output);
  yaclib::Task<> ApplyDocument(EsWriteItem& item, const char* limit);
  yaclib::Task<> ApplyBatch(std::span<EsWriteItem> items, const char* limit);

 private:
  virtual Query ExecuteInsert(EsInsert insert, const EsBulkInput& input) = 0;
  virtual Query ExecuteDelete(
    std::unique_ptr<duckdb::DeleteStatement> statement, Args* args) = 0;
  using Group = std::span<EsWriteItem*>;
  yaclib::Task<> ApplyInserts(Group items, EsWriteGroup::Ids& pending,
                              const char* limit, size_t bytes);
  yaclib::Task<> ApplyDeletes(Group items, EsWriteGroup::Ids& pending);

  duckdb::ClientContext& _context;
  bool _retry;
};

void ApplyEsWrites(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, std::span<EsWriteItem> items,
                   const char* limit);

}  // namespace sdb::connector
