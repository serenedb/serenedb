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

#include <array>
#include <iresearch/catalog/role_graph.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/parser/statement/delete_statement.hpp>
#include <iresearch/parser/statement/insert_statement.hpp>
#include <iresearch/planner/expression/bound_parameter_data.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/task.hpp>

#include "connector/functions/es_bulk.h"

namespace sdb::connector {

struct EsPendingInserts {
  std::vector<EsWriteItem*> items;
  size_t bytes = 0;
};

struct EsWriteGroup {
  using Ids = irs::containers::FlatHashMap<std::string_view, EsWriteItem*>;

  EsPendingInserts inserts;
  EsPendingInserts creates;
  std::vector<EsWriteItem*> deletes;
  std::vector<EsWriteItem*> updates;
  Ids ids;
  std::string_view last_id;

  auto Parts() const {
    return std::array{&inserts.items, &creates.items, &deletes, &updates};
  }

  bool AddId(EsWriteItem& item, size_t capacity);
};

class EsWriteGroups {
 public:
  explicit EsWriteGroups(std::span<EsWriteItem> items) : _items{items} {}

  EsWriteGroup* Next();

 private:
  using Groups = irs::containers::FlatHashMap<std::string_view,
                                              std::unique_ptr<EsWriteGroup>>;
  std::span<EsWriteItem> _items;
  size_t _position = 0;
  EsWriteGroup _first;
  Groups _other;
  std::optional<Groups::iterator> _next;
  EsWriteGroup* _full = nullptr;
};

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

struct EsBulkResult {
  std::string index;
  std::vector<std::vector<EsBulkItem>> created;
  EsBatch batch;
};

int ResultErrcode(duckdb::QueryResult& result);

class EsWriter {
 public:
  using Args = duckdb::identifier_map_t<duckdb::BoundParameterData>;
  using Query = yaclib::Task<std::unique_ptr<duckdb::QueryResult>>;

  explicit EsWriter(duckdb::ClientContext& context, bool standalone)
    : _context{context},
      _standalone{standalone},
      _insert_first{standalone} {}
  virtual ~EsWriter() = default;

  yaclib::Task<> ApplyBulk(std::string_view index,
                           const std::shared_ptr<const std::string>& padded,
                           EsBulkResult& output);
  yaclib::Task<> ApplyDocument(EsWriteItem& item, const char* limit);
  yaclib::Task<> ApplyBatch(std::span<EsWriteItem> items, const char* limit);

 protected:
  using Group = std::span<EsWriteItem*>;

  static std::unique_ptr<duckdb::DeleteStatement> DeleteStatement(
    Group items, Args& args, bool reusable);

 private:
  virtual Query ExecuteInsert(EsInsert insert, const EsBulkInput& input) = 0;
  virtual Query ExecuteDelete(Group items) = 0;
  virtual Query Execute(std::unique_ptr<duckdb::SQLStatement> statement,
                        Args args, std::string_view cache_key) = 0;
  yaclib::Task<> ApplyInserts(Group items, EsWriteGroup::Ids& pending,
                              const char* limit, size_t bytes);
  yaclib::Task<> ApplyDeletes(Group items, EsWriteGroup::Ids& pending);
  yaclib::Task<> ApplyUpdates(Group items, EsWriteGroup::Ids& pending);

  duckdb::ClientContext& _context;
  std::shared_ptr<const std::string> _body;
  const bool _standalone;
  bool _insert_first;
};

void ApplyEsWrites(duckdb::ClientContext& context,
                   const duckdb::RoleAccess& role, std::span<EsWriteItem> items,
                   const char* limit);

}  // namespace sdb::connector
