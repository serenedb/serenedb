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

#include <absl/functional/function_ref.h>
#include <absl/time/time.h>

#include <array>
#include <iresearch/main/query_result.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <iresearch/planner/expression/bound_parameter_data.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/node_hash_map.hpp>
#include <magic_enum/magic_enum.hpp>
#include <vector>
#include <yaclib/coro/task.hpp>
#include <yaclib/lazy/task.hpp>

#include "catalog/scope.hpp"
#include "connector/functions/es_bulk.hpp"
#include "connector/functions/es_mapping.hpp"

namespace sdb::connector {

struct EsWriteGroup {
  struct Part {
    std::vector<EsWriteItem*> items;
    size_t bytes = 0;
  };

  std::array<Part, magic_enum::enum_count<EsAction>()> parts;
  EsItemsById ids;
  std::string_view last_id;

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

class EsItemFinder {
 public:
  EsItemFinder(std::span<EsWriteItem*> items, const EsItemsById& known)
    : _items{items}, _known{known} {}

  EsWriteItem* Find(std::string_view id);

 private:
  std::span<EsWriteItem*> _items;
  const EsItemsById& _known;
  EsItemsById _all;
  size_t _next = 0;
};

enum class EsWriteKind : uint8_t {
  Insert,
  Ignore,
  Replace,
  Delete,
  Update,
};

struct EsStatement {
  using ArgTypes = duckdb::identifier_map_t<duckdb::LogicalType>;

  std::string_view index;
  EsWriteKind kind;
  bool parallel = false;
  bool single = false;

  bool ById() const {
    return kind == EsWriteKind::Delete || kind == EsWriteKind::Update;
  }
  std::string Key() const;
  std::unique_ptr<duckdb::SQLStatement> Build(
    const EsBulkInput* input = nullptr) const;
  ArgTypes Types() const;
  std::vector<duckdb::Value> Values(const EsBulkInput& input) const;
};

struct EsBulkResult {
  std::string index;
  std::vector<std::vector<EsBulkItem>> created;
  EsBatch batch;
};

int ResultErrcode(duckdb::QueryResult& result);

// Whether a statement may have failed because a name it uses is not an index.
// Which error an alias causes depends on the statement.
bool MayMissEsIndex(int errcode);

class EsWriter {
 public:
  using Query = yaclib::Task<std::unique_ptr<duckdb::QueryResult>>;

  EsWriter(duckdb::ClientContext& context, bool own_transactions)
    : _context{context},
      _own_transactions{own_transactions},
      _insert_first{own_transactions} {}
  virtual ~EsWriter() = default;

  void ReturnSources(EsUpdatedSources& sources) { _sources = &sources; }

  // The items name the index an alias stands for afterwards; the writer owns
  // that name.
  yaclib::Task<> ApplyBulk(std::string_view index, bool require_alias,
                           const std::shared_ptr<const std::string>& padded,
                           EsBulkResult& output);
  yaclib::Task<> ApplyDocument(EsWriteItem& item, const char* limit);
  yaclib::Task<> ApplyBatch(EsBatch& batch, const char* limit);

 protected:
  absl::Duration _wait_left = kEsConflictWait;

 private:
  virtual Query Execute(EsStatement statement, const EsBulkInput& input) = 0;
  virtual std::string Resolve(std::string_view name, bool require_alias) = 0;
  Query Run(EsStatement statement, const EsBulkInput& input);
  void ResolveItems(std::span<EsWriteItem> items);
  void NameTargets(std::span<EsWriteItem> items) const;
  virtual void ChangeMapping(
    std::string_view index,
    absl::FunctionRef<void(const catalog::RunScope*)> change) = 0;
  yaclib::Task<> ApplyParts(std::span<EsWriteGroup::Part> parts,
                            const EsItemsById& ids, const char* limit);
  yaclib::Task<> MapAndRetry(std::vector<EsWriteItem*> items,
                             const EsItemsById& ids, const char* limit);
  void MapFields(std::span<EsWriteItem*> items, const char* limit, bool last);
  yaclib::Task<> Apply(EsBulkInput input);
  void Fail(std::span<EsWriteItem*> items, const duckdb::ErrorData& error);
  yaclib::Task<> ApplyInserts(const EsBulkInput& input);
  yaclib::Task<> ApplyDeletes(const EsBulkInput& input);
  yaclib::Task<> ApplyUpdates(const EsBulkInput& input);

  duckdb::ClientContext& _context;
  std::shared_ptr<const std::string> _body;
  irs::containers::NodeHashMap<std::string, std::string> _targets;
  std::span<const EsWriteItem> _items;
  EsUnmapped _unmapped;
  EsUpdatedSources* _sources = nullptr;
  const bool _own_transactions;
  bool _insert_first;
};

void ApplyEsWrites(duckdb::ClientContext& context,
                   const catalog::RunScope* scope, EsBatch& batch,
                   const char* limit);

}  // namespace sdb::connector
