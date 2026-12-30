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

#include "server/storage/keys/row_rules.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/dml/row_checks.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder/row.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/full_scanner.hpp"

namespace sdb::search {
namespace {

class Unseen {
 public:
  struct Rows {
    bool all = false;
    std::optional<irs::DocumentMask> some;
  };

  Unseen(const StoreVersion& now, const StoreVersion& seen) : _now{now} {
    _seen.reserve(seen.entries.size());
    for (const auto& entry : seen.entries) {
      _seen.insert(entry->Id());
    }
    if (!now.moved || _seen.empty()) {
      return;
    }
    for (const auto& [source, moved] : *now.moved) {
      if (moved->tick <= seen.tick) {
        continue;
      }
      for (const auto& map : moved->maps) {
        auto& sources = _sources[map.target];
        if (sources.empty() || sources.back() != source) {
          sources.push_back(source);
        }
      }
    }
  }

  const Rows& Of(uint64_t id) {
    if (const auto it = _rows.find(id); it != _rows.end()) {
      return it->second;
    }
    auto rows = Find(id);
    return _rows.emplace(id, std::move(rows)).first->second;
  }

 private:
  Rows Find(uint64_t id) {
    if (_seen.contains(id)) {
      return {};
    }
    const auto sources = _sources.find(id);
    if (sources == _sources.end()) {
      return {.all = true};
    }
    irs::DocumentMaskBuilder docs;
    irs::DocumentMaskBuilder others;
    for (const auto source : sources->second) {
      const auto& rows = Of(source);
      const auto& maps = _now.moved->find(source)->second->maps;
      if (rows.all) {
        for (const auto& map : maps) {
          if (map.target == id) {
            irs::AddTargets(map, docs);
          }
        }
      } else if (rows.some) {
        irs::MapDocs(maps, *rows.some,
                     [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                       return map.target == id ? docs : others;
                     });
      }
    }
    return docs.Empty() ? Rows{} : Rows{.some = std::move(docs).Finish()};
  }

  const StoreVersion& _now;
  irs::TrackedFlatHashSet<uint64_t> _seen;
  irs::TrackedFlatHashMap<uint64_t, irs::TrackedVector<uint64_t>> _sources;
  irs::TrackedNodeHashMap<uint64_t, Rows> _rows;
};

std::vector<irs::ColumnstoreProjection> ProjectionsOf(
  std::span<const connector::ColumnId> columns) {
  std::vector<irs::ColumnstoreProjection> projections;
  projections.reserve(columns.size());
  for (size_t i = 0; i != columns.size(); ++i) {
    projections.push_back({.output_slot = i, .column_id = columns[i]});
  }
  return projections;
}

struct Rule {
  std::vector<duckdb::idx_t> not_null;
  std::unique_ptr<duckdb::Expression> check;
  std::string_view name;
};

struct Rules {
  duckdb::idx_t Slot(const connector::ColumnId column,
                     const duckdb::LogicalType& type) {
    const auto it = absl::c_find(columns, column);
    const auto slot = static_cast<duckdb::idx_t>(it - columns.begin());
    if (it == columns.end()) {
      columns.push_back(column);
      types.push_back(type);
    }
    return slot;
  }

  std::vector<connector::ColumnId> columns;
  std::vector<duckdb::LogicalType> types;
  std::vector<Rule> rules;
};

Rules BindRules(duckdb::ClientContext& context, const catalog::Object& table,
                std::span<const catalog::Oid> wanted) {
  const auto& definition = table.As<catalog::TableDefinition>();
  std::vector<const catalog::Column*> stored;
  stored.reserve(definition.columns.size());
  for (const auto& column : connector::RowColumns(definition)) {
    stored.push_back(&column);
  }
  Rules bound;
  for (const auto& constraint : definition.constraints) {
    if (!absl::c_linear_search(wanted, constraint.oid)) {
      continue;
    }
    SDB_ASSERT(IsRule(constraint));
    auto& rule = bound.rules.emplace_back(Rule{.name = constraint.name});
    if (constraint.type != catalog::Constraint::Type::Check) {
      for (const auto oid : constraint.columns) {
        const auto& column = *catalog::ColumnOf(definition, oid);
        rule.not_null.push_back(bound.Slot(column.storage, column.type));
      }
      continue;
    }
    rule.check = duckdb::RowBinder::BindUnchecked(
      context, table, *constraint.check, duckdb::LogicalType::BOOLEAN,
      duckdb::RowBinder::kCheck);
    duckdb::ExpressionIterator::VisitExpressionMutable<
      duckdb::BoundReferenceExpression>(
      rule.check, [&](duckdb::BoundReferenceExpression& reference, auto&) {
        const auto& column = *stored[reference.Index()];
        reference.IndexMutable() = bound.Slot(column.storage, column.type);
      });
  }
  return bound;
}

[[noreturn]] void ThrowNull(duckdb::ClientContext& context,
                            const catalog::Object& table,
                            connector::ColumnId column, RuleCheck check) {
  const auto& name =
    connector::FindColumn(table.As<catalog::TableDefinition>(), column)->name;
  const auto schema = SchemaNameOf(context, table);
  if (check == RuleCheck::AlteredTable) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
                    ERR_MSG("column \"", name, "\" of relation \"",
                            table.header.name, "\" contains null values"),
                    ERR_SCHEMA(schema), ERR_TABLE(table.header.name),
                    ERR_COLUMN(name));
  }
  connector::ThrowNullValue(table.header.name, name, {}, schema);
}

[[noreturn]] void ThrowViolated(duckdb::ClientContext& context,
                                const catalog::Object& table,
                                std::string_view rule, RuleCheck check) {
  const auto schema = SchemaNameOf(context, table);
  if (check == RuleCheck::AlteredTable) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHECK_VIOLATION),
                    ERR_MSG("check constraint \"", rule, "\" of relation \"",
                            table.header.name, "\" is violated by some row"),
                    ERR_SCHEMA(schema), ERR_TABLE(table.header.name),
                    ERR_CONSTRAINT(rule));
  }
  connector::ThrowCheckFailed(table.header.name, rule, {}, schema);
}

class RuleExecutor {
 public:
  RuleExecutor(duckdb::ClientContext& context, const catalog::Object& table,
               const Rules& rules, RuleCheck check)
    : _context{context},
      _table{table},
      _rules{rules},
      _check{check},
      _executor{context} {
    std::vector<duckdb::LogicalType> types;
    for (const auto& rule : rules.rules) {
      if (rule.check) {
        _executor.AddExpression(*rule.check);
        types.emplace_back(duckdb::LogicalType::BOOLEAN);
      }
    }
    if (!types.empty()) {
      _results.Initialize(duckdb::Allocator::Get(context), types);
    }
  }

  void Check(duckdb::DataChunk& rows) {
    _executor.SetChunk(rows);
    if (_results.ColumnCount() != 0) {
      _results.Reset();
    }
    duckdb::idx_t next = 0;
    for (const auto& rule : _rules.rules) {
      for (const auto slot : rule.not_null) {
        if (duckdb::VectorOperations::HasNull(rows.data[slot])) {
          ThrowNull(_context, _table, _rules.columns[slot], _check);
        }
      }
      if (!rule.check) {
        continue;
      }
      auto& result = _results.data[next];
      _executor.ExecuteExpression(next++, result);
      for (const auto passed : result.Values<bool>()) {
        if (passed.IsValid() && !passed.GetValue()) {
          ThrowViolated(_context, _table, rule.name, _check);
        }
      }
    }
  }

 private:
  duckdb::ClientContext& _context;
  const catalog::Object& _table;
  const Rules& _rules;
  const RuleCheck _check;
  duckdb::ExpressionExecutor _executor;
  duckdb::DataChunk _results;
};

}  // namespace

std::string_view SchemaNameOf(duckdb::ClientContext& context,
                              const catalog::Object& table) {
  const auto* schema =
    ConnectionContext::Get(context).Transaction().Newest(table.header.parent);
  return schema ? std::string_view{schema->header.name} : std::string_view{};
}

irs::TrackedVector<RowsToCheck> RowsSince(const StoreVersion& now,
                                          const StoreVersion& seen) {
  irs::TrackedVector<RowsToCheck> changed;
  Unseen unseen{now, seen};
  const auto segments = now.Segments();
  for (size_t i = 0; i != now.entries.size(); ++i) {
    const auto& entry = *now.entries[i];
    const auto& rows = unseen.Of(entry.Id());
    if (rows.all) {
      changed.push_back({.segment = segments[i]});
      continue;
    }
    irs::DocumentMaskBuilder docs;
    if (rows.some) {
      docs.Merge(*rows.some);
    }
    for (const auto& patched : entry.patched) {
      if (patched.tick > seen.tick) {
        docs.Merge(*patched.Rows());
      }
    }
    if (entry.deleted) {
      docs.Subtract(*entry.deleted);
    }
    if (!docs.Empty()) {
      changed.push_back(
        {.segment = segments[i], .rows = std::move(docs).Finish()});
    }
  }
  return changed;
}

uint64_t CountRows(std::span<const RowsToCheck> rows) noexcept {
  uint64_t count = 0;
  for (const auto& part : rows) {
    count += part.rows ? part.rows->Count() : part.segment.LiveDocs();
  }
  return count;
}

void ScanRows(duckdb::ClientContext& context, const irs::SegmentView& segment,
              const irs::DocumentMask* rows,
              std::span<const connector::ColumnId> columns,
              const std::vector<duckdb::LogicalType>& types,
              absl::FunctionRef<void(duckdb::DataChunk& chunk)> visit) {
  const auto projections = ProjectionsOf(columns);
  irs::ColFilterStateCache filter_states;
  duckdb::DataChunk chunk;
  chunk.Initialize(duckdb::Allocator::Get(context), types);
  if (!rows) {
    duckdb::SelectionVector live{STANDARD_VECTOR_SIZE +
                                 irs::doc_limits::kDocsSlack};
    connector::ScanLiveRows(
      context, segment, 0, segment.Docs(), projections, filter_states, live,
      chunk,
      [&](duckdb::DataChunk& read, uint64_t, std::span<const duckdb::sel_t>) {
        context.InterruptCheck();
        visit(read);
        return true;
      });
    return;
  }
  connector::FullScanner scanner{segment,  projections,   {},   {},
                                 &context, filter_states, false};
  duckdb::SelectionVector picked{STANDARD_VECTOR_SIZE};
  const uint64_t docs = segment.Docs();
  uint64_t window = 0;
  duckdb::idx_t count = 0;
  const auto flush = [&] {
    if (count == 0) {
      return;
    }
    context.InterruptCheck();
    chunk.Reset();
    const auto scanned = scanner.Scan(
      window, std::min<uint64_t>(STANDARD_VECTOR_SIZE, docs - window), chunk,
      &picked, count);
    chunk.SetChildCardinality(scanned);
    visit(chunk);
    count = 0;
  };
  irs::DocumentMask::Cursor cursor{*rows};
  std::array<irs::doc_id_t, STANDARD_VECTOR_SIZE> batch;
  while (const auto read = cursor.Read(batch)) {
    for (const uint64_t row : std::span{batch}.first(read)) {
      const auto start = row - row % STANDARD_VECTOR_SIZE;
      if (start != window) {
        flush();
        window = start;
      }
      picked.set_index(count++, row - start);
    }
  }
  flush();
}

void CheckRules(duckdb::ClientContext& context, const catalog::Object& table,
                std::span<const catalog::Oid> rules,
                std::span<const RowsToCheck> rows, RuleCheck check) {
  if (rules.empty() || rows.empty()) {
    return;
  }
  const auto bound = BindRules(context, table, rules);
  const auto check_part = [&](size_t i) {
    RuleExecutor executor{context, table, bound, check};
    const auto& [segment, some] = rows[i];
    ScanRows(context, segment, some ? &*some : nullptr, bound.columns,
             bound.types,
             [&](duckdb::DataChunk& chunk) { executor.Check(chunk); });
  };
  if (absl::c_any_of(bound.rules, [](const Rule& rule) {
        return rule.check && rule.check->IsParallelUnsafe();
      })) {
    irs::Serial(rows.size(), check_part);
  } else {
    irs::On(context)(rows.size(), check_part);
  }
}

}  // namespace sdb::search
