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

#include "iresearch/planner/bind_context.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>
#include <span>
#include <string_view>
#include <tuple>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

std::string DistinctName(const QualifiedName& table,
                         const QualifiedName& other) {
  if (table.name != other.name) {
    return SQLIdentifier::ToString(table.name);
  }
  if (table.schema != other.schema) {
    return absl::StrCat(SQLIdentifier::ToString(table.schema), ".",
                        SQLIdentifier::ToString(table.name));
  }
  return table.ToString();
}

std::string NameLike(const QualifiedNameView& written,
                     const QualifiedNameView& table) {
  std::string name;
  if (!written.place.empty() && !table.place.empty()) {
    absl::StrAppend(&name, table.place, ".");
  }
  if (!written.schema.empty() && !table.schema.empty()) {
    absl::StrAppend(&name, table.schema, ".");
  }
  absl::StrAppend(&name, table.name);
  return name;
}

optional_ptr<UsingColumnSet> SetWith(
  const reference_set_t<UsingColumnSet>& sets, const Identifier& column,
  const QualifiedName& table) {
  for (const auto& set : sets) {
    if (absl::c_any_of(set.get().columns,
                       [&](const UsingColumnSet::Column& merged) {
                         return merged.name == column && merged.table == table;
                       })) {
      return &set.get();
    }
  }
  return nullptr;
}

std::string InQuotes(const QualifiedColumnName& column) {
  auto parts = column.table.Parts();
  parts.push_back(column.column);
  return absl::StrJoin(
    parts, ".", [](std::string* out, const Identifier& part) {
      absl::StrAppend(out, SQLQuotedIdentifier::ToString(part));
    });
}

class StarList final {
 public:
  explicit StarList(const StarExpression& star) : _star{star} {}

  bool Excludes(const QualifiedName& table, const Identifier& column) {
    const auto& excluded = _star.ExcludeList();
    if (excluded.empty()) {
      return false;
    }
    const auto entry = excluded.find(QualifiedColumnName{table, column});
    if (entry == excluded.end()) {
      return false;
    }
    _excluded.insert(&*entry);
    return true;
  }

  [[nodiscard]] bool Add(const QualifiedName& table, const Identifier& column,
                         ColumnSource source,
                         std::unique_ptr<ParsedExpression> expression) {
    bool is_named = false;
    const auto& replaced = _star.ReplaceList();
    if (!replaced.empty()) {
      if (const auto entry = replaced.find(column); entry != replaced.end()) {
        is_named = true;
        if (!_replaced.insert(&entry->first).second) {
          return is_named;
        }
        expression = entry->second->Copy();
        expression->SetAlias(entry->first);
        source.name = entry->first;
        source.key.clear();
        source.column = 0;
        source.node = 0;
      }
    }
    const auto& renamed = _star.RenameList();
    if (!renamed.empty()) {
      const auto entry = renamed.find(QualifiedColumnName{table, column});
      if (entry != renamed.end()) {
        is_named = true;
        expression->SetAlias(entry->second);
        source.name = entry->second;
        source.key.clear();
      }
    }
    _columns.emplace_back(std::move(expression), std::move(source));
    return is_named;
  }

  std::vector<StarColumn> Finish(
    absl::FunctionRef<std::vector<std::string>()> candidates) && {
    const auto missing = [&](std::string_view list, std::string name,
                             const Identifier& column) {
      auto names = candidates();
      absl::c_sort(names);
      names.erase(std::unique(names.begin(), names.end()), names.end());
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("Column ", name, " in ", list, " list not found in ",
                _star.RelationName().empty()
                  ? std::string_view{"FROM clause"}
                  : std::string_view{_star.RelationName()},
                StringUtil::CandidatesMessage(
                  StringUtil::TopNJaroWinkler(names, column),
                  "Candidate bindings")),
        CURSOR_POS(_star.GetQueryLocation().CursorPosition()));
    };
    if (_excluded.size() != _star.ExcludeList().size()) {
      for (const auto& column : _star.ExcludeList()) {
        if (!_excluded.contains(&column)) {
          missing("EXCLUDE", InQuotes(column), column.column);
        }
      }
    }
    if (_replaced.size() != _star.ReplaceList().size()) {
      for (const auto& [column, expression] : _star.ReplaceList()) {
        if (!_replaced.contains(&column)) {
          missing("REPLACE", SQLQuotedIdentifier::ToString(column), column);
        }
      }
    }
    return std::move(_columns);
  }

 private:
  const StarExpression& _star;
  std::vector<StarColumn> _columns;
  irs::containers::FlatHashSet<const QualifiedColumnName*> _excluded;
  irs::containers::FlatHashSet<const Identifier*> _replaced;
};

}  // namespace

std::unique_ptr<ParsedExpression> MergedColumn(const UsingColumnSet& set) {
  if (!set.primary.table.empty()) {
    return std::make_unique<ColumnRefExpression>(set.primary.name,
                                                 set.primary.table);
  }
  auto coalesce =
    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE);
  auto& children = coalesce->GetChildrenMutable();
  children.reserve(set.columns.size());
  for (const auto& column : set.columns) {
    children.push_back(
      std::make_unique<ColumnRefExpression>(column.name, column.table));
  }
  return coalesce;
}

optional_ptr<Binding> BindContext::GetMatchingBinding(
  const SoughtColumn& sought, QueryLocation location) {
  const auto is_known = [&](const Binding& table) {
    return sought.oid != 0 && table.GetRelation() &&
           table.SourceOf(table.GetBindingIndex(*table.NameOf(sought))).column ==
             sought.oid;
  };
  optional_ptr<Binding> result;
  for (const auto& binding : bindings_list) {
    if (!binding->NameOf(sought)) {
      continue;
    }
    if (const auto set =
          GetUsingBinding(sought.name, binding->GetBindingAlias());
        set && set->has_name) {
      continue;
    }
    if (!result || is_known(*binding)) {
      result = binding.get();
      continue;
    }
    if (is_known(*result)) {
      continue;
    }
    const auto& first = result->GetBindingAlias();
    const auto& second = binding->GetBindingAlias();
    if (first == second && !first.empty()) {
      ThrowAmbiguous(first);
    }
    const auto column = SQLIdentifier::ToString(sought.name);
    const auto use =
      first.empty() || second.empty()
        ? std::string{}
        : absl::StrCat(" (use: '", DistinctName(first, second), ".", column,
                       "' or '", DistinctName(second, first), ".", column,
                       "')");
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN),
                    ERR_MSG("Ambiguous reference to column name \"",
                            sought.name.GetIdentifierName(), "\"", use),
                    CURSOR_POS(location.CursorPosition()));
  }
  return result;
}

std::vector<std::reference_wrapper<Binding>> BindContext::GetMatchingBindings(
  const Identifier& column_name) {
  std::vector<std::reference_wrapper<Binding>> result;
  for (const auto& binding : bindings_list) {
    if (binding->HasMatchingBinding(column_name)) {
      result.push_back(*binding);
    }
  }
  return result;
}

std::vector<Identifier> BindContext::GetSimilarBindings(
  const Identifier& column_name) {
  std::vector<std::pair<std::string, double>> scores;
  for (const auto& binding : bindings_list) {
    for (idx_t i = 0; i < binding->GetColumnCount(); ++i) {
      if (binding->IsHidden(i)) {
        continue;
      }
      auto name = binding->WrittenName(i);
      const auto rating = StringUtil::SimilarityRating(name, column_name);
      scores.emplace_back(
        GetMatchingBindings(binding->GetColumnNames()[i]).size() > 1
          ? absl::StrCat(binding->GetAlias().GetIdentifierName(), ".", name)
          : std::move(name),
        rating);
    }
  }
  return StringsToIdentifiers(StringUtil::TopNStrings(std::move(scores)));
}

void BindContext::AddUsingBinding(UsingColumnSet& set) {
  for (const auto& column : set.columns) {
    using_columns[column.name].insert(set);
  }
}

void BindContext::RemoveUsingBinding(UsingColumnSet& set) {
  for (const auto& column : set.columns) {
    const auto entry = using_columns.find(column.name);
    if (entry == using_columns.end()) {
      continue;
    }
    entry->second.erase(set);
    if (entry->second.empty()) {
      using_columns.erase(column.name);
    }
  }
}

optional_ptr<UsingColumnSet> BindContext::GetUsingBinding(
  const Identifier& column_name) {
  const auto entry = using_columns.find(column_name);
  if (entry == using_columns.end()) {
    return nullptr;
  }
  UsingColumnSet* found = nullptr;
  for (const auto& set : entry->second) {
    if (!set.get().has_name) {
      continue;
    }
    if (found) {
      const auto& table = found->columns.front().table;
      if (table == set.get().columns.front().table) {
        ThrowAmbiguous(table);
      }
      ThrowAmbiguous(column_name, entry->second);
    }
    found = &set.get();
  }
  return found;
}

optional_ptr<UsingColumnSet> BindContext::GetUsingBinding(
  const Identifier& column_name, const QualifiedName& binding) {
  const auto entry = using_columns.find(column_name);
  return entry == using_columns.end()
           ? nullptr
           : SetWith(entry->second, column_name, binding);
}

void BindContext::NoteRead(const UsingColumnSet& set) {
  if (!binder.GetRecorder()) {
    return;
  }
  for (const auto& column : set.columns) {
    if (const auto table = GetBinding(column.table, {.name = column.name})) {
      binder.NoteRead(*table, table->GetBindingIndex(column.name));
    }
  }
}

void BindContext::ThrowAmbiguous(
  const Identifier& column, const reference_set_t<UsingColumnSet>& sets) const {
  const auto list = [](std::string* out, const auto& set) {
    if (set.get().has_name) {
      absl::StrAppend(
        out, "[",
        absl::StrJoin(set.get().columns, ", ",
                      [](std::string* text, const auto& merged) {
                        absl::StrAppend(
                          text, merged.table.name.GetIdentifierName(), ".",
                          merged.name.GetIdentifierName());
                      }),
        "]");
    }
  };
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN),
    ERR_MSG("Ambiguous column reference: column \"", column.GetIdentifierName(),
            "\" can refer to either:\n", absl::StrJoin(sets, "", list)));
}

ErrorData BindContext::NotFound(const QualifiedNameView& table) const {
  std::vector<std::string> candidates;
  candidates.reserve(bindings_list.size());
  for (const auto& binding : bindings_list) {
    candidates.push_back(NameLike(table, binding->GetBindingAlias()));
  }
  const auto name = NameLike(table, table);
  return ErrorData(
    ExceptionType::BINDER,
    absl::StrCat("Referenced table \"", name, "\" not found!",
                 StringUtil::CandidatesMessage(
                   StringUtil::TopNJaroWinkler(candidates, name),
                   "Candidate tables")));
}

ErrorData BindContext::NotFound(const QualifiedNameView& table,
                                const Identifier& column) const {
  const auto found = absl::c_find_if(bindings_list, [&](const auto& binding) {
    return binding->GetBindingAlias().EndsWith(table);
  });
  return found == bindings_list.end() ? NotFound(table)
                                      : (*found)->ColumnNotFoundError(column);
}

void BindContext::ThrowAmbiguous(const QualifiedNameView& table) const {
  std::vector<const QualifiedName*> tables;
  for (const auto& binding : bindings_list) {
    if (binding->GetBindingAlias().EndsWith(table)) {
      tables.push_back(&binding->GetBindingAlias());
    }
  }
  const auto written = NameLike(table, table);
  std::string names;
  for (size_t i = 0; i < tables.size(); ++i) {
    std::string name;
    for (size_t k = 0; k < tables.size(); ++k) {
      if (k == i) {
        continue;
      }
      if (*tables[i] == *tables[k]) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_AMBIGUOUS_ALIAS),
          ERR_MSG("Ambiguous reference to table \"", written,
                  "\" (duplicate alias \"", written,
                  "\", explicitly alias one of the tables using \"AS "
                  "my_alias\")"));
      }
      auto distinct = DistinctName(*tables[i], *tables[k]);
      if (distinct.size() > name.size()) {
        name = std::move(distinct);
      }
    }
    absl::StrAppend(&names,
                    i == 0                   ? ""
                    : i + 1 == tables.size() ? " or "
                                             : ", ",
                    name);
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_ALIAS),
                  ERR_MSG("Ambiguous reference to table \"", written,
                          "\" (use: ", names, ")"));
}

optional_ptr<Binding> BindContext::GetBinding(const QualifiedNameView& table,
                                              const SoughtColumn& column) {
  SDB_ASSERT(!table.name.empty());
  Binding* result = nullptr;
  for (const auto& binding : bindings_list) {
    if (!binding->GetBindingAlias().EndsWith(table) ||
        !binding->NameOf(column)) {
      continue;
    }
    if (result) {
      ThrowAmbiguous(table);
    }
    result = binding.get();
  }
  return result;
}

optional_ptr<Binding> BindContext::GetBinding(const QualifiedNameView& table) {
  SDB_ASSERT(!table.name.empty());
  Binding* result = nullptr;
  for (const auto& binding : bindings_list) {
    if (!binding->GetBindingAlias().EndsWith(table)) {
      continue;
    }
    if (result) {
      ThrowAmbiguous(table);
    }
    result = binding.get();
  }
  return result;
}

optional_ptr<Binding> BindContext::GetBinding(TableIndex index) {
  const auto binding = absl::c_find_if(
    bindings_list,
    [&](const auto& candidate) { return candidate->GetIndex() == index; });
  return binding == bindings_list.end() ? nullptr : binding->get();
}

optional_ptr<Binding> BindContext::FindInScopes(
  absl::FunctionRef<optional_ptr<Binding>(BindContext&)> find) {
  if (auto binding = find(*this)) {
    return binding;
  }
  for (const bool searched_last : {false, true}) {
    for (auto& enclosing : std::views::reverse(binder.GetEnclosingScopes())) {
      if (enclosing.get().searched_last != searched_last) {
        continue;
      }
      if (auto binding = find(enclosing.get().GetBinder().bind_context)) {
        return binding;
      }
    }
  }
  return nullptr;
}

NearestTable BindContext::FindNearest(const QualifiedNameView& table) {
  NearestTable nearest;
  FindInScopes([&](BindContext& scope) {
    optional_ptr<Binding> found;
    for (const auto& binding : scope.bindings_list) {
      if (binding->GetBindingAlias().EndsWith(table)) {
        nearest = {&scope.binder, found ? nullptr : binding.get()};
        found = binding.get();
      }
    }
    return found;
  });
  return nearest;
}

Identifier BindContext::GetColumnDisplayName(
  const ColumnRefExpression& colref) {
  const auto& name = colref.GetColumnName();
  if (!colref.IsQualified() || !name.StartsWith(kRepeatedColumn)) {
    return name;
  }
  const auto& parts = colref.ColumnNames();
  const auto& table = parts[parts.size() - 2];
  const auto binding =
    FindInScopes([&](BindContext& scope) -> optional_ptr<Binding> {
      const auto found =
        absl::c_find_if(scope.bindings_list, [&](const auto& candidate) {
          return candidate->GetAlias() == table &&
                 candidate->HasMatchingBinding(name);
        });
      return found == scope.bindings_list.end() ? nullptr : found->get();
    });
  SDB_ASSERT(binding);
  return Identifier{binding->NameInTree(binding->GetBindingIndex(name))};
}

BindResult BindContext::BindColumn(ColumnRefExpression& colref, idx_t depth) {
  const std::span<const Identifier> parts{colref.ColumnNames()};
  const QualifiedNameView table{parts.first(parts.size() - 1)};
  auto binding = GetBinding(table, {.name = colref.GetColumnName()});
  if (!binding) {
    return BindResult(NotFound(table, colref.GetColumnName()));
  }
  const auto column = binding->GetBindingIndex(colref.GetColumnName());
  auto result = binding->Bind(colref, depth);
  if (!result.HasError()) {
    binder.CheckColumnRead(*binding, column, colref);
  }
  return result;
}

std::unique_ptr<ColumnRefExpression> BindContext::TryPositionToColumn(
  const PositionalReferenceExpression& ref, idx_t& count) {
  if (ref.Index() == 0 && !bindings_list.empty()) {
    return std::make_unique<ColumnRefExpression>(
      "rowid", bindings_list.front()->GetAlias());
  }
  idx_t position = 0;
  for (const auto& binding : bindings_list) {
    for (idx_t i = 0; i < binding->GetColumnCount(); ++i) {
      if (binding->IsHidden(i)) {
        continue;
      }
      binder.NoteRead(*binding, i);
      if (++position == ref.Index()) {
        return std::make_unique<ColumnRefExpression>(
          binding->GetColumnNames()[i], binding->GetAlias());
      }
    }
  }
  count = position;
  return nullptr;
}

std::unique_ptr<ColumnRefExpression> BindContext::PositionToColumn(
  const PositionalReferenceExpression& ref) {
  idx_t count = 0;
  auto column = TryPositionToColumn(ref, count);
  if (!column) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Positional reference ", ref.Index(), " out of range (total ",
              count, " columns)"),
      CURSOR_POS(ref.GetQueryLocation().CursorPosition()));
  }
  return column;
}

std::vector<StarColumn> BindContext::ColumnsOfStar(const StarExpression& star) {
  StarList list{star};
  const bool is_written = star.node != 0;
  const bool tracks = binder.TracksSources();
  const auto add_table = [&](const Binding& table, bool skip_merged) {
    if (is_written) {
      binder.NoteStar(table);
    }
    const auto& alias = table.GetBindingAlias();
    for (idx_t i = 0; i < table.GetColumnCount(); ++i) {
      if (!table.ShownByStar(i)) {
        continue;
      }
      const auto& column = table.GetColumnNames()[i];
      if (list.Excludes(alias, column)) {
        binder.NoteRead(table, i);
        continue;
      }
      if (skip_merged && GetUsingBinding(column, alias)) {
        continue;
      }
      if (list.Add(alias, column, table.PassOn(i, tracks),
                   std::make_unique<ColumnRefExpression>(column, alias))) {
        binder.NoteRead(table, i);
      }
    }
  };
  const auto add_merged = [&](const UsingColumnSet& set) {
    const auto listed =
      absl::c_find_if(set.columns, [](const UsingColumnSet::Column& column) {
        return !column.name.StartsWith(kHiddenColumn);
      });
    const auto& known =
      listed == set.columns.end() ? set.columns.front() : *listed;
    if (list.Excludes(known.table, known.name)) {
      NoteRead(set);
      return;
    }
    const auto table = GetBinding(known.table, {.name = known.name});
    SDB_ASSERT(table);
    auto source = table->PassOn(table->GetBindingIndex(known.name), tracks);
    source.name = set.name;
    source.key = known.name == set.name ? Identifier{} : known.name;
    if (list.Add(known.table, known.name, std::move(source),
                 MergedColumn(set))) {
      NoteRead(set);
    }
  };

  const auto require_from = [&] {
    if (bindings_list.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("* expression without FROM clause!"),
                      CURSOR_POS(star.GetQueryLocation().CursorPosition()));
    }
  };
  if (star.RelationName().empty()) {
    require_from();
    irs::containers::FlatHashSet<const UsingColumnSet*> merged;
    const std::span<const std::unique_ptr<Binding>> tables{bindings_list};
    for (size_t begin = 0, end = 0; begin < tables.size(); begin = end) {
      while (end < tables.size() &&
             tables[end]->from_item == tables[begin]->from_item) {
        ++end;
      }
      const auto item = tables.subspan(begin, end - begin);
      for (const auto& [column, sets] : using_columns) {
        for (const auto& table : item) {
          const auto set = SetWith(sets, column, table->GetBindingAlias());
          if (set && merged.insert(set.get()).second) {
            add_merged(*set);
          }
        }
      }
      for (const auto& table : item) {
        add_table(*table, true);
      }
    }
    return std::move(list).Finish([&] {
      std::vector<std::string> names;
      for (const auto& table : bindings_list) {
        absl::c_transform(
          table->GetColumnDisplayNames(), std::back_inserter(names),
          [](const Identifier& name) { return name.GetIdentifierName(); });
      }
      return names;
    });
  }

  const QualifiedName relation{star.RelationName()};
  optional_ptr<Binding> binding = FindNearest(relation).only;
  bool is_struct = false;
  if (!binding) {
    binding = FindInScopes([&](BindContext& scope) {
      auto found = scope.GetBinding(relation);
      if (!found) {
        found = scope.GetMatchingBinding({.name = relation.name},
                                         star.GetQueryLocation());
        is_struct = static_cast<bool>(found);
      }
      return found;
    });
  }
  if (!binding) {
    require_from();
    NotFound(relation).Throw();
  }
  if (!is_struct) {
    add_table(*binding, false);
    return std::move(list).Finish([&] {
      return IdentifiersToStrings(binding->GetColumnDisplayNames());
    });
  }
  const auto position = binding->GetBindingIndex(relation.name);
  binder.NoteRead(*binding, position);
  if (auto recorder = binder.GetRecorder()) {
    recorder->Star(star.node);
  }
  const auto& type = binding->GetColumnTypes()[position];
  if (type.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("Cannot extract field from expression \"",
                            star.ToString(), "\" because it is not a struct"),
                    CURSOR_POS(star.GetQueryLocation().CursorPosition()));
  }
  const auto& fields = StructType::GetChildTypes(type);
  auto parts = binding->GetBindingAlias().Parts();
  parts.push_back(relation.name);
  for (const auto& [field, field_type] : fields) {
    if (list.Excludes({}, field)) {
      continue;
    }
    auto names = parts;
    names.push_back(field);
    std::ignore =
      list.Add({}, field, {.name = field},
               std::make_unique<ColumnRefExpression>(std::move(names)));
  }
  return std::move(list).Finish([&] {
    std::vector<std::string> names;
    names.reserve(fields.size());
    for (const auto& [field, field_type] : fields) {
      names.push_back(field.GetIdentifierName());
    }
    return names;
  });
}

void BindContext::GetTypesAndNames(
  std::vector<Identifier>& result_names,
  std::vector<LogicalType>& result_types) const {
  for (const auto& binding : bindings_list) {
    absl::c_copy(binding->GetColumnNames(), std::back_inserter(result_names));
    absl::c_copy(binding->GetColumnTypes(), std::back_inserter(result_types));
  }
}

Binding& BindContext::AddBinding(std::unique_ptr<Binding> binding) {
  binding->from_item = from_item_counter;
  return *bindings_list.emplace_back(std::move(binding));
}

void BindContext::AddTableFunction(TableIndex index, const Identifier& alias,
                                   const std::vector<Identifier>& names,
                                   const std::vector<LogicalType>& types,
                                   std::vector<ColumnIndex>& bound_column_ids,
                                   virtual_column_map_t virtual_columns,
                                   std::vector<column_t> row_id_columns) {
  AddBinding(std::make_unique<TableBinding>(
    alias, types, ColumnNames{.bound = names}, index, bound_column_ids,
    std::nullopt, std::vector<sdb::connector::RelationColumn>{},
    std::move(virtual_columns), std::move(row_id_columns)));
}

ColumnNames NamesOf(const BoundStatement& statement) {
  ColumnNames names{.bound = statement.names};
  for (idx_t i = 0; i < statement.sources.size(); ++i) {
    const auto& key = statement.sources[i].key;
    if (key.empty()) {
      continue;
    }
    if (names.shown.empty()) {
      names.shown = statement.names;
    }
    names.bound[i] = key;
  }
  return names;
}

bool MakeDistinct(std::vector<Identifier>& names) {
  return QueryResult::DeduplicateColumns(names, nullptr, "_");
}

void NameColumns(BoundStatement& statement, const ColumnNames& names) {
  const auto& shown = names.shown.empty() ? names.bound : names.shown;
  statement.names = shown;
  for (idx_t i = 0; i < statement.sources.size(); ++i) {
    auto& key = statement.sources[i].key;
    if (names.bound[i] == shown[i]) {
      key.clear();
    } else {
      key = names.bound[i];
    }
  }
}

ColumnNames AliasColumnNames(std::string_view table, ColumnNames names,
                             std::span<const Identifier> column_aliases) {
  idx_t used = 0;
  for (idx_t i = 0; i < names.bound.size() && used < column_aliases.size();
       ++i) {
    if (names.bound[i].StartsWith(kHiddenColumn)) {
      continue;
    }
    names.bound[i] = column_aliases[used];
    if (!names.shown.empty()) {
      names.shown[i] = column_aliases[used];
    }
    ++used;
  }
  if (used != column_aliases.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
      ERR_MSG("table ", table, " has ", used, " columns available but ",
              column_aliases.size(), " columns specified"));
  }
  return names;
}

void BindContext::AddSubquery(TableIndex index, const Identifier& alias,
                              const std::vector<Identifier>& column_aliases,
                              BoundStatement& subquery) {
  auto& binding = AddBinding(std::make_unique<Binding>(
    BindingType::BASE, alias, subquery.types,
    AliasColumnNames(alias, NamesOf(subquery), column_aliases), index));
  binding.sources = std::move(subquery.sources);
  binder.NotePositions(binding, column_aliases.size());
}

void BindContext::AddGenericBinding(TableIndex index, const Identifier& alias,
                                    const std::vector<Identifier>& names,
                                    const std::vector<LogicalType>& types) {
  AddBinding(std::make_unique<Binding>(BindingType::BASE, alias, types,
                                       ColumnNames{.bound = names}, index));
}

void BindContext::AddColumnAlias(TableIndex index,
                                 const Identifier& column_alias,
                                 column_t column_index) {
  const auto binding = GetBinding(index);
  SDB_ASSERT(binding);
  binding.get_mutable()->AddColumnAlias(column_alias, column_index);
}

optional_ptr<CTEBinding> BindContext::GetCTEBinding(const QualifiedName& name) {
  const auto binding = absl::c_find_if(cte_bindings, [&](const auto& cte) {
    return cte->GetBindingAlias().EndsWith(name);
  });
  return binding == cte_bindings.end() ? nullptr : binding->get();
}

void BindContext::AddCTEBinding(std::unique_ptr<CTEBinding> binding) {
  if (absl::c_any_of(cte_bindings, [&](const auto& cte) {
        return cte->GetBindingAlias() == binding->GetBindingAlias();
      })) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
                    ERR_MSG("WITH query name \"",
                            binding->GetAlias().GetIdentifierName(),
                            "\" specified more than once"));
  }
  cte_bindings.push_back(std::move(binding));
}

void BindContext::AddCTEBinding(TableIndex index, const Identifier& name,
                                const std::vector<Identifier>& names,
                                const std::vector<LogicalType>& types,
                                CTEType cte_type) {
  AddCTEBinding(std::make_unique<CTEBinding>(
    name, types, ColumnNames{.bound = names}, index, cte_type));
}

void BindContext::AddContext(BindContext other) {
  for (auto& binding : other.bindings_list) {
    AddBinding(std::move(binding));
  }
  for (auto& [column, sets] : other.using_columns) {
    using_columns[column].insert(sets.begin(), sets.end());
  }
}

std::vector<QualifiedName> BindContext::GetBindingAliases() const {
  std::vector<QualifiedName> result;
  result.reserve(bindings_list.size());
  for (const auto& binding : bindings_list) {
    result.push_back(binding->GetBindingAlias());
  }
  return result;
}

void BindContext::RemoveContext(const std::vector<QualifiedName>& aliases) {
  for (const auto& alias : aliases) {
    std::vector<Identifier> unused;
    for (auto& [column, sets] : using_columns) {
      for (const auto& entry : sets) {
        auto& set = entry.get();
        std::erase_if(set.columns, [&](const UsingColumnSet::Column& merged) {
          return merged.table == alias;
        });
        if (set.columns.empty() || set.primary.table == alias) {
          unused.push_back(column);
        }
      }
    }
    for (const auto& column : unused) {
      using_columns.erase(column);
    }
    std::erase_if(bindings_list, [&](const auto& binding) {
      return binding->GetBindingAlias() == alias;
    });
  }
}

}  // namespace duckdb
