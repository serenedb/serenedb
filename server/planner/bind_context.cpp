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

#include "server/planner/bind_context.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iterator>
#include <ranges>
#include <span>
#include <string_view>
#include <tuple>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/scalar/generic/functions.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/expression/star.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {
namespace {

std::string DistinctName(const QualifiedName& table,
                         const QualifiedName& other) {
  if (table.name != other.name) {
    return SQLIdentifier::ToString(table.name);
  }
  if (table.schema != other.schema && !table.schema.empty()) {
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
  StarList(const StarExpression& star, std::span<const StarItem> items)
    : _star{star}, _items{items} {}

  bool Excludes(const StarItem& item) {
    const auto& excluded = _star.ExcludeList();
    if (excluded.empty()) {
      return false;
    }
    const auto entry =
      excluded.find(QualifiedColumnName{item.known_as, item.column});
    if (entry == excluded.end()) {
      return false;
    }
    _excluded.insert(&*entry);
    return true;
  }

  [[nodiscard]] bool Add(const StarItem& item, ColumnSource source,
                         std::unique_ptr<ParsedExpression> expression) {
    bool is_named = false;
    const auto& replaced = _star.ReplaceList();
    if (!replaced.empty()) {
      if (const auto entry = replaced.find(item.column);
          entry != replaced.end()) {
        is_named = true;
        if (!_replaced.insert(&entry->first).second) {
          return is_named;
        }
        expression = entry->second->Copy();
        expression->SetAlias(source.name);
        source.node = 0;
      }
    }
    const auto& renamed = _star.RenameList();
    if (!renamed.empty()) {
      const auto entry =
        renamed.find(QualifiedColumnName{item.known_as, item.column});
      if (entry != renamed.end()) {
        is_named = true;
        _renamed.insert(&entry->first);
        expression->SetAlias(entry->second);
        source.name = entry->second;
        source.key.clear();
      }
    }
    _columns.emplace_back(std::move(expression), std::move(source));
    return is_named;
  }

  std::vector<SpelledColumn> OtherSpellings() const {
    std::vector<SpelledColumn> spelled;
    const auto spell = [&](const QualifiedColumnName& written) {
      auto found = written;
      const auto is_meant = [&](const StarItem& item) {
        return found.table.empty()
                 ? !item.is_merged
                 : item.known_as.empty() || item.known_as.EndsWith(found.table);
      };
      if (!written.table.empty() && absl::c_none_of(_items, is_meant)) {
        found.table = OtherSpellingOf(written.table);
      }
      const auto match = FindName(
        _items, written.column, [&](const StarItem& item) -> std::string_view {
          return is_meant(item) ? std::string_view{item.column}
                                : std::string_view{};
        });
      if (match.is_ambiguous) {
        ThrowAmbiguousName(written.column, _star.GetQueryLocation());
      }
      if (match) {
        found.column = Identifier{match.name};
        spelled.emplace_back(written, std::move(found));
      }
    };
    if (_excluded.size() != _star.ExcludeList().size()) {
      for (const auto& column : _star.ExcludeList()) {
        if (!_excluded.contains(&column)) {
          spell(column);
        }
      }
    }
    if (_replaced.size() != _star.ReplaceList().size()) {
      for (const auto& [column, _] : _star.ReplaceList()) {
        if (!_replaced.contains(&column)) {
          spell(QualifiedColumnName{column});
        }
      }
    }
    if (_renamed.size() != _star.RenameList().size()) {
      for (const auto& [column, _] : _star.RenameList()) {
        if (!_renamed.contains(&column)) {
          spell(column);
        }
      }
    }
    return spelled;
  }

  std::vector<StarColumn> Finish() && {
    const auto missing = [&](std::string_view list, std::string name,
                             const Identifier& column) {
      std::vector<std::string> names;
      names.reserve(_items.size());
      for (const auto& item : _items) {
        names.emplace_back(
          item.binding ? item.binding->GetColumnDisplayNames()[item.position]
                       : item.column);
      }
      absl::c_sort(names);
      names.erase(std::unique(names.begin(), names.end()), names.end());
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG(
          "Column ", name, " in ", list, " list not found in ",
          _star.RelationName().empty() ? std::string_view{"FROM clause"}
                                       : std::string_view{_star.RelationName()},
          StringUtil::CandidatesMessage(
            StringUtil::TopNJaroWinkler(names, column), "Candidate bindings")),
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
  const QualifiedName& OtherSpellingOf(const QualifiedName& written) const {
    const auto* found = &written;
    for (const auto& item : _items) {
      if (!EndsWithIgnoringCase(item.known_as, written)) {
        continue;
      }
      if (found != &written && *found != item.known_as) {
        ThrowAmbiguousName(written.name, _star.GetQueryLocation());
      }
      found = &item.known_as;
    }
    return *found;
  }

  const StarExpression& _star;
  std::span<const StarItem> _items;
  std::vector<StarColumn> _columns;
  irs::containers::FlatHashSet<const QualifiedColumnName*> _excluded;
  irs::containers::FlatHashSet<const Identifier*> _replaced;
  irs::containers::FlatHashSet<const QualifiedColumnName*> _renamed;
};

std::unique_ptr<ParsedExpression> RowIdOf(const Binding& binding) {
  if (binding.GetBindingType() != BindingType::TABLE) {
    return nullptr;
  }
  const auto& table = downCast<TableBinding>(binding);
  const auto row_id = table.RowIdColumn();
  if (!row_id.IsValid()) {
    return nullptr;
  }
  const auto known = table.virtual_columns.find(row_id.GetIndex());
  if (known == table.virtual_columns.end()) {
    return nullptr;
  }
  const auto& name = known->second.name;
  column_t position = 0;
  if (!binding.TryGetBindingIndex(name, position) ||
      position != row_id.GetIndex()) {
    return nullptr;
  }
  auto reference =
    ColumnRefExpression::Resolved(name, binding.GetBindingAlias());
  reference->asks_presence = true;
  return reference;
}

bool Pads(const LogicalOperator& op, idx_t side) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
      return true;
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN: {
      const auto type = downCast<LogicalJoin>(op).join_type;
      return type == JoinType::OUTER ||
             type == (side == 0 ? JoinType::RIGHT : JoinType::LEFT);
    }
    default:
      return false;
  }
}

struct PaddedSide {
  bool has_table = false;
  std::unique_ptr<LogicalOperator>* plan = nullptr;
};

PaddedSide FindPaddedSide(LogicalOperator& op, TableIndex table) {
  StackDepth::Check();
  if (absl::c_linear_search(op.GetTableIndex(), table)) {
    return {.has_table = true};
  }
  for (idx_t i = 0; i < op.children.size(); ++i) {
    auto side = FindPaddedSide(*op.children[i], table);
    if (side.has_table) {
      if (!side.plan && Pads(op, i)) {
        side.plan = &op.children[i];
      }
      return side;
    }
  }
  return {};
}

}  // namespace

auto BindContext::Meant(const QualifiedNameView& table) const {
  enum class By : uint8_t {
    Alias,
    Function,
    AliasInAnyCase,
  };
  const auto is_named = [table](const Binding& binding, By by) {
    switch (by) {
      using enum By;
      case Alias:
        return binding.GetBindingAlias().EndsWith(table);
      case Function:
        return binding.function.EndsWith(table);
      case AliasInAnyCase:
        return EndsWithIgnoringCase(binding.GetBindingAlias(), table);
    }
    SDB_UNREACHABLE();
  };
  const auto any_named = [&](By by) {
    return absl::c_any_of(bindings_list, [&](const auto& binding) {
      return is_named(*binding, by);
    });
  };
  const auto by = [&] {
    using enum By;
    if (any_named(Alias)) {
      return Alias;
    }
    return !any_named(Function) && any_named(AliasInAnyCase) &&
               !binder.KnowsTableFurtherOut(table)
             ? AliasInAnyCase
             : Function;
  }();
  return
    [is_named, by](const Binding& binding) { return is_named(binding, by); };
}

const QualifiedName& BindContext::NameOf(const Binding& table) const {
  return !table.function.empty() && Meant(table.function)(table)
           ? table.function
           : table.GetBindingAlias();
}

std::unique_ptr<ParsedExpression> MergedColumn(const UsingColumnSet& set) {
  if (!set.primary.table.empty()) {
    return ColumnRefExpression::Resolved(set.primary.name, set.primary.table);
  }
  auto coalesce =
    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE);
  auto& children = coalesce->GetChildrenMutable();
  children.reserve(set.columns.size());
  for (const auto& column : set.columns) {
    children.push_back(
      ColumnRefExpression::Resolved(column.name, column.table));
  }
  return coalesce;
}

optional_ptr<Binding> BindContext::GetMatchingBinding(
  const SoughtColumn& sought, QueryLocation location) {
  const auto is_known = [&](const Binding& table) {
    return sought.oid != 0 && table.GetRelation() &&
           table.SourceOf(table.GetBindingIndex(*table.NameOf(sought)))
               .column == sought.oid;
  };
  if (written && written->NameOf(sought)) {
    return written;
  }
  optional_ptr<Binding> result;
  for (const auto& binding : bindings_list) {
    if (binding->only_qualified || !binding->NameOf(sought)) {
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
    const auto& first = NameOf(*result);
    const auto& second = NameOf(*binding);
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

bool BindContext::Knows(const Identifier& column) const {
  return absl::c_any_of(bindings_list, [&](const auto& binding) {
    return !binding->only_qualified && binding->HasMatchingBinding(column);
  });
}

bool BindContext::Knows(const ColumnRefExpression& column) const {
  const std::span<const Identifier> parts{column.ColumnNames()};
  if (Knows(parts.front())) {
    return true;
  }
  for (auto count = std::min<size_t>(parts.size(), kTableNameParts); count != 0;
       --count) {
    if (KnowsTable(QualifiedNameView{parts.first(count)})) {
      return true;
    }
  }
  return false;
}

bool BindContext::KnowsTable(const QualifiedNameView& table) const {
  return absl::c_any_of(bindings_list, [&](const auto& binding) {
    return binding->GetBindingAlias().EndsWith(table) ||
           binding->function.EndsWith(table);
  });
}

Identifier BindContext::OtherSpelling(const SoughtColumn& sought,
                                      QueryLocation location,
                                      const QualifiedNameView& table) {
  if (written && table.name.empty()) {
    if (const auto match = written->OtherSpelling(sought)) {
      return Identifier{match.name};
    }
  }
  Identifier name;
  optional_ptr<UsingColumnSet> set;
  bool is_ambiguous = false;
  const auto is_meant = Meant(table);
  for (const auto& binding : bindings_list) {
    if (table.name.empty() ? binding->only_qualified : !is_meant(*binding)) {
      continue;
    }
    const auto& alias = binding->GetBindingAlias();
    const auto match = binding->OtherSpelling(sought);
    is_ambiguous |= match.is_ambiguous;
    if (!match || name == match.name) {
      continue;
    }
    Identifier other{match.name};
    const auto merged = GetUsingBinding(other, alias);
    is_ambiguous |= !name.empty() && (!merged || merged != set);
    if (name.empty()) {
      name = std::move(other);
      set = merged;
    }
  }
  if (is_ambiguous) {
    ThrowAmbiguousName(sought.name, location);
  }
  return name;
}

FoundColumn BindContext::FindColumn(const SoughtColumn& sought,
                                    QueryLocation location) {
  if (const auto table = GetMatchingBinding(sought, location)) {
    return {.table = table, .name = *table->NameOf(sought)};
  }
  auto name = OtherSpelling(sought, location);
  if (name.empty()) {
    return {};
  }
  if (binder.KnowsFurtherOut(sought.name)) {
    ThrowTwoMeanings(sought.name, name, location);
  }
  const auto table = GetMatchingBinding({.name = name}, location);
  return {.table = table, .name = std::move(name)};
}

std::vector<std::reference_wrapper<Binding>> BindContext::GetMatchingBindings(
  const Identifier& column_name) {
  std::vector<std::reference_wrapper<Binding>> result;
  for (const auto& binding : bindings_list) {
    if (!binding->only_qualified && binding->HasMatchingBinding(column_name)) {
      result.push_back(*binding);
    }
  }
  return result;
}

std::vector<Identifier> BindContext::GetSimilarBindings(
  const Identifier& column_name) {
  std::vector<std::pair<std::string, double>> scores;
  double best = 0;
  for (const auto& binding : bindings_list) {
    if (binding->only_qualified) {
      continue;
    }
    for (idx_t i = 0; i < binding->GetColumnCount(); ++i) {
      if (binding->IsHidden(i)) {
        continue;
      }
      auto name = binding->WrittenName(i);
      const auto cutoff = std::min(best, StringUtil::kSimilarityThreshold);
      const auto similarity = irs::JaroSimilarity(
        irs::JaroMetric::JaroWinkler, irs::TextUnit::Character, name,
        column_name.GetIdentifierName(), cutoff);
      if (similarity < cutoff) {
        continue;
      }
      best = std::max(best, similarity);
      scores.emplace_back(
        GetMatchingBindings(binding->GetColumnNames()[i]).size() > 1
          ? absl::StrCat(binding->GetAlias().GetIdentifierName(), ".", name)
          : std::move(name),
        similarity);
    }
  }
  return StringsToIdentifiers(StringUtil::TopNStrings(std::move(scores)));
}

void BindContext::AddUsingBinding(UsingColumnSet& set) {
  for (const auto& column : set.columns) {
    using_columns[column.name].insert(set);
  }
  output.push_back({.merged = &set});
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
  std::erase_if(output,
                [&](const OutputItem& item) { return item.merged == &set; });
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
      absl::StrAppend(out, "[",
                      absl::StrJoin(set.get().columns, ", ",
                                    [](std::string* text, const auto& merged) {
                                      absl::StrAppend(
                                        text,
                                        merged.table.name.GetIdentifierName(),
                                        ".", merged.name.GetIdentifierName());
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
    if (!binding->only_qualified) {
      candidates.push_back(NameLike(table, NameOf(*binding)));
    }
  }
  const auto name = NameLike(table, table);
  return ErrorData(ExceptionType::BINDER,
                   absl::StrCat("Referenced table \"", name, "\" not found!",
                                StringUtil::CandidatesMessage(
                                  StringUtil::TopNJaroWinkler(candidates, name),
                                  "Candidate tables")));
}

ErrorData BindContext::NotFound(const QualifiedNameView& table,
                                const Identifier& column) const {
  const auto is_meant = Meant(table);
  const auto found = absl::c_find_if(
    bindings_list, [&](const auto& binding) { return is_meant(*binding); });
  return found == bindings_list.end() ? NotFound(table)
                                      : (*found)->ColumnNotFoundError(column);
}

void BindContext::ThrowAmbiguous(const QualifiedNameView& table) const {
  std::vector<const QualifiedName*> tables;
  const auto is_meant = Meant(table);
  for (const auto& binding : bindings_list) {
    if (is_meant(*binding)) {
      tables.push_back(&binding->KnownAs());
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
  const auto is_meant = Meant(table);
  if (written && is_meant(*written) && written->NameOf(column)) {
    return written;
  }
  for (const auto& binding : bindings_list) {
    if (!is_meant(*binding) || !binding->NameOf(column)) {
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
  const auto is_meant = Meant(table);
  if (written && is_meant(*written)) {
    return written;
  }
  for (const auto& binding : bindings_list) {
    if (!is_meant(*binding)) {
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
    for (auto& enclosing : std::views::reverse(binder.ScopesOfBody())) {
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
    const auto is_meant = scope.Meant(table);
    for (const auto& binding : scope.bindings_list) {
      if (is_meant(*binding)) {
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

Identifier BindContext::ShownName(const ParsedExpression& item,
                                  Identifier written) {
  if (!item.GetAlias().empty()) {
    return item.GetAlias();
  }
  switch (item.GetExpressionType()) {
    case ExpressionType::COLUMN_REF:
      return GetColumnDisplayName(downCast<ColumnRefExpression>(item));
    case ExpressionType::STRUCT_EXTRACT:
      return Identifier{item.GetColumnName()};
    case ExpressionType::FUNCTION: {
      Identifier name{item.GetColumnName()};
      return absl::EqualsIgnoreCase(name, written) ? name : written;
    }
    default:
      return written;
  }
}

ColumnSource BindContext::SourceOf(const ColumnRefExpression& column) {
  const std::span<const Identifier> parts{column.ColumnNames()};
  if (parts.size() < 2) {
    return {};
  }
  const auto& name = parts.back();
  const auto table = GetBinding(
    QualifiedNameView{parts.first(parts.size() - 1)}, {.name = name});
  column_t position = 0;
  return table && table->TryGetBindingIndex(name, position)
           ? table->SourceOf(position)
           : ColumnSource{};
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
    if (column < binding->given.size()) {
      result.expression = BoundCastExpression::AddCastToType(
        binder, std::move(result.expression), binding->types[column]);
      result.expression->SetAlias(colref.GetName());
    }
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
    if (binding->only_qualified) {
      continue;
    }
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
    binder.NoteStar(*binding);
  }
  count = position;
  return nullptr;
}

std::unique_ptr<ColumnRefExpression> BindContext::PositionToColumn(
  const PositionalReferenceExpression& ref) {
  idx_t count = 0;
  auto column = TryPositionToColumn(ref, count);
  if (!column) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("Positional reference ", ref.Index(),
                            " out of range (total ", count, " columns)"),
                    CURSOR_POS(ref.GetQueryLocation().CursorPosition()));
  }
  return column;
}

std::vector<StarColumn> BindContext::ApplyLists(
  const StarExpression& star, std::span<const StarItem> items,
  std::span<const Identifier> path) {
  const bool tracks = static_cast<bool>(binder.GetRecorder());
  const auto apply = [&](const StarExpression& lists) {
    StarList list{lists, items};
    for (const auto& item : items) {
      const auto note = [&] {
        if (item.merged) {
          NoteRead(*item.merged);
        } else if (item.binding) {
          binder.NoteRead(*item.binding, item.position);
        }
      };
      if (list.Excludes(item)) {
        note();
        continue;
      }
      if (item.is_merged) {
        continue;
      }
      ColumnSource source;
      std::unique_ptr<ParsedExpression> expression;
      if (!item.binding) {
        source.name = item.column;
        std::vector<Identifier> names{path.begin(), path.end()};
        names.push_back(item.column);
        expression = std::make_unique<ColumnRefExpression>(std::move(names));
      } else if (source = item.binding->PassOn(item.position, tracks);
                 !item.merged) {
        expression = ColumnRefExpression::Resolved(item.column, item.table);
      } else {
        source.name = item.merged->name;
        source.key = item.column == source.name ? Identifier{} : item.column;
        expression = MergedColumn(*item.merged);
      }
      if (list.Add(item, std::move(source), std::move(expression))) {
        note();
      }
    }
    return list;
  };

  auto list = apply(star);
  const auto spelled = list.OtherSpellings();
  if (spelled.empty()) {
    return std::move(list).Finish();
  }
  const auto copy = star.Copy();
  auto& found = downCast<StarExpression>(*copy);
  found.SetNamesInLists(spelled);
  if (auto recorder = binder.GetRecorder(); recorder && star.node != 0) {
    for (const auto& [written, found_as] : spelled) {
      recorder->NameInList(star.node, written, found_as);
    }
  }
  return apply(found).Finish();
}

std::vector<StarColumn> BindContext::ColumnsOfStar(const StarExpression& star) {
  std::vector<StarItem> items;
  const auto add_table = [&](const Binding& table, bool skip_merged) {
    if (star.node != 0) {
      binder.NoteStar(table);
    }
    const auto& alias = table.GetBindingAlias();
    const auto& names = table.GetColumnNames();
    const auto* relation =
      star.SkipsGenerated() && table.GetBindingType() == BindingType::TABLE
        ? &downCast<TableBinding>(table)
        : nullptr;
    const auto is_generated = [&](idx_t i) {
      return relation && i < relation->columns.size() &&
             relation->columns[i].generated;
    };
    for (idx_t i = 0; i < names.size(); ++i) {
      if (!table.IsHidden(i) && !is_generated(i)) {
        items.push_back({
          .table = alias,
          .known_as = NameOf(table),
          .column = names[i],
          .binding = &table,
          .position = i,
          .is_merged = skip_merged && GetUsingBinding(names[i], alias),
        });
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
    const auto table = GetBinding(known.table, {.name = known.name});
    SDB_ASSERT(table);
    items.push_back({
      .table = known.table,
      .known_as = known.table,
      .column = known.name,
      .binding = table.get(),
      .position = table->GetBindingIndex(known.name),
      .merged = &set,
    });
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
    for (const auto& item : output) {
      if (item.merged) {
        add_merged(*item.merged);
      } else {
        add_table(*item.table, true);
      }
    }
    return ApplyLists(star, items, {});
  }

  const QualifiedName relation{star.RelationName()};
  optional_ptr<Binding> binding = FindNearest(relation).only;
  FoundColumn column;
  if (!binding) {
    binding = FindInScopes([&](BindContext& scope) {
      auto table = scope.GetBinding(relation);
      if (!table) {
        column =
          scope.FindColumn({.name = relation.name}, star.GetQueryLocation());
        table = column.table;
      }
      return table;
    });
  }
  if (!binding) {
    require_from();
    NotFound(relation).Throw();
  }
  if (!column.table) {
    add_table(*binding, false);
    return ApplyLists(star, items, {});
  }
  const auto position = binding->GetBindingIndex(column.name);
  const auto& type = binding->GetColumnTypes()[position];
  binder.NoteRead(*binding, position);
  binder.NoteStar(star, type);
  if (auto recorder = binder.GetRecorder(); recorder && star.node != 0) {
    recorder->Name(star.node, 0, column.name);
  }
  if (type.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("Cannot extract field from expression \"",
                            star.ToString(), "\" because it is not a struct"),
                    CURSOR_POS(star.GetQueryLocation().CursorPosition()));
  }
  const QualifiedName no_table;
  for (const auto& [field, _] : StructType::GetChildTypes(type)) {
    items.push_back({.table = no_table, .known_as = no_table, .column = field});
  }
  auto path = binding->GetBindingAlias().Parts();
  path.push_back(std::move(column.name));
  return ApplyLists(star, items, path);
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
  output.push_back({.table = binding.get()});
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
  const auto& shown = names.Shown();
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

ColumnNames AliasColumnNames(std::string_view alias, ColumnNames names,
                             std::span<const Identifier> column_aliases,
                             idx_t more_columns, std::string_view noun) {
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
  if (const auto count = used + more_columns; column_aliases.size() > count) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
      ERR_MSG(noun, " \"", alias, "\" has ", count, " columns available but ",
              column_aliases.size(), " columns specified"));
  }
  return names;
}

Binding& BindContext::AddSubquery(TableIndex index, const Identifier& alias,
                                  const std::vector<Identifier>& column_aliases,
                                  BoundStatement& subquery) {
  auto& binding = AddBinding(std::make_unique<Binding>(
    BindingType::BASE, alias, subquery.types,
    AliasColumnNames(alias, NamesOf(subquery), column_aliases), index));
  binding.sources = std::move(subquery.sources);
  binder.NotePositions(binding, column_aliases.size());
  return binding;
}

void BindContext::AddGenericBinding(TableIndex index, const Identifier& alias,
                                    const std::vector<Identifier>& names,
                                    const std::vector<LogicalType>& types) {
  AddBinding(std::make_unique<Binding>(BindingType::BASE, alias, types,
                                       ColumnNames{.bound = names}, index));
}

optional_ptr<CTEBinding> BindContext::GetCTEBinding(const QualifiedName& name,
                                                    bool any_case) {
  if (any_case) {
    const auto match = FindName(
      cte_bindings, name.name,
      [](const auto& cte) -> std::string_view { return cte->GetAlias(); });
    auto* cte = match ? cte_bindings[match.position].get() : nullptr;
    return cte && EndsWithIgnoringCase(cte->GetBindingAlias(), name) ? cte
                                                                     : nullptr;
  }
  const auto binding = absl::c_find_if(cte_bindings, [&](const auto& cte) {
    return cte->GetBindingAlias().EndsWith(name);
  });
  return binding == cte_bindings.end() ? nullptr : binding->get();
}

void BindContext::AddCTEBinding(std::unique_ptr<CTEBinding> binding) {
  if (absl::c_any_of(cte_bindings, [&](const auto& cte) {
        return cte->GetBindingAlias() == binding->GetBindingAlias();
      })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
      ERR_MSG("WITH query name \"", binding->GetAlias().GetIdentifierName(),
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

void BindContext::AddRowVersion(const Identifier& name,
                                std::unique_ptr<Binding> row) {
  row->alias = QualifiedName{name};
  row->only_qualified = true;
  bindings_list.push_back(std::move(row));
}

std::unique_ptr<Binding> BindContext::Take(TableIndex index) {
  const auto known = absl::c_find_if(bindings_list, [&](const auto& binding) {
    return binding->GetIndex() == index;
  });
  auto binding = std::move(*known);
  bindings_list.erase(known);
  std::erase_if(output, [&](const OutputItem& item) {
    return item.table == binding.get();
  });
  return binding;
}

std::unique_ptr<Binding> BindContext::ReadWritten(
  TableIndex target, std::unique_ptr<Binding> rows) {
  auto& read = *absl::c_find_if(bindings_list, [&](const auto& binding) {
    return binding->GetIndex() == target;
  });
  for (auto& item : output) {
    if (item.table == read.get()) {
      item.table = rows.get();
    }
  }
  written = rows.get();
  return std::exchange(read, std::move(rows));
}

void BindContext::AddContext(BindContext other) {
  if (other.written) {
    written = other.written;
  }
  absl::c_move(other.bindings_list, std::back_inserter(bindings_list));
  output.append_range(other.output);
  for (auto& [column, sets] : other.using_columns) {
    using_columns[column].insert(sets.begin(), sets.end());
  }
  plans.append_range(other.plans);
  absl::c_move(other.row_marks, std::back_inserter(row_marks));
}

std::unique_ptr<ParsedExpression> BindContext::NullWithoutRow(
  const Binding& table, std::unique_ptr<ParsedExpression> value) {
  auto row = table.IsNullExtended() ? RowIdOf(table) : nullptr;
  if (!row) {
    return value;
  }
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.reserve(2);
  arguments.push_back(std::move(value));
  arguments.push_back(std::move(row));
  return FunctionExpression::Builtin(Identifier{OfRowFun::Name},
                                     std::move(arguments));
}

std::unique_ptr<ParsedExpression> BindContext::PresenceOf(
  const Binding& table, ExpressionBinder* reader) {
  const bool reads_rows = !reader || reader->ReadsRows();
  if (auto row_id = RowIdOf(table)) {
    return reads_rows || reader->MatchesGroup(*row_id) ? std::move(row_id)
                                                       : nullptr;
  }
  if (!reads_rows) {
    return nullptr;
  }
  static const Identifier kIsThere{absl::StrCat(kHiddenColumn, "is_there")};
  const auto index = table.GetIndex();
  auto mark = absl::c_find_if(
    row_marks, [&](const RowMark& known) { return known.table == index; });
  if (mark == row_marks.end()) {
    PaddedSide side;
    for (auto* plan : plans) {
      side = FindPaddedSide(*plan, index);
      if (side.has_table) {
        break;
      }
    }
    if (!side.plan) {
      return nullptr;
    }
    const auto added = binder.GenerateTableIndex();
    std::vector<std::unique_ptr<Expression>> values;
    values.push_back(
      std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true)));
    auto row = std::make_unique<LogicalProjection>(added, std::move(values));
    row->children.push_back(
      std::make_unique<LogicalDummyScan>(binder.GenerateTableIndex()));
    *side.plan =
      LogicalCrossProduct::Create(std::move(*side.plan), std::move(row));
    Identifier alias{absl::StrCat(kHiddenColumn, "rows", added.index)};
    AddBinding(std::make_unique<Binding>(
      BindingType::BASE, QualifiedName{alias},
      std::vector<LogicalType>{LogicalType::BOOLEAN},
      ColumnNames{.bound = {kIsThere}, .shown = {Identifier{"is_there"}}},
      added));
    mark = row_marks.insert(row_marks.end(), {index, std::move(alias)});
  }
  return ColumnRefExpression::Resolved(kIsThere, QualifiedName{mark->alias});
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
    const auto of_alias = [&](const UsingColumnSet::Column& column) {
      return column.table == alias;
    };
    std::vector<std::reference_wrapper<UsingColumnSet>> sets;
    for (const auto& item : output) {
      if (item.merged) {
        sets.push_back(*item.merged);
      }
    }
    for (UsingColumnSet& set : sets) {
      if (of_alias(set.primary) || absl::c_all_of(set.columns, of_alias)) {
        RemoveUsingBinding(set);
      } else {
        std::erase_if(set.columns, of_alias);
      }
    }
    std::erase_if(output, [&](const OutputItem& item) {
      return item.table && item.table->GetBindingAlias() == alias;
    });
    std::erase_if(bindings_list, [&](const auto& binding) {
      return binding->GetBindingAlias() == alias;
    });
  }
}

}  // namespace duckdb
