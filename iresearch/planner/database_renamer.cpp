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

#include "iresearch/planner/database_renamer.hpp"

#include <absl/algorithm/container.h>

#include <utility>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/function/table_macro_function.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_data/alter_domain_info.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_trigger_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/alter_statement.hpp"
#include "iresearch/parser/statement/call_statement.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/drop_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/merge_into_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/showref.hpp"
#include "iresearch/planner/binder.hpp"

namespace duckdb {

DatabaseRenamer::DatabaseRenamer(ClientContext& context, Catalog& source,
                                 Identifier target)
  : _source{source.GetName()},
    _target{std::move(target)},
    _target_schema{_target.empty()
                     ? Identifier{}
                     : source.GetDefaultSchema().value_or(Identifier{})},
    _context{&context},
    _catalog{&source} {}

bool DatabaseRenamer::IsSourceAlone(const Identifier& qualifier) const {
  return IsSource(qualifier) &&
         (!_catalog || _catalog->Compatibility() != SqlCompatibility::POSTGRES ||
          !_catalog->CheckAmbiguousCatalogOrSchema(*_context, qualifier));
}

bool DatabaseRenamer::Rename(QualifiedName& name) const {
  if (IsSource(name.Catalog())) {
    name = name.WithCatalog(_target);
    return true;
  }
  if (!name.Catalog().empty() || !IsSourceAlone(name.Schema())) {
    return false;
  }
  name = QualifiedName{_target, _target_schema, name.Name()};
  return true;
}

bool DatabaseRenamer::RenameColumn(std::vector<Identifier>& names) const {
  constexpr size_t kTableAndColumn = 2;
  const bool has_database = names.size() == kTableAndColumn + 1
                              ? IsSourceAlone(names[0])
                              : names.size() > kTableAndColumn + 1 &&
                                  IsSource(names[0]);
  if (!has_database) {
    return false;
  }
  if (_target.empty()) {
    names.erase(names.begin());
  } else {
    names[0] = _target;
  }
  return true;
}

bool DatabaseRenamer::RenameText(
  std::unique_ptr<ParsedExpression>& constant) const {
  if (constant->GetExpressionClass() != ExpressionClass::CONSTANT) {
    return false;
  }
  const auto& literal = constant->Cast<ConstantExpression>().GetLiteral();
  std::vector<Identifier> path;
  if (literal.kind != LiteralKind::STRING ||
      !QualifiedName::TryParseComponents(literal.text, path,
                                         IdentifierCaseMode::LOWERCASE)) {
    return false;
  }
  auto name = QualifiedName::FromPath(std::move(path));
  if (!Rename(name)) {
    return false;
  }
  constant = ConstantExpression::String(Binder::SequenceText(name));
  return true;
}

bool DatabaseRenamer::Rename(ParsedExpression& expression) const {
  StackDepth::Check();
  bool changed = [&] {
    switch (expression.GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        return RenameColumn(
          expression.Cast<ColumnRefExpression>().ColumnNamesMutable());
      case ExpressionClass::SUBQUERY:
        return Rename(
          *expression.Cast<SubqueryExpression>().SubqueryMutable()->node);
      case ExpressionClass::FUNCTION: {
        auto& call = expression.Cast<FunctionExpression>();
        auto sequence = call.SequenceNameMutable();
        const bool renamed = sequence && RenameText(*sequence);
        return Rename(call.GetQualifiedNameMutable()) || renamed;
      }
      case ExpressionClass::WINDOW:
        return Rename(
          expression.Cast<WindowExpression>().GetQualifiedNameMutable());
      case ExpressionClass::TYPE:
        return Rename(
          expression.Cast<TypeExpression>().GetQualifiedNameMutable());
      case ExpressionClass::CAST: {
        auto& cast = expression.Cast<CastExpression>();
        const bool renamed = cast.TargetType().GetTypeName() == "regclass" &&
                             RenameText(cast.ChildMutable());
        return Rename(cast.TargetTypeMutable()) || renamed;
      }
      default:
        return false;
    }
  }();
  ParsedExpressionIterator::EnumerateChildren(
    expression, [&](ParsedExpression& child) { changed |= Rename(child); });
  return changed;
}

bool DatabaseRenamer::Rename(TableRef& ref) const {
  StackDepth::Check();
  bool changed = [&] {
    switch (ref.type) {
      case TableReferenceType::BASE_TABLE:
        return Rename(ref.Cast<BaseTableRef>().GetQualifiedNameMutable());
      case TableReferenceType::SHOW_REF: {
        auto& show = ref.Cast<ShowRef>();
        const bool names_table = show.show_type == ShowType::SUMMARY ||
                                 show.show_type == ShowType::DESCRIBE;
        return names_table && Rename(show.qualified_name);
      }
      default:
        return false;
    }
  }();
  const auto rename = [&](auto& child) { changed |= Rename(child); };
  ParsedExpressionIterator::EnumerateChildren(
    ref, {[&](std::unique_ptr<ParsedExpression>& child) { rename(*child); },
          rename, rename});
  return changed;
}

bool DatabaseRenamer::Rename(QueryNode& node) const {
  StackDepth::Check();
  bool changed = node.type == QueryNodeType::INSERT_QUERY_NODE &&
                 Rename(node.Cast<InsertQueryNode>().qualified_name);
  const auto rename = [&](auto& child) { changed |= Rename(child); };
  ParsedExpressionIterator::EnumerateChildren(
    node, {[&](std::unique_ptr<ParsedExpression>& child) { rename(*child); },
           rename, rename});
  return changed;
}

bool DatabaseRenamer::RenameType(LogicalType& type) const {
  if (!type.IsUnbound()) {
    return false;
  }
  auto name = UnboundType::GetTypeExpression(type)->Copy();
  if (!Rename(*name)) {
    return false;
  }
  type = LogicalType::UNBOUND(std::move(name));
  return true;
}

bool DatabaseRenamer::RenameCheck(Constraint& constraint) const {
  return constraint.type == ConstraintType::CHECK &&
         Rename(*constraint.Cast<CheckConstraint>().expression);
}

bool DatabaseRenamer::RenameParts(CreateInfo& definition) const {
  bool changed = false;
  const auto rename = [&](const auto& part) {
    if (part) {
      changed |= Rename(*part);
    }
  };
  const auto rename_checks =
    [&](const std::vector<std::unique_ptr<Constraint>>& constraints) {
      for (const auto& constraint : constraints) {
        changed |= RenameCheck(*constraint);
      }
    };
  switch (definition.type) {
    case CatalogType::TABLE_ENTRY: {
      auto& table = definition.Cast<CreateTableInfo>();
      for (idx_t i = 0; i < table.columns.LogicalColumnCount(); ++i) {
        auto& column = table.columns.GetColumnMutable(LogicalIndex{i});
        changed |= RenameType(column.TypeMutable());
        if (column.HasDefaultValue()) {
          changed |= Rename(column.DefaultValueMutable());
        }
        if (column.Generated()) {
          changed |= Rename(column.GeneratedExpressionMutable());
        }
      }
      rename_checks(table.constraints);
      rename(table.query);
      break;
    }
    case CatalogType::VIEW_ENTRY:
      rename(definition.Cast<CreateViewInfo>().query);
      break;
    case CatalogType::TYPE_ENTRY: {
      auto& type = definition.Cast<CreateTypeInfo>();
      changed |= RenameType(type.type);
      rename(type.query);
      if (type.domain_info) {
        rename(type.domain_info->default_value);
        rename_checks(type.domain_info->constraints);
      }
      break;
    }
    case CatalogType::INDEX_ENTRY: {
      auto& index = definition.Cast<CreateIndexInfo>();
      absl::c_for_each(index.expressions, rename);
      absl::c_for_each(index.parsed_expressions, rename);
      rename(index.where_clause);
      break;
    }
    case CatalogType::MACRO_ENTRY:
    case CatalogType::TABLE_MACRO_ENTRY:
      for (auto& macro : definition.Cast<CreateMacroInfo>().macros) {
        const bool others_changed = std::exchange(changed, false);
        for (auto& [parameter, value] : macro->default_parameters) {
          rename(value);
        }
        if (macro->type == MacroType::SCALAR_MACRO) {
          rename(macro->Cast<ScalarMacroFunction>().expression);
        } else if (macro->type == MacroType::TABLE_MACRO) {
          rename(macro->Cast<TableMacroFunction>().query_node);
        }
        if (changed) {
          macro->source.clear();
        }
        for (auto* types : {&macro->types, &macro->return_types}) {
          for (auto& type : *types) {
            changed |= RenameType(type);
          }
        }
        changed |= others_changed;
      }
      break;
    case CatalogType::TRIGGER_ENTRY: {
      auto& trigger = definition.Cast<CreateTriggerInfo>();
      rename(trigger.base_table);
      rename(trigger.trigger_action);
      break;
    }
    case CatalogType::SEQUENCE_ENTRY:
      return RenameColumn(definition.Cast<CreateSequenceInfo>().owned_by);
    case CatalogType::JOB_ENTRY:
      absl::c_for_each(definition.Cast<CreateJobInfo>().body, rename);
      break;
    default:
      break;
  }
  return changed;
}

bool DatabaseRenamer::Rename(CreateInfo& definition) const {
  const bool parts_changed = RenameParts(definition);
  if (definition.type == CatalogType::SCHEMA_ENTRY &&
      !IsSource(definition.Cast<CreateSchemaInfo>().SchemaCatalog())) {
    return parts_changed;
  }
  auto name = definition.GetQualifiedName();
  if (!Rename(name)) {
    return parts_changed;
  }
  definition.SetQualifiedName(std::move(name));
  return true;
}

bool DatabaseRenamer::Rename(AlterInfo& change) const {
  const bool check_changed = [&] {
    if (change.type != AlterType::ALTER_DOMAIN) {
      return false;
    }
    const auto& constraint = change.Cast<AlterDomainInfo>().constraint;
    return constraint && RenameCheck(*constraint);
  }();
  auto name = change.GetQualifiedName();
  if (!Rename(name)) {
    return check_changed;
  }
  change.SetQualifiedName(std::move(name));
  return true;
}

bool DatabaseRenamer::Rename(SQLStatement& statement) const {
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT:
      return Rename(*statement.Cast<SelectStatement>().node);
    case StatementType::INSERT_STATEMENT:
      return Rename(*statement.Cast<InsertStatement>().node);
    case StatementType::DELETE_STATEMENT:
      return Rename(*statement.Cast<DeleteStatement>().node);
    case StatementType::UPDATE_STATEMENT:
      return Rename(*statement.Cast<UpdateStatement>().node);
    case StatementType::MERGE_INTO_STATEMENT:
      return Rename(*statement.Cast<MergeIntoStatement>().node);
    case StatementType::CREATE_STATEMENT:
      return Rename(*statement.Cast<CreateStatement>().info);
    case StatementType::ALTER_STATEMENT:
      return Rename(*statement.Cast<AlterStatement>().info);
    case StatementType::CALL_STATEMENT:
      return Rename(*statement.Cast<CallStatement>().function);
    case StatementType::DROP_STATEMENT: {
      bool changed = false;
      for (auto& object : statement.Cast<DropStatement>().info->objects) {
        changed |= Rename(object.name);
      }
      return changed;
    }
    case StatementType::COPY_STATEMENT: {
      auto& copy = *statement.Cast<CopyStatement>().info;
      const bool renamed =
        copy.select_statement && Rename(*copy.select_statement);
      return Rename(copy.GetQualifiedNameMutable()) || renamed;
    }
    default:
      return false;
  }
}

}  // namespace duckdb
