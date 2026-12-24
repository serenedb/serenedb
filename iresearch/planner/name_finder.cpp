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

#include "iresearch/planner/name_finder.hpp"

#include <absl/algorithm/container.h>

#include <cstddef>
#include <exception>
#include <memory>
#include <ranges>
#include <string_view>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/role_graph.h"
#include "catalog/tree.h"
#include "connector/relation_plan.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/parser/common_table_expression_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/file_ref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/match_recognize_ref.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/expression_binder/match_recognize_binder.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/static_strings.hpp"

namespace duckdb {
namespace {

using sdb::catalog::Builtins;
using sdb::catalog::Kind;
using sdb::catalog::NameSet;
using sdb::catalog::Object;
using sdb::catalog::ScopedTreeReader;
using sdb::catalog::TreeReader;
using sdb::catalog::VisitTree;

constexpr std::string_view kRecurring = "recurring";

bool IsConstant(const ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case ExpressionClass::CONSTANT:
    case ExpressionClass::TYPE:
      return true;
    case ExpressionClass::CAST:
    case ExpressionClass::OPERATOR: {
      bool constant = true;
      ParsedExpressionIterator::EnumerateChildren(
        node, [&](const ParsedExpression& child) {
          constant = constant && IsConstant(child);
        });
      return constant;
    }
    default:
      return false;
  }
}

template<typename Bind>
void Try(const Bind& bind) {
  try {
    bind();
  } catch (const InterruptException&) {
    throw;
  } catch (const std::exception&) {
    return;
  }
}

class NameFinder final {
 public:
  NameFinder(Binder& binder, const Object& function)
    : _binder{binder}, _recorder{*binder.GetRecorder()}, _function{function} {}

  template<typename Tree>
  void Read(const Tree& tree) {
    {
      const auto expression = [&](const ParsedExpression& node) {
        Gather(node);
      };
      const auto relation = [&](const TableRef& node) { Gather(node); };
      const auto query = [&](const QueryNode& node) { Gather(node); };
      VisitTree(tree, TreeReader{expression, relation, query});
    }
    const auto expression = [&](const ParsedExpression& node) { Find(node); };
    const auto relation = [&](const TableRef& node) { Find(node); };
    const auto query = [&](const QueryNode& node) { Leave(node); };
    const auto enter = [&](const QueryNode& node) {
      _levels.emplace_back(&node);
    };
    VisitTree(tree, ScopedTreeReader{{expression, relation, query}, enter});
    for (const auto* call : _unknown) {
      if (!_recorder.IsAnswered(call->node)) {
        _binder.GetLookup().GetFunctions({.name = call->GetQualifiedName(),
                                          .location = call->GetQueryLocation()},
                                         WrittenArguments{call->GetArguments()});
      }
    }
  }

 private:
  struct Level {
    const QueryNode* query;
    size_t visible = 0;
  };

  void Gather(const ParsedExpression& node) {
    switch (node.GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        Gather(node.Cast<ColumnRefExpression>().ColumnNames());
        break;
      case ExpressionClass::FUNCTION: {
        const auto& name = node.Cast<FunctionExpression>().GetQualifiedName();
        _names.insert(name.place);
        _names.insert(name.schema);
        break;
      }
      case ExpressionClass::POSITIONAL_REFERENCE:
        _reads_all = true;
        break;
      case ExpressionClass::STAR: {
        const auto& star = node.Cast<StarExpression>();
        _has_star = true;
        for (const auto& column : star.ExcludeList()) {
          _names.insert(column.column);
        }
        for (const auto& [column, _] : star.ReplaceList()) {
          _names.insert(column);
        }
        for (const auto& [column, _] : star.RenameList()) {
          _names.insert(column.column);
        }
        break;
      }
      default:
        break;
    }
  }

  void Gather(const TableRef& node) {
    if (node.type == TableReferenceType::JOIN) {
      const auto& join = node.Cast<JoinRef>();
      Gather(join.using_columns);
      _has_star |= join.ref_type == JoinRefType::NATURAL;
    } else if (node.type == TableReferenceType::PIVOT) {
      Gather(node.Cast<PivotRef>().groups);
      _has_star = true;
    }
  }

  void Gather(const QueryNode& node) {
    switch (node.type) {
      case QueryNodeType::SET_OPERATION_NODE:
        _has_star |= node.Cast<SetOperationNode>().setop_type ==
                     SetOperationType::UNION_BY_NAME;
        break;
      case QueryNodeType::INSERT_QUERY_NODE:
      case QueryNodeType::UPDATE_QUERY_NODE:
      case QueryNodeType::DELETE_QUERY_NODE:
      case QueryNodeType::MERGE_QUERY_NODE:
        _reads_all = true;
        break;
      default:
        break;
    }
  }

  void Gather(const std::vector<Identifier>& names) {
    _names.insert(names.begin(), names.end());
  }

  void Find(const ParsedExpression& node) {
    switch (node.GetExpressionClass()) {
      case ExpressionClass::COLUMN_REF:
        Find(node.Cast<ColumnRefExpression>());
        break;
      case ExpressionClass::FUNCTION:
        Find(node.Cast<FunctionExpression>());
        break;
      case ExpressionClass::WINDOW:
        Find(node.Cast<WindowExpression>());
        break;
      case ExpressionClass::CAST:
        FindTexts(node);
        break;
      case ExpressionClass::TYPE:
        std::ignore = _binder.BindLogicalType(node.Cast<TypeExpression>());
        break;
      default:
        break;
    }
  }

  void Find(const ColumnRefExpression& column) {
    const auto& parts = column.ColumnNames();
    if (parts.size() > 1 && parts[0] == _function.header.name &&
        absl::c_any_of(
          _function.As<sdb::catalog::FunctionDefinition>().parameters,
          [&](const auto& parameter) {
            return parameter.IsInput() && parts[1] == parameter.name;
          })) {
      _recorder.Column(column.node, _function.header.oid, 1);
    }
  }

  void Find(const FunctionExpression& call) {
    if (ExpressionBinder::IsUnnestFunction(call.FunctionName())) {
      return;
    }
    FindTexts(call);
    const auto found = FindCall(_binder, call);
    if (found.takes_qualifier) {
      _recorder.DotCall(call.node);
    }
    if (!Answer(call.node, found.functions, false)) {
      _unknown.push_back(&call);
    }
  }

  void Find(const WindowExpression& call) {
    const WrittenArguments written{call.GetArguments()};
    const auto found =
      _binder.FindFunctions(call.GetQualifiedName(), call.reference, written,
                            call.GetQueryLocation());
    if (!Answer(call.node, found, false)) {
      _binder.GetLookup().GetFunctions(
        {.name = call.GetQualifiedName(), .location = call.GetQueryLocation()},
        written);
    }
  }

  bool Answer(uint32_t node, const FoundFunctions& found, bool in_from) {
    if (!found.routines.empty()) {
      _recorder.Found(node, *found.routines.front(), true);
      return true;
    }
    const auto* builtin =
      !found.function || (in_from && found.table_function)
        ? found.table_function
        : found.function;
    if (builtin) {
      _recorder.Found(node, *builtin);
    }
    return builtin;
  }

  void FindTexts(const ParsedExpression& call) {
    auto copy = call.Copy();
    bool has_text = false;
    ParsedExpressionIterator::EnumerateChildren(
      *copy, [&](std::unique_ptr<ParsedExpression>& child) {
        if (!IsConstant(*child)) {
          child = ConstantExpression::Null();
          return;
        }
        has_text |=
          child->GetExpressionClass() == ExpressionClass::CONSTANT &&
          child->Cast<ConstantExpression>().GetLiteral().kind ==
            LiteralKind::STRING;
      });
    if (has_text) {
      Try([&] {
        const auto texts = _binder.TextsOfCall();
        ConstantBinder binder{_binder, _binder.context, "a name in a text"};
        binder.Bind(copy);
      });
    }
  }

  void Find(const TableRef& node) {
    switch (node.type) {
      case TableReferenceType::BASE_TABLE:
        Find(node.Cast<BaseTableRef>());
        break;
      case TableReferenceType::TABLE_FUNCTION:
        Find(node.Cast<TableFunctionRef>());
        break;
      case TableReferenceType::FILE:
        _binder.ReaderFor(node.Cast<FileRef>());
        break;
      case TableReferenceType::PIVOT: {
        const auto& pivot = node.Cast<PivotRef>();
        for (size_t i = 0; i != pivot.pivots.size(); ++i) {
          if (!pivot.pivots[i].pivot_enum.empty()) {
            _binder.ValuesOfEnum(pivot, i);
          }
        }
        break;
      }
      case TableReferenceType::MATCH_RECOGNIZE: {
        const auto& config = *node.Cast<MatchRecognizeRef>().config;
        const auto note = [&](const std::unique_ptr<ParsedExpression>& call) {
          NoteMatchRecognizeCalls(_recorder, *call);
        };
        absl::c_for_each(config.measures_expression_list, note);
        absl::c_for_each(config.defines_expression_list, note);
        break;
      }
      default:
        break;
    }
  }

  void Find(const BaseTableRef& table) {
    if (IsCte(table.GetQualifiedName())) {
      _recorder.FoundInTree(table.node);
      return;
    }
    Record(table.node,
           _binder.GetRelation(table.GetQualifiedName(), {}, {},
                               table.query_location),
           !table.column_name_alias.empty());
  }

  void Find(const TableFunctionRef& ref) {
    const auto& call = ref.function->Cast<FunctionExpression>();
    const auto found = FindCall(_binder, call);
    if (found.functions.table_function &&
        absl::c_all_of(call.GetArguments(), [](const auto& argument) {
          return IsConstant(argument.GetExpression());
        })) {
      TableFunctionRef copy;
      copy.function = call.Copy();
      copy.node = ref.node;
      TableRef& relation = copy;
      Try([&] {
        Binder::CreateBinder(_binder.context, _binder)->Bind(relation);
      });
      Read(ref.node, !ref.column_name_alias.empty());
    }
    Answer(call.node, found.functions, true);
  }

  void Record(uint32_t node, const sdb::catalog::Relation& relation,
              bool reads_all) {
    const auto columns = sdb::connector::ColumnsOf(_binder.context, relation);
    _binder.RecordRelation(node, relation, FullNameOf(_binder.View(), relation),
                           columns);
    Read(node, reads_all);
  }

  void Read(uint32_t node, bool reads_all) {
    if (reads_all || _reads_all) {
      _recorder.ReadAll(node);
    } else {
      _recorder.ReadNames(node, _names);
    }
    if (_has_star) {
      _recorder.Star(node);
    }
  }

  bool IsCte(const QualifiedName& name) const {
    if (name.schema == kRecurring) {
      return true;
    }
    if (name.IsQualified()) {
      return false;
    }
    return absl::c_any_of(
      _levels | std::views::reverse, [&](const Level& level) {
        const auto& ctes = level.query->cte_map.map;
        const auto known = ctes.find(name.name);
        if (known == ctes.end()) {
          return false;
        }
        const auto position = static_cast<size_t>(known - ctes.begin());
        return position < level.visible ||
               (position == level.visible &&
                known->second->query_node->type ==
                  QueryNodeType::RECURSIVE_CTE_NODE);
      });
  }

  void Leave(const QueryNode& node) {
    if (node.type == QueryNodeType::INSERT_QUERY_NODE) {
      const auto& insert = node.Cast<InsertQueryNode>();
      Record(insert.node,
             _binder.GetRelation(insert.qualified_name, {}, {}, {}), true);
    }
    _levels.pop_back();
    if (_levels.empty()) {
      return;
    }
    auto& [outside, visible] = _levels.back();
    const auto& ctes = outside->cte_map.map;
    if (visible != ctes.size() &&
        (ctes.begin() + static_cast<ptrdiff_t>(visible))
            ->second->query_node.get() == &node) {
      ++visible;
    }
  }

  Binder& _binder;
  DefinitionRecorder& _recorder;
  const Object& _function;
  irs::containers::FlatHashSet<std::string_view> _names;
  std::vector<Level> _levels;
  std::vector<const FunctionExpression*> _unknown;
  bool _has_star = false;
  bool _reads_all = false;
};

}  // namespace

void FindNames(Binder& binder, const Object& function,
               const ParsedExpression& body) {
  NameFinder{binder, function}.Read(body);
}

void FindNames(Binder& binder, const Object& function, const QueryNode& body) {
  NameFinder{binder, function}.Read(body);
}

const Object* FindBuiltinCall(const FunctionExpression& call) {
  const auto& name = call.GetQualifiedName();
  if (call.IsBuiltin()) {
    return Builtins::Get().Find(call.reference.builtin, name.name);
  }
  if (name.IsQualified() &&
      (name.temporary || !name.place.empty() ||
       name.schema != irs::StaticStrings::kPgCatalogSchema)) {
    return nullptr;
  }
  for (const auto kind :
       {Kind::ScalarFunction, Kind::Function, Kind::Aggregate}) {
    if (const auto* builtin = Builtins::Get().Find(kind, name.name)) {
      return builtin;
    }
  }
  return nullptr;
}

void ReferToTypes(Binder& binder, ParsedExpression& tree) {
  const auto refer = [&](ParsedExpression& node) {
    if (node.GetExpressionClass() != ExpressionClass::TYPE) {
      return;
    }
    auto& type = node.Cast<TypeExpression>();
    if (type.GetBoundType().id() != LogicalTypeId::INVALID) {
      return;
    }
    const auto& object =
      binder.GetObject(NameSet::Types, type.GetQualifiedName(), type.reference,
                       type.GetQueryLocation());
    if (auto recorder = binder.GetRecorder()) {
      recorder->Found(type.node, object);
    }
    type.reference = ReferenceTo(object);
  };
  VisitTree(tree, {
                    .expression = refer,
                    .relation = [](std::unique_ptr<TableRef>&) {},
                    .query = [](QueryNode&) {},
                  });
}

void EnterUnchecked(Binder& binder) {
  const auto& names = binder.GetLookup();
  auto acting = names.ActsAs();
  acting.lookups = &sdb::catalog::RoleAccess::System();
  auto& scope = binder.NewBodyScope(
    {binder.context, binder.View(), names.Scope(), acting});
  scope.unchecked = true;
  binder.Enter(scope);
}

}  // namespace duckdb
