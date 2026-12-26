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

#include "catalog/builtin_text.hpp"

#include <absl/algorithm/container.h>

#include <initializer_list>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/type_expression.hpp>
#include <iresearch/parser/expression/window_expression.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/parser/tableref/table_function_ref.hpp>
#include <iresearch/planner/definition_recorder.hpp>
#include <iresearch/utils/down_cast.hpp>

#include "catalog/builtin.hpp"
#include "catalog/definition.hpp"
#include "catalog/kind.hpp"
#include "catalog/tree.hpp"

namespace sdb::catalog {
namespace {

using Type = FunctionDefinition::Type;

Kind FirstKind(std::string_view name, Type macro,
               std::initializer_list<Kind> kinds) {
  const auto& builtins = Builtins::Get();
  const auto it = absl::c_find_if(kinds, [&](Kind kind) {
    return static_cast<bool>(builtins.Find(kind, name));
  });
  if (it != kinds.end()) {
    return *it;
  }
  const auto* function = builtins.Find(Kind::Function, name);
  return function && function->As<FunctionDefinition>().type == macro
           ? Kind::Function
           : Kind::None;
}

void MarkNode(duckdb::ParsedExpression& node) {
  switch (node.GetExpressionClass()) {
    case duckdb::ExpressionClass::FUNCTION: {
      auto& call = irs::utils::downCast<duckdb::FunctionExpression>(node);
      call.reference.builtin = KindOfCall(call.FunctionName());
      break;
    }
    case duckdb::ExpressionClass::WINDOW: {
      auto& call = irs::utils::downCast<duckdb::WindowExpression>(node);
      call.reference.builtin =
        FirstKind(call.FunctionName(), Type::ScalarMacro,
                  {Kind::WindowFunction, Kind::Aggregate});
      break;
    }
    case duckdb::ExpressionClass::TYPE: {
      auto& type = irs::utils::downCast<duckdb::TypeExpression>(node);
      if (Builtins::Get().Find(Kind::Type, type.GetTypeName())) {
        type.reference.builtin = Kind::Type;
      }
      break;
    }
    default:
      break;
  }
}

void MarkRelation(std::unique_ptr<duckdb::TableRef>& node) {
  if (node->type != duckdb::TableReferenceType::TABLE_FUNCTION) {
    return;
  }
  auto& call = irs::utils::downCast<duckdb::FunctionExpression>(*irs::utils::downCast<duckdb::TableFunctionRef>(*node)
                 .function);
  call.reference.builtin =
    FirstKind(call.FunctionName(), Type::TableMacro, {Kind::TableFunction});
}

template<typename Node>
std::unique_ptr<Node> OfBuiltin(std::unique_ptr<Node> tree) {
  duckdb::ForgetText(*tree);
  VisitTree(*tree, TreeVisitor{
                     .expression = MarkNode,
                     .relation = MarkRelation,
                     .query = [](duckdb::QueryNode&) {},
                   });
  return tree;
}

}  // namespace

Kind KindOfCall(std::string_view name) {
  return FirstKind(
    name, Type::ScalarMacro,
    {Kind::ScalarFunction, Kind::Aggregate, Kind::WindowFunction});
}

std::unique_ptr<duckdb::ParsedExpression> ParseBuiltinExpression(
  std::string_view text) {
  return OfBuiltin(
    duckdb::Parser::GetBuiltinParser().ParseSingleExpression(text));
}

std::unique_ptr<duckdb::QueryNode> ParseBuiltinQuery(std::string_view text) {
  return OfBuiltin(duckdb::Parser::GetBuiltinParser().ParseSelectNode(text));
}

const ViewQuery::Tree& ViewQuery::Get() const {
  return _text.empty() ? _stored
                       : _made.Get([&] { return ParseBuiltinQuery(_text); });
}

}  // namespace sdb::catalog
