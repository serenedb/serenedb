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

#include "pg/catalog/functions/pg_catalog/ruleutils.h"

#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/common/vector_operations/variadic_executor.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <optional>
#include <string_view>
#include <variant>
#include <vector>

#include "pg/catalog/engine/builtin_functions.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/functions/pg_catalog/regproc.h"
#include "pg/catalog/utils/columns.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/sql_utils.h"

using irs::pg::RegKind;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::Printer;

namespace sdb::pg {
namespace {

using Definition = std::optional<std::string>;

Printer PrinterOf(const Session& session, const Object& object) {
  const auto& view = session.View();
  return {view, view.PlaceOf(object)};
}

Definition NonEmptyText(std::string text) {
  return text.empty() ? std::nullopt : Definition{std::move(text)};
}

const Object* FindFunction(const Session& session, int64_t oid) {
  const auto* function =
    FindShown(session, static_cast<uint64_t>(oid), Kind::Function);
  return function && !catalog::IsBuiltin(function->header.oid) ? function
                                                               : nullptr;
}

Definition ViewDefinition(const Session& session, int64_t oid) {
  const auto* view = FindShown(session, static_cast<uint64_t>(oid), Kind::View);
  if (!view) {
    return std::nullopt;
  }
  return absl::StrCat(PrinterOf(session, *view).ViewQuery(*view), ";");
}

Definition RuleDefinition(const Session& session, int64_t oid) {
  const auto* view = FindShownOwner(session, static_cast<uint64_t>(oid));
  if (!view || view->header.kind != Kind::View ||
      view->As<catalog::ViewDefinition>().rule != oid) {
    return std::nullopt;
  }
  const auto printer = PrinterOf(session, *view);
  return absl::StrCat("CREATE RULE \"_RETURN\" AS\n    ON SELECT TO ",
                      printer.Name(*view), " DO INSTEAD  ",
                      printer.ViewQuery(*view), ";");
}

std::string_view WithoutParentheses(std::string_view text) {
  if (!text.starts_with('(')) {
    return text;
  }
  char quote = 0;
  size_t depth = 0;
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (quote != 0) {
      quote = c == quote ? 0 : quote;
    } else if (c == '\'' || c == '"') {
      quote = c;
    } else if (c == '(') {
      ++depth;
    } else if (c == ')' && --depth == 0) {
      return i + 1 == text.size() ? text.substr(1, i - 1) : text;
    }
  }
  return text;
}

Definition ConstraintDefinition(const Session& session, int64_t oid,
                                bool pretty) {
  const auto* owner = FindShownOwner(session, static_cast<uint64_t>(oid));
  if (!owner || (owner->header.kind != Kind::Table &&
                 !(owner->header.kind == Kind::Type &&
                   owner->As<catalog::TypeDefinition>().domain))) {
    return std::nullopt;
  }
  auto text = PrinterOf(session, *owner)
                .ConstraintDefinition(*owner, static_cast<Oid>(oid));
  constexpr std::string_view kCheck = "CHECK (";
  if (const auto end = text.rfind(')');
      pretty && text.starts_with(kCheck) && end != std::string::npos) {
    const auto inside =
      std::string_view{text}.substr(kCheck.size(), end - kCheck.size());
    return absl::StrCat(kCheck, WithoutParentheses(inside),
                        std::string_view{text}.substr(end));
  }
  return NonEmptyText(std::move(text));
}

Definition PlainConstraint(const Session& session, int64_t oid) {
  return ConstraintDefinition(session, oid, false);
}

Definition IndexDefinition(const Session& session, int64_t oid,
                           int64_t column) {
  const auto relation = FindRelation(session, static_cast<uint64_t>(oid));
  if (!relation ||
      (!relation.key && relation.object->header.kind != Kind::Index)) {
    return std::nullopt;
  }
  const auto& object = *relation.object;
  const auto printer = PrinterOf(session, object);
  if (column == 0) {
    return relation.key ? printer.KeyIndex(object, *relation.key)
                        : printer.Create(object);
  }
  if (column < 0) {
    return std::string{};
  }
  const auto position = static_cast<size_t>(column - 1);
  if (!relation.key) {
    return printer.IndexAttribute(object, position);
  }
  const auto names = KeyAttributeNames(object, *relation.key);
  return position < names.size() ? QuoteIdentifier(names[position])
                                 : std::string{};
}

Definition TriggerDefinition(const Session& session, int64_t oid) {
  const auto* trigger =
    FindShown(session, static_cast<uint64_t>(oid), Kind::Trigger);
  if (!trigger) {
    return std::nullopt;
  }
  return PrinterOf(session, *trigger).Create(*trigger);
}

Definition FunctionDefinition(const Session& session, int64_t oid) {
  const auto* function = FindFunction(session, oid);
  if (!function) {
    return std::nullopt;
  }
  return absl::StrCat(PrinterOf(session, *function).Create(*function), "\n");
}

Definition SqlBody(const Session& session, int64_t oid) {
  const auto* function = FindFunction(session, oid);
  if (!function) {
    return std::nullopt;
  }
  const auto& definition = function->As<catalog::FunctionDefinition>();
  return HasSqlBody(definition)
           ? Definition{SqlBodyText(PrinterOf(session, *function), definition)}
           : std::nullopt;
}

Definition FunctionArgDefault(const Session& session, int64_t oid,
                              int64_t argument) {
  const auto* function = FindFunction(session, oid);
  if (!function || argument < 1) {
    return std::nullopt;
  }
  const auto& parameters =
    function->As<catalog::FunctionDefinition>().parameters;
  const auto index = static_cast<size_t>(argument - 1);
  if (index >= parameters.size() || !parameters[index].default_value) {
    return std::nullopt;
  }
  return PrinterOf(session, *function)
    .Expression(*parameters[index].default_value);
}

template<bool Defaults>
Definition Arguments(const Session& session, const Object& function) {
  return PrinterOf(session, function).Arguments(function, Defaults);
}

Definition Result(const Session& session, const Object& function) {
  return NonEmptyText(PrinterOf(session, function).Result(function));
}

Definition BuiltinArguments(const Session& session,
                            const BuiltinFunction& builtin) {
  return absl::StrJoin(builtin.argtypes, ", ",
                       [&](std::string* out, duckdb::idx_t type) {
                         out->append(RegOut(session, RegKind::Type, type));
                       });
}

Definition BuiltinResult(const Session& session,
                         const BuiltinFunction& builtin) {
  const auto type = RegOut(session, RegKind::Type, builtin.rettype);
  return builtin.retset ? absl::StrCat("SETOF ", type) : std::string{type};
}

std::optional<duckdb::string_t> Emit(duckdb::Vector& result,
                                     const Definition& definition) {
  if (!definition) {
    return std::nullopt;
  }
  return duckdb::StringVector::AddString(result, *definition);
}

template<auto Builder>
void OidFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                 duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  duckdb::UnaryExecutor::Execute<int64_t, duckdb::string_t>(
    args.data[0], result, args.size(),
    [&](int64_t oid) { return Emit(result, Builder(session, oid)); });
}

template<typename Arg, auto Builder>
void OidArgFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                    duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  duckdb::BinaryExecutor::Execute<int64_t, Arg, duckdb::string_t>(
    args.data[0], args.data[1], result, args.size(), [&](int64_t oid, Arg arg) {
      if constexpr (requires { Builder(session, oid, arg); }) {
        return Emit(result, Builder(session, oid, arg));
      } else {
        return Emit(result, Builder(session, oid));
      }
    });
}

template<auto Own, auto Builtin>
Definition AboutFunction(const Session& session, int64_t oid) {
  if (const auto* function = FindFunction(session, oid)) {
    return Own(session, *function);
  }
  const auto* builtin =
    oid > 0 ? BuiltinFunctions::Get().Find(static_cast<duckdb::idx_t>(oid))
            : nullptr;
  return builtin ? Builtin(session, *builtin) : std::nullopt;
}

template<typename... Pretty>
void ViewDefinitionByName(duckdb::DataChunk& args,
                          duckdb::ExpressionState& state,
                          duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  duckdb::VariadicExecutor::Execute<duckdb::string_t, duckdb::string_t,
                                    Pretty...>(
    args, result, [&](duckdb::string_t name, Pretty...) {
      const auto oid = *RegIn(session, RegKind::Class, name.AsView(), nullptr);
      return Emit(result, ViewDefinition(session, static_cast<int64_t>(oid)));
    });
}

void IndexDefinitionColumn(duckdb::DataChunk& args,
                           duckdb::ExpressionState& state,
                           duckdb::Vector& result) {
  const auto& session = SessionOf(state);
  duckdb::VariadicExecutor::Execute<duckdb::string_t, int64_t, int64_t, bool>(
    args, result, [&](int64_t oid, int64_t column, bool) {
      return Emit(result, IndexDefinition(session, oid, column));
    });
}

Definition WholeIndex(const Session& session, int64_t oid) {
  return IndexDefinition(session, oid, 0);
}

}  // namespace

bool HasSqlBody(const catalog::FunctionDefinition& function) {
  using Type = catalog::FunctionDefinition::Type;
  return (function.type == Type::Function ||
          function.type == Type::Procedure) &&
         !std::holds_alternative<std::string>(function.body);
}

std::string SqlBodyText(const Printer& printer,
                        const catalog::FunctionDefinition& function) {
  if (const auto* body =
        std::get_if<catalog::StoredExpression>(&function.body)) {
    return absl::StrCat("RETURN ", printer.Expression(**body));
  }
  return absl::StrCat(
    "BEGIN ATOMIC\n",
    absl::StrJoin(std::get<std::vector<catalog::StoredQuery>>(function.body),
                  "",
                  [&](std::string* out, const auto& query) {
                    absl::StrAppend(out, " ", printer.Query(*query), ";\n");
                  }),
    "END");
}

std::string BodyText(const Printer& printer,
                     const catalog::FunctionDefinition& function) {
  return std::visit(
    absl::Overload{
      [](const std::string& body) { return body; },
      [&](const catalog::StoredExpression& body) {
        return printer.Expression(*body);
      },
      [&](const std::vector<catalog::StoredQuery>& body) {
        return absl::StrJoin(body, ";\n",
                             [&](std::string* out, const auto& query) {
                               out->append(printer.Query(*query));
                             });
      },
    },
    function.body);
}

void RegisterRuleutilsFunctions(duckdb::BuiltinFunctions& loader) {
  const auto oid = irs::pg::OID();
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto boolean = duckdb::LogicalType::BOOLEAN;
  const auto bigint = duckdb::LogicalType::BIGINT;
  const auto add = [&](std::string_view name,
                       std::span<const duckdb::ScalarFunction> functions) {
    RegisterScalar(loader, name,
                   duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY,
                   InitSession, functions);
  };
  const auto with_pretty = [&]<auto Builder>(std::string_view name) {
    add(name, std::array{
                duckdb::ScalarFunction{{oid}, text, OidFunction<Builder>},
                duckdb::ScalarFunction{
                  {oid, boolean}, text, OidArgFunction<bool, Builder>},
              });
  };

  duckdb::ScalarFunction by_name{{text}, text, ViewDefinitionByName<>};
  by_name.SetFallible();
  duckdb::ScalarFunction by_name_pretty{
    {text, boolean}, text, ViewDefinitionByName<bool>};
  by_name_pretty.SetFallible();
  with_pretty.template operator()<ViewDefinition>("pg_get_viewdef");
  add("pg_get_viewdef",
      std::array{
        duckdb::ScalarFunction{
          {oid, bigint}, text, OidArgFunction<int64_t, ViewDefinition>},
        by_name,
        by_name_pretty,
      });
  with_pretty.template operator()<RuleDefinition>("pg_get_ruledef");
  with_pretty.template operator()<TriggerDefinition>("pg_get_triggerdef");
  add("pg_get_constraintdef",
      std::array{
        duckdb::ScalarFunction{{oid}, text, OidFunction<PlainConstraint>},
        duckdb::ScalarFunction{
          {oid, boolean}, text, OidArgFunction<bool, ConstraintDefinition>},
      });
  add("pg_get_indexdef",
      std::array{
        duckdb::ScalarFunction{{oid}, text, OidFunction<WholeIndex>},
        duckdb::ScalarFunction{
          {oid, bigint, boolean}, text, IndexDefinitionColumn},
      });
  const auto about = [&]<auto Builder>(std::string_view name) {
    add(name,
        std::array{duckdb::ScalarFunction{{oid}, text, OidFunction<Builder>}});
  };
  about.template operator()<FunctionDefinition>("pg_get_functiondef");
  about.template operator()<SqlBody>("pg_get_function_sqlbody");
  about.template operator()<AboutFunction<Arguments<true>, BuiltinArguments>>(
    "pg_get_function_arguments");
  about.template operator()<AboutFunction<Arguments<false>, BuiltinArguments>>(
    "pg_get_function_identity_arguments");
  about.template operator()<AboutFunction<Result, BuiltinResult>>(
    "pg_get_function_result");
  add("pg_get_function_arg_default",
      std::array{duckdb::ScalarFunction{
        {oid, bigint}, text, OidArgFunction<int64_t, FunctionArgDefault>}});
  for (const std::string_view name :
       {"pg_get_partkeydef", "pg_get_partition_constraintdef",
        "pg_get_statisticsobjdef", "pg_get_statisticsobjdef_columns"}) {
    duckdb::ScalarFunction function{{oid}, text, nullptr};
    function.SetBindExpressionCallback(BindNull);
    add(name, std::array{function});
  }
}

}  // namespace sdb::pg
