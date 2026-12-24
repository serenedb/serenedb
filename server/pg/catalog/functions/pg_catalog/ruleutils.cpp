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

#include <iresearch/pg/types/logical.hpp>
#include <optional>
#include <string_view>
#include <utility>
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

const Object* FindFunction(const Session& session, uint64_t oid) {
  const auto* function = FindShown(session, oid, Kind::Function);
  return function && !catalog::IsBuiltin(function->header.oid) ? function
                                                               : nullptr;
}

Definition ViewDefinition(const Session& session, uint64_t oid) {
  const auto* view = FindShown(session, oid, Kind::View);
  if (!view) {
    return std::nullopt;
  }
  return absl::StrCat(Printer{session.lookup}.ViewQuery(*view), ";");
}

Definition ViewDefinitionByName(const Session& session, std::string_view name) {
  return ViewDefinition(session, *RegIn(session, RegKind::Class, name, nullptr));
}

Definition RuleDefinition(const Session& session, uint64_t oid, bool pretty) {
  const auto* view = FindShownOwner(session, oid);
  if (!view || view->header.kind != Kind::View ||
      view->As<catalog::ViewDefinition>().rule != oid) {
    return std::nullopt;
  }
  const Printer printer{session.lookup, pretty};
  return absl::StrCat("CREATE RULE \"_RETURN\" AS\n    ON SELECT TO ",
                      printer.SubjectOf(*view).ToString(), " DO INSTEAD  ",
                      printer.ViewQuery(*view), ";");
}

Definition PlainRule(const Session& session, uint64_t oid) {
  return RuleDefinition(session, oid, false);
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

Definition ConstraintDefinition(const Session& session, uint64_t oid,
                                bool pretty) {
  const auto* owner = FindShownOwner(session, oid);
  if (!owner || (owner->header.kind != Kind::Table &&
                 !(owner->header.kind == Kind::Type &&
                   owner->As<catalog::TypeDefinition>().domain))) {
    return std::nullopt;
  }
  auto text = Printer{session.lookup}.ConstraintDefinition(
    *owner, static_cast<Oid>(oid));
  constexpr std::string_view kCheck = "CHECK (";
  if (const auto end = text.rfind(')');
      pretty && text.starts_with(kCheck) && end != std::string::npos) {
    const auto inside =
      std::string_view{text}.substr(kCheck.size(), end - kCheck.size());
    return absl::StrCat(kCheck, WithoutParentheses(inside),
                        std::string_view{text}.substr(end));
  }
  return NonEmpty(std::move(text));
}

Definition PlainConstraint(const Session& session, uint64_t oid) {
  return ConstraintDefinition(session, oid, false);
}

Definition IndexPart(const Session& session, uint64_t oid, int64_t column,
                     bool pretty) {
  const auto relation = FindRelation(session, oid);
  if (!relation ||
      (!relation.key && relation.object->header.kind != Kind::Index)) {
    return std::nullopt;
  }
  const auto& object = *relation.object;
  const Printer printer{session.lookup, pretty};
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

Definition IndexDefinition(const Session& session, uint64_t oid) {
  return IndexPart(session, oid, 0, false);
}

Definition TriggerDefinition(const Session& session, uint64_t oid,
                             bool pretty) {
  const auto* trigger = FindShown(session, oid, Kind::Trigger);
  if (!trigger) {
    return std::nullopt;
  }
  return Printer{session.lookup, pretty}.Create(*trigger);
}

Definition PlainTrigger(const Session& session, uint64_t oid) {
  return TriggerDefinition(session, oid, false);
}

Definition FunctionDefinition(const Session& session, uint64_t oid) {
  const auto* function = FindFunction(session, oid);
  if (!function) {
    return std::nullopt;
  }
  return absl::StrCat(Printer{session.lookup}.Create(*function), "\n");
}

Definition SqlBody(const Session& session, uint64_t oid) {
  const auto* function = FindFunction(session, oid);
  if (!function) {
    return std::nullopt;
  }
  const auto& definition = function->As<catalog::FunctionDefinition>();
  return HasSqlBody(definition)
           ? Definition{SqlBodyText(Printer{session.lookup}, definition)}
           : std::nullopt;
}

Definition ArgumentDefault(const Session& session, uint64_t oid,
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
  return Printer{session.lookup}.Expression(*parameters[index].default_value);
}

template<bool Defaults>
Definition Arguments(const Session& session, uint64_t oid) {
  if (const auto* function = FindFunction(session, oid)) {
    return Printer{session.lookup}.Arguments(*function, Defaults);
  }
  const auto* builtin = BuiltinFunctions::Get().Find(oid);
  if (!builtin) {
    return std::nullopt;
  }
  return absl::StrJoin(builtin->argtypes, ", ",
                       [&](std::string* out, duckdb::idx_t type) {
                         out->append(RegOut(session, RegKind::Type, type));
                       });
}

Definition Result(const Session& session, uint64_t oid) {
  if (const auto* function = FindFunction(session, oid)) {
    return NonEmpty(Printer{session.lookup}.Result(*function));
  }
  const auto* builtin = BuiltinFunctions::Get().Find(oid);
  if (!builtin) {
    return std::nullopt;
  }
  return absl::StrCat(builtin->retset ? "SETOF " : "",
                      RegOut(session, RegKind::Type, builtin->rettype));
}

template<auto Of, typename Ignored>
Definition Ignoring(const Session& session, uint64_t oid, Ignored) {
  return Of(session, oid);
}

Definition PrettyViewByName(const Session& session, std::string_view name,
                            bool) {
  return ViewDefinitionByName(session, name);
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
  const auto int8 = duckdb::LogicalType::BIGINT;
  RegisterScalars(
    loader,
    {
      {"pg_get_viewdef", Scalar<&ViewDefinition>({oid}, text)},
      {"pg_get_viewdef",
       Scalar<&Ignoring<&ViewDefinition, bool>>({oid, boolean}, text)},
      {"pg_get_viewdef",
       Scalar<&Ignoring<&ViewDefinition, int64_t>>({oid, int8}, text)},
      {.name = "pg_get_viewdef",
       .function = Scalar<&ViewDefinitionByName>({text}, text),
       .fallible = true},
      {.name = "pg_get_viewdef",
       .function = Scalar<&PrettyViewByName>({text, boolean}, text),
       .fallible = true},
      {"pg_get_ruledef", Scalar<&PlainRule>({oid}, text)},
      {"pg_get_ruledef", Scalar<&RuleDefinition>({oid, boolean}, text)},
      {"pg_get_triggerdef", Scalar<&PlainTrigger>({oid}, text)},
      {"pg_get_triggerdef", Scalar<&TriggerDefinition>({oid, boolean}, text)},
      {"pg_get_constraintdef", Scalar<&PlainConstraint>({oid}, text)},
      {"pg_get_constraintdef",
       Scalar<&ConstraintDefinition>({oid, boolean}, text)},
      {"pg_get_indexdef", Scalar<&IndexDefinition>({oid}, text)},
      {"pg_get_indexdef", Scalar<&IndexPart>({oid, int8, boolean}, text)},
      {"pg_get_functiondef", Scalar<&FunctionDefinition>({oid}, text)},
      {"pg_get_function_sqlbody", Scalar<&SqlBody>({oid}, text)},
      {"pg_get_function_arguments", Scalar<&Arguments<true>>({oid}, text)},
      {"pg_get_function_identity_arguments",
       Scalar<&Arguments<false>>({oid}, text)},
      {"pg_get_function_result", Scalar<&Result>({oid}, text)},
      {"pg_get_function_arg_default",
       Scalar<&ArgumentDefault>({oid, int8}, text)},
      {"pg_get_partkeydef", NullScalar({oid}, text)},
      {"pg_get_partition_constraintdef", NullScalar({oid}, text)},
      {"pg_get_statisticsobjdef", NullScalar({oid}, text)},
      {"pg_get_statisticsobjdef_columns", NullScalar({oid}, text)},
    });
}

}  // namespace sdb::pg
