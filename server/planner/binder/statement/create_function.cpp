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

#include <absl/functional/overload.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/search_path.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/options.hpp"
#include "server/parser/unbound_type.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/routine.hpp"
#include "server/remote/source.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

using sdb::catalog::AclMode;
using sdb::catalog::Change;
using sdb::catalog::FunctionDefinition;
using sdb::catalog::Kind;
using sdb::catalog::NewObject;
using sdb::catalog::Object;
using sdb::catalog::Parameter;
using sdb::catalog::ResultColumn;

namespace {

bool IsRecord(const LogicalType& type) {
  if (!type.IsUnbound()) {
    return false;
  }
  const auto& written = *UnboundType::GetTypeExpression(type);
  return written.GetExpressionClass() == ExpressionClass::TYPE &&
         downCast<TypeExpression>(written).GetTypeName() == "record";
}

std::vector<ResultColumn> OutputsOf(const FunctionDefinition& function) {
  std::vector<ResultColumn> outputs;
  for (const auto& parameter : function.parameters) {
    if (parameter.mode == Parameter::Mode::Out ||
        parameter.mode == Parameter::Mode::InOut) {
      outputs.push_back({
        .name = parameter.name.empty()
                  ? absl::StrCat("column", outputs.size() + 1)
                  : parameter.name,
        .type = *parameter.type,
      });
    }
  }
  return outputs;
}

void TakeAttributes(Binder& binder, const FunctionAttributes& given,
                    FunctionDefinition& definition) {
  if (definition.type == FunctionDefinition::Type::Procedure &&
      (given.volatility || given.strict || given.cost || given.rows ||
       given.parallel || given.leakproof)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
                    ERR_MSG("invalid attribute in procedure definition"));
  }
  definition.volatility = given.volatility.value_or(definition.volatility);
  definition.strict = given.strict.value_or(definition.strict);
  definition.security_definer =
    given.security_definer.value_or(definition.security_definer);
  if (given.reset_search_path) {
    definition.search_path.reset();
  } else if (given.current_search_path) {
    definition.search_path = ToString(*binder.GetLookup().Scope().path);
  } else if (given.search_path) {
    definition.search_path =
      ToString(sdb::catalog::ParseSearchPath(*given.search_path));
  }
}

[[noreturn]] void ThrowResultMustBe(std::string_view type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
                  ERR_MSG("function result type must be ", type,
                          " because of OUT parameters"));
}

class FunctionMaker final {
 public:
  FunctionMaker(Binder& binder, Change& change, const CreateFunctionInfo& info,
                const ParsedFunction& parsed, NewPlace& place)
    : _binder{binder},
      _parsed{parsed},
      _place{place},
      _definition{std::make_shared<FunctionDefinition>()},
      _function{
        .header =
          NewHeader(change, Kind::Function, change.NewOid(place.in.temporary),
                    place.in.schema, std::string{info.name.name}),
        .definition = _definition,
      } {
    _definition->type = info.type;
    _definition->returns_set = parsed.returns_set;
    TakeAttributes(binder, parsed.attributes, *_definition);
    TakeParameters();
    if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
      if (const auto* old = ReplacedBy(change, _function)) {
        _function.header.oid = old->header.oid;
        _before = old->definition;
      }
    }
    TakeResult();
    TakeDefaults();
    TakeText();
    Declare(change);
  }

  const FunctionDefinition& Definition() const noexcept { return *_definition; }

  NewObject Function(const sdb::catalog::CatalogView& view,
                     OnCreateConflict on_conflict) && {
    TakeBody(view);
    return {
      .object = std::move(_function),
      .before = std::move(_before),
      .on_conflict = on_conflict,
    };
  }

 private:
  void Declare(Change& change) const {
    if (const auto* known = NameHolder(change, _function);
        known && known->header.oid != _function.header.oid) {
      change.Drop(known->header.oid);
    }
    auto declared = std::make_shared<FunctionDefinition>(*_definition);
    if (!declared->result.empty()) {
      declared->body.emplace<sdb::catalog::StoredExpression>(
        std::make_shared<CastExpression>(ResultTypeOf(*declared),
                                         ConstantExpression::Null()));
    }
    change.Put({_function.header, std::move(declared)});
  }

  LogicalType Bound(const LogicalType& type) {
    auto bound = BindStoredType(_binder, type, _place.session_object);
    return IsMacro(*_definition) ? bound : WithoutModifiers(bound);
  }

  void TakeParameters() {
    _definition->parameters.reserve(_parsed.parameters.size());
    for (const auto& parameter : _parsed.parameters) {
      _definition->parameters.push_back({
        .name = std::string{parameter.name},
        .type = parameter.type.transform(
          [&](const LogicalType& type) { return Bound(type); }),
        .mode = parameter.mode,
      });
    }
  }

  void TakeResult() {
    auto outputs = OutputsOf(*_definition);
    const auto& declared = _parsed.result;
    if (outputs.empty()) {
      if (declared.empty() &&
          _definition->type == FunctionDefinition::Type::Function) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
                        ERR_MSG("function result type must be specified"));
      }
      _definition->result.reserve(declared.size());
      for (const auto& column : declared) {
        _definition->result.push_back({
          .name = std::string{column.name},
          .type = Bound(column.type),
        });
      }
      return;
    }
    if (_parsed.returns_table) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("OUT and INOUT arguments aren't allowed in "
                              "TABLE functions"));
    }
    if (!declared.empty()) {
      const auto& type = declared.front().type;
      const bool record = IsRecord(type);
      if (outputs.size() > 1) {
        if (!record) {
          ThrowResultMustBe("record");
        }
      } else if (const auto& output = outputs.front().type;
                 record || Bound(type) != output) {
        const auto& view = _binder.View();
        ThrowResultMustBe(
          sdb::catalog::Printer{view, view.PlaceOf(_function)}.SqlType(output));
      }
    }
    _definition->result = std::move(outputs);
  }

  void TakeDefaults() {
    for (size_t i = 0; i != _parsed.parameters.size(); ++i) {
      if (const auto& value = _parsed.parameters[i].default_value) {
        auto& parameter = _definition->parameters[i];
        parameter.default_value =
          StoreTree(_binder,
                    {.place = StoredPlace::ParameterDefault,
                     .holder = _function,
                     .target = parameter.type.value_or(LogicalType::ANY),
                     .name = parameter.name},
                    *value, _place.session_object)
            .tree;
      }
    }
  }

  void TakeText() {
    if (const auto* text = std::get_if<std::string>(&_parsed.body)) {
      _definition->body = *text;
      _definition->integer_division =
        sdb::ConnectionContext::Get(_binder.context)
          .GetParserOptions()
          .integer_division;
    }
  }

  template<typename Tree>
  auto Stored(const sdb::catalog::CatalogView& view, const Tree& tree) {
    return StoreTree(_binder,
                     {.place = StoredPlace::FunctionBody,
                      .holder = _function,
                      .view = &view},
                     tree, _place.session_object)
      .tree;
  }

  void TakeBody(const sdb::catalog::CatalogView& view) {
    const bool checked = std::visit(
      absl::Overload{
        [&](std::string_view) {
          return Settings::Get<CheckFunctionBodiesSetting>(_binder.context);
        },
        [&](const std::shared_ptr<const ParsedExpression>& body) {
          _definition->body = Stored(view, *body);
          return true;
        },
        [&](const std::vector<std::shared_ptr<const QueryNode>>& body) {
          auto& queries =
            _definition->body.emplace<std::vector<sdb::catalog::StoredQuery>>();
          queries.reserve(body.size());
          for (const auto& query : body) {
            queries.push_back(Stored(view, *query));
          }
          return true;
        },
      },
      _parsed.body);
    if (checked) {
      CheckBody(_binder, view, _function);
    }
  }

  Binder& _binder;
  const ParsedFunction& _parsed;
  NewPlace& _place;
  std::shared_ptr<FunctionDefinition> _definition;
  Object _function;
  std::shared_ptr<const sdb::catalog::Definition> _before;
};

std::vector<NewObject> MakeFunctions(Binder& binder,
                                     const CreateFunctionInfo& info,
                                     NewPlace& place) {
  Change change{binder.context, binder.GetRunScope().get()};
  MakeTemporarySchema(change, place.in.schema);
  irs::containers::FlatHashSet<std::string> signatures;
  std::vector<FunctionMaker> makers;
  makers.reserve(info.overloads.size());
  for (const auto& parsed : info.overloads) {
    const auto& maker =
      makers.emplace_back(binder, change, info, parsed, place);
    if (!signatures
           .insert(
             sdb::catalog::FunctionName({}, maker.Definition().parameters))
           .second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
        ERR_MSG("Ambiguity in macro overloads - macro ", info.name.name,
                "() has multiple definitions with the same parameters"));
    }
  }
  const auto& view = change.After();
  std::vector<NewObject> made;
  made.reserve(makers.size());
  for (auto& maker : makers) {
    made.push_back(std::move(maker).Function(view, info.on_conflict));
  }
  return made;
}

}  // namespace

BoundStatement BindCreateFunction(Binder& binder, CreateFunctionInfo& info) {
  auto place = WhereToCreate(binder, info);
  if (place.in.server) {
    sdb::catalog::ThrowRemoteCannot(*place.in.server, "have functions");
  }
  const auto noun = info.type == FunctionDefinition::Type::Function ? "function"
                    : info.type == FunctionDefinition::Type::Procedure
                      ? "procedure"
                      : "macro";
  auto functions = MakeIn(binder, place, noun, info.name.name,
                          [&] { return MakeFunctions(binder, info, place); });
  functions.front().notice = std::move(place.notice);
  Writes(binder, functions.front().object.header.oid);
  return BindChange(binder, "CREATE_FUNCTION",
                    [functions = std::move(functions)](Change& change) {
                      for (const auto& function : functions) {
                        Create(change, function);
                      }
                    });
}

BoundStatement BindAlterFunction(Binder& binder, AlterFunctionInfo& info) {
  constexpr std::string_view kCommand = "ALTER_FUNCTION";
  auto found = FindTarget(binder, info.target, AclMode::Own);
  if (auto elsewhere = AlterElsewhere(binder, kCommand, found, info)) {
    return *std::move(elsewhere);
  }
  auto definition = std::make_shared<FunctionDefinition>(
    found.object->As<FunctionDefinition>());
  TakeAttributes(binder, info.attributes, *definition);
  return BindRedefine(binder, kCommand, *found.object, std::move(definition));
}

}  // namespace duckdb
