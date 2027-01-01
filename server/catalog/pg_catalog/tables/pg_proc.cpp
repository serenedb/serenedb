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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/reserve.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/pg_catalog/functions/ruleutils.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/builtin_functions.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/types/mapping.hpp"

using irs::pg::CatalogTypeOid;
using sdb::catalog::FunctionDefinition;
using sdb::catalog::Object;
using sdb::catalog::Oid;
using sdb::catalog::Parameter;

namespace sdb::pg {
namespace {

constexpr SystemKinds kProkinds[] = {
  {'f', kFunctions},
  {'p', kFunctions},
};

constexpr SystemIndex kProcIndexes[] = {
  {kPgProcSql["oid"], SystemLookup::Object},
  {kPgProcSql["proname"], SystemLookup::Object},
  {kPgProcSql["pronamespace"], SystemLookup::Namespace},
  {kPgProcSql["prokind"], SystemLookup::Kind, kProkinds},
};

void FindNamed(const SystemRows<BuiltinFunction>& rows,
               const SystemFilter& filter,
               std::vector<const BuiltinFunction*>& picked) {
  for (const auto& name : *filter.texts.keys) {
    const auto named = BuiltinFunctions::Get().Named(name);
    irs::containers::ReserveMore(picked, named.size());
    for (const auto i : named) {
      picked.emplace_back(&rows.Rows()[i]);
    }
  }
}

constexpr ArrayKey<BuiltinFunction> kBuiltinKeys[] = {
  {kPgProcSql["oid"], kBuiltinsByOid},
  {kPgProcSql["proname"], FindNamed},
};

constexpr SystemFact kBuiltinFacts[] = {
  {kPgProcSql["pronamespace"], irs::pg::kPgCatalogSchema,
   irs::pg::kPgCatalogSchema},
  {kPgProcSql["pronamespace"], irs::pg::kPgInformationSchema,
   irs::pg::kPgInformationSchema},
  {kPgProcSql["oid"], 0, irs::pg::kMaxSystem - 1},
};

struct Argument {
  char mode = 'i';
  Oid type = 0;
  std::string_view name;
};

char ModeOf(Parameter::Mode mode) {
  switch (mode) {
    using enum Parameter::Mode;
    case In:
      return 'i';
    case Out:
      return 'o';
    case InOut:
      return 'b';
    case Variadic:
      return 'v';
    case Table:
      return 't';
  }
}

struct Function {
  explicit Function(const Object& object)
    : object{object}, definition{object.As<FunctionDefinition>()} {}

  bool IsProcedure() const {
    return definition.type == FunctionDefinition::Type::Procedure;
  }

  bool ReturnsSet() const {
    return definition.returns_set ||
           definition.type == FunctionDefinition::Type::TableMacro;
  }

  const std::vector<Argument>& Arguments() const {
    if (arguments) {
      return *arguments;
    }
    auto& all = arguments.emplace();
    all.reserve(definition.parameters.size() + definition.result.size());
    for (const auto& parameter : definition.parameters) {
      const auto mode = ModeOf(parameter.mode);
      all.emplace_back(mode, ParameterTypeOid(parameter), parameter.name);
      only_inputs = only_inputs && mode == 'i';
    }
    if (only_inputs && ReturnsSet()) {
      for (const auto& column : definition.result) {
        if (!column.name.empty()) {
          all.emplace_back('t', CatalogTypeOid(column.type), column.name);
          only_inputs = false;
        }
      }
    }
    return all;
  }

  template<typename Project>
  auto EachArgument(Project project) const {
    const auto& all = Arguments();
    return only_inputs ? std::nullopt
                       : std::optional{all | std::views::transform(project)};
  }

  const Object& object;
  const FunctionDefinition& definition;
  mutable std::optional<std::vector<Argument>> arguments;
  mutable bool only_inputs = true;
};

auto Visible(duckdb::idx_t oid) {
  return [oid](const Session& session) {
    return FunctionIsVisible(session, oid).value_or(false);
  };
}

class PgProc final : public SystemTableScan<kPgProcSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr std::tuple kSources{
    ArraySource<BuiltinFunction>{&LoadBuiltins, kBuiltinKeys, kBuiltinFacts},
    CatalogSource{
      .scope = SystemScope::Schemas,
      .kinds = kFunctions,
      .indexes = kProcIndexes,
      .of_all_sessions = true,
    }};

  static constexpr SystemVisibility kVisibility{kSql["oid"],
                                                "pg_function_is_visible"};

  static constexpr auto kBuiltin = Shape<kSql, const BuiltinFunction>(
    Col<"oid">(&BuiltinFunction::oid), Col<"proname">(&BuiltinFunction::name),
    Col<"pronamespace">(&BuiltinFunction::nsp),
    Col<"proowner">(kAlways<catalog::kBootstrapRole>),
    Col<"prolang">(&BuiltinFunction::lang), Col<"procost">(kAlways<1.0F>),
    Col<"prorows">(
      [](const auto& function) { return function.retset ? 1000.0F : 0.0F; }),
    Col<"provariadic">(&BuiltinFunction::variadic),
    Col<"prokind">(&BuiltinFunction::kind),
    Col<"proisstrict">(&BuiltinFunction::strict),
    Col<"proretset">(&BuiltinFunction::retset),
    Col<"provolatile">(&BuiltinFunction::volatility),
    Col<"proparallel">(kAlways<'s'>), Col<"pronargs">([](const auto& function) {
      return function.argtypes.size();
    }),
    Col<"prorettype">(&BuiltinFunction::rettype),
    Col<"proargtypes">(&BuiltinFunction::argtypes),
    Col<"proallargtypes">([](const auto& function) {
      return function.variadic ? std::optional{std::span{function.argtypes}}
                               : std::nullopt;
    }),
    Col<"proargmodes">([](const auto& function) {
      const auto last = function.argtypes.size();
      const auto mode = [last](size_t i) { return i == last ? 'v' : 'i'; };
      return function.variadic
               ? std::optional{std::views::iota(size_t{1}, last + 1) |
                               std::views::transform(mode)}
               : std::nullopt;
    }),
    Col<"prosrc">([](const auto& function) {
      return function.src.empty() ? function.name : function.src;
    }),
    Col<"proacl">(
      [](const auto& function) -> SystemAcl { return GrantsOf(function); }));

  static constexpr auto kFunction = Shape<kSql, const Function>(
    Col<"oid">([](const auto& row) { return row.object.header.oid; }),
    Col<"proname">([](const auto& row) { return kName(row.object); }),
    Col<"pronamespace">(
      [](const auto& row) { return row.object.header.parent; }),
    Col<"proowner">([](const auto& row, SystemScan& scan) {
      return scan.OwnerOf(row.object);
    }),
    Col<"prolang">(kAlways<kPgSqlLanguage>), Col<"procost">(kAlways<100.0F>),
    Col<"prorows">(
      [](const auto& row) { return row.ReturnsSet() ? 1000.0F : 0.0F; }),
    Col<"provariadic">([](const auto& row) -> Oid {
      const auto& parameters = row.definition.parameters;
      if (parameters.empty() ||
          parameters.back().mode != Parameter::Mode::Variadic) {
        return 0;
      }
      const auto& type = parameters.back().type;
      return type && type->id() == duckdb::LogicalTypeId::LIST
               ? CatalogTypeOid(duckdb::ListType::GetChildType(*type))
               : 0;
    }),
    Col<"prokind">(
      [](const auto& row) { return row.IsProcedure() ? 'p' : 'f'; }),
    Col<"prosecdef">(
      [](const auto& row) { return row.definition.security_definer; }),
    Col<"proisstrict">([](const auto& row) { return row.definition.strict; }),
    Col<"proretset">([](const auto& row) { return row.ReturnsSet(); }),
    Col<"provolatile">([](const auto& row) {
      switch (row.definition.volatility) {
        using enum FunctionDefinition::Volatility;
        case Immutable:
          return 'i';
        case Stable:
          return 's';
        case Volatile:
          break;
      }
      return 'v';
    }),
    Col<"proparallel">(kAlways<'u'>), Col<"pronargs">([](const auto& row) {
      return absl::c_count_if(row.definition.parameters,
                              std::mem_fn(&Parameter::IsInput));
    }),
    Col<"pronargdefaults">([](const auto& row) {
      return absl::c_count_if(
        row.definition.parameters,
        [](const Parameter& parameter) { return parameter.default_value; });
    }),
    Col<"prorettype">([](const auto& row) -> Oid {
      const auto& result = row.definition.result;
      if (row.IsProcedure()) {
        return irs::pg::kVoid;
      }
      if (result.empty()) {
        return irs::pg::kInvalidOid;
      }
      return result.size() == 1 ? CatalogTypeOid(result.front().type)
                                : static_cast<Oid>(irs::pg::kRecord);
    }),
    Col<"proargtypes">([](const auto& row) {
      std::vector<Oid> types;
      for (const auto& argument : row.Arguments()) {
        if (argument.mode != 'o' && argument.mode != 't') {
          types.push_back(argument.type);
        }
      }
      return types;
    }),
    Col<"proallargtypes">(
      [](const auto& row) { return row.EachArgument(&Argument::type); }),
    Col<"proargmodes">(
      [](const auto& row) { return row.EachArgument(&Argument::mode); }),
    Col<"proargnames">([](const auto& row) {
      const auto& arguments = row.Arguments();
      return absl::c_all_of(
               arguments,
               [](const Argument& argument) { return argument.name.empty(); })
               ? std::nullopt
               : std::optional{arguments |
                               std::views::transform(&Argument::name)};
    }),
    Col<"prosrc">([](const auto& row) {
      const auto* text = std::get_if<std::string>(&row.definition.body);
      return text ? std::string_view{*text} : std::string_view{};
    }),
    Col<"prosqlbody">(
      [](const auto& row, SystemScan& scan) -> std::optional<std::string> {
        if (!HasSqlBody(row.definition)) {
          return std::nullopt;
        }
        return SqlBodyText(scan.PrinterForReader(), row.definition);
      }),
    Col<"proconfig">(
      [](const auto& row) -> std::optional<std::vector<std::string>> {
        const auto& path = row.definition.search_path;
        if (!path) {
          return std::nullopt;
        }
        return std::vector{absl::StrCat("search_path=", *path)};
      }),
    Col<"proacl">([](const auto& row, SystemScan& scan) {
      return scan.AclOf(row.object);
    }));

  void Row(const BuiltinFunction& function) {
    Emit<kBuiltin>(function, Visible(function.oid));
  }

  void Row(const Object& object, const FunctionDefinition&) {
    Emit<kFunction>(Function{object}, Visible(object.header.oid));
  }
};

}  // namespace

constinit const SystemTable gPgProc = SystemTableOf<PgProc>();

}  // namespace sdb::pg
