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

#include "server/catalog/entry/macro.hpp"
#include "server/function/macro_function.hpp"
#include "server/catalog/types/mapping.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include <ranges>

#include "server/catalog/system/builtin_functions.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/parser/sql_utils.hpp"

using irs::pg::CatalogTypeOid;

namespace sdb::pg {
namespace {

constexpr SystemKindTypes kProkinds[] = {
  {'f', kFunctionTypes},
  {'p', kFunctionTypes},
};

constexpr SystemIndex kProcIndexes[] = {
  {kPgProcSql["oid"], SystemLookup::Object},
  {kPgProcSql["proname"], SystemLookup::Object},
  {kPgProcSql["pronamespace"], SystemLookup::Namespace},
  {kPgProcSql["prokind"], SystemLookup::Kind, kProkinds},
};

void FindNamed(const Builtins& rows, const SystemFilter& filter,
               std::vector<const BuiltinFunction*>& picked) {
  for (const auto& name : *filter.texts.keys) {
    const auto named = rows.Owner().Named(name);
    irs::containers::ReserveMore(picked, named.size());
    for (const auto i : named) {
      picked.emplace_back(&rows.Rows()[i]);
    }
  }
}

constexpr ArrayKey<BuiltinFunction, BuiltinFunctions> kBuiltinKeys[] = {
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

bool ReturnsSet(const duckdb::MacroFunction& macro) {
  return !macro.is_procedure && macro.type == duckdb::MacroType::TABLE_MACRO;
}

bool ReturnsTable(const duckdb::MacroFunction& macro) {
  return ReturnsSet(macro) && !macro.return_names.empty();
}

bool HasOutputArguments(const duckdb::MacroFunction& macro) {
  return ReturnsTable(macro) || !macro.parameter_modes.empty();
}

struct Argument {
  char mode;
  size_t input;
  size_t output;
};

Argument ArgumentAt(const duckdb::MacroFunction& macro, size_t i) {
  const auto inputs = macro.parameters.size();
  if (macro.parameter_modes.empty()) {
    return i < inputs ? Argument{'i', i, 0} : Argument{'t', 0, i - inputs};
  }
  Argument argument{macro.parameter_modes[i], 0, 0};
  for (size_t k = 0; k < i; ++k) {
    argument.input += macro.parameter_modes[k] != 'o';
    argument.output += macro.parameter_modes[k] != 'i';
  }
  return argument;
}

size_t ArgumentCount(const duckdb::MacroFunction& macro) {
  if (!macro.parameter_modes.empty()) {
    return macro.parameter_modes.size();
  }
  return macro.parameters.size() +
         (ReturnsTable(macro) ? macro.return_names.size() : 0);
}

auto Arguments(const duckdb::MacroFunction& macro) {
  return std::views::iota(size_t{0}, ArgumentCount(macro)) |
         std::views::transform(
           [&macro](size_t i) { return ArgumentAt(macro, i); });
}

auto AllArgTypes(const duckdb::MacroFunction& macro) {
  return Arguments(macro) |
         std::views::transform([&macro](Argument argument) -> duckdb::idx_t {
           return CatalogTypeOid(argument.mode == 'o' || argument.mode == 't'
                                   ? macro.return_types[argument.output]
                                   : macro.types[argument.input]);
         });
}

auto ArgModes(const duckdb::MacroFunction& macro) {
  return Arguments(macro) |
         std::views::transform([](Argument argument) { return argument.mode; });
}

auto ArgNames(const duckdb::MacroFunction& macro) {
  return Arguments(macro) |
         std::views::transform([&macro](Argument argument) -> std::string_view {
           return argument.mode == 'o' || argument.mode == 't'
                    ? std::string_view{macro.return_names[argument.output]}
                    : MacroParameterName(macro, argument.input);
         });
}

struct Macro {
  const duckdb::MacroCatalogEntry& entry;
  const duckdb::MacroFunction& macro;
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
    ArraySource<BuiltinFunction, BuiltinFunctions>{&LoadBuiltins, kBuiltinKeys,
                                                   kBuiltinFacts},
    CatalogSource{kFunctionTypes, SystemSchemas::Skip, kProcIndexes}};

  static constexpr SystemVisibility kVisibility{kSql["oid"],
                                                "pg_function_is_visible"};

  static constexpr auto kBuiltin = Shape<kSql, const BuiltinFunction>(
    Col<"oid">(&BuiltinFunction::oid), Col<"proname">(&BuiltinFunction::name),
    Col<"pronamespace">(&BuiltinFunction::nsp),
    Col<"proowner">([](const auto&) { return kRootUser; }),
    Col<"prolang">(&BuiltinFunction::lang),
    Col<"procost">([](const auto&) { return 1.0F; }),
    Col<"prorows">(
      [](const auto& function) { return function.retset ? 1000.0F : 0.0F; }),
    Col<"prokind">(&BuiltinFunction::kind),
    Col<"proisstrict">(&BuiltinFunction::strict),
    Col<"proretset">(&BuiltinFunction::retset),
    Col<"provolatile">(&BuiltinFunction::volatility),
    Col<"proparallel">([](const auto&) { return 's'; }),
    Col<"pronargs">(
      [](const auto& function) { return function.argtypes.size(); }),
    Col<"prorettype">(&BuiltinFunction::rettype),
    Col<"proargtypes">(&BuiltinFunction::argtypes),
    Col<"prosrc">([](const auto& function) -> std::string_view {
      return function.src.empty() ? function.name : function.src;
    }),
    Col<"proacl">([](const auto& function) {
      return AclOf(BuiltinFunctionPermissions(function));
    }));

  static constexpr auto kMacro = Shape<kSql, const Macro>(
    Col<"oid">(
      [](const auto& row) { return row.entry.OverloadOid(row.macro); }),
    Col<"proname">(
      [](const auto& row) -> const auto& { return row.entry.name; }),
    Col<"pronamespace">(
      [](const auto& row) { return row.entry.ParentSchemaOid(); }),
    Col<"proowner">([](const auto& row) {
      return row.entry.OverloadPermissions(row.macro).owner;
    }),
    Col<"prolang">([](const auto&) { return kPgSqlLanguage; }),
    Col<"procost">([](const auto&) { return 100.0F; }),
    Col<"prorows">(
      [](const auto& row) { return ReturnsSet(row.macro) ? 1000.0F : 0.0F; }),
    Col<"prokind">(
      [](const auto& row) { return row.macro.is_procedure ? 'p' : 'f'; }),
    Col<"prosecdef">(
      [](const auto& row) { return row.macro.security_definer; }),
    Col<"proisstrict">([](const auto& row) { return row.macro.strict; }),
    Col<"proretset">([](const auto& row) { return ReturnsSet(row.macro); }),
    Col<"provolatile">([](const auto& row) {
      switch (row.macro.stability) {
        case duckdb::FunctionStability::CONSISTENT:
          return 'i';
        case duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY:
          return 's';
        case duckdb::FunctionStability::VOLATILE:
          break;
      }
      return 'v';
    }),
    Col<"proparallel">([](const auto&) { return 'u'; }),
    Col<"pronargs">([](const auto& row) { return row.macro.types.size(); }),
    Col<"prorettype">([](const auto& row) -> duckdb::idx_t {
      if (row.macro.is_procedure) {
        return irs::pg::kVoid;
      }
      if (row.macro.return_types.empty()) {
        return irs::pg::kInvalidOid;
      }
      return row.macro.return_types.size() == 1
               ? CatalogTypeOid(row.macro.return_types[0])
               : irs::pg::kRecord;
    }),
    Col<"proargtypes">([](const auto& row) {
      return row.macro.types | std::views::transform(CatalogTypeOid);
    }),
    Col<"proallargtypes">([](const auto& row) {
      return HasOutputArguments(row.macro)
               ? std::optional{AllArgTypes(row.macro)}
               : std::nullopt;
    }),
    Col<"proargmodes">([](const auto& row) {
      return HasOutputArguments(row.macro) ? std::optional{ArgModes(row.macro)}
                                           : std::nullopt;
    }),
    Col<"proargnames">([](const auto& row) {
      auto names = ArgNames(row.macro);
      return absl::c_all_of(names,
                            [](std::string_view name) { return name.empty(); })
               ? std::nullopt
               : std::optional{names};
    }),
    Col<"prosrc">([](const auto& row) { return MacroBody(row.macro); }),
    Col<"proconfig">([](const auto& row) {
      return row.macro.config.empty() ? std::nullopt
                                      : std::optional{row.macro.config};
    }),
    Col<"proacl">([](const auto& row) {
      return AclOf(row.entry.OverloadPermissions(row.macro));
    }));

  void Row(const BuiltinFunction& function) {
    Emit<kBuiltin>(function, Visible(function.oid));
  }

  void Row(const duckdb::MacroCatalogEntry& entry) {
    for (const auto& macro : entry.macros) {
      if (ShowsOverload(entry, *macro)) {
        Emit<kMacro>({entry, *macro}, Visible(entry.OverloadOid(*macro)));
      }
    }
  }
};

}  // namespace

SystemTable gPgProc = SystemTableOf<PgProc>();

}  // namespace sdb::pg
