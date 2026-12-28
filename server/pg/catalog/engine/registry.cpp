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

#include "pg/catalog/engine/registry.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <iresearch/optimizer/expression_rewriter.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <ranges>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "catalog/builtin.hpp"
#include "catalog/builtin_text.hpp"
#include "catalog/definition.hpp"
#include "pg/catalog/builtin/builtin.hpp"
#include "pg/catalog/engine/scan_function.hpp"
#include "pg/catalog/engine/system_table.hpp"
#include "pg/catalog/functions/functions.hpp"
#include "pg/catalog/tables/tables.hpp"
#include "pg/catalog/views/system_views.hpp"
#include "pg/types/register.hpp"

using sdb::catalog::Grant;
using sdb::catalog::Kind;
using sdb::catalog::Oid;

namespace sdb::pg {

#include "pg/catalog/generated/registry.gen.inc"

namespace {

class SystemEmptyScan final : public SystemScan {
 public:
  using SystemScan::SystemScan;

  static constexpr std::tuple<> kSources{};
};

struct ScalarStub {
  std::string_view name;
  std::array<int32_t, 4> arguments;
  int32_t result;
  duckdb::FunctionStability stability;
};

constexpr ScalarStub kScalarStubs[] = {
#include "pg/catalog/generated/scalar_stubs.gen.inc"
};

constexpr duckdb::BuiltinMacro kTableStubs[] = {
#include "pg/catalog/generated/function_stubs.gen.inc"
};

static_assert(absl::c_is_sorted(kScalarStubs,
                                [](const auto& lhs, const auto& rhs) consteval {
                                  return lhs.name < rhs.name;
                                }));

Oid SchemaNamed(std::string_view name) {
  const auto* schema = FindSystemObject(irs::pg::kSystemNamespaces, name);
  SDB_ASSERT(schema);
  return static_cast<Oid>(schema->oid);
}

void AddTable(const SystemTable& table) {
  auto& builtins = catalog::Builtins::Get();
  const auto& sql = table.Sql();
  auto definition = std::make_shared<catalog::SystemTableDefinition>();
  definition->scan = MakeTableScan(table);
  definition->superuser_only = table.SuperuserOnly();
  const auto& types =
    irs::utils::downCast<SystemTableInfo>(*definition->scan.function_info)
      .types;
  catalog::Header header{
    .oid = static_cast<Oid>(sql.oid),
    .parent = SchemaNamed(sql.schema),
    .kind = Kind::SystemTable,
    .name = std::string{sql.name},
  };
  definition->columns.reserve(sql.columns.size());
  for (uint32_t i = 0; i < sql.columns.size(); ++i) {
    const auto oid = builtins.NewOid();
    definition->columns.push_back({
      .oid = oid,
      .storage = i,
      .name = std::string{sql.columns[i].name},
      .type = types[i],
    });
    if ((sql.public_columns >> i) & 1) {
      header.parts.push_back({
        .oid = oid,
        .grants = {Grant{catalog::kPublic, catalog::kBootstrapRole,
                         catalog::AclMode::Select}},
      });
    }
  }
  builtins.Add(std::move(header), std::move(definition));
}

void AddView(const SystemView& view) {
  const auto* written =
    absl::c_find_if(kSystemViewSql, [&](const SystemViewSql& sql) {
      return sql.schema == view.schema && sql.name == view.name;
    });
  auto definition = std::make_shared<catalog::ViewDefinition>();
  definition->query = catalog::ViewQuery{
    written == std::end(kSystemViewSql) ? view.sql : written->sql};
  definition->rule = static_cast<Oid>(view.rule);
  definition->row_type = static_cast<Oid>(view.row_type);
  definition->array_type = static_cast<Oid>(view.row_array_type);
  catalog::Builtins::Get().AddView(
    {
      .oid = static_cast<Oid>(view.oid),
      .parent = SchemaNamed(view.schema),
      .kind = Kind::View,
      .name = std::string{view.name},
    },
    std::move(definition), view.superuser_only);
}

void AddMacros(duckdb::BuiltinFunctions loader,
               std::span<const duckdb::BuiltinMacro> macros) {
  for (const auto& macro : macros) {
    loader.AddMacro(macro);
  }
}

std::unique_ptr<duckdb::Expression> BindZero(
  duckdb::FunctionBindExpressionInput& input) {
  auto zero = duckdb::Value::INTEGER(0).DefaultCastAs(
    input.bound_function.GetReturnType());
  if (input.children.empty()) {
    return std::make_unique<duckdb::BoundConstantExpression>(std::move(zero));
  }
  return duckdb::ExpressionRewriter::ConstantOrNull(
    input.context, std::move(input.children), std::move(zero));
}

void AddStubs(duckdb::BuiltinFunctions& loader) {
  for (const auto& stub : kTableStubs) {
    if (!loader.HasFunction(stub.name)) {
      loader.AddMacro(stub);
    }
  }
  for (const auto stubs :
       kScalarStubs |
         std::views::chunk_by([](const auto& lhs, const auto& rhs) {
           return lhs.name == rhs.name;
         })) {
    if (loader.HasFunction(stubs.front().name)) {
      continue;
    }
    duckdb::ScalarFunctionSet set{std::string{stubs.front().name}};
    for (const auto& stub : stubs) {
      std::vector<duckdb::LogicalType> arguments;
      for (const auto argument : stub.arguments) {
        if (argument == 0) {
          break;
        }
        arguments.emplace_back(SystemColumnType(argument));
      }
      auto function =
        NullScalar(std::move(arguments), SystemColumnType(stub.result));
      function.SetStability(stub.stability);
      if (function.GetReturnType().IsNumeric()) {
        function.SetBindExpressionCallback(BindZero);
      }
      set.AddFunction(std::move(function));
    }
    loader.AddFunction(std::move(set));
  }
}

void AddObjects() {
  auto& builtins = catalog::Builtins::Get();
  const auto nothing = std::make_shared<const catalog::Definition>();
  for (const auto& language : kSystemLanguages) {
    builtins.Add(0, Kind::Language, std::string{language.name}, nothing,
                 static_cast<Oid>(language.oid));
  }
  for (const auto& method : kSystemAccessMethods) {
    builtins.Add(0, Kind::AccessMethod, std::string{method.name}, nothing,
                 static_cast<Oid>(method.oid));
  }
}

}  // namespace

void RegisterSystemCatalog(duckdb::BuiltinFunctions& loader) {
  RegisterTypes(loader);
  loader.AddType("pg_statistic", SystemColumnType(kPgStatisticSql.row_type),
                 static_cast<Oid>(kPgStatisticSql.row_type));
  AddObjects();
  loader.AddFunction(MakeTableScan(*kSystemTables[0]));
  for (const auto* table : kSystemTables) {
    AddTable(*table);
  }
  for (const auto* sql : kGeneratedTables) {
    if (absl::c_none_of(kSystemTables, [&](const SystemTable* table) {
          return table->Sql().oid == sql->oid;
        })) {
      AddTable(SystemTable{std::type_identity<SystemEmptyScan>{}, *sql});
    }
  }
  for (const auto* table : kSystemTableFunctions) {
    loader.InSchema(SchemaNamed(table->Sql().schema))
      .AddFunction(MakeTableFunction(*table));
  }
  for (const auto& view : kExternalViews) {
    AddView(view);
  }
  for (const auto* view : kSdbViews) {
    AddView(*view);
  }
  RegisterFunctions(loader);
  AddMacros(loader, kPgCatalogMacros);
  AddMacros(loader.InSchema(static_cast<Oid>(irs::pg::kPgInformationSchema)),
            kInformationSchemaMacros);
  AddStubs(loader);
}

}  // namespace sdb::pg
