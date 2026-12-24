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

#include "pg/catalog/engine/registry.h"

#include <absl/algorithm/container.h>

#include <array>
#include <iresearch/optimizer/expression_rewriter.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/engine/scan_function.h"
#include "pg/catalog/engine/system_table.h"
#include "pg/catalog/functions/functions.h"
#include "pg/catalog/tables/tables.h"
#include "pg/catalog/views/system_views.h"
#include "pg/types/register.h"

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

constexpr SystemMacro kTableStubs[] = {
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
  const auto& sql = table.Sql();
  auto definition = std::make_shared<catalog::SystemTableDefinition>();
  definition->scan = MakeTableScan(table);
  definition->superuser_only = table.SuperuserOnly();
  const auto& types =
    definition->scan.function_info->Cast<SystemTableInfo>().types;
  catalog::Header header{
    .oid = static_cast<Oid>(sql.oid),
    .parent = SchemaNamed(sql.schema),
    .kind = Kind::SystemTable,
    .name = std::string{sql.name},
  };
  definition->columns.reserve(sql.columns.size());
  for (uint32_t i = 0; i < sql.columns.size(); ++i) {
    definition->columns.push_back({
      .oid = i + 1,
      .storage = i,
      .name = std::string{sql.columns[i].name},
      .type = types[i],
    });
    if ((sql.public_columns >> i) & 1) {
      header.parts.push_back({
        .oid = i + 1,
        .grants = {Grant{catalog::kPublic, catalog::kBootstrapRole,
                         catalog::AclMode::Select}},
      });
    }
  }
  catalog::Builtins::Get().Add(std::move(header), std::move(definition));
}

void AddView(duckdb::BuiltinFunctions& loader, const SystemView& view) {
  const auto* written =
    absl::c_find_if(kSystemViewSql, [&](const SystemViewSql& sql) {
      return sql.schema == view.schema && sql.name == view.name;
    });
  auto definition = std::make_shared<catalog::ViewDefinition>();
  definition->query = duckdb::Parser::GetBuiltinParser().ParseSelectNode(
    written == std::end(kSystemViewSql) ? view.sql : written->sql);
  definition->rule = static_cast<Oid>(view.rule);
  definition->row_type = static_cast<Oid>(view.row_type);
  definition->array_type = static_cast<Oid>(view.row_array_type);
  definition->has_star = true;
  definition->security_invoker = true;
  catalog::Header header{
    .oid = static_cast<Oid>(view.oid),
    .parent = SchemaNamed(view.schema),
    .kind = Kind::View,
    .name = std::string{view.name},
  };
  if (view.superuser_only) {
    header.grants_given = true;
    header.grants.emplace_back(catalog::kBootstrapRole, catalog::kBootstrapRole,
                               catalog::RightsOf(Kind::View).privileges);
  }
  loader.AddView(std::move(header), std::move(definition));
}

void AddMacro(duckdb::BuiltinFunctions& loader, const SystemMacro& macro) {
  loader.InSchema(SchemaNamed(macro.schema))
    .AddMacro(macro.name, macro.macro_definition);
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
      AddMacro(loader, stub);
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
      auto result = SystemColumnType(stub.result);
      const bool zero = result.IsNumeric();
      duckdb::ScalarFunction function{std::move(arguments), std::move(result),
                                      nullptr};
      function.SetStability(stub.stability);
      function.SetBindExpressionCallback(zero ? BindZero : BindNull);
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
    AddView(loader, view);
  }
  for (const auto* view : kSdbViews) {
    AddView(loader, *view);
  }
  RegisterFunctions(loader);
  for (const auto macros : {kPgCatalogMacros, kInformationSchemaMacros}) {
    for (const auto& macro : macros) {
      AddMacro(loader, macro);
    }
  }
  AddStubs(loader);
}

}  // namespace sdb::pg
