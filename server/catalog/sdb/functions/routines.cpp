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
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <span>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/catalog/system/listing.hpp"
#include "server/function/type_constructor.hpp"
#include "server/planner/routine.hpp"

namespace duckdb {
namespace {

namespace catalog = sdb::catalog;

using catalog::FunctionDefinition;
using catalog::Kind;
using catalog::NameSet;

struct ListedType : ListedObject {
  const FunctionSignature* constructor = nullptr;
  LogicalType type;
  bool first = true;
};

std::optional<std::string_view> CategoryOf(LogicalTypeId type) {
  switch (type) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
      return "NUMERIC";
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return "DATETIME";
    case LogicalTypeId::CHAR:
    case LogicalTypeId::VARCHAR:
      return "STRING";
    case LogicalTypeId::BOOLEAN:
      return "BOOLEAN";
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::MAP:
    case LogicalTypeId::UNION:
      return "COMPOSITE";
    case LogicalTypeId::VARIANT:
      return "VARIANT";
    default:
      return std::nullopt;
  }
}

std::optional<std::span<const string_t>> LabelsOf(const ListedType& row) {
  const auto& type = row.type;
  if (type.id() != LogicalTypeId::ENUM || !type.HasParameters()) {
    return std::nullopt;
  }
  return std::span{
    FlatVector::GetData<string_t>(EnumType::GetValuesInsertOrder(type)),
    EnumType::GetSize(type)};
}

const FunctionSignature& ConstructorOf(const ListedType& row) {
  static const FunctionSignature kNone;
  return row.constructor ? *row.constructor : kNone;
}

constexpr std::tuple kTypeColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"type_oid",
      [](const auto& row) {
        return row.first ? listed::kOid(row) : std::nullopt;
      }},
  Col{"type_name", listed::kName},
  Col{"type_size",
      [](const auto& row) {
        const auto type = row.type.InternalType();
        return type == PhysicalType::INVALID
                 ? std::nullopt
                 : std::optional{GetTypeIdSize(type)};
      }},
  Col{"logical_type",
      [](const auto& row) { return magic_enum::enum_name(row.type.id()); }},
  Col{"type_category",
      [](const auto& row) { return CategoryOf(row.type.id()); }},
  Col{"comment", listed::kComment},
  Col{"internal", listed::kInternal},
  Col{"temporary", listed::kTemporary},
  Col{"labels", LabelsOf},
  Col{"parameters",
      [](const auto& row) {
        return ListedParameters(ConstructorOf(row),
                                &FunctionParameter::GetName);
      }},
  Col{"parameter_types",
      [](const auto& row) {
        return ListedParameters(ConstructorOf(row), [](const auto& parameter) {
          return parameter.GetType().ToString();
        });
      }},
  Col{"varargs",
      [](const auto& row) { return ListedVariadicType(ConstructorOf(row)); }},
};

CatalogRows<ListedType> ListTypes(ClientContext& context,
                                  TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  std::vector<ListedType> rows;
  for (auto& type : ListObjects(context, listed, NameSet::Types, {Kind::Type},
                                {catalog::RemoteKind::Type})) {
    if (type.remote) {
      const auto& columns = type.remote->columns;
      rows.push_back({type, nullptr,
                      columns.empty() ? LogicalType{} : columns.front().type});
      continue;
    }
    if (!catalog::IsBuiltin(type.object->header.oid)) {
      rows.push_back({type, nullptr, TypeOf(*type.object)});
      continue;
    }
    const auto& definition = static_cast<const catalog::BuiltinTypeDefinition&>(
      *type.object->definition);
    bool first = true;
    for (const auto& constructor : definition.constructors.functions) {
      rows.push_back(
        {type, &constructor->GetSignature(), definition.type, first});
      first = false;
    }
  }
  return {std::move(listed), std::move(rows)};
}

const catalog::CoordinateSystemDefinition& SystemOf(const ListedObject& row) {
  return row.object->As<catalog::CoordinateSystemDefinition>();
}

constexpr std::tuple kCoordinateSystemColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"schema_oid", listed::kSchemaOid},
  Col{"crs_oid", listed::kOid},
  Col{"crs_name", listed::kName},
  Col{"auth_name",
      [](const auto& row) -> const auto& { return SystemOf(row).authority; }},
  Col{"auth_code",
      [](const auto& row) -> const auto& { return SystemOf(row).code; }},
  Col{"projjson",
      [](const auto& row) -> const auto& { return SystemOf(row).projjson; }},
  Col{"wkt2_2019",
      [](const auto& row) -> const auto& { return SystemOf(row).wkt2_2019; }},
};

CatalogRows<ListedObject> ListCoordinateSystems(ClientContext& context,
                                                TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  auto rows = ListObjects(context, listed, NameSet::CoordinateSystems,
                          {Kind::CoordinateSystem});
  return {std::move(listed), std::move(rows)};
}

struct ListedFunction : ListedObject {
  const SimpleFunction* function = nullptr;
  std::span<const catalog::FunctionDescription> descriptions;
  std::optional<FunctionStability> stability;
  const catalog::FunctionDescription* description = nullptr;
};

const FunctionDefinition* SqlFunctionOf(const ListedFunction& row) {
  const auto* graph = row.object->If<catalog::GraphFunctionDefinition>();
  return (graph ? *graph->signature : *row.object).If<FunctionDefinition>();
}

bool ReturnsTable(const ListedFunction& row) {
  return !SqlFunctionOf(row) && !row.stability;
}

std::vector<LogicalType> DescribedTypesOf(const ListedFunction& row) {
  if (const auto* function = SqlFunctionOf(row)) {
    return InputTypesOf(*function);
  }
  const auto& signature = row.function->GetSignature();
  std::vector<LogicalType> types;
  if (ReturnsTable(row)) {
    for (idx_t i = 0; i < signature.GetPositionalParameterCount(); ++i) {
      types.push_back(signature.GetParameter(i).GetType());
    }
    return types;
  }
  for (const auto& type :
       ListedParameters(signature, &FunctionParameter::GetType)) {
    types.push_back(type);
  }
  return types;
}

optional_idx DistanceOf(const catalog::FunctionDescription& description,
                        const std::vector<LogicalType>& types) {
  const auto& described = description.parameter_types;
  if (described.size() != types.size()) {
    return {};
  }
  idx_t distance = 0;
  for (idx_t i = 0; i < types.size(); ++i) {
    if (described[i].id() == LogicalTypeId::ANY) {
      ++distance;
    } else if (described[i] != types[i]) {
      return {};
    }
  }
  return distance;
}

const catalog::FunctionDescription& ChooseDescription(
  const ListedFunction& row) {
  static const catalog::FunctionDescription kNone;
  if (row.descriptions.empty()) {
    return kNone;
  }
  const auto types = DescribedTypesOf(row);
  if (row.descriptions.size() == 1) {
    const auto& described = row.descriptions.front().parameter_types;
    for (idx_t i = 0; i < std::min(described.size(), types.size()); ++i) {
      if (described[i].id() != LogicalTypeId::ANY && described[i] != types[i]) {
        return kNone;
      }
    }
    return row.descriptions.front();
  }
  const auto* best = &kNone;
  optional_idx best_distance;
  for (const auto& description : row.descriptions) {
    const auto distance = DistanceOf(description, types);
    if (distance.IsValid() &&
        (!best_distance.IsValid() ||
         distance.GetIndex() < best_distance.GetIndex())) {
      best_distance = distance;
      best = &description;
    }
  }
  return *best;
}

const catalog::FunctionDescription& DescriptionOf(ListedFunction& row) {
  if (!row.description) {
    row.description = &ChooseDescription(row);
  }
  return *row.description;
}

std::span<const TypedKwarg> OptionsOf(const ListedFunction& row) {
  const auto options =
    ReturnsTable(row) ? row.function->GetSignature().GetTypedKwargs() : nullptr;
  return options ? options->GetOptions() : std::span<const TypedKwarg>{};
}

std::vector<std::string_view> ParameterNamesOf(const ListedFunction& row) {
  std::vector<std::string_view> names;
  if (const auto* function = SqlFunctionOf(row)) {
    for (const auto& parameter : InputsOf(*function)) {
      names.push_back(parameter.name);
    }
    return names;
  }
  for (const auto& name : ListedParameters(row.function->GetSignature(),
                                           &FunctionParameter::GetName)) {
    names.push_back(name);
  }
  for (const auto& option : OptionsOf(row)) {
    names.push_back(option.name);
  }
  return names;
}

std::vector<std::optional<std::string>> ParameterTypesOf(
  const ListedFunction& row) {
  std::vector<std::optional<std::string>> types;
  if (const auto* function = SqlFunctionOf(row)) {
    for (const auto& parameter : InputsOf(*function)) {
      types.push_back(parameter.type ? std::optional{parameter.type->ToString()}
                                     : std::nullopt);
    }
    return types;
  }
  for (const auto& type : ListedParameters(row.function->GetSignature(),
                                           &FunctionParameter::GetType)) {
    types.push_back(type.ToString());
  }
  for (const auto& option : OptionsOf(row)) {
    types.push_back(option.type.ToString());
  }
  return types;
}

std::optional<std::string> VariadicTypeOf(const ListedFunction& row) {
  if (SqlFunctionOf(row) || row.object->header.kind == Kind::WindowFunction) {
    return std::nullopt;
  }
  const auto& signature = row.function->GetSignature();
  if (!ReturnsTable(row)) {
    return ListedVariadicType(signature);
  }
  const auto args = signature.GetArgs();
  return args ? std::optional{args->GetType().ToString()} : std::nullopt;
}

std::optional<std::string> BodyOf(const ListedFunction& row) {
  const auto* function = row.object->If<FunctionDefinition>();
  if (!function) {
    return std::nullopt;
  }
  const auto printer = PrinterOf(*row.schema, *row.object);
  return std::visit(absl::Overload{
                      [](const std::string& text) { return text; },
                      [&](const catalog::StoredExpression& expression) {
                        return printer.Expression(*expression);
                      },
                      [&](const std::vector<catalog::StoredQuery>& queries) {
                        return absl::StrJoin(
                          queries, "; ",
                          [&](std::string* out, const auto& query) {
                            absl::StrAppend(out, printer.Query(*query));
                          });
                      },
                    },
                    function->body);
}

std::string_view TypeOfFunction(const ListedFunction& row) {
  switch (row.object->header.kind) {
    case Kind::ScalarFunction:
      return "scalar";
    case Kind::Aggregate:
      return "aggregate";
    case Kind::WindowFunction:
      return "window";
    case Kind::TableFunction:
      return "table";
    case Kind::PragmaFunction:
      return "pragma";
    case Kind::GraphFunction:
      return "graph";
    default:
      break;
  }
  switch (SqlFunctionOf(row)->type) {
    case FunctionDefinition::Type::Function:
      return "function";
    case FunctionDefinition::Type::Procedure:
      return "procedure";
    case FunctionDefinition::Type::ScalarMacro:
      return "macro";
    case FunctionDefinition::Type::TableMacro:
      return "table_macro";
  }
}

constexpr std::tuple kFunctionColumns{
  Col{"database_name", listed::kDatabaseName},
  Col{"database_oid", listed::kDatabaseOid},
  Col{"schema_name", listed::kSchemaName},
  Col{"function_name", listed::kName},
  Col{"alias_of",
      [](const auto& row) {
        return row.function && !row.function->alias_of.empty()
                 ? std::optional{row.function->alias_of}
                 : std::nullopt;
      }},
  Col{"function_type", TypeOfFunction},
  Col{"description",
      [](auto& row) { return NonEmptyText(DescriptionOf(row).description); }},
  Col{"comment", listed::kComment},
  Col{"return_type",
      [](const auto& row) -> std::optional<std::string> {
        if (const auto* function = SqlFunctionOf(row)) {
          return function->result.empty()
                   ? std::nullopt
                   : std::optional{ResultTypeOf(*function).ToString()};
        }
        return row.stability
                 ? std::optional{row.function->GetReturnType().ToString()}
                 : std::nullopt;
      }},
  Col{"parameters", ParameterNamesOf},
  Col{"parameter_types", ParameterTypesOf},
  Col{"varargs", VariadicTypeOf},
  Col{"macro_definition", BodyOf},
  Col{"has_side_effects",
      [](const auto& row) {
        return row.stability
                 ? std::optional{*row.stability == FunctionStability::VOLATILE}
                 : std::nullopt;
      }},
  Col{"internal", listed::kInternal},
  Col{"temporary", listed::kTemporary},
  Col{"function_oid", listed::kOid},
  Col{"examples",
      [](auto& row) -> const auto& { return DescriptionOf(row).examples; }},
  Col{"stability",
      [](const auto& row) {
        return row.stability
                 ? std::optional{magic_enum::enum_name(*row.stability)}
                 : std::nullopt;
      }},
  Col{"categories",
      [](auto& row) -> const auto& { return DescriptionOf(row).categories; }},
};

template<Kind K>
std::optional<FunctionStability> StabilityOf(const auto& function) {
  if constexpr (K == Kind::ScalarFunction || K == Kind::Aggregate) {
    return function.GetStability();
  } else if constexpr (K == Kind::WindowFunction) {
    return FunctionStability::CONSISTENT;
  } else {
    return std::nullopt;
  }
}

void AddFunction(const ListedObject& object,
                 std::vector<ListedFunction>& rows) {
  const auto& header = object.object->header;
  if (catalog::IsBuiltinFunction(header.kind)) {
    irs::Resolve<catalog::BuiltinFunctionAxis>(header.kind, [&]<typename D> {
      const auto& definition = object.object->As<D>();
      for (const auto& function : definition.functions.functions) {
        rows.push_back({object, function.get(), definition.descriptions,
                        StabilityOf<D::kKind>(*function)});
      }
    });
    return;
  }
  auto& row = rows.emplace_back(object);
  if (catalog::IsBuiltin(header.oid)) {
    row.descriptions = {
      &static_cast<const catalog::BuiltinMacroDefinition*>(SqlFunctionOf(row))
         ->description,
      1};
  }
}

CatalogRows<ListedFunction> ListFunctions(ClientContext& context,
                                          TableFunctionInitInput& input) {
  auto listed = ListCatalog(context, input);
  std::vector<ListedFunction> rows;
  const auto list = [&](NameSet set, std::initializer_list<Kind> kinds) {
    for (const auto& function : ListObjects(context, listed, set, kinds)) {
      AddFunction(function, rows);
    }
  };
  list(NameSet::Functions,
       {Kind::ScalarFunction, Kind::Aggregate, Kind::WindowFunction,
        Kind::TableFunction, Kind::Function});
  list(NameSet::Pragmas, {Kind::PragmaFunction});
  list(NameSet::GraphFunctions, {Kind::GraphFunction});
  return {std::move(listed), std::move(rows)};
}

}  // namespace

TableFunction SdbTypes() {
  return CatalogListing<kTypeColumns, ListTypes>("sdb_types");
}

TableFunction SdbCoordinateSystems() {
  return CatalogListing<kCoordinateSystemColumns, ListCoordinateSystems>(
    "sdb_coordinate_systems");
}

TableFunction SdbFunctions() {
  return CatalogListing<kFunctionColumns, ListFunctions>("sdb_functions");
}

}  // namespace duckdb
