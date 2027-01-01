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

#include "server/catalog/system/columns.hpp"

#include <absl/strings/str_cat.h>

#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition/references.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/pg_catalog/functions/format_type.hpp"
#include "server/catalog/static_strings.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/builtin.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/scan_function.hpp"
#include "server/catalog/system/types.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/parser/info/create_table.hpp"
#include "server/parser/sql_utils.hpp"
#include "server/session/connection_context.hpp"

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr Kind kWithColumns[] = {Kind::Table, Kind::View, Kind::SystemTable};

constexpr SystemIndex kIndexes[] = {
  {kInfoColumnsSql["table_name"], SystemLookup::Object},
  {kInfoColumnsSql["table_schema"], SystemLookup::Namespace},
};

struct ShownType {
  const irs::pg::BuiltinType* builtin = nullptr;
  const Object* object = nullptr;
  bool array = false;
};

struct ColumnTypeInfo {
  const BuiltinCollation* Collation() const {
    const auto* found = FindBuiltinCollation(collation);
    return found && found->provider != 'd' ? found : nullptr;
  }

  ShownType type;
  std::optional<ShownType> domain;
  int64_t collation = 0;
  int32_t typmod = -1;
  bool not_null = false;
};

ShownType FindType(SystemScan& scan, uint32_t oid) {
  if (const auto* builtin = FindBuiltinType(oid)) {
    return {.builtin = builtin};
  }
  const auto& object = scan.View().Holding(oid);
  if (!object) {
    return {};
  }
  return {.object = scan.Sees(*object) ? object.get() : nullptr,
          .array = ArrayTypeOf(*object) == oid};
}

ColumnTypeInfo Describe(SystemScan& scan, const duckdb::LogicalType& type,
                        const SystemSqlColumn* system) {
  const auto described = DescribeColumnType(type);
  ColumnTypeInfo info{
    .type = FindType(scan, described.oid),
    .collation = system ? system->collation : described.collation,
    .typmod = described.typmod,
  };
  if (const auto* builtin = info.type.builtin) {
    if (builtin->type == 'd') {
      info.domain = info.type;
      info.type = FindType(scan, static_cast<uint32_t>(builtin->basetype));
      info.typmod = builtin->typmod;
      info.not_null = builtin->notnull;
    }
  } else if (const auto& object = scan.View().Find(described.oid);
             object && HasBaseType(*object)) {
    const auto& definition = object->As<catalog::TypeDefinition>();
    const auto base = DescribeColumnType(definition.type);
    info.domain = info.type;
    info.type = FindType(scan, base.oid);
    info.typmod = base.typmod;
    info.not_null = definition.domain && definition.domain->not_null;
  }
  return info;
}

struct InfoColumn {
  const ColumnTypeInfo& Info(SystemScan& scan) const {
    if (!info) {
      info = Describe(scan, type, system);
    }
    return *info;
  }
  bool IsRequiredByDomain(SystemScan& scan) const {
    return type.Oid() != 0 && Info(scan).not_null;
  }

  std::string_view database;
  std::string_view schema;
  std::string_view relation;
  std::string_view name;
  int32_t position = 0;
  const duckdb::LogicalType& type;
  ArrayTypeNames& arrays;
  const SystemSqlColumn* system = nullptr;
  mutable std::optional<ColumnTypeInfo> info;
};

struct InfoTableColumn : InfoColumn {
  const catalog::Column& column;
  bool not_null = false;
};

std::optional<std::string_view> SchemaOfType(const SystemScan& scan,
                                             const ShownType& type) {
  if (type.builtin) {
    return FindSystemObject(irs::pg::kSystemNamespaces, type.builtin->nsp)
      ->name;
  }
  if (!type.object) {
    return std::nullopt;
  }
  const auto& view = scan.View();
  return scan.SchemaName(view.Get(view.SchemaOf(*type.object)));
}

std::optional<SystemText> NameOfType(const SystemScan& scan,
                                     const ShownType& type,
                                     ArrayTypeNames& arrays) {
  if (type.builtin) {
    return type.builtin->name;
  }
  if (!type.object) {
    return std::nullopt;
  }
  const auto& header = type.object->header;
  return type.array ? arrays.Of(scan.View().VersionOf(header.oid), *type.object)
                    : SystemText{std::string_view{header.name}};
}

std::optional<std::string> ValueOf(const catalog::Column& column,
                                   SystemScan& scan) {
  return DefaultText(scan.PrinterForReader(), column);
}

template<auto Measure>
constexpr auto kMeasure =
  [](const auto& row,
     SystemScan& scan) -> decltype(Measure(int64_t{}, int32_t{})) {
  const auto& info = row.Info(scan);
  if (!info.type.builtin) {
    return std::nullopt;
  }
  return Measure(info.type.builtin->oid, info.typmod);
};

constexpr std::string_view YesOrNo(bool yes) { return yes ? "YES" : "NO"; }

template<bool Yes>
constexpr auto kIs = [](const auto&) { return YesOrNo(Yes); };

const catalog::SequenceDefinition* SequenceOf(const InfoTableColumn& row,
                                              const SystemScan& scan) {
  return row.column.identity == catalog::Column::Identity::None
           ? nullptr
           : &scan.View()
                .Get(catalog::UsesOf(*row.column.value).front())
                .As<catalog::SequenceDefinition>();
}

template<auto Member>
constexpr auto kOfSequence =
  [](const auto& row, SystemScan& scan) -> std::optional<std::string> {
  const auto* sequence = SequenceOf(row, scan);
  return sequence ? std::optional{absl::StrCat(sequence->*Member)}
                  : std::nullopt;
};

constexpr std::tuple kRelationColumns{
  Col<"table_catalog">(&InfoColumn::database),
  Col<"table_schema">(&InfoColumn::schema),
  Col<"table_name">(&InfoColumn::relation),
  Col<"column_name">(&InfoColumn::name),
  Col<"ordinal_position">(&InfoColumn::position),
  Col<"dtd_identifier">(
    [](const auto& row) { return absl::StrCat(row.position); }),
  Col<"is_self_referencing">(kIs<false>),
};

constexpr std::tuple kTypeColumns{
  Col<"udt_catalog">(&InfoColumn::database),
  Col<"data_type">([](const auto& row, SystemScan& scan) -> SystemText {
    const auto& type = row.Info(scan).type;
    const auto* builtin = type.builtin;
    if (builtin ? builtin->elem != 0 && builtin->len == -1 : type.array) {
      return std::string_view{"ARRAY"};
    }
    if (!builtin || builtin->nsp != irs::pg::kPgCatalogSchema) {
      return std::string_view{"USER-DEFINED"};
    }
    if (const auto name = irs::pg::SqlTypeName(builtin->oid); !name.empty()) {
      return name;
    }
    if (RequiresQuotes(builtin->name)) {
      return SystemConcatText{{"\"", builtin->name, "\""}};
    }
    return builtin->name;
  }),
  Col<"udt_schema">([](const auto& row, SystemScan& scan) {
    return SchemaOfType(scan, row.Info(scan).type);
  }),
  Col<"udt_name">([](const auto& row, SystemScan& scan) {
    return NameOfType(scan, row.Info(scan).type, row.arrays);
  }),
  Col<"domain_catalog">([](const auto& row, SystemScan& scan) {
    return row.Info(scan).domain ? std::optional{row.database} : std::nullopt;
  }),
  Col<"domain_schema">([](const auto& row, SystemScan& scan) {
    const auto& domain = row.Info(scan).domain;
    return domain ? SchemaOfType(scan, *domain) : std::nullopt;
  }),
  Col<"domain_name">([](const auto& row, SystemScan& scan) {
    const auto& domain = row.Info(scan).domain;
    return domain ? NameOfType(scan, *domain, row.arrays) : std::nullopt;
  }),
  Col<"character_maximum_length">(kMeasure<&CharMaxLength>),
  Col<"character_octet_length">(kMeasure<&CharOctetLength>),
  Col<"numeric_precision">(kMeasure<&NumericPrecision>),
  Col<"numeric_precision_radix">(kMeasure<&NumericPrecisionRadix>),
  Col<"numeric_scale">(kMeasure<&NumericScale>),
  Col<"datetime_precision">(kMeasure<&DatetimePrecision>),
  Col<"interval_type">(kMeasure<&IntervalType>),
  Col<"collation_catalog">([](const auto& row, SystemScan& scan) {
    return row.Info(scan).Collation() ? std::optional{row.database}
                                      : std::nullopt;
  }),
  Col<"collation_schema">([](const auto& row, SystemScan& scan) {
    return row.Info(scan).Collation()
             ? std::optional{irs::StaticStrings::kPgCatalogSchema}
             : std::nullopt;
  }),
  Col<"collation_name">([](const auto& row, SystemScan& scan) {
    const auto* collation = row.Info(scan).Collation();
    return collation ? std::optional{collation->name} : std::nullopt;
  }),
};

constexpr std::tuple kReadOnly{
  Col<"is_updatable">(kIs<false>),
  Col<"is_generated">([](const auto&) { return std::string_view{"NEVER"}; }),
  Col<"is_identity">(kIs<false>),
  Col<"identity_cycle">(kIs<false>),
};

class InfoColumns final : public SystemTableScan<kInfoColumnsSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr SystemColumnKey kColumnKeys[] = {
    {kSql["table_schema"], SystemKey::Indexed},
    {kSql["table_name"], SystemKey::Indexed},
  };

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kWithColumns,
    .indexes = kIndexes,
    .builtin = true,
  }};

  static constexpr auto kTableColumn = Shape<kSql, const InfoTableColumn>(
    kRelationColumns, kTypeColumns,
    Col<"is_nullable">([](const auto& row, SystemScan& scan) {
      return YesOrNo(!row.not_null && !row.IsRequiredByDomain(scan));
    }),
    Col<"is_updatable">(kIs<true>), Col<"is_generated">([](const auto& row) {
      return std::string_view{row.column.IsGenerated() ? "ALWAYS" : "NEVER"};
    }),
    Col<"generation_expression">([](const auto& row, SystemScan& scan) {
      return row.column.IsGenerated() ? ValueOf(row.column, scan)
                                      : std::nullopt;
    }),
    Col<"column_default">([](const auto& row, SystemScan& scan) {
      return HasDefault(row.column) ? ValueOf(row.column, scan) : std::nullopt;
    }),
    Col<"is_identity">([](const auto& row) {
      return YesOrNo(row.column.identity != catalog::Column::Identity::None);
    }),
    Col<"identity_generation">(
      [](const auto& row) -> std::optional<std::string_view> {
        if (row.column.identity == catalog::Column::Identity::None) {
          return std::nullopt;
        }
        return duckdb::ParsedIdentity::ToString(row.column.identity);
      }),
    Col<"identity_start">(kOfSequence<&catalog::SequenceDefinition::start>),
    Col<"identity_increment">(
      kOfSequence<&catalog::SequenceDefinition::increment>),
    Col<"identity_maximum">(kOfSequence<&catalog::SequenceDefinition::max>),
    Col<"identity_minimum">(kOfSequence<&catalog::SequenceDefinition::min>),
    Col<"identity_cycle">([](const auto& row, SystemScan& scan) {
      const auto* sequence = SequenceOf(row, scan);
      return YesOrNo(sequence && sequence->cycle);
    }));

  static constexpr auto kSystemColumn = Shape<kSql, const InfoColumn>(
    kRelationColumns, kTypeColumns, kReadOnly,
    Col<"is_nullable">([](const auto& row, SystemScan& scan) {
      return YesOrNo(!row.system->not_null && !row.IsRequiredByDomain(scan));
    }));

  static constexpr auto kViewColumn = Shape<kSql, const InfoColumn>(
    kRelationColumns, kTypeColumns, kReadOnly,
    Col<"is_nullable">([](const auto& row, SystemScan& scan) {
      return YesOrNo(!row.IsRequiredByDomain(scan));
    }));

  void Row(const Object& object, const catalog::TableDefinition& table) {
    const auto schema = SchemaNameOf(object);
    if (Reads<"is_nullable">()) {
      _required.Load(table.constraints);
    }
    int32_t position = 0;
    for (const auto& column : table.columns) {
      ++position;
      if (SeesColumn(object, column.oid)) {
        Emit<kTableColumn>({{.database = _database,
                             .schema = schema,
                             .relation = object.header.name,
                             .name = column.name,
                             .position = position,
                             .type = column.type,
                             .arrays = _arrays},
                            column,
                            _required.Has(column.oid)});
      }
    }
  }

  void Row(const Object& object,
           const catalog::SystemTableDefinition& definition) {
    const auto& info =
      irs::utils::downCast<SystemTableInfo>(*definition.scan.function_info);
    const auto& columns = info.table.Sql().columns;
    const auto schema = SchemaNameOf(object);
    for (size_t i = 0; i < columns.size(); ++i) {
      if (SeesColumn(object, definition.columns[i].oid)) {
        Emit<kSystemColumn>({.database = _database,
                             .schema = schema,
                             .relation = object.header.name,
                             .name = columns[i].name,
                             .position = static_cast<int32_t>(i + 1),
                             .type = info.types[i],
                             .arrays = _arrays,
                             .system = &columns[i]});
      }
    }
  }

  void Row(const Object& object, const catalog::ViewDefinition&) {
    if (object.header.parts.empty() && !SeesColumn(object, 0)) {
      return;
    }
    const auto schema = SchemaNameOf(object);
    int32_t position = 0;
    for (const auto& column :
         duckdb::Binder::ColumnsOfView(Context(), object)) {
      ++position;
      if (SeesColumn(object, column.oid)) {
        Emit<kViewColumn>({.database = _database,
                           .schema = schema,
                           .relation = object.header.name,
                           .name = column.name,
                           .position = position,
                           .type = column.type,
                           .arrays = _arrays});
      }
    }
  }

 private:
  std::string_view SchemaNameOf(const Object& object) const {
    return SchemaName(*Version().Find(SchemaOf(object)));
  }

  std::string_view _database =
    ConnectionContext::Get(Context()).View().Get(Place()).header.name;
  ArrayTypeNames _arrays;
  connector::NotNullColumns _required;
};

}  // namespace

constinit const SystemTable gInfoColumns = SystemTableOf<InfoColumns>();

}  // namespace sdb::pg
