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

#include <array>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/system/acl.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/scan_function.hpp"
#include "server/catalog/system/types.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/storage/index_form.hpp"

using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgAttributeSql["attrelid"], SystemLookup::Object},
};

struct AttributeRow {
  const ColumnType& Described() const {
    if (!described) {
      described = DescribeColumnType(type);
      if (system) {
        described->collation = system->collation;
        described->ndims = system->ndims;
      }
    }
    return *described;
  }

  Oid relid = 0;
  std::string_view name;
  int16_t attnum = 0;
  const duckdb::LogicalType& type;
  const SystemSqlColumn* system = nullptr;
  mutable std::optional<ColumnType> described;
};

struct TableColumn : AttributeRow {
  const Object& table;
  const catalog::Column& column;
  bool not_null = false;
};

struct SystemColumnRow : AttributeRow {
  bool is_public = false;
};

struct ViewColumnRow : AttributeRow {
  const Object& view;
  Oid column = 0;
};

char Identity(const catalog::Column& column) {
  switch (column.identity) {
    using enum catalog::Column::Identity;
    case None:
      return '\0';
    case ByDefault:
      return 'd';
    case Always:
      return 'a';
  }
}

char Generated(const catalog::Column& column) {
  switch (column.content) {
    using enum catalog::Column::Content;
    case Plain:
    case Default:
      return '\0';
    case Virtual:
      return 'v';
    case Stored:
      return 's';
  }
}

constexpr std::tuple kAttribute{
  Col<"attrelid">(&AttributeRow::relid),
  Col<"attnum">(&AttributeRow::attnum),
  Col<"atttypid">([](const auto& row) { return row.Described().oid; }),
  Col<"attlen">([](const auto& row) { return row.Described().len; }),
  Col<"atttypmod">([](const auto& row) { return row.Described().typmod; }),
  Col<"attndims">([](const auto& row) { return row.Described().ndims; }),
  Col<"attbyval">([](const auto& row) { return row.Described().byval; }),
  Col<"attalign">([](const auto& row) { return row.Described().align; }),
  Col<"attstorage">([](const auto& row) { return row.Described().storage; }),
  Col<"attislocal">(kAlways<true>),
  Col<"attcollation">(
    [](const auto& row) { return row.Described().collation; }),
};

constexpr auto kText = Col<"attname">(&AttributeRow::name);

SystemAcl ColumnAcl(const Object& relation, Oid column,
                    const SystemScan& scan) {
  return scan.Area().owner != 0 ? std::nullopt : GrantsOf(relation, column);
}

class PgAttribute final : public SystemTableScan<kPgAttributeSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 100000;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kRelations,
    .indexes = kIndexes,
    .builtin = true,
    .of_all_sessions = true,
  }};

  static constexpr SystemFact kFacts[] = {
    {kSql["attnum"], 1, std::numeric_limits<int16_t>::max()},
    {kSql["attisdropped"], 0, 0},
  };

  static constexpr auto kColumn =
    Shape<kSql, const AttributeRow>(kAttribute, kText);

  static constexpr auto kTableColumn = Shape<kSql, const TableColumn>(
    kAttribute, Col<"attname">([](const auto& row) {
      return SystemStableText{row.column.name};
    }),
    Col<"attnotnull">(&TableColumn::not_null),
    Col<"atthasdef">([](const auto& row) { return HasAttrdef(row.column); }),
    Col<"attidentity">([](const auto& row) { return Identity(row.column); }),
    Col<"attgenerated">([](const auto& row) { return Generated(row.column); }),
    Col<"attacl">([](const auto& row, SystemScan& scan) {
      return ColumnAcl(row.table, row.column.oid, scan);
    }));

  static constexpr auto kSystemColumn = Shape<kSql, const SystemColumnRow>(
    kAttribute, kText,
    Col<"attnotnull">([](const auto& row) { return row.system->not_null; }),
    Col<"attacl">([](const auto& row) -> SystemAcl {
      static constexpr catalog::Grant kPublicSelect{
        catalog::kPublic, catalog::kBootstrapRole, catalog::AclMode::Select};
      return row.is_public ? SystemAcl{std::span{&kPublicSelect, 1}}
                           : std::nullopt;
    }));

  static constexpr auto kViewColumn = Shape<kSql, const ViewColumnRow>(
    kAttribute, kText, Col<"attacl">([](const auto& row, SystemScan& scan) {
      return ColumnAcl(row.view, row.column, scan);
    }));

  static constexpr auto kSequenceColumn = Shape<kSql, const AttributeRow>(
    kAttribute, kText, Col<"attnotnull">(kAlways<true>));

  static constexpr SystemKindShape kShapes[] = {
    {Kind::Table, SystemShapeOf<kTableColumn>::kProvided},
    {Kind::Table, SystemShapeOf<kColumn>::kProvided},
    {Kind::SystemTable, SystemShapeOf<kSystemColumn>::kProvided},
    {Kind::View, SystemShapeOf<kViewColumn>::kProvided},
    {Kind::Index, SystemShapeOf<kColumn>::kProvided},
    {Kind::Sequence, SystemShapeOf<kSequenceColumn>::kProvided},
    {Kind::Type, SystemShapeOf<kColumn>::kProvided},
  };

  void Row(const Object& object, const catalog::TableDefinition& table) {
    const auto oid = object.header.oid;
    if (Allows<"attrelid">(oid)) {
      if (Reads<"attnotnull">()) {
        _required.Load(table.constraints);
      }
      int16_t attnum = 0;
      for (const auto& column : table.columns) {
        Emit<kTableColumn>(
          {{.relid = oid, .attnum = ++attnum, .type = column.type},
           object,
           column,
           _required.Has(column.oid)});
      }
    }
    for (const auto& constraint : table.constraints) {
      if (constraint.index == 0 || !Allows<"attrelid">(constraint.index)) {
        continue;
      }
      int16_t attnum = 0;
      for (const auto key : constraint.columns) {
        const auto& column = *catalog::ColumnOf(table, key);
        Emit<kColumn>({constraint.index, column.name, ++attnum, column.type});
      }
    }
  }

  void Row(const Object& object,
           const catalog::SystemTableDefinition& definition) {
    const auto& info =
      irs::utils::downCast<SystemTableInfo>(*definition.scan.function_info);
    const auto& sql = info.table.Sql();
    for (size_t i = 0; i < sql.columns.size(); ++i) {
      const auto& column = sql.columns[i];
      Emit<kSystemColumn>(
        {{object.header.oid, column.name, static_cast<int16_t>(i + 1),
          info.types[i], &column},
         ((sql.public_columns >> i) & 1) != 0});
    }
  }

  void Row(const Object& object, const catalog::ViewDefinition&) {
    int16_t attnum = 0;
    for (const auto& column :
         duckdb::Binder::ColumnsOfView(Context(), object)) {
      Emit<kViewColumn>(
        {{object.header.oid, column.name, ++attnum, column.type},
         object,
         column.oid});
    }
  }

  void Row(const Object& object, const catalog::IndexDefinition& index) {
    const auto& relation = View().Get(object.header.parent);
    const auto names = Reads<"attname">() ? IndexAttributeNames(View(), object)
                                          : std::vector<std::string>{};
    const auto elements = IndexElements(index);
    for (size_t i = 0; i < elements.size(); ++i) {
      Emit<kColumn>({object.header.oid,
                     names.empty() ? std::string_view{} : names[i],
                     static_cast<int16_t>(i + 1),
                     ElementType(index, elements[i], relation, i)});
    }
  }

  void Row(const Object& object, const catalog::SequenceDefinition&) {
    static const std::array<duckdb::LogicalType, 3> kSequenceTypes{
      duckdb::LogicalType::BIGINT, duckdb::LogicalType::BIGINT,
      duckdb::LogicalType::BOOLEAN};
    for (size_t i = 0; i < kSequenceColumns.size(); ++i) {
      Emit<kSequenceColumn>({object.header.oid, kSequenceColumns[i],
                             static_cast<int16_t>(i + 1), kSequenceTypes[i]});
    }
  }

  void Row(const Object& object, const catalog::TypeDefinition& type) {
    if (!IsComposite(object)) {
      return;
    }
    const auto tuple = type.type.id() == duckdb::LogicalTypeId::TUPLE;
    const auto& fields = duckdb::StructType::GetChildTypes(type.type);
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto& [name, field] = fields[i];
      const auto attnum = static_cast<int16_t>(i + 1);
      if (tuple) {
        Emit<kColumn>({object.header.oid, duckdb::TupleType::GetChildName(i),
                       attnum, field});
      } else {
        Emit<kColumn>(
          {object.header.oid, name.GetIdentifierName(), attnum, field});
      }
    }
  }

 private:
  const duckdb::LogicalType& ElementType(const catalog::IndexDefinition& index,
                                         const IndexElement& element,
                                         const Object& relation,
                                         size_t position) {
    if (const auto* table = relation.If<catalog::TableDefinition>();
        table && element.column != 0) {
      return catalog::ColumnOf(*table, element.column)->type;
    }
    SDB_ASSERT(index.form);
    return index.form->keys[position].type;
  }

  connector::NotNullColumns _required;
};

}  // namespace

constinit const SystemTable gPgAttribute = SystemTableOf<PgAttribute>();

}  // namespace sdb::pg
