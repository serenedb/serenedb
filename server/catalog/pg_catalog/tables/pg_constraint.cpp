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

#include <string>
#include <utility>
#include <vector>

#include "server/catalog/definition/print.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/types/mapping.hpp"

using sdb::catalog::Constraint;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

constexpr SystemIndex kIndexes[] = {
  {kPgConstraintSql["oid"], SystemLookup::Object},
  {kPgConstraintSql["conrelid"], SystemLookup::Object},
  {kPgConstraintSql["contypid"], SystemLookup::Object},
};

constexpr Kind kConstrained[] = {Kind::Table, Kind::Type};

struct TableRow {
  const Object& object;
  const catalog::TableDefinition& table;
  const Constraint& constraint;
  Attnums& attnums;
};

struct DomainRow {
  const Object& object;
  const catalog::DomainCheck& constraint;
};

struct DomainNotNull {
  Oid oid = 0;
  bool validated = true;
  std::string_view name;
};

struct DomainNotNullRow {
  const Object& object;
  const DomainNotNull constraint;
};

std::string CheckText(const auto& check, SystemScan& scan) {
  return scan.PrinterForReader().Expression(check);
}

struct EqualityOperator {
  int32_t left;
  int32_t right;
  int32_t oid;
};

constexpr EqualityOperator kEqualityOperators[] = {
#include "server/catalog/system/generated/equality_operators.gen.inc"
};

int32_t ComparedAs(const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::ENUM) {
    return irs::pg::kAnyenum;
  }
  if (irs::pg::IsArrayDimension(type)) {
    return irs::pg::kAnyarray;
  }
  const auto oid = irs::pg::CatalogTypeOid(type.Base());
  return oid == irs::pg::kVarchar ? irs::pg::kText : static_cast<int32_t>(oid);
}

int64_t EqualityOf(const duckdb::LogicalType& left,
                   const duckdb::LogicalType& right) {
  const std::pair sides{ComparedAs(left), ComparedAs(right)};
  const auto it =
    absl::c_find_if(kEqualityOperators, [&](const EqualityOperator& each) {
      return std::pair{each.left, each.right} == sides;
    });
  return it == std::end(kEqualityOperators) ? 0 : it->oid;
}

const duckdb::LogicalType& TypeOf(const catalog::TableDefinition& table,
                                  Oid column) {
  return catalog::ColumnOf(table, column)->type;
}

constexpr std::tuple kConstraint{
  Col<"oid">([](const auto& row) { return row.constraint.oid; }),
  Col<"connamespace">([](const auto& row) { return row.object.header.parent; }),
  Col<"conname">(
    [](const auto& row) { return SystemStableText{row.constraint.name}; }),
  Col<"conenforced">(kAlways<true>),
  Col<"convalidated">([](const auto& row) { return row.constraint.validated; }),
  Col<"conislocal">(kAlways<true>),
};

constexpr std::tuple kDeferrable{
  Col<"condeferrable">(
    [](const auto& row) { return row.constraint.IsDeferrable(); }),
  Col<"condeferred">(
    [](const auto& row) { return row.constraint.IsDeferred(); }),
};

constexpr std::tuple kNoForeignKey{
  Col<"confupdtype">(kAlways<' '>),
  Col<"confdeltype">(kAlways<' '>),
  Col<"confmatchtype">(kAlways<' '>),
};

constexpr auto kTable =
  Col<"conrelid">([](const auto& row) { return row.object.header.oid; });

constexpr auto kDomain =
  Col<"contypid">([](const auto& row) { return row.object.header.oid; });

constexpr auto kColumns = Col<"conkey">([](const auto& row) {
  return row.attnums.Of(row.table, row.constraint.columns);
});

const catalog::TableDefinition& Referenced(const TableRow& row,
                                           const SystemScan& scan) {
  return scan.View()
    .Get(row.constraint.referenced_table)
    .As<catalog::TableDefinition>();
}

std::vector<int64_t> Operators(const TableRow& row,
                               const catalog::TableDefinition& referenced,
                               bool left_referenced, bool right_referenced) {
  const auto& columns = row.constraint.columns;
  std::vector<int64_t> operators;
  operators.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& own = TypeOf(row.table, columns[i]);
    const auto& other =
      TypeOf(referenced, row.constraint.referenced_columns[i]);
    operators.push_back(EqualityOf(left_referenced ? other : own,
                                   right_referenced ? other : own));
  }
  return operators;
}

class PgConstraint final : public SystemTableScan<kPgConstraintSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kConstrained,
    .indexes = kIndexes,
  }};

  static constexpr auto kCheck = Shape<kSql, const TableRow>(
    kConstraint, kTable, kNoForeignKey, Col<"contype">(kAlways<'c'>),
    Col<"conkey">([](const auto& row) {
      return NonEmpty(AttnumsIn(row.table, *row.constraint.check));
    }),
    Col<"conbin">([](const auto& row, SystemScan& scan) {
      return CheckText(*row.constraint.check, scan);
    }));

  static constexpr auto kNotNull = Shape<kSql, const TableRow>(
    kConstraint, kTable, kNoForeignKey, Col<"contype">(kAlways<'n'>), kColumns);

  static constexpr auto kKey = Shape<kSql, const TableRow>(
    kConstraint, kDeferrable, kTable, kNoForeignKey,
    Col<"contype">([](const auto& row) {
      return row.constraint.type == Constraint::Type::Primary ? 'p' : 'u';
    }),
    Col<"conindid">([](const auto& row) { return row.constraint.index; }),
    Col<"connoinherit">(kAlways<true>), kColumns);

  static constexpr auto kForeignKey = Shape<kSql, const TableRow>(
    kConstraint, kDeferrable, kTable, Col<"contype">(kAlways<'f'>),
    Col<"confupdtype">(kAlways<'a'>), Col<"confdeltype">(kAlways<'a'>),
    Col<"confmatchtype">(kAlways<'s'>), Col<"connoinherit">(kAlways<true>),
    kColumns, Col<"confrelid">([](const auto& row) {
      return row.constraint.referenced_table;
    }),
    Col<"confkey">([](const auto& row, SystemScan& scan) {
      return AttnumsOf(Referenced(row, scan),
                       row.constraint.referenced_columns);
    }),
    Col<"conpfeqop">([](const auto& row, SystemScan& scan) {
      return Operators(row, Referenced(row, scan), true, false);
    }),
    Col<"conppeqop">([](const auto& row, SystemScan& scan) {
      return Operators(row, Referenced(row, scan), true, true);
    }),
    Col<"conffeqop">([](const auto& row, SystemScan& scan) {
      return Operators(row, Referenced(row, scan), false, false);
    }),
    Col<"conindid">([](const auto& row, SystemScan& scan) -> Oid {
      const auto* key =
        FindConstraint(Referenced(row, scan), row.constraint.referenced_key);
      return key ? key->index : 0;
    }));

  static constexpr auto kDomainCheck = Shape<kSql, const DomainRow>(
    kConstraint, kNoForeignKey, kDomain, Col<"contype">(kAlways<'c'>),
    Col<"conbin">([](const auto& row, SystemScan& scan) {
      return CheckText(row.constraint, scan);
    }));

  static constexpr auto kDomainNotNull = Shape<kSql, const DomainNotNullRow>(
    kConstraint, kNoForeignKey, kDomain, Col<"contype">(kAlways<'n'>));

  void Row(const Object& object, const catalog::TableDefinition& table) {
    if (!Allows<"conrelid">(object.header.oid)) {
      return;
    }
    for (const auto& constraint : table.constraints) {
      const TableRow row{object, table, constraint, _attnums};
      switch (constraint.type) {
        using enum Constraint::Type;
        case Check:
          Emit<kCheck>(row);
          break;
        case NotNull:
          Emit<kNotNull>(row);
          break;
        case Unique:
        case Primary:
          Emit<kKey>(row);
          break;
        case Foreign:
          Emit<kForeignKey>(row);
          break;
      }
    }
  }

  void Row(const Object& object, const catalog::TypeDefinition& type) {
    if (!type.domain || !Allows<"contypid">(object.header.oid)) {
      return;
    }
    const auto& domain = *type.domain;
    if (domain.not_null_oid != 0) {
      Emit<kDomainNotNull>(
        {object, {.oid = domain.not_null_oid, .name = domain.not_null_name}});
    }
    for (const auto& check : domain.checks) {
      Emit<kDomainCheck>({object, check});
    }
  }

 private:
  Attnums _attnums;
};

}  // namespace

constinit const SystemTable gPgConstraint = SystemTableOf<PgConstraint>();

}  // namespace sdb::pg
