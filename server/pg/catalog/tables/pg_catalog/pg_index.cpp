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

#include <absl/strings/str_cat.h>

#include <optional>
#include <ranges>
#include <string>
#include <vector>

#include "catalog/print.h"
#include "pg/catalog/tables/tables.h"
#include "pg/catalog/utils/columns.h"
#include "pg/catalog/utils/types.h"

using sdb::catalog::Constraint;
using sdb::catalog::Kind;
using sdb::catalog::Object;

namespace sdb::pg {
namespace {

constexpr Kind kIndexed[] = {Kind::Table, Kind::Index};

constexpr SystemIndex kIndexes[] = {
  {kPgIndexSql["indexrelid"], SystemLookup::Object},
  {kPgIndexSql["indrelid"], SystemLookup::Dependents},
};

struct IndexRow {
  const Object& relation;
  const Constraint* key = nullptr;
  const Object* index = nullptr;
  std::vector<int16_t> attnums;
  size_t keys = 0;

  const catalog::IndexDefinition& Definition() const {
    return index->As<catalog::IndexDefinition>();
  }
};

template<typename T>
constexpr auto kZeros = [](const auto& row) {
  return std::views::repeat(T{}, static_cast<std::ptrdiff_t>(row.keys));
};

constexpr std::tuple kIndexColumns{
  Col<"indrelid">([](const auto& row) { return row.relation.header.oid; }),
  Col<"indnatts">([](const auto& row) { return row.attnums.size(); }),
  Col<"indnkeyatts">([](const auto& row) { return row.keys; }),
  Col<"indkey">([](const auto& row) -> std::span<const int16_t> {
    if (row.relation.header.kind == Kind::View) {
      return {};
    }
    return row.attnums;
  }),
  Col<"indcollation">([](const auto& row) {
    const auto* table = row.relation.template If<catalog::TableDefinition>();
    return row.attnums | std::views::take(row.keys) |
           std::views::transform([table](int16_t attnum) -> int64_t {
             return table && attnum != 0
                      ? DescribeColumnType(table->columns[attnum - 1].type)
                          .collation
                      : 0;
           });
  }),
  Col<"indclass">(kZeros<int64_t>),
  Col<"indoption">(kZeros<int16_t>),
  Col<"indisvalid">(kAlways<true>),
  Col<"indisready">(kAlways<true>),
  Col<"indislive">(kAlways<true>),
};

class PgIndex final : public SystemTableScan<kPgIndexSql> {
 public:
  using SystemTableScan::SystemTableScan;

  static constexpr duckdb::idx_t kRows = 10000;

  static constexpr std::tuple kSources{CatalogSource{
    .scope = SystemScope::Schemas,
    .kinds = kIndexed,
    .indexes = kIndexes,
  }};

  static constexpr auto kKey = Shape<kSql, const IndexRow>(
    Col<"indexrelid">([](const auto& row) { return row.key->index; }),
    Col<"indisunique">(kAlways<true>), Col<"indisprimary">([](const auto& row) {
      return row.key->type == Constraint::Type::Primary;
    }),
    Col<"indimmediate">([](const auto& row) { return !row.key->IsDeferred(); }),
    kIndexColumns);

  static constexpr auto kIndex = Shape<kSql, const IndexRow>(
    Col<"indexrelid">([](const auto& row) { return row.index->header.oid; }),
    Col<"indisunique">([](const auto& row) { return row.Definition().unique; }),
    Col<"indimmediate">(kAlways<true>), kIndexColumns,
    Col<"indexprs">(
      [](const auto& row, SystemScan& scan) -> std::optional<std::string> {
        const catalog::Printer printer{scan.View(), scan.Area().place};
        std::string texts;
        for (const auto& element : IndexElements(row.Definition())) {
          if (element.expression) {
            absl::StrAppend(&texts, texts.empty() ? "" : ", ",
                            printer.Expression(*element.expression));
          }
        }
        return NonEmpty(std::move(texts));
      }),
    Col<"indpred">(
      [](const auto& row, SystemScan& scan) -> std::optional<std::string> {
        const auto& predicate = row.Definition().predicate;
        if (!predicate) {
          return std::nullopt;
        }
        return catalog::Printer{scan.View(), scan.Area().place}.Expression(
          *predicate);
      }));

  void Row(const Object& object, const catalog::TableDefinition& table) {
    if (!Allows<"indrelid">(object.header.oid)) {
      return;
    }
    for (const auto& constraint : table.constraints) {
      if (constraint.index != 0) {
        Emit<kKey>({
          .relation = object,
          .key = &constraint,
          .attnums = AttnumsOf(table, constraint.columns) |
                     std::ranges::to<std::vector>(),
          .keys = constraint.columns.size(),
        });
      }
    }
  }

  void Row(const Object& object, const catalog::IndexDefinition& index) {
    if (!Allows<"indexrelid">(object.header.oid) ||
        !Allows<"indrelid">(object.header.parent)) {
      return;
    }
    const auto& relation = View().Get(object.header.parent);
    Emit<kIndex>({
      .relation = relation,
      .index = &object,
      .attnums = IndexAttnums(Context(), object, relation),
      .keys = index.keys.size(),
    });
  }
};

}  // namespace

constinit const SystemTable gPgIndex = SystemTableOf<PgIndex>();

}  // namespace sdb::pg
