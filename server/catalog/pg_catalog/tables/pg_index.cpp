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

#include "server/catalog/definition/print.hpp"
#include "server/catalog/system/array_table.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/types.hpp"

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
  std::vector<int16_t>& attnums;
  const Constraint* key = nullptr;
  const Object* index = nullptr;
  mutable bool has_attnums = false;

  const catalog::IndexDefinition& Definition() const {
    return index->As<catalog::IndexDefinition>();
  }
  size_t Keys() const {
    return key ? key->columns.size() : Definition().keys.size();
  }
  size_t Columns() const {
    return key ? Keys() : Keys() + Definition().included.size();
  }
  std::span<const int16_t> Attnums() const {
    if (!std::exchange(has_attnums, true)) {
      if (key) {
        attnums.assign_range(
          AttnumsOf(relation.As<catalog::TableDefinition>(), key->columns));
      } else {
        attnums.assign_range(IndexAttnums(*index, relation));
      }
    }
    return attnums;
  }
};

template<typename T>
constexpr auto kZeros = [](const auto& row) {
  return std::views::repeat(T{}, static_cast<std::ptrdiff_t>(row.Keys()));
};

constexpr std::tuple kIndexColumns{
  Col<"indrelid">([](const auto& row) { return row.relation.header.oid; }),
  Col<"indnatts">([](const auto& row) { return row.Columns(); }),
  Col<"indnkeyatts">([](const auto& row) { return row.Keys(); }),
  Col<"indkey">([](const auto& row) -> std::span<const int16_t> {
    if (row.relation.header.kind == Kind::View) {
      return {};
    }
    return row.Attnums();
  }),
  Col<"indcollation">([](const auto& row) {
    const auto* table = row.relation.template If<catalog::TableDefinition>();
    return row.Attnums() | std::views::take(row.Keys()) |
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
    Col<"indimmediate">(
      [](const auto& row) { return !row.key->IsDeferrable(); }),
    kIndexColumns);

  static constexpr auto kIndex = Shape<kSql, const IndexRow>(
    Col<"indexrelid">([](const auto& row) { return row.index->header.oid; }),
    Col<"indisunique">([](const auto& row) { return row.Definition().unique; }),
    Col<"indimmediate">(kAlways<true>), kIndexColumns,
    Col<"indexprs">(
      [](const auto& row, SystemScan& scan) -> std::optional<std::string> {
        const auto printer = scan.PrinterForReader();
        std::string texts;
        for (const auto element : IndexElements(row.Definition())) {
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
        return scan.PrinterForReader().Expression(*predicate);
      }));

  void Row(const Object& object, const catalog::TableDefinition& table) {
    if (!Allows<"indrelid">(object.header.oid)) {
      return;
    }
    for (const auto& constraint : table.constraints) {
      if (constraint.index != 0) {
        Emit<kKey>(
          {.relation = object, .attnums = _attnums, .key = &constraint});
      }
    }
  }

  void Row(const Object& object, const catalog::IndexDefinition&) {
    if (!Allows<"indexrelid">(object.header.oid) ||
        !Allows<"indrelid">(object.header.parent)) {
      return;
    }
    Emit<kIndex>({
      .relation = View().Get(object.header.parent),
      .attnums = _attnums,
      .index = &object,
    });
  }

 private:
  std::vector<int16_t> _attnums;
};

}  // namespace

constinit const SystemTable gPgIndex = SystemTableOf<PgIndex>();

}  // namespace sdb::pg
