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

#pragma once

#include <array>
#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/parser/parsed_expression.hpp>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "catalog/builtin.h"
#include "catalog/definition.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/print.h"
#include "catalog/view.h"
#include "pg/catalog/utils/lookup.h"
#include "pg/catalog/utils/session.h"

namespace sdb::pg {

inline constexpr std::array<std::string_view, 3> kSequenceColumns{
  "last_value", "log_cnt", "is_called"};

std::span<const catalog::ViewColumn> ViewColumns(duckdb::ClientContext& context,
                                                 const catalog::Object& view);

int16_t AttnumOf(const catalog::TableDefinition& table, catalog::Oid column);
int16_t AttnumOf(duckdb::ClientContext& context,
                 const catalog::Object& relation, catalog::Oid column);

inline auto AttnumsOf(const catalog::TableDefinition& table,
                      std::span<const catalog::Oid> columns) {
  return columns | std::views::transform([&table](catalog::Oid column) {
           return AttnumOf(table, column);
         });
}

std::vector<int16_t> AttnumsIn(const catalog::TableDefinition& table,
                               const duckdb::ParsedExpression& expression);

class Attnums final {
 public:
  int16_t Of(const catalog::TableDefinition& table, catalog::Oid column);
  auto Of(const catalog::TableDefinition& table,
          std::span<const catalog::Oid> columns) {
    return columns | std::views::transform([this, &table](catalog::Oid column) {
             return Of(table, column);
           });
  }

 private:
  static constexpr size_t kFew = 16;

  struct Place {
    catalog::Oid column = 0;
    int16_t attnum = 0;
  };

  const catalog::TableDefinition* _table = nullptr;
  std::vector<Place> _places;
};

bool HasDefault(const catalog::Column& column);

inline bool HasAttrdef(const catalog::Column& column) {
  return column.IsGenerated() || HasDefault(column);
}

std::string DefaultText(const catalog::Printer& printer,
                        const catalog::Column& column);

struct IndexElement {
  catalog::Oid column = 0;
  const duckdb::ParsedExpression* expression = nullptr;
};

std::vector<IndexElement> IndexElements(const catalog::IndexDefinition& index);
std::vector<int16_t> IndexAttnums(duckdb::ClientContext& context,
                                  const catalog::Object& index,
                                  const catalog::Object& relation);
std::vector<std::string> IndexAttributeNames(const catalog::CatalogView& view,
                                             const catalog::Object& index);
std::vector<std::string> KeyAttributeNames(const catalog::Object& table,
                                           const catalog::Constraint& key);

struct Attribute {
  std::string name;
  catalog::Oid oid = 0;
};

using AttributeKey = std::variant<std::string_view, int32_t>;

std::vector<Attribute> ComputedAttributes(const Session& session,
                                          const Relation& relation);

template<typename Each>
auto WithAttributes(const Session& session, const Relation& relation,
                    Each&& each) {
  const auto& object = *relation.object;
  if (!relation.key) {
    if (const auto* table = object.If<catalog::TableDefinition>()) {
      return each(table->columns);
    }
    if (const auto* system = object.If<catalog::SystemTableDefinition>()) {
      return each(system->columns);
    }
    if (object.header.kind == catalog::Kind::View) {
      return each(ViewColumns(*session.context, object));
    }
  }
  return each(ComputedAttributes(session, relation));
}

std::optional<catalog::Oid> FindAttribute(const Session& session,
                                          const Relation& relation,
                                          const AttributeKey& key);
std::optional<std::string> AttributeName(const Session& session,
                                         const Relation& relation,
                                         int32_t attnum);

const catalog::Constraint* FindConstraint(const catalog::TableDefinition& table,
                                          catalog::Oid oid);
std::optional<std::string_view> DomainConstraintName(
  const catalog::TypeDefinition& type, catalog::Oid oid);

}  // namespace sdb::pg
