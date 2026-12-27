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

#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <utility>

#include "server/catalog/kind.hpp"
#include "server/catalog/system/builtin_functions.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/system/table.hpp"
#include "server/catalog/types/mapping.hpp"

namespace sdb::pg {

#include "server/catalog/system/generated/table_declarations.gen.inc"
#include "server/catalog/system/generated/tables.gen.inc"

inline constexpr catalog::Kind kRelations[] = {
  catalog::Kind::Table,         catalog::Kind::View,
  catalog::Kind::Index,         catalog::Kind::Type,
  catalog::Kind::SystemTable,   catalog::Kind::Sequence,
  catalog::Kind::PropertyGraph,
};
inline constexpr catalog::Kind kTables[] = {catalog::Kind::Table};
inline constexpr catalog::Kind kTypes[] = {catalog::Kind::Type};
inline constexpr catalog::Kind kSequences[] = {catalog::Kind::Sequence};
inline constexpr catalog::Kind kFunctions[] = {catalog::Kind::Function};
inline constexpr catalog::Kind kSchemas[] = {catalog::Kind::Schema};
inline constexpr catalog::Kind kDictionaries[] = {catalog::Kind::Dictionary};
inline constexpr catalog::Kind kDatabases[] = {catalog::Kind::Database};
inline constexpr catalog::Kind kRoles[] = {catalog::Kind::Role};
inline constexpr catalog::Kind kSubscriptions[] = {catalog::Kind::Subscription};
inline constexpr catalog::Kind kPropertyGraphs[] = {
  catalog::Kind::PropertyGraph};

inline constexpr auto kOid = [](const catalog::Object& object) {
  return object.header.oid;
};
inline constexpr auto kName = [](const catalog::Object& object) {
  return SystemStableText{object.header.name};
};
inline constexpr auto kSchema = [](const catalog::Object& object,
                                   SystemScan& scan) {
  return scan.SchemaOf(object);
};
inline constexpr auto kOwner = [](const catalog::Object& object,
                                  SystemScan& scan) {
  return scan.OwnerOf(object);
};
inline constexpr auto kAcl = [](const catalog::Object& object,
                                SystemScan& scan) {
  return scan.AclOf(object);
};

template<auto Value>
inline constexpr auto kAlways = [](const auto&) { return Value; };

template<const auto& Rows>
SystemRows<std::ranges::range_value_t<decltype(Rows)>> LoadStatic(
  duckdb::ClientContext&) {
  return {Rows};
}

template<const auto& RowShape, auto Load,
         duckdb::idx_t Rows = SystemScan::kRows>
class ArrayTable final : public SystemTableScan<SystemShapeOf<RowShape>::kSql> {
  using Item = std::remove_const_t<typename SystemShapeOf<RowShape>::Context>;

 public:
  using SystemTableScan<SystemShapeOf<RowShape>::kSql>::SystemTableScan;

  static constexpr duckdb::idx_t kRows = Rows;

  static constexpr std::tuple kSources{ArraySource<Item>{Load, {}, {}}};

  void Row(const Item& row) { this->template Emit<RowShape>(row); }
};

template<const auto& RowShape, const auto& Rows>
using StaticTable = ArrayTable<RowShape, &LoadStatic<Rows>, std::size(Rows)>;

inline SystemRows<BuiltinFunction> LoadBuiltins(duckdb::ClientContext&) {
  return BuiltinFunctions::Get().All();
}

inline constexpr auto kBuiltinsByOid =
  SortedBy<BuiltinFunction, &BuiltinFunction::oid>;

}  // namespace sdb::pg
