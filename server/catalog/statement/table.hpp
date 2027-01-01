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

#include <absl/strings/str_cat.h>

#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/change.hpp"

namespace sdb::catalog {

const Column* ColumnNamed(const TableDefinition& table,
                          std::string_view name) noexcept;
const Column& RequireColumn(const Object& table, std::string_view name);
Oid RequireColumnOf(duckdb::ClientContext& context, const Object& relation,
                    std::string_view name);
const Constraint* ConstraintNamed(const TableDefinition& table,
                                  std::string_view name) noexcept;
const Constraint& RequireConstraint(const Object& table, std::string_view name,
                                    std::string_view place = "of relation");
const Constraint& ConstraintOfIndex(const Object& table, Oid index);

void CheckColumnIsNew(const Object& table, std::string_view name);
void CheckCodec(std::string_view column, const duckdb::LogicalType& type,
                duckdb::CompressionType codec, uint32_t level);

template<typename Taken>
std::string FirstFree(std::string_view stem, uint32_t& suffix, Taken&& taken) {
  for (;; ++suffix) {
    auto name = suffix == 0 ? std::string{stem} : absl::StrCat(stem, suffix);
    if (!taken(name)) {
      return name;
    }
  }
}

template<typename Taken>
std::string FirstFree(std::string_view stem, Taken&& taken) {
  uint32_t suffix = 0;
  return FirstFree(stem, suffix, taken);
}

std::string FreeRelationName(const Change& change, Oid schema,
                             std::string_view stem);
void NameConstraints(const Change& change, const Header& header,
                     TableDefinition& table);

void RenameColumn(Change& change, const Object& table, const Column& column,
                  const std::string& new_name);
void RenameConstraint(Change& change, const Object& table,
                      const Constraint& constraint, std::string new_name);
[[noreturn]] void ThrowCannotTruncate(const Object& table,
                                      const Object* referencing);

void TakeSessionValue(duckdb::ClientContext& context, Options& options,
                      std::string_view name);
void RefuseOptionOfTable(std::string_view name);
Options NewDatabaseOptions(duckdb::ClientContext& context,
                           const Options& given);
Options NewTableOptions(duckdb::ClientContext& context,
                        const Options& of_database, const Options& given);
void SetTableOption(duckdb::ClientContext& context, Options& options,
                    std::string_view name, const duckdb::Value& value);
void ResetTableOption(duckdb::ClientContext& context, Options& options,
                      std::string_view name);

}  // namespace sdb::catalog
