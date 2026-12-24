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

#include "catalog/statement/table.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <iresearch/common/identifier.hpp>
#include <iresearch/common/type_visitor.hpp>
#include <iresearch/formats/column/codecs/codec_type.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/parser/expression/columnref_expression.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <utility>
#include <vector>

#include "catalog/names.h"
#include "catalog/references.h"
#include "catalog/statement/describe.h"
#include "catalog/statement/drop.h"
#include "catalog/tree.h"
#include "query/config.h"
#include "query/config_variable_names.h"
#include "search/scorer_options.h"

namespace sdb::catalog {
namespace {

struct TableOption {
  std::string_view name;
  bool alterable = false;
  bool of_database = false;
};

constexpr auto kTableOptions = std::to_array<TableOption>({
  {.name = kCompactionIntervalSetting, .alterable = true},
  {.name = kCompactionMaxSegmentsSetting, .alterable = true},
  {.name = kCompactionMaxSegmentsBytesSetting, .alterable = true},
  {.name = kCompactionFloorSegmentBytesSetting, .alterable = true},
  {.name = kSegmentMemoryMaxSetting},
  {.name = kRowGroupSizeSetting, .of_database = true},
  {.name = kBlockSizeSetting, .of_database = true},
  {.name = kOptimizeTopKSetting},
});

const TableOption* FindOption(std::string_view name) noexcept {
  const auto it =
    absl::c_find_if(kTableOptions, [&](const TableOption& option) {
      return option.name == name;
    });
  return it == kTableOptions.end() ? nullptr : &*it;
}

const TableOption& RequireOption(std::string_view name) {
  const auto* option = FindOption(name);
  if (!option) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unrecognized parameter \"", name, "\""));
  }
  return *option;
}

void RequireAlterable(const TableOption& option) {
  if (!option.alterable) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("option \"", option.name,
                            "\" cannot be changed with ALTER TABLE"));
  }
}

duckdb::Value CheckedOption(duckdb::ClientContext& context,
                            std::string_view name,
                            const duckdb::Value& value) {
  if (name == kOptimizeTopKSetting) {
    auto scorer = value.CastAs(context, duckdb::LogicalType::VARCHAR);
    search::ParseScorerExpression(nullptr, scorer.GetValue<std::string>());
    return scorer;
  }
  return connector::ValidateSetting(context, name, value);
}

irs::containers::FlatHashSet<duckdb::PhysicalType> LeafTypes(
  const duckdb::LogicalType& type) {
  irs::containers::FlatHashSet<duckdb::PhysicalType> leaves;
  const auto collect = [&](this const auto& self,
                           const duckdb::LogicalType& of) -> void {
    bool leaf = true;
    duckdb::TypeVisitor::AnyChild(
      of, [&](std::string_view, const duckdb::LogicalType& child) {
        leaf = false;
        self(child);
        return false;
      });
    if (leaf) {
      leaves.insert(of.InternalType());
    }
  };
  collect(type);
  return leaves;
}

template<typename Taken>
std::string FirstFree(std::string_view stem, Taken&& taken) {
  std::string name{stem};
  for (uint32_t suffix = 1; taken(name); ++suffix) {
    name = absl::StrCat(stem, suffix);
  }
  return name;
}

void RenameIn(StoredExpression& tree, Oid column, std::string_view name) {
  if (!tree || !Reads(*tree, column)) {
    return;
  }
  auto renamed = tree->Copy();
  VisitTree(*renamed,
            TreeVisitor{
              .expression =
                [&](duckdb::ParsedExpression& node) {
                  if (node.GetExpressionClass() !=
                      duckdb::ExpressionClass::COLUMN_REF) {
                    return;
                  }
                  auto& reference = node.Cast<duckdb::ColumnRefExpression>();
                  if (reference.column == column) {
                    reference.ColumnNamesMutable()[reference.column_part] =
                      duckdb::Identifier{name};
                  }
                },
              .relation = [](std::unique_ptr<duckdb::TableRef>&) {},
              .query = [](duckdb::QueryNode&) {},
            });
  tree = std::move(renamed);
}

[[noreturn]] void ThrowNoColumn(const Object& relation, std::string_view name) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                  ERR_MSG("column \"", name, "\" of relation \"",
                          relation.header.name, "\" does not exist"));
}

}  // namespace

const Column* ColumnNamed(const TableDefinition& table,
                          std::string_view name) noexcept {
  const auto it = absl::c_find_if(
    table.columns, [&](const Column& column) { return column.name == name; });
  return it == table.columns.end() ? nullptr : &*it;
}

const Column& RequireColumn(const Object& table, std::string_view name) {
  const auto* column = ColumnNamed(table.As<TableDefinition>(), name);
  if (!column) {
    ThrowNoColumn(table, name);
  }
  return *column;
}

Oid RequireColumnOf(duckdb::ClientContext& context, const Object& relation,
                    std::string_view name) {
  if (relation.header.kind == Kind::Table) {
    return RequireColumn(relation, name).oid;
  }
  if (relation.header.kind != Kind::View) {
    ThrowNoColumn(relation, name);
  }
  const auto columns = duckdb::Binder::ColumnsOfView(context, relation);
  const auto it = absl::c_find_if(
    columns, [&](const ViewColumn& column) { return column.name == name; });
  if (it == columns.end()) {
    ThrowNoColumn(relation, name);
  }
  if (it->oid == 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("column \"", name, "\" came after the view \"",
              relation.header.name, "\" was created"),
      ERR_HINT("Write the view again with CREATE OR REPLACE VIEW."));
  }
  return it->oid;
}

const Constraint* ConstraintNamed(const TableDefinition& table,
                                  std::string_view name) noexcept {
  const auto it = absl::c_find_if(
    table.constraints,
    [&](const Constraint& constraint) { return constraint.name == name; });
  return it == table.constraints.end() ? nullptr : &*it;
}

const Constraint& RequireConstraint(const Object& table,
                                    std::string_view name) {
  const auto* constraint = ConstraintNamed(table.As<TableDefinition>(), name);
  if (!constraint) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
                    ERR_MSG("constraint \"", name, "\" of relation \"",
                            table.header.name, "\" does not exist"));
  }
  return *constraint;
}

const Constraint& ConstraintOfIndex(const Object& table, Oid index) {
  const auto it =
    absl::c_find_if(table.As<TableDefinition>().constraints,
                    [&](const Constraint& constraint) {
                      return constraint.index == index;
                    });
  SDB_ASSERT(it != table.As<TableDefinition>().constraints.end());
  return *it;
}

void CheckColumnIsNew(const Object& table, std::string_view name) {
  if (ColumnNamed(table.As<TableDefinition>(), name)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                    ERR_MSG("column \"", name, "\" of relation \"",
                            table.header.name, "\" already exists"));
  }
}

void CheckCodec(std::string_view column, const duckdb::LogicalType& type,
                duckdb::CompressionType codec, uint32_t level) {
  const auto name =
    absl::AsciiStrToLower(duckdb::CompressionTypeToString(codec));
  if (!irs::codecs::IsCodec(codec)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Column \"", column, "\": unknown compression '",
                            name, "'"));
  }
  if (const uint32_t max = irs::codecs::MaxLevel(codec); level > max) {
    if (max == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Column \"", column, "\": compression '", name,
                              "' takes no compression_level"));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Column \"", column, "\": compression_level ", level,
              " is out of range for '", name, "' (1 to ", max, ")"));
  }
  if (codec == duckdb::CompressionType::COMPRESSION_AUTO) {
    return;
  }
  const auto leaves = LeafTypes(type);
  if (leaves.empty() ||
      !absl::c_all_of(leaves, [&](duckdb::PhysicalType physical) {
        return irs::codecs::Writes(codec, physical);
      })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("Can't compress column \"", column, "\" with type '",
              type.ToString(),
              "' (physical: ", magic_enum::enum_name(type.InternalType()),
              ") using compression type '",
              duckdb::CompressionTypeToString(codec), "'"));
  }
}

std::string FreeRelationName(const Change& change, Oid schema,
                             std::string_view stem) {
  const auto after = change.After();
  const auto& version = after.VersionOf(schema);
  return FirstFree(stem, [&](std::string_view name) {
    return version.Find(NameView{schema, NameSet::Relations, name}) != 0;
  });
}

void NameConstraints(const Change& change, const Header& header,
                     TableDefinition& table) {
  irs::containers::FlatHashSet<std::string> names;
  names.reserve(table.constraints.size());
  for (const auto& constraint : table.constraints) {
    if (!constraint.name.empty() && !names.insert(constraint.name).second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
        ERR_MSG("constraint \"", constraint.name, "\" for relation \"",
                header.name, "\" already exists"));
    }
  }
  const auto after = change.After();
  const auto& version = after.VersionOf(header.oid);
  const auto columns = NamesOfColumns(table);
  for (auto& constraint : table.constraints) {
    if (!constraint.name.empty()) {
      continue;
    }
    constraint.name =
      FirstFree(DefaultConstraintName(header, columns, constraint),
                [&](std::string_view name) {
                  if (names.contains(name)) {
                    return true;
                  }
                  const auto holder = constraint.IsKey()
                                        ? version.Find(NameView{
                                            header.parent, NameSet::Relations,
                                            name})
                                        : 0;
                  return holder != 0 &&
                         version.ObjectOfPart(holder) != header.oid;
                });
    names.insert(constraint.name);
  }
}

void RenameColumn(Change& change, const Object& table, const Column& column,
                  std::string new_name) {
  CheckColumnIsNew(table, new_name);
  RefuseUsedRowType(change, table);
  auto definition =
    std::make_shared<TableDefinition>(table.As<TableDefinition>());
  for (auto& other : definition->columns) {
    if (other.oid == column.oid) {
      other.name = new_name;
    }
    RenameIn(other.value, column.oid, new_name);
  }
  for (auto& constraint : definition->constraints) {
    RenameIn(constraint.check, column.oid, new_name);
  }
  for (auto& key : definition->sort) {
    RenameIn(key.expression, column.oid, new_name);
  }
  change.Put(table, std::move(definition));
}

void RenameConstraint(Change& change, const Object& table,
                      const Constraint& constraint, std::string new_name) {
  auto definition =
    std::make_shared<TableDefinition>(table.As<TableDefinition>());
  if (ConstraintNamed(*definition, new_name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
      ERR_MSG("constraint \"", new_name, "\" for relation \"",
              table.header.name, "\" already exists"));
  }
  for (auto& other : definition->constraints) {
    if (other.oid == constraint.oid) {
      other.name = std::move(new_name);
      break;
    }
  }
  change.PutNamed({table.header, std::move(definition), table.running});
}

void RefuseUsedRowType(const Change& change, const Object& table) {
  const auto row_type = table.As<TableDefinition>().row_type;
  if (row_type == 0) {
    return;
  }
  const auto& view = change.View();
  const auto refuse_users_of = [&](Oid type) {
    view.ForEachReference(type, [&](const ReferenceKey& key) {
      const auto* user = change.Find(key.object);
      const auto* definition = user ? user->If<TableDefinition>() : nullptr;
      const auto* column =
        definition ? ColumnOf(*definition, key.part) : nullptr;
      if (column && column->content != Column::Content::Virtual &&
          Uses(view, column->type, table.header.oid)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("cannot alter table \"", table.header.name,
                  "\" because column \"", user->header.name, ".", column->name,
                  "\" uses its row type"));
      }
    });
  };
  refuse_users_of(row_type);
  refuse_users_of(table.As<TableDefinition>().array_type);
}

void TakeSessionValue(duckdb::ClientContext& context, Options& options,
                      std::string_view name) {
  const auto setting =
    name == kBlockSizeSetting ? "default_block_size" : name;
  const auto* option = duckdb::DBConfig::GetOptionByName(setting);
  duckdb::Value value;
  if (option && name != kOptimizeTopKSetting &&
      context.TryGetCurrentSetting(setting, value) &&
      value != option->initial.value) {
    options.insert_or_assign(name, CheckedOption(context, name, value));
  }
}

void RefuseOptionOfTable(std::string_view name) {
  if (name == kSegmentDocsMaxSetting) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG(name, " does not apply to an index on a table"));
  }
  if (const auto* option = FindOption(name)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(name, " is a table option"),
      ERR_HINT(option->alterable ? "Change it with ALTER TABLE ... SET ("
                                 : "Set it in CREATE TABLE ... WITH (",
               name, " = ...)."));
  }
}

void ThrowCannotTruncate(const Object& table, const Object* referencing) {
  const auto& name = table.header.name;
  if (!referencing) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("cannot truncate a table referenced in a foreign key constraint"),
      ERR_DETAIL("Another table references \"", name, "\"."));
  }
  const auto& other = referencing->header.name;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("cannot truncate a table referenced in a foreign key constraint"),
    ERR_DETAIL("Table \"", other, "\" references \"", name, "\"."),
    ERR_HINT("Truncate table \"", other,
             "\" at the same time, or use TRUNCATE ... CASCADE."));
}

Options NewDatabaseOptions(duckdb::ClientContext& context,
                           const Options& given) {
  Options options;
  for (const auto& [name, value] : given) {
    if (!RequireOption(name).of_database) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("option \"", name, "\" belongs to a table"));
    }
    options.insert_or_assign(name, CheckedOption(context, name, value));
  }
  return options;
}

Options NewTableOptions(duckdb::ClientContext& context,
                        const Options& of_database, const Options& given) {
  Options options;
  for (const auto& [name, value] : given) {
    RequireOption(name);
    options.insert_or_assign(name, CheckedOption(context, name, value));
  }
  for (const auto& option : kTableOptions) {
    if (options.contains(option.name)) {
      continue;
    }
    if (const auto it = of_database.find(option.name);
        option.of_database && it != of_database.end()) {
      options.insert_or_assign(option.name, it->second);
      continue;
    }
    TakeSessionValue(context, options, option.name);
  }
  return options;
}

void SetTableOption(duckdb::ClientContext& context, Options& options,
                    std::string_view name, const duckdb::Value& value) {
  RequireAlterable(RequireOption(name));
  options.insert_or_assign(name, CheckedOption(context, name, value));
}

void ResetTableOption(duckdb::ClientContext& context, Options& options,
                      std::string_view name) {
  RequireAlterable(RequireOption(name));
  options.erase(name);
  TakeSessionValue(context, options, name);
}

}  // namespace sdb::catalog
