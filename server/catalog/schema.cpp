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

#include "catalog/schema.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/collate_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/coordinate_system_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/index_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/macro_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/pragma_function_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/struct_field_remap.hpp>
#include <iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/type_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/view_catalog_entry.hpp>
#include <iresearch/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <iresearch/catalog/entry_lookup_info.hpp>
#include <iresearch/common/exception/catalog_exception.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/main/attached_database.hpp>
#include <iresearch/main/client_data.hpp>
#include <iresearch/main/database_manager.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/alter_scalar_function_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/parser/parsed_data/create_aggregate_function_info.hpp>
#include <iresearch/parser/parsed_data/create_collation_info.hpp>
#include <iresearch/parser/parsed_data/create_coordinate_system_info.hpp>
#include <iresearch/parser/parsed_data/create_copy_function_info.hpp>
#include <iresearch/parser/parsed_data/create_index_info.hpp>
#include <iresearch/parser/parsed_data/create_macro_info.hpp>
#include <iresearch/parser/parsed_data/create_pragma_function_info.hpp>
#include <iresearch/parser/parsed_data/create_scalar_function_info.hpp>
#include <iresearch/parser/parsed_data/create_schema_info.hpp>
#include <iresearch/parser/parsed_data/create_sequence_info.hpp>
#include <iresearch/parser/parsed_data/create_table_function_info.hpp>
#include <iresearch/parser/parsed_data/create_type_info.hpp>
#include <iresearch/parser/parsed_data/create_view_info.hpp>
#include <iresearch/parser/parsed_data/create_window_function_info.hpp>
#include <iresearch/parser/parsed_data/drop_info.hpp>
#include <iresearch/planner/parsed_data/bound_create_table_info.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <ranges>
#include <span>
#include <vector>

#include "catalog/base_catalog.h"
#include "catalog/dependency.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/entry/job.h"
#include "catalog/entry/search_table.h"
#include "catalog/entry/tokenizer.h"
#include "catalog/record.h"
#include "catalog/transaction.h"
#include "jobs/scheduler.h"
#include "pg/connection_context.h"
#include "pg/tsdictionary.h"

namespace sdb::catalog {
namespace {

bool IsRelation(duckdb::CatalogType type) {
  switch (type) {
    case duckdb::CatalogType::TABLE_ENTRY:
    case duckdb::CatalogType::VIEW_ENTRY:
    case duckdb::CatalogType::INDEX_ENTRY:
    case duckdb::CatalogType::SEQUENCE_ENTRY:
    case duckdb::CatalogType::TYPE_ENTRY:
      return true;
    default:
      return false;
  }
}

bool ChangesReturnType(const duckdb::CatalogEntry& current,
                       const duckdb::CreateInfo& info) {
  const auto& existing = current.Cast<duckdb::MacroCatalogEntry>().macros;
  return absl::c_any_of(info.Cast<duckdb::CreateMacroInfo>().macros,
                        [&](const auto& macro) {
                          const auto parameters = macro->ParameterTypes();
                          return absl::c_any_of(existing, [&](const auto& old) {
                            return old->ParameterTypes() == parameters &&
                                   old->return_types != macro->return_types;
                          });
                        });
}

[[noreturn]] void ThrowFunctionExists(const Schema& schema,
                                      const duckdb::Identifier& name,
                                      const duckdb::MacroFunction& overload) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
    ERR_MSG(
      "function ", name.GetIdentifierName(), "(",
      duckdb::MacroFunction::ParameterTypesToString(overload.ParameterTypes()),
      ") already exists in schema \"", schema.name.GetIdentifierName(), "\""));
}

bool IsMacro(const duckdb::CatalogEntry& entry) {
  return entry.type == duckdb::CatalogType::MACRO_ENTRY ||
         entry.type == duckdb::CatalogType::TABLE_MACRO_ENTRY;
}

bool MoveOverload(Schema& schema, Schema& target_schema,
                  duckdb::CatalogTransaction transaction,
                  duckdb::CatalogEntry& entry, duckdb::idx_t overload_oid,
                  const duckdb::Identifier& new_name) {
  if (!overload_oid || !IsMacro(entry)) {
    return false;
  }
  const auto& function = entry.Cast<duckdb::MacroCatalogEntry>();
  auto target = target_schema.Set(entry.type).Get(transaction, new_name);
  if (function.macros.size() == 1 && !target) {
    return false;
  }
  if (target && target->type != entry.type) {
    ThrowEntryExists(entry.type, new_name);
  }
  auto source = function.GetSerializedInfo();
  auto& source_macros = source->Cast<duckdb::CreateMacroInfo>().macros;
  const auto source_it = absl::c_find_if(source_macros, [&](const auto& macro) {
    return function.OverloadOid(*macro) == overload_oid;
  });
  if (source_it == source_macros.end()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("function with OID ", overload_oid, " does not exist"));
  }
  RefuseDependents(transaction, entry,
                   [](const duckdb::CatalogEntry&) { return true; });
  auto moved = std::move(*source_it);
  source_macros.erase(source_it);
  const bool held_entry_oid = !moved->oid;
  moved->permissions = function.OverloadPermissions(*moved);
  moved->comment = function.OverloadComment(*moved);
  moved->oid = overload_oid;
  std::unique_ptr<duckdb::CreateInfo> destination;
  if (target) {
    destination = target->GetSerializedInfo();
    auto& macros = destination->Cast<duckdb::CreateMacroInfo>().macros;
    const auto types = moved->ParameterTypes();
    if (absl::c_any_of(macros, [&](const auto& macro) {
          return macro->HasParameterTypes(types);
        })) {
      ThrowFunctionExists(target_schema, new_name, *moved);
    }
    macros.push_back(std::move(moved));
    destination->on_conflict = duckdb::OnCreateConflict::ALTER_ON_CONFLICT;
  } else {
    destination = function.GetInfo();
    auto& macro_info = destination->Cast<duckdb::CreateMacroInfo>();
    macro_info.SetQualifiedName(target_schema.GetQualifiedName(new_name));
    macro_info.permissions = moved->permissions;
    macro_info.comment = moved->comment;
    macro_info.macros.clear();
    macro_info.macros.push_back(std::move(moved));
  }
  if (source_macros.empty() || held_entry_oid) {
    schema.Drop(transaction, entry);
  }
  if (!source_macros.empty()) {
    if (held_entry_oid) {
      source->oid = 0;
    } else {
      source->on_conflict = duckdb::OnCreateConflict::ALTER_ON_CONFLICT;
    }
    schema.CreateFunction(transaction,
                          source->Cast<duckdb::CreateFunctionInfo>());
  }
  target_schema.CreateFunction(transaction,
                               destination->Cast<duckdb::CreateFunctionInfo>());
  return true;
}

void Reown(duckdb::CatalogTransaction transaction, Schema& schema,
           duckdb::CatalogType type, const duckdb::Identifier& name,
           const duckdb::AlterPermissionsInfo& info) {
  duckdb::AlterPermissionsInfo reown{type, schema.GetQualifiedName(name)};
  reown.new_owner = info.new_owner;
  reown.new_owner_id = info.new_owner_id;
  schema.Alter(transaction, reown);
}

void ReownDependents(duckdb::CatalogTransaction transaction, Schema& schema,
                     duckdb::CatalogEntry& relation,
                     const duckdb::AlterPermissionsInfo& info) {
  for (auto& owned : OwnedEntries(transaction, relation)) {
    auto& sequence = owned.get();
    if (sequence.type == duckdb::CatalogType::SEQUENCE_ENTRY) {
      Reown(transaction, sequence.ParentSchema(transaction).Cast<Schema>(),
            duckdb::CatalogType::SEQUENCE_ENTRY, sequence.name, info);
    }
  }
  std::vector<std::reference_wrapper<duckdb::CatalogEntry>> indexes;
  schema.Set(duckdb::CatalogType::INDEX_ENTRY)
    .Scan(transaction, [&](duckdb::CatalogEntry& index) {
      if (index.Cast<duckdb::IndexCatalogEntry>().table_oid == relation.oid) {
        indexes.emplace_back(index);
      }
    });
  for (auto& index : indexes) {
    for (auto& owned : OwnedEntries(transaction, index)) {
      auto& job = owned.get();
      if (job.type == duckdb::CatalogType::JOB_ENTRY) {
        Reown(transaction, job.ParentSchema(transaction).Cast<Schema>(),
              duckdb::CatalogType::JOB_ENTRY, job.name, info);
      }
    }
    Reown(transaction, schema, duckdb::CatalogType::INDEX_ENTRY,
          index.get().name, info);
  }
}

void ResolveDependencyOids(duckdb::CatalogTransaction transaction,
                           duckdb::Catalog& catalog,
                           duckdb::CatalogEntry& entry) {
  if (entry.type == duckdb::CatalogType::SCHEMA_ENTRY) {
    return;
  }
  auto& dependencies = entry.Cast<duckdb::StandardEntry>().dependencies;
  if (absl::c_none_of(dependencies.Set(),
                      [](const duckdb::LogicalDependency& dependency) {
                        return dependency.oid == 0;
                      })) {
    return;
  }
  duckdb::LogicalDependencyList resolved;
  for (auto dependency : dependencies.Set()) {
    if (dependency.oid == 0 && !dependency.entry.schema_path.empty() &&
        (dependency.catalog.empty() ||
         dependency.catalog.GetIdentifierName() ==
           catalog.GetName().GetIdentifierName())) {
      const auto name = duckdb::QualifiedName::FromCatalogSchema(
        catalog.GetName(), dependency.entry.schema_path, dependency.entry.name);
      if (auto schema = catalog.Cast<BaseCatalog>().LookupSchema(
            transaction,
            duckdb::EntryLookupInfo{duckdb::CatalogType::SCHEMA_ENTRY,
                                    name.Parent()},
            duckdb::OnEntryNotFound::RETURN_NULL)) {
        if (const auto subject = schema->Cast<Schema>()
                                   .Set(dependency.entry.type)
                                   .Get(transaction, dependency.entry.name)) {
          dependency.oid = subject->oid;
        }
      }
    }
    resolved.AddDependency(dependency);
  }
  dependencies = std::move(resolved);
}

bool ChangesStructField(const duckdb::AlterInfo& info) {
  if (info.type != duckdb::AlterType::ALTER_TABLE) {
    return false;
  }
  switch (info.Cast<duckdb::AlterTableInfo>().alter_table_type) {
    case duckdb::AlterTableType::ADD_FIELD:
    case duckdb::AlterTableType::REMOVE_FIELD:
    case duckdb::AlterTableType::RENAME_FIELD:
      return true;
    default:
      return false;
  }
}

std::unique_ptr<duckdb::AlterInfo> StructFieldRetype(
  const duckdb::TableCatalogEntry& table, const duckdb::AlterTableInfo& alter) {
  duckdb::StructFieldRemap remap;
  duckdb::Identifier column;
  bool tolerate_missing = false;
  switch (alter.alter_table_type) {
    case duckdb::AlterTableType::ADD_FIELD: {
      const auto& add = alter.Cast<duckdb::AddFieldInfo>();
      column = add.column_path[0];
      const auto& definition = table.GetColumn(table.GetColumnIndex(column));
      remap = duckdb::BuildAddFieldRemap(definition.Type(), definition.Name(),
                                         add.column_path, add.new_field);
      tolerate_missing = add.if_field_not_exists;
      break;
    }
    case duckdb::AlterTableType::REMOVE_FIELD: {
      const auto& remove = alter.Cast<duckdb::RemoveFieldInfo>();
      column = remove.column_path[0];
      const auto index = table.GetColumnIndex(column, remove.if_column_exists);
      if (!index.IsValid()) {
        return nullptr;
      }
      remap = duckdb::BuildRemoveFieldRemap(table.GetColumn(index).Type(),
                                            remove.column_path);
      tolerate_missing = remove.if_column_exists;
      break;
    }
    default: {
      const auto& rename = alter.Cast<duckdb::RenameFieldInfo>();
      column = rename.column_path[0];
      remap = duckdb::BuildRenameFieldRemap(
        table.GetColumn(table.GetColumnIndex(column)).Type(),
        rename.column_path, rename.new_name.GetIdentifierName());
      break;
    }
  }
  if (remap.error.HasError()) {
    if (tolerate_missing) {
      return nullptr;
    }
    remap.error.Throw();
  }
  return std::make_unique<duckdb::ChangeColumnTypeInfo>(
    alter.GetAlterEntryData(), std::vector<duckdb::Identifier>{column},
    std::move(remap.new_type), std::move(remap.remap_expression));
}

void OwnSequence(duckdb::SequenceCatalogEntry& sequence,
                 duckdb::TableCatalogEntry& table,
                 const duckdb::Identifier& column) {
  duckdb::LogicalDependency dependency{table};
  dependency.owned_by = true;
  dependency.subdependencies.insert(
    duckdb::SubDependency{duckdb::AlterTableType::REMOVE_COLUMN, column});
  sequence.dependencies.AddDependency(dependency);
  if (const auto oid = table.GetColumn(column).CatalogOid()) {
    sequence.owner_column = oid;
  }
}

}  // namespace

SchemaSets::SchemaSets(bool case_sensitive, OidIndex& oids)
  : tables{case_sensitive, oids, 0, true},
    indexes{case_sensitive, oids, 0, true},
    table_functions{case_sensitive, oids, 0, true},
    copy_functions{case_sensitive, oids, 0, true},
    pragma_functions{case_sensitive, oids, 0, true},
    functions{case_sensitive, oids, 0, true},
    sequences{case_sensitive, oids, 0, true},
    collations{case_sensitive, oids, 0, true},
    coordinate_systems{case_sensitive, oids, 0, true},
    types{case_sensitive, oids, 0, true},
    tokenizers{case_sensitive, oids, 0, true},
    jobs{case_sensitive, oids, 0, true},
    schemas{case_sensitive, oids, 0, true} {}

Schema::Schema(duckdb::Catalog& catalog, duckdb::CreateSchemaInfo& info,
               duckdb::optional_ptr<duckdb::SchemaCatalogEntry> parent,
               std::shared_ptr<SchemaSets> sets,
               std::shared_ptr<duckdb::SchemaInfo> schema_info)
  : duckdb::SchemaCatalogEntry{catalog, info, parent, std::move(schema_info)},
    _sets{std::move(sets)} {
  if (!_sets) {
    _sets = std::make_shared<SchemaSets>(catalog.IsCaseSensitive(),
                                         catalog.Cast<BaseCatalog>().Oids());
  }
}

std::unique_ptr<duckdb::CatalogEntry> Schema::AlterEntry(
  duckdb::CatalogTransaction transaction, duckdb::AlterInfo& info) {
  auto create = GetInfo();
  auto& schema_info = create->Cast<duckdb::CreateSchemaInfo>();
  if (const auto new_name = info.GetNewName()) {
    schema_info.SetQualifiedName(
      duckdb::QualifiedName{{*new_name}, duckdb::Identifier{}});
  }
  if (info.type == duckdb::AlterType::SET_COMMENT) {
    schema_info.comment = info.Cast<duckdb::SetCommentInfo>().comment_value;
  }
  if (info.type == duckdb::AlterType::ALTER_PERMISSIONS) {
    info.Cast<duckdb::AlterPermissionsInfo>().ApplyTo(schema_info.permissions,
                                                      type, nullptr);
  }
  auto result = std::make_unique<Schema>(catalog, schema_info, nullptr, _sets,
                                         GetSchemaInfo());
  result->_inherited = _inherited;
  return result;
}

EntrySet& Schema::Set(duckdb::CatalogType type) {
  auto& sets = *_sets;
  switch (type) {
    case duckdb::CatalogType::VIEW_ENTRY:
    case duckdb::CatalogType::TABLE_ENTRY:
      return sets.tables;
    case duckdb::CatalogType::INDEX_ENTRY:
      return sets.indexes;
    case duckdb::CatalogType::TABLE_FUNCTION_ENTRY:
    case duckdb::CatalogType::TABLE_MACRO_ENTRY:
      return sets.table_functions;
    case duckdb::CatalogType::COPY_FUNCTION_ENTRY:
      return sets.copy_functions;
    case duckdb::CatalogType::PRAGMA_FUNCTION_ENTRY:
      return sets.pragma_functions;
    case duckdb::CatalogType::AGGREGATE_FUNCTION_ENTRY:
    case duckdb::CatalogType::SCALAR_FUNCTION_ENTRY:
    case duckdb::CatalogType::MACRO_ENTRY:
    case duckdb::CatalogType::WINDOW_FUNCTION_ENTRY:
      return sets.functions;
    case duckdb::CatalogType::SEQUENCE_ENTRY:
      return sets.sequences;
    case duckdb::CatalogType::COLLATION_ENTRY:
      return sets.collations;
    case duckdb::CatalogType::COORDINATE_SYSTEM_ENTRY:
      return sets.coordinate_systems;
    case duckdb::CatalogType::TYPE_ENTRY:
      return sets.types;
    case duckdb::CatalogType::TOKENIZER_ENTRY:
      return sets.tokenizers;
    case duckdb::CatalogType::JOB_ENTRY:
      return sets.jobs;
    case duckdb::CatalogType::SCHEMA_ENTRY:
      return sets.schemas;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unsupported catalog type ", duckdb::CatalogTypeToString(type),
                " in schema ", name.GetIdentifierName()));
  }
}

std::vector<EntrySet*> Schema::SiblingSets(duckdb::CatalogType type) {
  using enum duckdb::CatalogType;
  if (type == TYPE_ENTRY) {
    return {&_sets->tables};
  }
  std::vector<EntrySet*> sets;
  for (auto* set : {&_sets->tables, &_sets->indexes, &_sets->sequences}) {
    if (set != &Set(type)) {
      sets.push_back(set);
    }
  }
  if (type == TABLE_ENTRY || type == VIEW_ENTRY) {
    sets.push_back(&_sets->types);
  }
  return sets;
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::SiblingEntry(
  duckdb::CatalogTransaction transaction, duckdb::CatalogType type,
  const duckdb::Identifier& name, bool types) {
  if (!catalog.IsCaseSensitive() || !IsRelation(type)) {
    return nullptr;
  }
  for (auto* set : SiblingSets(type)) {
    if (set == &_sets->types && !types) {
      continue;
    }
    if (auto taken = set->Get(transaction, name)) {
      return taken;
    }
  }
  return nullptr;
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::NamespaceEntry(
  duckdb::CatalogTransaction transaction, duckdb::CatalogType type,
  const duckdb::Identifier& name) {
  if (auto entry = Set(type).Get(transaction, name)) {
    return entry;
  }
  return SiblingEntry(transaction, type, name, false);
}

void Schema::CheckRelationName(duckdb::CatalogTransaction transaction,
                               duckdb::CatalogType type,
                               const duckdb::Identifier& entry_name) {
  if (auto taken = SiblingEntry(transaction, type, entry_name, true)) {
    ThrowEntryExists(
      type == duckdb::CatalogType::TYPE_ENTRY ? type : taken->type, entry_name);
  }
  if (!catalog.IsCaseSensitive() || !IsRelation(type)) {
    return;
  }
  for (auto* set : SiblingSets(type)) {
    set->CheckNameWritable(transaction, entry_name);
  }
}

void Schema::CheckRoutineName(
  duckdb::CatalogTransaction transaction, duckdb::CatalogType type,
  const duckdb::Identifier& name,
  const std::vector<std::unique_ptr<duckdb::MacroFunction>>& overloads) {
  using enum duckdb::CatalogType;
  if (!catalog.IsCaseSensitive() || Transactions::Get().Replaying()) {
    return;
  }
  SDB_IF_FAILURE("routine_signature_clash_unchecked") { return; }
  auto& sibling = Set(type == MACRO_ENTRY ? TABLE_MACRO_ENTRY : MACRO_ENTRY);
  sibling.CheckNameWritable(transaction, name);
  const auto taken = sibling.Get(transaction, name);
  if (!taken) {
    return;
  }
  const auto& routine = taken->Cast<duckdb::MacroCatalogEntry>();
  for (const auto& overload : overloads) {
    const auto types = overload->ParameterTypes();
    if (absl::c_any_of(routine.macros, [&](const auto& other) {
          return other->HasParameterTypes(types);
        })) {
      ThrowFunctionExists(*this, name, *overload);
    }
  }
}

void Schema::CheckRoutineName(duckdb::CatalogTransaction transaction,
                              const duckdb::CatalogEntry& entry,
                              const duckdb::Identifier& name) {
  if (IsMacro(entry)) {
    CheckRoutineName(transaction, entry.type, name,
                     entry.Cast<duckdb::MacroCatalogEntry>().macros);
  }
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::Add(
  duckdb::CatalogTransaction transaction,
  std::unique_ptr<duckdb::CatalogEntry> entry,
  duckdb::OnCreateConflict on_conflict) {
  DeclareModified(transaction, catalog);
  const auto type = entry->type;
  const auto entry_name = entry->name;
  auto& set = Set(type);
  if (on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT ||
      on_conflict == duckdb::OnCreateConflict::REPLACE_ON_CONFLICT) {
    auto old = NamespaceEntry(transaction, type, entry_name);
    if (old && on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT) {
      return nullptr;
    }
    if (old) {
      if (type != duckdb::CatalogType::SCHEMA_ENTRY &&
          entry->Cast<duckdb::StandardEntry>().dependencies.Contains(*old)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_OBJECT_DEFINITION),
          ERR_MSG("CREATE OR REPLACE is not allowed to depend on itself"));
      }
      if (old->type != type) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
          ERR_MSG("Existing object ",
                  duckdb::SQLQuotedIdentifier::ToString(entry_name),
                  " is of type ", duckdb::CatalogTypeToString(old->type),
                  ", trying to replace with type ",
                  duckdb::CatalogTypeToString(type)));
      }
      entry->permissions = old->permissions;
      if (!old->internal) {
        DropDependents(transaction, *old, false);
      }
      Drop(transaction, *old);
    }
  }
  CheckRelationName(transaction, type, entry_name);
  CheckRoutineName(transaction, *entry, entry_name);
  ResolveDependencyOids(transaction, catalog, *entry);
  auto* result = entry.get();
  if (!set.Create(transaction, std::move(entry))) {
    if (on_conflict == duckdb::OnCreateConflict::ERROR_ON_CONFLICT) {
      const auto existing = set.Get(transaction, entry_name);
      ThrowEntryExists(existing ? existing->type : type, entry_name);
    }
    return nullptr;
  }
  result->SetAsRoot(&transaction, nullptr);
  return result;
}

bool Schema::AlterExisting(duckdb::CatalogTransaction transaction,
                           duckdb::CreateInfo& info,
                           const duckdb::Identifier& entry_name) {
  if (info.on_conflict != duckdb::OnCreateConflict::ALTER_ON_CONFLICT) {
    return false;
  }
  auto current = NamespaceEntry(transaction, info.type, entry_name);
  if (!current) {
    return false;
  }
  if (current->type != info.type) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("Existing object ",
              duckdb::SQLQuotedIdentifier::ToString(entry_name), " is of type ",
              duckdb::CatalogTypeToString(current->type),
              ", trying to replace with type ",
              duckdb::CatalogTypeToString(info.type)));
  }
  if (!current->internal && IsMacro(*current)) {
    const bool retyped = ChangesReturnType(*current, info);
    RefuseDependents(
      transaction, *current, [&](const duckdb::CatalogEntry& dependent) {
        return retyped || dependent.type == duckdb::CatalogType::INDEX_ENTRY;
      });
  }
  if (IsMacro(*current)) {
    CheckRoutineName(transaction, info.type, entry_name,
                     info.Cast<duckdb::CreateMacroInfo>().macros);
  }
  auto alter = info.GetAlterInfo();
  Alter(transaction, *alter);
  return true;
}

void Schema::Scan(duckdb::ClientContext& context, duckdb::CatalogType type,
                  const std::function<void(duckdb::CatalogEntry&)>& callback) {
  Scan(GetCatalogTransaction(context), type, callback);
}

void Schema::Scan(duckdb::CatalogTransaction transaction,
                  duckdb::CatalogType type,
                  const std::function<void(duckdb::CatalogEntry&)>& callback) {
  auto& own = Set(type);
  own.Scan(transaction, callback);
  for (const auto& inherited : _inherited) {
    if (!inherited.types_only && Inherits(inherited, type)) {
      inherited.schema->Scan(transaction, type,
                             [&](duckdb::CatalogEntry& entry) {
                               if (!own.Get(transaction, entry.name)) {
                                 callback(entry);
                               }
                             });
    }
  }
}

void Schema::Scan(duckdb::CatalogType type,
                  const std::function<void(duckdb::CatalogEntry&)>& callback) {
  auto& own = Set(type);
  own.ScanCommitted(callback);
  for (const auto& inherited : _inherited) {
    if (!inherited.types_only && Inherits(inherited, type)) {
      inherited.schema->Scan(type, [&](duckdb::CatalogEntry& entry) {
        if (!own.GetCommitted(entry.name)) {
          callback(entry);
        }
      });
    }
  }
}

bool Schema::Inherits(const Inherited& inherited,
                      duckdb::CatalogType type) const {
  if (inherited.types_only) {
    return type == duckdb::CatalogType::TYPE_ENTRY;
  }
  switch (type) {
    case duckdb::CatalogType::INDEX_ENTRY:
    case duckdb::CatalogType::SEQUENCE_ENTRY:
    case duckdb::CatalogType::SCHEMA_ENTRY:
      return false;
    default:
      return true;
  }
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateIndex(
  duckdb::CatalogTransaction transaction, duckdb::CreateIndexInfo& info,
  duckdb::TableCatalogEntry& table) {
  duckdb::CatalogEntry& relation = table;
  return CreateIndex(transaction, info, relation);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateIndex(
  duckdb::CatalogTransaction transaction, duckdb::CreateIndexInfo& info,
  duckdb::CatalogEntry& relation) {
  if (info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT &&
      Set(duckdb::CatalogType::INDEX_ENTRY)
        .Get(transaction, info.GetIndexName())) {
    return nullptr;
  }
  info.table_oid = relation.oid;
  info.permissions.owner = relation.permissions.owner;
  auto index =
    catalog.Cast<BaseCatalog>().MakeIndex(transaction, *this, info, relation);
  return Add(transaction, std::move(index), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateFunction(
  duckdb::CatalogTransaction transaction, duckdb::CreateFunctionInfo& info) {
  if (AlterExisting(transaction, info, info.GetFunctionName())) {
    return nullptr;
  }
  std::unique_ptr<duckdb::StandardEntry> function;
  switch (info.type) {
    case duckdb::CatalogType::SCALAR_FUNCTION_ENTRY:
      function = std::make_unique<duckdb::ScalarFunctionCatalogEntry>(
        catalog, *this, info.Cast<duckdb::CreateScalarFunctionInfo>());
      break;
    case duckdb::CatalogType::TABLE_FUNCTION_ENTRY:
      function = std::make_unique<duckdb::TableFunctionCatalogEntry>(
        catalog, *this, info.Cast<duckdb::CreateTableFunctionInfo>());
      break;
    case duckdb::CatalogType::MACRO_ENTRY:
    case duckdb::CatalogType::TABLE_MACRO_ENTRY:
      function = duckdb::MacroCatalogEntry::Create(
        catalog, *this, info.Cast<duckdb::CreateMacroInfo>());
      break;
    case duckdb::CatalogType::AGGREGATE_FUNCTION_ENTRY:
      function = std::make_unique<duckdb::AggregateFunctionCatalogEntry>(
        catalog, *this, info.Cast<duckdb::CreateAggregateFunctionInfo>());
      break;
    case duckdb::CatalogType::WINDOW_FUNCTION_ENTRY:
      function = std::make_unique<duckdb::WindowFunctionCatalogEntry>(
        catalog, *this, info.Cast<duckdb::CreateWindowFunctionInfo>());
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown function type \"",
                              duckdb::CatalogTypeToString(info.type), "\""));
  }
  function->internal = info.internal;
  return Add(transaction, std::move(function), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateTable(
  duckdb::CatalogTransaction transaction, duckdb::BoundCreateTableInfo& info) {
  auto& base = info.Base();
  if (base.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT &&
      Set(duckdb::CatalogType::TABLE_ENTRY)
        .Get(transaction, base.GetTableName())) {
    return nullptr;
  }
  std::vector<std::pair<duckdb::SequenceCatalogEntry*, duckdb::Identifier>>
    serials;
  irs::containers::ReserveMore(serials, info.serial_sequences.size());
  for (auto& serial : info.serial_sequences) {
    duckdb::CreateSequenceInfo sequence_info;
    sequence_info.SetQualifiedName(GetQualifiedName(serial.name));
    sequence_info.temporary = base.temporary;
    sequence_info.max_value =
      duckdb::Value::MaximumValue(base.columns.GetColumn(serial.column).Type())
        .GetValue<int64_t>();
    sequence_info.permissions = std::move(serial.permissions);
    auto& sequence = CreateSequence(transaction, sequence_info)
                       ->Cast<duckdb::SequenceCatalogEntry>();
    duckdb::LogicalDependency dependency{sequence};
    for (const auto& dependent : serial.dependents) {
      dependency.subdependencies.insert(
        duckdb::SubDependency{duckdb::AlterTableType::SET_DEFAULT, dependent});
    }
    base.dependencies.AddDependency(dependency);
    serials.emplace_back(&sequence, serial.column);
  }
  auto table = catalog.Cast<BaseCatalog>().MakeTable(transaction, *this, info);
  auto& oids = catalog.Cast<BaseCatalog>().Oids();
  for (auto& [sequence, column] : serials) {
    oids.RemoveDependents(*sequence, sequence->oid);
    OwnSequence(*sequence, table->Cast<duckdb::TableCatalogEntry>(), column);
    oids.AddDependents(*sequence, sequence->oid);
  }
  return Add(transaction, std::move(table), base.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateView(
  duckdb::CatalogTransaction transaction, duckdb::CreateViewInfo& info) {
  if (!info.oid) {
    info.immutable_indexes = true;
    SDB_IF_FAILURE("view_index_definition_unchecked") {
      info.immutable_indexes = false;
    }
  }
  if (AlterExisting(transaction, info, info.GetViewName())) {
    return nullptr;
  }
  return Add(transaction,
             std::make_unique<duckdb::ViewCatalogEntry>(catalog, *this, info),
             info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateSequence(
  duckdb::CatalogTransaction transaction, duckdb::CreateSequenceInfo& info) {
  auto result =
    Add(transaction,
        std::make_unique<duckdb::SequenceCatalogEntry>(catalog, *this, info),
        info.on_conflict);
  if (result && !info.owned_by.empty()) {
    duckdb::ChangeOwnershipInfo ownership{
      duckdb::CatalogType::SEQUENCE_ENTRY,
      duckdb::AlterEntryData{GetQualifiedName(result->name),
                             duckdb::OnEntryNotFound::THROW_EXCEPTION},
      duckdb::Identifier{}, duckdb::Identifier{}};
    ownership.owner_path = info.owned_by;
    Alter(transaction, ownership);
  }
  return result;
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateTableFunction(
  duckdb::CatalogTransaction transaction,
  duckdb::CreateTableFunctionInfo& info) {
  auto entry =
    std::make_unique<duckdb::TableFunctionCatalogEntry>(catalog, *this, info);
  entry->internal = info.internal;
  return Add(transaction, std::move(entry), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateCopyFunction(
  duckdb::CatalogTransaction transaction,
  duckdb::CreateCopyFunctionInfo& info) {
  auto entry =
    std::make_unique<duckdb::CopyFunctionCatalogEntry>(catalog, *this, info);
  entry->internal = info.internal;
  return Add(transaction, std::move(entry), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreatePragmaFunction(
  duckdb::CatalogTransaction transaction,
  duckdb::CreatePragmaFunctionInfo& info) {
  auto entry =
    std::make_unique<duckdb::PragmaFunctionCatalogEntry>(catalog, *this, info);
  entry->internal = info.internal;
  return Add(transaction, std::move(entry), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateCollation(
  duckdb::CatalogTransaction transaction, duckdb::CreateCollationInfo& info) {
  auto entry =
    std::make_unique<duckdb::CollateCatalogEntry>(catalog, *this, info);
  entry->internal = info.internal;
  return Add(transaction, std::move(entry), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateCoordinateSystem(
  duckdb::CatalogTransaction transaction,
  duckdb::CreateCoordinateSystemInfo& info) {
  auto entry = std::make_unique<duckdb::CoordinateSystemCatalogEntry>(
    catalog, *this, info);
  entry->internal = info.internal;
  return Add(transaction, std::move(entry), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateType(
  duckdb::CatalogTransaction transaction, duckdb::CreateTypeInfo& info) {
  if (info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT &&
      Set(duckdb::CatalogType::TYPE_ENTRY)
        .Get(transaction, info.GetQualifiedName().Name())) {
    return nullptr;
  }
  return Add(transaction,
             std::make_unique<duckdb::TypeCatalogEntry>(catalog, *this, info),
             info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateTokenizer(
  duckdb::CatalogTransaction transaction, duckdb::CreateTokenizerInfo& info) {
  if (info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT &&
      Set(duckdb::CatalogType::TOKENIZER_ENTRY)
        .Get(transaction, info.GetQualifiedName().Name())) {
    return nullptr;
  }
  if (info.config.empty()) {
    pg::CompileTokenizer(transaction.GetContext(), *this, info);
  }
  return Add(transaction,
             std::make_unique<TokenizerCatalogEntry>(catalog, *this, info),
             info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateJob(
  duckdb::CatalogTransaction transaction, duckdb::CreateJobInfo& info) {
  if (info.on_conflict == duckdb::OnCreateConflict::IGNORE_ON_CONFLICT &&
      Set(duckdb::CatalogType::JOB_ENTRY)
        .Get(transaction, info.GetQualifiedName().Name())) {
    return nullptr;
  }
  VerifySchedule(info.schedule);
  auto state = std::make_shared<JobState>();
  if (catalog.IsTemporaryCatalog()) {
    auto& context = transaction.GetContext();
    auto& client_data = duckdb::ClientData::Get(context);
    state->session_database = ConnectionContext::Get(context).GetDatabaseId();
    if (duckdb::DatabaseManager::GetDefaultDatabase(context) !=
        client_data.default_database) {
      state->session_path = {client_data.catalog_search_path->GetDefault()};
    }
    absl::MutexLock lock{&state->mutex};
    state->temporary = catalog.GetAttached().shared_from_this();
  }
  auto job =
    std::make_unique<JobCatalogEntry>(catalog, *this, info, std::move(state));
  if (transaction.context) {
    job->ScheduleAtCommit(*transaction.context);
  }
  return Add(transaction, std::move(job), info.on_conflict);
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::LookupEntry(
  duckdb::CatalogTransaction transaction,
  const duckdb::EntryLookupInfo& lookup_info) {
  const auto type = lookup_info.GetCatalogType();
  if (auto entry =
        Set(type).Get(transaction, lookup_info.GetEntryIdentifier())) {
    return entry;
  }
  for (const auto& inherited : _inherited) {
    if (Inherits(inherited, type)) {
      if (auto entry =
            inherited.schema->LookupEntry(transaction, lookup_info)) {
        return entry;
      }
    }
  }
  return nullptr;
}

void Schema::Drop(duckdb::CatalogTransaction transaction,
                  duckdb::CatalogEntry& entry) {
  DeclareModified(transaction, catalog,
                  duckdb::DatabaseModificationType::DROP_CATALOG_ENTRY);
  entry.BeforeDrop(transaction);
  if (entry.type == duckdb::CatalogType::TABLE_ENTRY) {
    std::vector<duckdb::Identifier> indexes;
    _sets->indexes.Scan(transaction, [&](duckdb::CatalogEntry& index) {
      if (index.Cast<duckdb::IndexCatalogEntry>().table_oid == entry.oid) {
        indexes.push_back(index.name);
      }
    });
    for (const auto& index : indexes) {
      _sets->indexes.Drop(transaction, index);
    }
  }
  Set(entry.type).Drop(transaction, entry.name);
}

void Schema::DropEntry(duckdb::ClientContext& context, duckdb::DropInfo& info) {
  DropEntry(context, info, {});
}

void Schema::DropEntry(duckdb::ClientContext& context, duckdb::DropInfo& info,
                       std::span<const duckdb::idx_t> together) {
  auto transaction = GetCatalogTransaction(context);
  const auto& entry_name = info.GetQualifiedName().Name();
  auto entry = Set(info.type).Get(transaction, entry_name);
  if (!entry) {
    if (info.if_not_found == duckdb::OnEntryNotFound::RETURN_NULL) {
      return;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Failed to drop entry ",
                            duckdb::SQLQuotedIdentifier::ToString(entry_name),
                            " - entry could not be found"));
  }
  if (entry->type != info.type) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG(
        "Existing object ", duckdb::SQLQuotedIdentifier::ToString(entry_name),
        " is of type ", duckdb::CatalogTypeToString(entry->type),
        ", trying to drop type ", duckdb::CatalogTypeToString(info.type)));
  }
  if (entry->internal && !info.allow_drop_internal) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
      ERR_MSG("Cannot drop entry \"", entry_name.GetIdentifierName(),
              "\" because it is an internal system entry"));
  }
  if (info.has_func_args) {
    const auto& macro = entry->Cast<duckdb::MacroCatalogEntry>();
    auto create = macro.GetInfo();
    auto& macros = create->Cast<duckdb::CreateMacroInfo>().macros;
    const auto overload = absl::c_find_if(macros, [&](const auto& function) {
      return macro.OverloadOid(*function) == info.overload_oid;
    });
    if (overload == macros.end()) {
      if (info.if_not_found == duckdb::OnEntryNotFound::RETURN_NULL) {
        return;
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("function ", entry_name.GetIdentifierName(), "(",
                              duckdb::MacroFunction::ParameterTypesToString(
                                info.func_parameters),
                              ") does not exist"));
    }
    if (macros.size() > 1) {
      macros.erase(overload);
      create->on_conflict = duckdb::OnCreateConflict::ALTER_ON_CONFLICT;
      CreateFunction(transaction, create->Cast<duckdb::CreateFunctionInfo>());
      return;
    }
  }
  DropDependents(transaction, *entry, info.cascade, together);
  Drop(transaction, *entry);
}

void Schema::Alter(duckdb::CatalogTransaction transaction,
                   duckdb::AlterInfo& info) {
  auto type = info.GetCatalogType();
  const auto& entry_name = info.GetQualifiedName().Name();
  if (info.type == duckdb::AlterType::ALTER_SCALAR_FUNCTION &&
      info.Cast<duckdb::AlterScalarFunctionInfo>().alter_scalar_function_type ==
        duckdb::AlterScalarFunctionType::RENAME_SCALAR_FUNCTION &&
      !Set(type).Get(transaction, entry_name) &&
      Set(duckdb::CatalogType::TABLE_MACRO_ENTRY)
        .Get(transaction, entry_name)) {
    type = duckdb::CatalogType::TABLE_MACRO_ENTRY;
  }
  auto& set = Set(type);
  auto entry = set.Get(transaction, entry_name);
  if (!entry) {
    if (info.if_not_found == duckdb::OnEntryNotFound::THROW_EXCEPTION) {
      ThrowMissingEntry(type, entry_name);
    }
    return;
  }
  if (!info.allow_internal && entry->internal) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
      ERR_MSG("Cannot alter entry \"", entry->name.GetIdentifierName(),
              "\" because it is an internal system entry"));
  }
  const bool rename_function =
    info.type == duckdb::AlterType::ALTER_SCALAR_FUNCTION &&
    info.Cast<duckdb::AlterScalarFunctionInfo>().alter_scalar_function_type ==
      duckdb::AlterScalarFunctionType::RENAME_SCALAR_FUNCTION;
  if (rename_function) {
    const auto& rename = info.Cast<duckdb::RenameScalarFunctionInfo>();
    if (MoveOverload(*this, *this, transaction, *entry, rename.overload_oid,
                     rename.new_name)) {
      return;
    }
  }
  if (const auto new_schema = info.GetNewSchema()) {
    if (type == duckdb::CatalogType::VIEW_ENTRY &&
        entry->type != duckdb::CatalogType::VIEW_ENTRY) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("\"", entry->name.GetIdentifierName(), "\" is not a view"));
    }
    auto target = catalog.Cast<BaseCatalog>()
                    .Set(duckdb::CatalogType::SCHEMA_ENTRY)
                    .Get(transaction, *new_schema);
    if (!target) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                      ERR_MSG("schema \"", new_schema->GetIdentifierName(),
                              "\" does not exist"));
    }
    if (target->oid == oid) {
      return;
    }
    if (entry->type == duckdb::CatalogType::SEQUENCE_ENTRY) {
      if (const auto owner = OwnerOf(transaction, *entry)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("cannot move an owned sequence into another schema"),
          ERR_DETAIL("Sequence \"", entry->name.GetIdentifierName(),
                     "\" is linked to table \"",
                     owner->name.GetIdentifierName(), "\"."));
      }
    }
    DeclareModified(transaction, catalog,
                    duckdb::DatabaseModificationType::ALTER_TABLE);
    if (!MoveOverload(*this, target->Cast<Schema>(), transaction, *entry,
                      info.Cast<duckdb::SetSchemaInfo>().overload_oid,
                      entry->name)) {
      Move(transaction, set, type, *entry, target->Cast<Schema>(), info);
    }
    return;
  }
  if (entry->type == duckdb::CatalogType::TABLE_ENTRY &&
      ChangesStructField(info)) {
    auto retype = StructFieldRetype(entry->Cast<duckdb::TableCatalogEntry>(),
                                    info.Cast<duckdb::AlterTableInfo>());
    if (retype) {
      Alter(transaction, *retype);
    }
    return;
  }
  const bool replay = info.bind_mode == duckdb::AlterBindMode::SKIP_BINDING;
  std::vector<PendingDefault> defaults;
  const auto new_name = info.GetNewName();
  if (new_name) {
    if (new_name->GetIdentifierName() == entry->name.GetIdentifierName()) {
      ThrowEntryExists(entry->type, *new_name);
    }
    if (!set.SameName(*new_name, entry->name)) {
      CheckRelationName(transaction, type, *new_name);
      CheckRoutineName(transaction, *entry, *new_name);
      if (!replay) {
        FollowRename(transaction, *entry, *new_name, defaults);
      }
    }
  }
  if (!replay && info.type == duckdb::AlterType::ALTER_TABLE &&
      info.Cast<duckdb::AlterTableInfo>().alter_table_type ==
        duckdb::AlterTableType::RENAME_COLUMN) {
    const auto& rename = info.Cast<duckdb::RenameColumnInfo>();
    FollowColumnRename(transaction, *entry, rename.old_name, rename.new_name);
  }
  if (type == duckdb::CatalogType::VIEW_ENTRY &&
      entry->type != duckdb::CatalogType::VIEW_ENTRY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("\"", entry->name.GetIdentifierName(), "\" is not a view"));
  }
  DeclareModified(transaction, catalog,
                  duckdb::DatabaseModificationType::ALTER_TABLE);
  auto result = catalog::AlterEntry(transaction, set, *entry, info);
  if (!replay) {
    SetDefaults(transaction, catalog, defaults);
  }
  if (!replay && result && new_name) {
    FollowReferences(transaction, *result, name, entry->name);
  }
  if (!replay && result && result->type == duckdb::CatalogType::TABLE_ENTRY &&
      info.type == duckdb::AlterType::ALTER_TABLE) {
    FollowColumnOids(transaction, entry->Cast<duckdb::TableCatalogEntry>(),
                     result->Cast<duckdb::TableCatalogEntry>());
    if (info.Cast<duckdb::AlterTableInfo>().alter_table_type ==
        duckdb::AlterTableType::RENAME_COLUMN) {
      const auto& rename = info.Cast<duckdb::RenameColumnInfo>();
      FollowReferencedColumnRename(transaction,
                                   result->Cast<duckdb::TableCatalogEntry>(),
                                   rename.old_name, rename.new_name);
    }
  }
  if (!replay && result &&
      (result->type == duckdb::CatalogType::TABLE_ENTRY ||
       result->type == duckdb::CatalogType::VIEW_ENTRY) &&
      info.type == duckdb::AlterType::ALTER_PERMISSIONS &&
      !info.Cast<duckdb::AlterPermissionsInfo>().new_owner.empty()) {
    ReownDependents(transaction, *this, *result,
                    info.Cast<duckdb::AlterPermissionsInfo>());
  }
  if (result && info.type == duckdb::AlterType::CHANGE_OWNERSHIP) {
    auto& owned = result->Cast<duckdb::StandardEntry>();
    auto& oids = catalog.Cast<BaseCatalog>().Oids();
    oids.RemoveDependents(owned, owned.oid);
    absl::Cleanup reindex = [&] { oids.AddDependents(owned, owned.oid); };
    Own(transaction, owned, info.Cast<duckdb::ChangeOwnershipInfo>());
  }
}

void Schema::Move(duckdb::CatalogTransaction transaction, EntrySet& set,
                  duckdb::CatalogType type, duckdb::CatalogEntry& entry,
                  Schema& target, const duckdb::AlterInfo& info) {
  const bool replay = info.bind_mode == duckdb::AlterBindMode::SKIP_BINDING;
  struct Moving {
    EntrySet& set;
    duckdb::CatalogType type;
    duckdb::CatalogEntry& entry;
  };
  std::vector<Moving> moving;
  const bool logs_each_entry = entry.type == duckdb::CatalogType::VIEW_ENTRY;
  if (entry.type == duckdb::CatalogType::TABLE_ENTRY ||
      (logs_each_entry && !replay)) {
    auto& indexes = Set(duckdb::CatalogType::INDEX_ENTRY);
    indexes.Scan(transaction, [&](duckdb::CatalogEntry& index) {
      if (index.Cast<duckdb::IndexCatalogEntry>().table_oid != entry.oid) {
        return;
      }
      moving.push_back({indexes, duckdb::CatalogType::INDEX_ENTRY, index});
      for (auto& owned : OwnedEntries(transaction, index)) {
        if (owned.get().type == duckdb::CatalogType::JOB_ENTRY) {
          moving.push_back({Set(duckdb::CatalogType::JOB_ENTRY),
                            duckdb::CatalogType::JOB_ENTRY, owned});
        }
      }
    });
  }
  for (auto& owned : OwnedEntries(transaction, entry)) {
    if (owned.get().type == duckdb::CatalogType::SEQUENCE_ENTRY &&
        owned.get().ParentSchema(transaction).oid == oid) {
      moving.push_back({Set(duckdb::CatalogType::SEQUENCE_ENTRY),
                        duckdb::CatalogType::SEQUENCE_ENTRY, owned});
    }
  }
  moving.push_back({set, type, entry});
  std::vector<duckdb::idx_t> oids;
  oids.reserve(moving.size());
  for (const auto& item : std::views::reverse(moving)) {
    target.CheckRelationName(transaction, item.type, item.entry.name);
    target.CheckRoutineName(transaction, item.entry, item.entry.name);
    oids.push_back(item.entry.oid);
  }
  std::vector<PendingDefault> defaults;
  if (!replay) {
    if (IsNested(transaction, *this)) {
      NamingDependents dependents;
      for (const auto& item : moving) {
        CollectNamingDependents(transaction, item.entry, dependents);
      }
      RefuseDependents(entry, dependents);
    }
    for (const auto& item : moving) {
      FollowSchemaMove(transaction, item.entry, target.name, oids, defaults);
    }
  }
  duckdb::optional_ptr<duckdb::CatalogEntry> result;
  for (const auto& item : moving) {
    auto moved = item.entry.Copy(*transaction.context);
    moved->Cast<duckdb::StandardEntry>().schema_info = target.GetSchemaInfo();
    moved->oid = item.entry.oid;
    moved->permissions = item.entry.permissions;
    result = moved.get();
    std::string record;
    if (&item.entry == &entry) {
      record = SerializeAlter(info);
    } else if (logs_each_entry) {
      record = SerializeAlter(duckdb::SetSchemaInfo{
        item.type,
        duckdb::AlterEntryData{GetQualifiedName(item.entry.name),
                               duckdb::OnEntryNotFound::THROW_EXCEPTION},
        target.name});
    }
    if (!item.set.Move(transaction, item.entry.name, target.Set(item.type),
                       std::move(moved), std::move(record))) {
      ThrowEntryExists(item.entry.type, item.entry.name);
    }
    result->SetAsRoot(&transaction, &item.entry);
    if (result->type == duckdb::CatalogType::TABLE_ENTRY) {
      result->Cast<SearchTableEntry>().MoveTriggers(transaction);
    }
  }
  if (!replay) {
    SetDefaults(transaction, catalog, defaults);
    FollowReferences(transaction, *result, name, entry.name);
    for (const auto& item : moving) {
      if (item.type == duckdb::CatalogType::INDEX_ENTRY &&
          IsInvertedIndex(item.entry.Cast<duckdb::IndexCatalogEntry>())) {
        auto index =
          catalog.Cast<BaseCatalog>().LookupOid(transaction, item.entry.oid);
        index->Cast<InvertedIndexEntry>().RetargetReindexJob(transaction,
                                                             index->name);
      }
    }
  }
}

void Schema::Own(duckdb::CatalogTransaction transaction,
                 duckdb::StandardEntry& owned,
                 const duckdb::ChangeOwnershipInfo& ownership) {
  duckdb::LogicalDependencyList kept;
  for (const auto& dependency : owned.dependencies.Set()) {
    if (!dependency.owned_by) {
      kept.AddDependency(dependency);
    }
  }
  owned.dependencies = std::move(kept);
  if (owned.type == duckdb::CatalogType::SEQUENCE_ENTRY) {
    owned.Cast<duckdb::SequenceCatalogEntry>().owner_column = {};
  }
  const auto& owner = ownership.owner_path;
  if (owner.empty()) {
    if (ownership.owner_name.empty()) {
      return;
    }
    auto schema = ownership.owner_schema.empty()
                    ? duckdb::optional_ptr<duckdb::CatalogEntry>{this}
                    : catalog.Cast<BaseCatalog>()
                        .Set(duckdb::CatalogType::SCHEMA_ENTRY)
                        .Get(transaction, ownership.owner_schema);
    duckdb::optional_ptr<duckdb::CatalogEntry> entry;
    if (schema) {
      auto& sets = schema->Cast<Schema>();
      entry = sets.Set(duckdb::CatalogType::INDEX_ENTRY)
                .Get(transaction, ownership.owner_name);
      if (!entry) {
        entry = sets.Set(duckdb::CatalogType::TABLE_ENTRY)
                  .Get(transaction, ownership.owner_name);
      }
    }
    if (!entry) {
      ThrowMissingEntry(duckdb::CatalogType::TABLE_ENTRY, ownership.owner_name);
    }
    duckdb::LogicalDependency dependency{*entry};
    dependency.owned_by = true;
    owned.dependencies.AddDependency(dependency);
    return;
  }
  auto& sequence = owned.Cast<duckdb::SequenceCatalogEntry>();
  if (owner.size() < 2) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid OWNED BY option"),
      ERR_HINT("Specify OWNED BY table.column or OWNED BY NONE."));
  }
  const auto& column = owner.back();
  const auto& table_name = owner[owner.size() - 2];
  const auto schema_path = owned.ParentSchemaPath(transaction);
  const auto qualification = std::span{owner}.first(owner.size() - 2);
  const duckdb::IdentifierEquality equals{catalog.IsCaseSensitive()};
  const bool with_catalog = qualification.size() > schema_path.size() &&
                            equals(qualification.front(), catalog.GetName());
  if (!qualification.empty() &&
      !absl::c_equal(with_catalog ? qualification.subspan(1) : qualification,
                     schema_path, equals)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("sequence must be in same schema as table it is linked to"));
  }
  auto table =
    Set(duckdb::CatalogType::TABLE_ENTRY).Get(transaction, table_name);
  if (!table || table->type != duckdb::CatalogType::TABLE_ENTRY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
                    ERR_MSG("relation \"", table_name.GetIdentifierName(),
                            "\" does not exist"));
  }
  if (sequence.permissions.owner != table->permissions.owner) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
      ERR_MSG("sequence must have same owner as table it is linked to"));
  }
  auto& columns = table->Cast<duckdb::TableCatalogEntry>();
  if (!columns.ColumnExists(column)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("column \"", column.GetIdentifierName(), "\" of relation \"",
              table_name.GetIdentifierName(), "\" does not exist"));
  }
  OwnSequence(sequence, columns, column);
}

void Schema::CreateDefaults(duckdb::CatalogTransaction transaction) {
  auto& sets = *_sets;
  for (auto* set : {&sets.tables, &sets.table_functions, &sets.functions,
                    &sets.coordinate_systems, &sets.types}) {
    set->CreateDefaults(transaction);
  }
}

std::array<EntrySet*, 13> Schema::MemberSets() const {
  auto& sets = *_sets;
  return {
    &sets.tables,         &sets.indexes,          &sets.table_functions,
    &sets.copy_functions, &sets.pragma_functions, &sets.functions,
    &sets.sequences,      &sets.collations,       &sets.coordinate_systems,
    &sets.types,          &sets.tokenizers,       &sets.jobs,
    &sets.schemas,
  };
}

void Schema::ScanMembers(
  duckdb::CatalogTransaction transaction,
  absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  for (auto* set : MemberSets()) {
    set->Scan(transaction, callback);
  }
}

void Schema::ScanTree(duckdb::CatalogTransaction transaction,
                      absl::FunctionRef<void(duckdb::CatalogEntry&)> callback) {
  ScanMembers(transaction, [&](duckdb::CatalogEntry& member) {
    callback(member);
    if (member.type == duckdb::CatalogType::SCHEMA_ENTRY) {
      member.Cast<Schema>().ScanTree(transaction, callback);
    }
  });
}

duckdb::optional_ptr<duckdb::CatalogEntry> Schema::CreateSchema(
  duckdb::CatalogTransaction transaction, duckdb::CreateSchemaInfo& info) {
  return Add(transaction, std::make_unique<Schema>(catalog, info, this),
             info.on_conflict);
}

}  // namespace sdb::catalog
