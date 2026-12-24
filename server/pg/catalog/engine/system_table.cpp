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

#include "pg/catalog/engine/system_table.h"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <compare>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/planner/table_filter_set.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/reserve.hpp>

#include "catalog/session.h"
#include "connector/column_id.h"
#include "pg/catalog/builtin/builtin.h"
#include "pg/catalog/engine/scan_function.h"
#include "pg/catalog/tables/tables.h"
#include "pg/catalog/utils/acl.h"

namespace sdb::pg {

duckdb::LogicalType SystemColumnType(int32_t oid) {
  const auto& type = *FindBuiltinType(oid);
  if (type.relid != 0) {
    const auto sql = absl::c_find_if(
      kGeneratedTables, [&](const SystemSql* table) {
        return static_cast<int32_t>(table->oid) == type.relid;
      });
    SDB_ASSERT(sql != std::end(kGeneratedTables));
    duckdb::child_list_t<duckdb::LogicalType> fields;
    fields.reserve((*sql)->columns.size());
    for (const auto& column : (*sql)->columns) {
      fields.emplace_back(column.name, SystemColumnType(column.type));
    }
    return duckdb::LogicalType::STRUCT(std::move(fields))
      .WithOid(static_cast<catalog::Oid>(type.oid), std::string{type.name},
               static_cast<catalog::Oid>(type.array));
  }
  auto logical = BuiltinLogicalType(type);
  if (logical.id() == duckdb::LogicalTypeId::INVALID) {
    return duckdb::LogicalType::LIST(SystemColumnType(type.elem));
  }
  return logical;
}

bool SystemTable::DefaultsHold(uint64_t provided) const {
  return absl::c_all_of(_facts, [&](const SystemFact& fact) {
    return ((provided >> fact.column) & 1) != 0 ||
           !_sql->columns[fact.column].zero_default ||
           Holds(fact.column, int64_t{0});
  });
}

std::strong_ordering operator<=>(const SystemConcatText& text,
                                 std::string_view other) {
  for (const auto part : text.parts) {
    if (part.empty()) {
      continue;
    }
    if (other.empty()) {
      return std::strong_ordering::greater;
    }
    const auto common = std::min(part.size(), other.size());
    if (const auto order = part.substr(0, common) <=> other.substr(0, common);
        order != 0) {
      return order;
    }
    if (part.size() > other.size()) {
      return std::strong_ordering::greater;
    }
    other.remove_prefix(common);
  }
  return other.empty() ? std::strong_ordering::equal
                       : std::strong_ordering::less;
}

SystemScan::SystemScan(duckdb::ClientContext& context,
                       const duckdb::TableFunctionInitInput& input)
  : _context{context},
    _table{input.bind_data->Cast<SystemTableBindData>().info.table},
    _role{context.Role(input.bound_role)},
    _place{input.bind_data->Cast<SystemTableBindData>().place} {
  if (_place == 0) {
    _place = context.Session().Place();
  }
  AddAreas();
  const auto& info = input.bind_data->Cast<SystemTableBindData>().info;
  const auto& ids = input.column_ids;
  if (input.filters) {
    for (const auto& entry : *input.filters) {
      Compile(ids[entry.GetIndex()], entry.Filter(), info);
    }
  }
  const auto& projection = input.projection_ids;
  const auto outputs = projection.empty() ? ids.size() : projection.size();
  for (uint32_t place = 0; place < outputs; ++place) {
    const auto column = ids[projection.empty() ? place : projection[place]];
    if (column == connector::kColumnIdentifierTableOid) {
      _constants.emplace_back(
        place, duckdb::Value::BIGINT(static_cast<int64_t>(_table.Sql().oid)));
    } else if (column == duckdb::COLUMN_IDENTIFIER_EMPTY) {
      _constants.emplace_back(place,
                              duckdb::Value{duckdb::LogicalType::BOOLEAN});
    } else {
      SDB_ASSERT(column < _table.Sql().columns.size());
      if (((_needed >> column) & 1) != 0) {
        _aliases.emplace_back(place, _slots[column]);
        continue;
      }
      _slots[column] = place;
      _needed |= uint64_t{1} << column;
    }
  }
}

#ifdef SDB_DEV
bool SystemScan::Declared(uint64_t provided) const {
  const auto shapes = _table.Shapes();
  return shapes.empty() || _visiting == catalog::Kind::None ||
         absl::c_any_of(shapes, [&](const SystemKindShape& shape) {
           return shape.kind == _visiting && shape.provided == provided;
         });
}
#endif

SystemScan::~SystemScan() = default;

catalog::Oid SystemScan::OwnerOf(const catalog::Object& object) const noexcept {
  if (_area->owner != 0) {
    return _area->owner;
  }
  const auto owner = Version().OwnerOf(object);
  return owner != 0 ? owner : catalog::kBootstrapRole;
}

SystemAcl SystemScan::AclOf(const catalog::Object& object) const {
  return _area->owner != 0 ? std::nullopt : GrantsOf(object);
}

const catalog::Part* SystemScan::PartOf(const catalog::Object& object,
                                        catalog::Oid part) {
  const auto& parts = object.header.parts;
  if (parts.empty()) {
    return nullptr;
  }
  if (&object != _parts_of) {
    _parts_of = &object;
    _parts.clear();
    irs::containers::ReserveMore(_parts, parts.size());
    for (const auto& each : parts) {
      _parts.push_back(&each);
    }
    absl::c_sort(_parts, [](const auto* a, const auto* b) {
      return a->oid < b->oid;
    });
  }
  const auto it = absl::c_lower_bound(
    _parts, part, [](const auto* each, catalog::Oid oid) {
      return each->oid < oid;
    });
  return it != _parts.end() && (*it)->oid == part ? *it : nullptr;
}

std::string_view SystemScan::SchemaName(const catalog::Object& schema) const {
  const auto& header = schema.header;
  const bool temporary = header.parent == 0 && catalog::IsSession(header.oid) &&
                         !_area->temporary_schema.empty();
  return temporary ? _area->temporary_schema : header.name;
}

bool SystemScan::SeesColumn(const catalog::Object& relation,
                            const catalog::Oid& column) {
  constexpr auto kUse = catalog::kColumnPrivileges | catalog::AclMode::Any;
  const auto& view = _area->view;
  const auto& role = _area->role;
  if (&relation != _columns_of) {
    _columns_of = &relation;
    _all_columns = Check(view, role, relation, catalog::AclMode::Own) ||
                   Check(view, role, relation, kUse);
  }
  return _all_columns || Check(view, role, relation, {&column, 1}, kUse);
}

bool SystemScan::ShowsActivityOf(catalog::Oid role,
                                 catalog::Oid database) const {
  const auto& roles = _context.View().Stored().Roles();
  const auto* found = roles.Find(_role.role, database);
  const auto& observer = found ? *found : _role;
  if (const auto* shown = roles.Find(role); shown && shown->superuser) {
    return observer.superuser;
  }
  return observer.MemberOf(role) ||
         observer.Uses(duckdb::RoleCapability::ReadAllStats);
}

void SystemScan::Begin(duckdb::DataChunk& output) {
  output.Reset();
  _row = 0;
  _full = false;
  _vectors.clear();
  output.SetChildCardinality(STANDARD_VECTOR_SIZE);
  irs::containers::ReserveMore(_vectors, output.data.size());
  for (auto& vector : output.data) {
    _vectors.emplace_back(&vector, duckdb::FlatVector::GetDataMutable(vector),
                          &duckdb::FlatVector::ValidityMutable(vector));
  }
}

void SystemScan::End(duckdb::DataChunk& output) {
  output.SetChildCardinality(_row);
  for (const auto& [place, value] : _constants) {
    _vectors[place].vector->Reference(value, duckdb::count_t{_row});
  }
  for (const auto& [place, source] : _aliases) {
    _vectors[place].vector->Reference(*_vectors[source].vector);
  }
}

void SystemScan::PutText(const SystemVector& target, duckdb::idx_t row,
                         std::string_view value) {
  auto* data = Cells<duckdb::string_t>(target);
  if (value.size() <= duckdb::string_t::INLINE_LENGTH) {
    data[row] = duckdb::string_t{value};
    return;
  }
  data[row] = duckdb::StringVector::AddStringOrBlob(*target.vector,
                                                    value.data(), value.size());
}

void SystemScan::PutConcat(const SystemVector& target, duckdb::idx_t row,
                           const SystemConcatText& value) {
  const auto size = absl::c_accumulate(
    value.parts, size_t{0},
    [](size_t sum, std::string_view part) { return sum + part.size(); });
  auto text = duckdb::StringVector::EmptyString(*target.vector, size);
  auto* out = text.GetDataWriteable();
  for (const auto part : value.parts) {
    out = absl::c_copy(part, out);
  }
  text.Finalize();
  Cells<duckdb::string_t>(target)[row] = text;
}

void SystemScan::PutAcl(const SystemVector& target, duckdb::idx_t row,
                        const catalog::Grant& grant) {
  _text.clear();
  AppendAcl(_text, grant, _context.View());
  PutText(target, row, _text);
}

}  // namespace sdb::pg
