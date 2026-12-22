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

#include "server/catalog/system/table.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <compare>
#include "server/catalog/entry/schema.hpp"
#include "server/catalog/permissions.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/schema_info.hpp"
#include "iresearch/types/hash.hpp"
#include "iresearch/vector/string.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/planner/filter/set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/containers/reserve.hpp"

#include "server/catalog/store/cluster.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/system/builtin.hpp"
#include "server/catalog/system/registry.hpp"
#include "server/catalog/system/scan_function.hpp"
#include "server/catalog/system/acl.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::pg {
namespace {

constexpr uint64_t kPublicBit = uint64_t{1} << 63;

uint64_t RoleBit(duckdb::idx_t role) {
  return role == duckdb::ACL_ID_PUBLIC
           ? kPublicBit
           : uint64_t{1} << (duckdb::Hash(uint64_t{role}) % 63);
}

}  // namespace

uint64_t VisibilityBits(const duckdb::CatalogEntry& entry) {
  uint64_t bits = 0;
  duckdb::ForEachSeer(entry, [&](duckdb::idx_t seer) {
    bits |= RoleBit(seer);
    return false;
  });
  if ((bits & kPublicBit) || !entry.ParentSchemaOid()) {
    return bits;
  }
  const auto& schema_info =
    entry.type == duckdb::CatalogType::SCHEMA_ENTRY
      ? *entry.Cast<duckdb::SchemaCatalogEntry>().GetSchemaInfo()->parent
      : *entry.Cast<duckdb::StandardEntry>().schema_info;
  const auto schema = schema_info.versions->GetCommitted();
  return schema ? bits | RoleBit(schema->permissions.owner) : bits;
}

uint64_t ViewerBits(const duckdb::RoleAccess& role) {
  if (role.is_superuser ||
      role.PredefinedRoleModes(duckdb::CatalogType::TABLE_ENTRY) !=
        duckdb::AclMode::NoRights) {
    return kVisibleToAll;
  }
  auto bits = kPublicBit | RoleBit(role.role);
  for (const auto member : role.closure) {
    bits |= RoleBit(member);
  }
  return bits;
}

duckdb::LogicalType SystemColumnType(int32_t oid) {
  const auto& type = *FindBuiltinType(oid);
  if (type.relid != 0) {
    return SystemRowType(FindSystemTable(type.relid)->Sql())
      .WithAlias(std::string{type.name});
  }
  auto logical = BuiltinLogicalType(type);
  if (logical.id() == duckdb::LogicalTypeId::INVALID) {
    return duckdb::LogicalType::LIST(SystemColumnType(type.elem));
  }
  return logical;
}

void SystemTable::Init() {
  for (uint32_t i = 0; i < _sql.columns.size(); ++i) {
    const auto& column = _sql.columns[i];
    auto type = SystemColumnType(column.type);
    SDB_ASSERT(
      type.InternalType() == column.physical &&
      (column.physical != duckdb::PhysicalType::LIST ||
       duckdb::ListType::GetChildType(type).InternalType() == column.element));
    duckdb::ColumnDefinition definition{duckdb::Identifier{column.name},
                                        std::move(type)};
    if ((_sql.public_columns >> i) & 1) {
      definition.SetAcl({kPublicSelect});
    }
    _columns.AddColumn(std::move(definition));
  }
}

bool SystemTable::DefaultsHold(uint64_t provided) const {
  return absl::c_all_of(_facts, [&](const SystemFact& fact) {
    return ((provided >> fact.column) & 1) != 0 ||
           !_sql.columns[fact.column].zero_default ||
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

duckdb::LogicalType SystemRowType(const SystemSql& sql) {
  duckdb::child_list_t<duckdb::LogicalType> children;
  children.reserve(sql.columns.size());
  for (const auto& column : sql.columns) {
    children.emplace_back(duckdb::Identifier{column.name},
                          SystemColumnType(column.type));
  }
  return duckdb::LogicalType::STRUCT(std::move(children));
}

SystemScan::SystemScan(duckdb::ClientContext& context,
                       duckdb::TableFunctionInitInput& input)
  : _context{context},
    _database{input.bind_data->Cast<SystemTableBindData>().catalog},
    _transaction{_database.GetCatalogTransaction(context)},
    _table{input.bind_data->Cast<SystemTableBindData>().table},
    _role{duckdb::Role(context, input.bound_role)},
    _retriever{context, _role},
    _viewer{ViewerBits(_role)} {
  const auto& ids = input.column_ids;
  if (input.filters) {
    for (const auto& entry : *input.filters) {
      Compile(ids[entry.GetIndex()], entry.Filter(), input.bound_role);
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
      SDB_ASSERT(column < _table.Columns().LogicalColumnCount());
      if (((_needed >> column) & 1) != 0) {
        _aliases.emplace_back(place, _slots[column]);
        continue;
      }
      _slots[column] = place;
      _needed |= uint64_t{1} << column;
      if (!_roles &&
          _table.Sql().columns[column].type == irs::pg::kAclitemArray) {
        _roles = catalog::RolesOf(&context);
      }
    }
  }
}

#ifdef SDB_DEV
bool SystemScan::Declared(uint64_t provided) const {
  const auto shapes = _table.TypeShapes();
  return shapes.empty() || _visiting == duckdb::CatalogType::INVALID ||
         absl::c_any_of(shapes, [&](const SystemTypeShape& shape) {
           return shape.type == _visiting && shape.provided == provided;
         });
}
#endif

SystemScan::~SystemScan() = default;

bool SystemScan::ShowsColumn(const duckdb::CatalogEntry& relation,
                             std::span<const duckdb::LogicalIndex> column) {
  constexpr auto kAnyColumnPrivilege =
    duckdb::ACL_COLUMN_PRIVILEGES | duckdb::AclMode::Any;
  if (&relation != _columns_of) {
    _columns_of = &relation;
    _all_columns =
      duckdb::Check<duckdb::AclMode::Own>(_context, _role, relation) ||
      duckdb::Check<kAnyColumnPrivilege>(_context, _role, relation);
  }
  return _all_columns ||
         duckdb::Check<kAnyColumnPrivilege>(
           _context, _role, duckdb::PrivilegeTarget::Columns(relation, column));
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
                        const duckdb::AclItem& item) {
  _text.clear();
  AppendAcl(_text, item, *_roles);
  PutText(target, row, _text);
}

}  // namespace sdb::pg
