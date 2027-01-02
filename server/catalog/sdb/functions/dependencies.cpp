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

#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/columns.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/listing.hpp"
#include "server/catalog/system/lookup.hpp"
#include "server/catalog/system/oids.hpp"
#include "server/catalog/system/scan_function.hpp"
#include "server/execution/progress_data.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection_context.hpp"

using sdb::catalog::Object;
using sdb::catalog::Oid;

namespace sdb::pg {
namespace {

struct Side {
  const Object* object = nullptr;
  Oid part = 0;
  int32_t attnum = 0;
};

struct ListedDependency {
  const Session* session = nullptr;
  const catalog::CatalogView* view = nullptr;
  Side dependent;
  Side referenced;
  char type = 'n';
};

const Object* SchemaOf(const catalog::CatalogView& view, const Side& side) {
  return view.Find(view.SchemaOf(*side.object)).get();
}

const Object* PlaceOf(const ListedDependency& row, const Side& side) {
  const auto place = row.view->PlaceOf(*side.object);
  return place != 0 ? row.session->View().Find(place).get()
                    : SchemaOf(*row.view, side);
}

const std::string* NameOf(const Object* object) {
  return object ? &object->header.name : nullptr;
}

std::optional<Oid> OidOf(const Object* object) {
  return object ? std::optional{object->header.oid} : std::nullopt;
}

std::optional<std::string> PartName(const Session& session, const Side& side) {
  const auto& object = *side.object;
  if (side.attnum != 0) {
    return AttributeName(session, {.object = &object}, side.attnum);
  }
  if (const auto* type = object.If<catalog::TypeDefinition>()) {
    return DomainConstraintName(*type, side.part)
      .transform([](std::string_view name) { return std::string{name}; });
  }
  const auto* table = object.If<catalog::TableDefinition>();
  if (!table) {
    return std::nullopt;
  }
  if (const auto* column = catalog::ColumnOf(*table, side.part)) {
    return column->name;
  }
  const auto* constraint = FindConstraint(*table, side.part);
  if (!constraint) {
    constraint = KeyOfIndex(object, side.part);
  }
  return constraint ? std::optional{constraint->name} : std::nullopt;
}

template<Side ListedDependency::* Of, auto Get>
constexpr auto kOf =
  [](const ListedDependency& row) { return Get(row, row.*Of); };

constexpr auto kPlaceName = [](const auto& row, const Side& side) {
  return NameOf(PlaceOf(row, side));
};
constexpr auto kPlaceOid = [](const auto& row, const Side& side) {
  return OidOf(PlaceOf(row, side));
};
constexpr auto kSchemaName = [](const auto& row, const Side& side) {
  return NameOf(SchemaOf(*row.view, side));
};
constexpr auto kSchemaOid = [](const auto& row, const Side& side) {
  return OidOf(SchemaOf(*row.view, side));
};
constexpr auto kObjectName = [](const auto&, const Side& side) {
  return NameOf(side.object);
};
constexpr auto kObjectOid = [](const auto&, const Side& side) {
  return side.object->header.oid;
};
constexpr auto kObjectType = [](const auto&, const Side& side) {
  return catalog::NounOf(*side.object);
};
constexpr auto kPartName = [](const auto& row, const Side& side) {
  return PartName(*row.session, side);
};

using duckdb::Col;

constexpr auto kDependent = &ListedDependency::dependent;
constexpr auto kReferenced = &ListedDependency::referenced;

constexpr std::tuple kColumns{
  Col{"database_name", kOf<kDependent, kPlaceName>},
  Col{"database_oid", kOf<kDependent, kPlaceOid>},
  Col{"schema_name", kOf<kDependent, kSchemaName>},
  Col{"schema_oid", kOf<kDependent, kSchemaOid>},
  Col{"object_name", kOf<kDependent, kObjectName>},
  Col{"object_oid", kOf<kDependent, kObjectOid>},
  Col{"object_type", kOf<kDependent, kObjectType>},
  Col{"part_name", kOf<kDependent, kPartName>},
  Col{"referenced_database_name", kOf<kReferenced, kPlaceName>},
  Col{"referenced_database_oid", kOf<kReferenced, kPlaceOid>},
  Col{"referenced_schema_name", kOf<kReferenced, kSchemaName>},
  Col{"referenced_schema_oid", kOf<kReferenced, kSchemaOid>},
  Col{"referenced_object_name", kOf<kReferenced, kObjectName>},
  Col{"referenced_object_oid", kOf<kReferenced, kObjectOid>},
  Col{"referenced_object_type", kOf<kReferenced, kObjectType>},
  Col{"referenced_part_name", kOf<kReferenced, kPartName>},
  Col{"dependency_type",
      [](const ListedDependency& row) -> std::string_view {
        return row.type == 'a' ? "AUTO" : "NORMAL";
      }},
};

class Dependencies final {
 public:
  Dependencies(duckdb::ClientContext& context,
               const duckdb::TableFunctionInitInput& input)
    : _session{context, nullptr}, _scope{input.scope} {
    const auto temporary =
      ConnectionContext::Get(context).View().TemporarySchema();
    irs::containers::FlatHashSet<Oid> places;
    for (const auto& schema : duckdb::ListCatalog(context, input).schemas) {
      const auto place = schema.temporary && schema.oid == temporary
                           ? ConnectionContext::Get(context).Session().Place()
                           : schema.database_oid;
      if (schema.view && places.insert(place).second) {
        _places.push_back(place);
      }
    }
    _listed.session = &_session;
  }

  const ListedDependency* Next(duckdb::ClientContext& context) {
    while (_row != _chunk.size() || Read(context)) {
      if (Load(_row++)) {
        return &_listed;
      }
    }
    return nullptr;
  }

  double Progress() const { return duckdb::Percent(_next, _places.size()); }

 private:
  static constexpr duckdb::idx_t kDependentAt = 0;
  static constexpr duckdb::idx_t kReferencedAt = 3;
  static constexpr duckdb::idx_t kTypeAt = 6;

  struct SideColumns {
    const int64_t* classes;
    const int64_t* objects;
    const int32_t* attributes;

    Side At(const catalog::CatalogView& view, duckdb::idx_t row) const {
      const auto oid = static_cast<Oid>(objects[row]);
      return {
        .object = classes[row] == kPgAttrdefTable
                    ? view.HoldingColumn(oid).get()
                    : view.Holding(oid).get(),
        .part = oid,
        .attnum = attributes[row],
      };
    }
  };

  SideColumns Columns(duckdb::idx_t first) const {
    return {
      duckdb::FlatVector::GetData<int64_t>(_chunk.data[first]),
      duckdb::FlatVector::GetData<int64_t>(_chunk.data[first + 1]),
      duckdb::FlatVector::GetData<int32_t>(_chunk.data[first + 2]),
    };
  }

  bool Read(duckdb::ClientContext& context) {
    _row = 0;
    while (true) {
      if (!_state) {
        if (_next == _places.size()) {
          return false;
        }
        Open(context, _places[_next++]);
      }
      _chunk.Reset();
      duckdb::TableFunctionInput input{
        .bind_data = _scan.bind_data.get(),
        .global_state = _state.get(),
      };
      _scan.function.function(context, input, _chunk);
      if (_chunk.size() != 0) {
        _dependent = Columns(kDependentAt);
        _referenced = Columns(kReferencedAt);
        _types =
          duckdb::FlatVector::GetData<duckdb::string_t>(_chunk.data[kTypeAt]);
        return true;
      }
      _state.reset();
    }
  }

  void Open(duckdb::ClientContext& context, Oid place) {
    const auto& table = catalog::Builtins::Get().Version().Find(kPgDependTable);
    _directory = DirectoryView(context, place);
    _listed.view =
      _directory ? &*_directory : &ConnectionContext::Get(context).View();
    _scan = ScanOf(context, {.object = table.get(), .place = place});
    duckdb::TableFunctionInitInput input{
      _scan.bind_data.get(),
      std::views::iota(duckdb::column_t{0}, duckdb::column_t{kTypeAt + 1}) |
        std::ranges::to<std::vector>(),
      {},
      nullptr};
    input.scope = _scope;
    _state = _scan.function.init_global(context, input);
    if (_chunk.ColumnCount() == 0) {
      _chunk.Initialize(context, irs::utils::downCast<SystemTableInfo>(
                                   *_scan.function.function_info)
                                   .types);
    }
  }

  bool Load(duckdb::idx_t row) {
    _listed.dependent = _dependent.At(*_listed.view, row);
    _listed.referenced = _referenced.At(*_listed.view, row);
    if (_listed.dependent.object == _listed.referenced.object) {
      return false;
    }
    _listed.type = _types[row].AsView().front();
    return true;
  }

  Session _session;
  const catalog::RunScope* _scope;
  std::vector<Oid> _places;
  size_t _next = 0;
  std::optional<catalog::CatalogView> _directory;
  connector::RelationScan _scan;
  std::unique_ptr<duckdb::GlobalTableFunctionState> _state;
  duckdb::DataChunk _chunk;
  SideColumns _dependent{};
  SideColumns _referenced{};
  const duckdb::string_t* _types = nullptr;
  duckdb::idx_t _row = 0;
  ListedDependency _listed;
};

Dependencies ListDependencies(duckdb::ClientContext& context,
                              duckdb::TableFunctionInitInput& input) {
  return {context, input};
}

}  // namespace

void RegisterDependencyFunction(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(
    duckdb::CatalogListing<kColumns, ListDependencies>("sdb_dependencies"));
}

}  // namespace sdb::pg
