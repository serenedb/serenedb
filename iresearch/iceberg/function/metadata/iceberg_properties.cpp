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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "catalog/oid.hpp"
#include "catalog/source.hpp"
#include "iresearch/function/table/listing_function.hpp"
#include "iresearch/iceberg/catalog/iceberg_change.hpp"
#include "iresearch/iceberg/catalog/iceberg_names.hpp"
#include "iresearch/iceberg/catalog/iceberg_session.hpp"
#include "iresearch/iceberg/catalog/iceberg_table.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::remote::IcebergProperties;

constexpr std::string_view kFormatVersion = "format-version";
constexpr std::string_view kReserved[] = {
  kFormatVersion,
  "uuid",
  "snapshot-count",
  "current-snapshot-id",
  "current-snapshot-summary",
  "current-snapshot-timestamp-ms",
  "current-schema",
  "default-partition-spec",
  "default-sort-order",
};

enum class Holder : bool {
  Table,
  Schema,
};

enum class Use : uint8_t {
  Read,
  Set,
  Remove,
};

struct PropertyData final : TableFunctionData {
  sdb::catalog::Oid server = 0;
  std::shared_ptr<const sdb::catalog::RemoteObject> table;
  std::string schema;
  IcebergProperties updates;
  std::vector<std::string> removals;
};

struct Property {
  std::string name;
  std::string value;
};

struct Count {
  uint64_t properties = 0;
};

constexpr std::tuple kPropertyColumns{
  Col{"key", &Property::name},
  Col{"value", &Property::value},
};
constexpr std::tuple kCountColumns{Col{"success", &Count::properties}};

const std::string& TextOf(const Value& value, std::string_view what) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG(what, " must not be null"));
  }
  return StringValue::Get(value);
}

const std::vector<Value>& ItemsOf(const Value& list) {
  if (list.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("the properties must not be null"));
  }
  return ListValue::GetChildren(list);
}

void CheckReserved(const std::string& name, std::string_view function) {
  if (!absl::c_linear_search(kReserved, name)) {
    return;
  }
  if (name == kFormatVersion) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Cannot change 'format-version' with ", function,
                            "(), use ALTER TABLE ... SET ('format-version' = "
                            "...) to upgrade the table"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_RESERVED_NAME),
                  ERR_MSG("'", name,
                          "' is a reserved Iceberg table property and can't be "
                          "changed with ",
                          function, "()"));
}

template<Holder kHolder, Use kUse>
std::unique_ptr<FunctionData> Bind(ClientContext&,
                                   TableFunctionBindInput& input) {
  auto data = std::make_unique<PropertyData>();
  if constexpr (kHolder == Holder::Table) {
    auto table =
      sdb::remote::NamedIceberg(input, sdb::catalog::RemoteKind::Table);
    data->server = table.server->header.oid;
    data->table = std::move(table.object);
  } else {
    auto schema = sdb::remote::NamedIcebergSchema(input);
    data->server = schema.server;
    data->schema = std::move(schema.schema);
  }
  if constexpr (kUse != Use::Read) {
    input.binder->GetStatementProperties().Writes(data->server);
    const auto check = [&](const std::string& name) {
      if constexpr (kHolder == Holder::Table) {
        CheckReserved(name, input.table_function.GetName());
      }
    };
    if constexpr (kUse == Use::Set) {
      const auto given = input.inputs[1].DefaultCastAs(
        LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
      for (const auto& entry : ItemsOf(given)) {
        const auto& fields = StructValue::GetChildren(entry);
        const auto& name = TextOf(fields[0], "the name of a property");
        check(name);
        data->updates.insert_or_assign(
          name, TextOf(fields[1], "the value of a property"));
      }
    } else {
      for (const auto& entry : ItemsOf(input.inputs[1])) {
        const auto& name = TextOf(entry, "the name of a property");
        check(name);
        data->removals.push_back(name);
      }
    }
  }
  return data;
}

ListedRows<Property> List(ClientContext& context,
                          TableFunctionInitInput& input) {
  const auto& data = downCast<PropertyData>(*input.bind_data);
  const auto list = [](const IcebergProperties& properties) {
    std::vector<Property> rows;
    rows.reserve(properties.size());
    for (const auto& [name, value] : properties) {
      rows.emplace_back(name, value);
    }
    return rows;
  };
  if (data.table) {
    return list(sdb::remote::TableOf(*data.table).metadata->table_properties);
  }
  sdb::remote::IcebergCall iceberg{context, data.server};
  return list(iceberg.session.PropertiesOf(iceberg.call, data.schema));
}

ListedRows<Count> Change(ClientContext& context,
                         TableFunctionInitInput& input) {
  const auto& data = downCast<PropertyData>(*input.bind_data);
  sdb::remote::IcebergCall iceberg{context, data.server};
  Count count;
  if (data.table) {
    iceberg.session.ChangeTable(
      iceberg.call, *data.table, [&](sdb::remote::IcebergChange& change) {
        if (!data.updates.empty()) {
          change.SetProperties(data.updates);
        }
        if (!data.removals.empty()) {
          change.RemoveProperties(data.removals);
        }
        count.properties = change.Metadata().table_properties.size();
      });
  } else {
    count.properties = iceberg.session.ChangeProperties(
      iceberg.call, data.schema, data.updates, data.removals);
  }
  return std::vector{count};
}

template<Holder kHolder>
void AddFor(BuiltinFunctions& loader, std::string_view holder) {
  const auto names = absl::StrCat("iceberg_", holder, "_properties");
  const auto signature = [&] {
    return FunctionSignature{}.AddPositionalOnly(absl::StrCat(holder, "_name"),
                                                 LogicalType::VARCHAR);
  };
  loader.AddFunction(
    ListingFunction<kPropertyColumns, List, Bind<kHolder, Use::Read>>(
      names, signature()));
  loader.AddFunction(
    ListingFunction<kCountColumns, Change, Bind<kHolder, Use::Set>>(
      absl::StrCat("set_", names),
      signature().AddPositionalOnly("properties", LogicalType::ANY)));
  loader.AddFunction(
    ListingFunction<kCountColumns, Change, Bind<kHolder, Use::Remove>>(
      absl::StrCat("remove_", names),
      signature().AddPositionalOnly("property_names",
                                    LogicalType::LIST(LogicalType::VARCHAR))));
}

}  // namespace

void AddIcebergProperties(BuiltinFunctions& loader) {
  AddFor<Holder::Table>(loader, "table");
  AddFor<Holder::Schema>(loader, "schema");
}

}  // namespace duckdb
