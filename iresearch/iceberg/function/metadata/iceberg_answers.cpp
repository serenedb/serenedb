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
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "catalog/oid.hpp"
#include "catalog/source.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/iceberg/catalog/iceberg_names.hpp"
#include "iresearch/iceberg/catalog/iceberg_rest.hpp"
#include "iresearch/iceberg/catalog/iceberg_session.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/function/iceberg_listing.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

using sdb::catalog::RemoteKind;
using Texts = InsertionOrderPreservingMap<std::string>;

struct Credential {
  std::string_view prefix;
  Texts config;
};

struct AskedData final : TableFunctionData {
  sdb::catalog::Oid server = 0;
  std::shared_ptr<const sdb::catalog::RemoteObject> object;
};

struct Answer {
  JSONValue Member(std::string_view name) const {
    return document->GetRoot().GetMember(name);
  }

  std::unique_ptr<JSONDocument> document;
  std::string url;
};

}  // namespace

template<>
struct ListedCell<Credential> {
  static LogicalType Type() {
    return LogicalType::STRUCT({
      {"prefix", LogicalType::VARCHAR},
      {"config", ListedCell<Texts>::Type()},
    });
  }
  static void Write(Vector& vector, idx_t row, const Credential& value) {
    auto& fields = StructVector::GetEntries(vector);
    ListedCell<std::string_view>::Write(fields[0], row, value.prefix);
    ListedCell<Texts>::Write(fields[1], row, value.config);
  }
};

namespace {

Texts TextsOf(const JSONValue& object) {
  Texts texts;
  object.IterateObject([&](std::string_view name, const JSONValue& value) {
    texts.insert(std::string{name}, std::string{value.GetString()});
  });
  return texts;
}

constexpr Col kLocation{
  "metadata_location",
  [](const Answer& row) {
    const auto location = row.Member("metadata-location");
    return location.IsString() ? std::optional{location.GetString()}
                               : std::nullopt;
  },
};
constexpr Col kMetadata{
  "metadata",
  [](ClientContext& context, const Answer& row) {
    const auto metadata = row.Member("metadata");
    return metadata.IsValid()
             ? JsonToVariant(context, metadata.ToString())
             : Vector{Value{LogicalType::VARIANT()}, count_t{1}};
  },
  &LogicalType::VARIANT,
};
constexpr Col kConfig{
  "config",
  [](const Answer& row) {
    const auto config = row.Member("config");
    return config.IsObject() ? std::optional{TextsOf(config)} : std::nullopt;
  },
};
constexpr Col kCredentials{
  "storage_credentials",
  [](const Answer& row) -> std::optional<std::vector<Credential>> {
    const auto given = row.Member("storage-credentials");
    if (!given.IsArray()) {
      return std::nullopt;
    }
    std::vector<Credential> credentials;
    given.IterateArray([&](const JSONValue& credential) {
      credentials.emplace_back(credential.GetMember("prefix").GetString(),
                               TextsOf(credential.GetMember("config")));
    });
    return credentials;
  },
};
constexpr Col kUrl{"request_url", &Answer::url};

constexpr std::tuple kTableColumns{
  kLocation, kMetadata, kConfig, kCredentials, kUrl,
};
constexpr std::tuple kViewColumns{kLocation, kMetadata, kConfig, kUrl};

template<RemoteKind kKind>
std::unique_ptr<FunctionData> Bind(ClientContext&,
                                   TableFunctionBindInput& input) {
  auto asked = sdb::remote::NamedIceberg(input, kKind);
  auto data = std::make_unique<AskedData>();
  data->server = asked.server->header.oid;
  data->object = std::move(asked.object);
  return data;
}

ListedRows<Answer> Ask(ClientContext& context, TableFunctionInitInput& input) {
  const auto& data = downCast<AskedData>(*input.bind_data);
  const bool table = data.object->kind == RemoteKind::Table;
  sdb::remote::IcebergCall iceberg{context, data.server};
  auto& rest = iceberg.session.Rest();
  const sdb::remote::IcebergRequest request{
    .delegates = table,
    .path = rest.PathOf(data.object->path, table ? "tables" : "views"),
  };
  auto response = rest.Send(iceberg.call, request);
  if (!response.Success()) {
    rest.ThrowRefused(iceberg.call, request, response);
  }
  std::vector<Answer> rows;
  rows.emplace_back(rest.Parse(iceberg.call, request, response),
                    std::move(response.url));
  return rows;
}

}  // namespace

void AddIcebergAnswers(BuiltinFunctions& loader) {
  const auto signature = [] {
    return FunctionSignature{}.AddPositionalOnly("path", LogicalType::VARCHAR);
  };
  auto load = ListingFunction<kTableColumns, Ask, Bind<RemoteKind::Table>>(
    "iceberg_load_table_response", signature());
  load.required_capability = RoleCapability::Superuser;
  loader.AddFunction(std::move(load));
  loader.AddFunction(ListingFunction<kViewColumns, Ask, Bind<RemoteKind::View>>(
    "iceberg_view_metadata", signature()));
}

}  // namespace duckdb
