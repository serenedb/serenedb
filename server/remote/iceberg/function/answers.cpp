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

#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/object.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/oid.hpp"
#include "server/remote/iceberg/catalog/names.hpp"
#include "server/remote/iceberg/catalog/rest.hpp"
#include "server/remote/iceberg/catalog/session.hpp"
#include "server/remote/iceberg/function/functions.hpp"
#include "server/remote/iceberg/function/listing.hpp"
#include "server/remote/source.hpp"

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
  const JSONNode* Member(std::string_view name) const {
    return document->GetRoot().Get(name);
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

std::optional<Texts> TextsOf(const JSONNode* object) {
  if (!object || object->type != JSONValueType::OBJECT) {
    return std::nullopt;
  }
  Texts texts;
  for (const auto& name : object->Keys()) {
    const auto& value = *(&name + 1);
    texts.insert(std::string{name.GetString()},
                 value.type == JSONValueType::STRING
                   ? std::string{value.GetString()}
                   : std::string{});
  }
  return texts;
}

constexpr Col kLocation{
  "metadata_location",
  [](const Answer& row) {
    const auto* location = row.Member("metadata-location");
    return location && location->type == JSONValueType::STRING
             ? std::optional{location->GetString()}
             : std::nullopt;
  },
};
constexpr Col kMetadata{
  "metadata",
  [](ClientContext& context, const Answer& row) {
    const auto* metadata = row.Member("metadata");
    return metadata ? JsonToVariant(context, metadata->ToString())
                    : Vector{Value{LogicalType::VARIANT()}, count_t{1}};
  },
  &LogicalType::VARIANT,
};
constexpr Col kConfig{
  "config",
  [](const Answer& row) { return TextsOf(row.Member("config")); },
};
constexpr Col kCredentials{
  "storage_credentials",
  [](const Answer& row) -> std::optional<std::vector<Credential>> {
    const auto* given = row.Member("storage-credentials");
    if (!given || given->type != JSONValueType::ARRAY) {
      return std::nullopt;
    }
    std::vector<Credential> credentials;
    credentials.reserve(given->size);
    for (const auto& credential : given->Elements()) {
      credentials.emplace_back(
        irs::cloud::Json::Text(&credential, "prefix"),
        TextsOf(credential.Get("config")).value_or(Texts{}));
    }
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
