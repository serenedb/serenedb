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

#include <absl/functional/function_ref.h>
#include <absl/time/time.h>

#include <cstdint>
#include <iresearch/cloud/aws/sigv4.hpp>
#include <iresearch/cloud/token.hpp>
#include <iresearch/common/json_document.hpp>
#include <iresearch/http/client.hpp>
#include <iresearch/iceberg/catalog/iceberg_settings.hpp>
#include <iresearch/iceberg/rest_catalog/objects/load_credentials_response.hpp>
#include <iresearch/iceberg/rest_catalog/objects/load_table_result.hpp>
#include <iresearch/iceberg/rest_catalog/objects/load_view_result.hpp>
#include <iresearch/iceberg/rest_catalog/objects/struct_field.hpp>
#include <iresearch/iceberg/rest_catalog/objects/type.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/utils/blocking_once.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "catalog/object.hpp"
#include "catalog/source.hpp"

namespace sdb::remote {

enum class IcebergCan : uint8_t {
  FindSchema,
  GetSchema,
  ChangeSchema,
  ListViews,
  GetView,
  CreateView,
  CommitMany,
  GetKeys,
  PlanScan,
};

enum class IcebergOutcome : uint8_t {
  Done,
  Conflict,
  Unknown,
};

struct IcebergRequest {
  irs::http::Method method = irs::http::Method::Get;
  bool delegates = false;
  bool once = false;
  std::string path;
  std::string query;
  std::string_view body;
  std::string_view idempotency_key;
};

struct IcebergToken {
  std::string value;
  std::string refresh_token;
  int32_t expires_in = 0;
};

irs::http::Options HttpOptionsOf(duckdb::ClientContext& context);
void LogGuessedServer(duckdb::ClientContext& context,
                      const IcebergCredentials& credentials);
IcebergToken FetchIcebergToken(const IcebergCredentials& credentials,
                               const irs::http::Options& options);
std::shared_ptr<irs::cloud::TokenSource> GoogleTokens(
  const IcebergCredentials& credentials, const irs::http::Options& options);
[[noreturn]] void ThrowNoGoogleLogin();
void Pause(duckdb::ClientContext& context, absl::Duration duration);

template<typename T>
std::string ToJson(const T& object) {
  duckdb::JSONWriter writer;
  writer.SetRoot(object.ToJSON(writer));
  return writer.ToString(duckdb::JSONWriteFlags::ALLOW_INF_AND_NAN);
}

class IcebergRest final {
 public:
  explicit IcebergRest(const catalog::Options& options) : _settings{options} {}

  const IcebergSettings& Settings() const noexcept { return _settings; }
  bool Can(IcebergCan what) const noexcept {
    return (_can >> static_cast<uint32_t>(what) & 1) != 0;
  }

  void Connect(catalog::RemoteCall& call);
  std::string SchemaPath(std::string_view schema) const;
  std::string PathOf(const catalog::RemotePath& object,
                     std::string_view kind) const;
  std::string UrlOf(const IcebergRequest& request) const;

  irs::http::Response Send(catalog::RemoteCall& call,
                           const IcebergRequest& request);
  std::unique_ptr<duckdb::JSONDocument> Parse(
    const catalog::RemoteCall& call, const IcebergRequest& request,
    const irs::http::Response& response) const;
  [[noreturn]] void ThrowRefused(const catalog::RemoteCall& call,
                                 const IcebergRequest& request,
                                 const irs::http::Response& response) const;

  bool Schemas(catalog::RemoteCall& call, std::string_view parent,
               absl::FunctionRef<void(std::string)> found);
  bool Names(catalog::RemoteCall& call, std::string_view schema,
             std::string_view kind, absl::FunctionRef<void(std::string)> found);
  bool HasSchema(catalog::RemoteCall& call, std::string_view schema);
  irs::containers::FlatHashMap<std::string, std::string> PropertiesOf(
    catalog::RemoteCall& call, std::string_view schema);
  std::optional<duckdb::rest_api_objects::LoadTableResult> Table(
    catalog::RemoteCall& call, const catalog::RemotePath& table);
  std::optional<duckdb::rest_api_objects::LoadViewResult> View(
    catalog::RemoteCall& call, const catalog::RemotePath& view);
  std::vector<duckdb::rest_api_objects::StorageCredential> Keys(
    catalog::RemoteCall& call, const catalog::RemotePath& table,
    std::string_view plan);
  duckdb::rest_api_objects::LoadTableResult Create(catalog::RemoteCall& call,
                                                   std::string_view schema,
                                                   std::string_view body);
  IcebergOutcome Change(catalog::RemoteCall& call, IcebergRequest request,
                        std::string* conflict = nullptr);

 private:
  template<typename T>
  std::optional<T> Load(catalog::RemoteCall& call,
                        const IcebergRequest& request);
  template<typename Page, typename Use>
  bool ForEachPage(catalog::RemoteCall& call, IcebergRequest request,
                   Use&& use);
  bool MaySendName(catalog::RemoteCall& call, const catalog::RemotePath& object,
                   std::string_view kind);
  irs::http::Response Attempt(catalog::RemoteCall& call,
                              const irs::http::Options& options,
                              std::string_view url,
                              const IcebergRequest& request,
                              const irs::cloud::Token* token);

  const IcebergSettings _settings;
  irs::BlockingOnce _connected;
  std::shared_ptr<irs::cloud::TokenSource> _tokens;
  irs::aws::SigningKeys _signing_keys;
  std::string _base;
  std::string _separator = "\x1f";
  uint32_t _can = 0;
};

}  // namespace sdb::remote
