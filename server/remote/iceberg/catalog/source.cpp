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

#include "server/remote/source.hpp"

#include <absl/algorithm/container.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/remote/cloud/token.hpp"
#include "server/remote/iceberg/catalog/names.hpp"
#include "server/remote/iceberg/catalog/rest.hpp"
#include "server/remote/iceberg/catalog/session.hpp"
#include "server/remote/iceberg/catalog/settings.hpp"
#include "server/remote/iceberg/catalog/table.hpp"
#include "server/remote/iceberg/function/functions.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/register.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::remote {
namespace {

constexpr std::string_view kDefaultSchema = "default_schema";
constexpr std::string_view kGoogle = "google";
constexpr std::string_view kClientOptions[] = {
  "client_id",
  "client_secret",
  "uri",
  "token",
  "refresh_token",
  "expires_in",
  "oauth2_scope",
  "oauth2_server_uri",
  "oauth2_grant_type",
  "extra_http_headers",
};
constexpr std::string_view kGoogleOptions[] = {
  "client_email", "private_key", "private_key_id",     "token_uri",
  "oauth2_scope", "uri",         "extra_http_headers",
};

std::optional<catalog::RemotePath> DefaultSchema(
  const catalog::Options& options) {
  const auto it = options.find(kDefaultSchema);
  if (it == options.end() || duckdb::StringValue::Get(it->second).empty()) {
    return std::nullopt;
  }
  return catalog::RemotePath{duckdb::StringValue::Get(it->second)};
}

class IcebergSource final : public catalog::Source {
 public:
  explicit IcebergSource(const catalog::Options& options)
    : _rest{options}, _schema{DefaultSchema(options)} {}

  void Connect(catalog::RemoteCall& call) final {
    _rest.Connect(call);
    if (_schema && !_rest.HasSchema(call, _schema->front())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
                      ERR_MSG("default_schema '", _schema->front(),
                              "' does not exist. ATTACH with no "
                              "DEFAULT_SCHEMA to successfully attach"));
    }
  }

  std::unique_ptr<catalog::RemoteSession> Begin(catalog::RemoteCall& call,
                                                bool) final {
    _rest.Connect(call);
    auto session = std::make_unique<IcebergSession>(call.session, _rest);
    if (duckdb::Settings::Get<duckdb::IcebergUseMetadataLogSetting>(
          call.session)) {
      session->State().as_of = Known().Now();
    }
    return session;
  }

 private:
  IcebergRest _rest;
  const std::optional<catalog::RemotePath> _schema;
};

std::shared_ptr<catalog::Source> MakeSource(const catalog::Options& options,
                                            bool) {
  return std::make_shared<IcebergSource>(options);
}

catalog::Options ParseAttached(std::string_view attached) {
  catalog::Options options;
  if (!attached.empty()) {
    options.emplace("warehouse", duckdb::Value{std::string{attached}});
  }
  return options;
}

std::unique_ptr<duckdb::KeyValueSecret> CreateSecret(
  duckdb::ClientContext& context, duckdb::CreateSecretInput& input) {
  const IcebergCredentials credentials{input.options};
  const auto session = HttpOptionsOf(context);
  auto options = irs::cloud::TokenOptions(session);
  if (input.provider == kGoogle) {
    if (!GoogleTokens(credentials, options)->Current()) {
      ThrowNoGoogleLogin();
    }
    return catalog::CreateSourceSecret(context, input);
  }
  if (credentials.token.empty()) {
    CheckIcebergLogin(credentials);
    LogGuessedServer(context, credentials);
    options.logger = session.logger;
    auto token = FetchIcebergToken(credentials, options);
    const auto set = [&](const char* name, duckdb::Value value) {
      input.options.insert_or_assign(name, std::move(value));
    };
    set("token", duckdb::Value{std::move(token.value)});
    if (!token.refresh_token.empty()) {
      set("refresh_token", duckdb::Value{std::move(token.refresh_token)});
    }
    if (token.expires_in > 0) {
      set("expires_in", duckdb::Value::INTEGER(token.expires_in));
    }
  }
  return catalog::CreateSourceSecret(context, input);
}

duckdb::named_parameter_type_map_t ParametersOf(
  std::span<const std::string_view> names) {
  duckdb::named_parameter_type_map_t parameters;
  for (const auto& option : IcebergOptions()) {
    if (absl::c_linear_search(names, option.name)) {
      parameters.emplace(option.name, option.type);
    }
  }
  return parameters;
}

void AddSecretType(duckdb::BuiltinFunctions& loader) {
  auto type = std::make_shared<catalog::SecretTypeDefinition>();
  type->module = kIceberg;
  type->providers.emplace_back("config", &CreateSecret,
                               ParametersOf(kClientOptions));
  type->providers.emplace_back(std::string{kGoogle}, &CreateSecret,
                               ParametersOf(kGoogleOptions));
  loader.Add(catalog::Kind::SecretType, kIceberg, std::move(type));
}

}  // namespace
}  // namespace sdb::remote
namespace duckdb {

void IcebergDefaultFormatVersionSetting::OnSet(SettingCallbackInfo&,
                                               Value& input) {
  const auto version = input.GetValue<uint64_t>();
  if (version == 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Writing Iceberg tables with format-version 1 is "
                            "not supported, use 2 or 3"));
  }
  if (version < 2 || version > MAX_ICEBERG_FORMAT_VERSION) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("'", Name, "' must be 2 or 3, got ", input.ToString()));
  }
}

void IcebergMetadataLogClockSkewMsSetting::OnSet(SettingCallbackInfo&,
                                                 Value& input) {
  if (input.GetValue<int64_t>() < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("'", Name, "' must be a non-negative number of milliseconds"));
  }
}

void IcebergUnsafeStructNullDefaultInterpSetting::OnSet(SettingCallbackInfo&,
                                                        Value& input) {
  if (!input.IsNull() && StringValue::Get(input) != "{}") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("'", Name, "' must be NULL or '{}', got '",
                            StringValue::Get(input), "'"));
  }
}

void RegisterIceberg(BuiltinFunctions& loader) {
  sdb::catalog::AddSource(loader,
                          {
                            .name = sdb::remote::kIceberg,
                            .secret_type = sdb::remote::kIceberg,
                            .options = sdb::remote::IcebergOptions(),
                            .default_namespace = sdb::remote::DefaultSchema,
                            .parse = sdb::remote::ParseAttached,
                            .make = sdb::remote::MakeSource,
                            .complete = sdb::remote::CompleteIceberg,
                            .fill = sdb::remote::FillIcebergColumn,
                            .max_staleness = absl::ZeroDuration(),
                            .commit = sdb::catalog::CommitKind::AtCommit,
                            .time_travel = true,
                            .reads_files = true,
                            .update_needs_whole_row = true,
                            .parallel_deletes = true,
                          });
  sdb::remote::AddSecretType(loader);
  RegisterIcebergFunctions(loader);
}

}  // namespace duckdb
