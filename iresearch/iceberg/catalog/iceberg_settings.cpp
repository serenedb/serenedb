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

#include "iresearch/iceberg/catalog/iceberg_settings.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <iresearch/common/types/value.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "catalog/secret.h"
#include "catalog/view.h"

namespace sdb::remote {
namespace {

constexpr std::string_view kWarehouse = "warehouse";
constexpr std::string_view kLogin = "authorization_type";
constexpr std::string_view kSigner = "signing secret";
constexpr std::string_view kSignerRegion = "signing secret region";
constexpr std::string_view kUriSecret = "secret of uri";
constexpr std::string_view kStorageTypes[] = {"s3", "aws"};
constexpr size_t kAccountDigits = 12;

class Reader {
 public:
  explicit Reader(const catalog::Options& options) : _options{options} {}

  bool Has(std::string_view name) const { return _options.contains(name); }

  std::string Text(std::string_view name) const {
    const auto it = _options.find(name);
    return it == _options.end() ? std::string{} : it->second.ToString();
  }

  bool Flag(std::string_view name, bool otherwise) const {
    const auto it = _options.find(name);
    return it == _options.end() ? otherwise
                                : duckdb::BooleanValue::Get(it->second);
  }

  template<typename T>
  T Chosen(std::string_view name, T otherwise) const {
    const auto it = _options.find(name);
    return it == _options.end()
             ? otherwise
             : catalog::ChoiceOf<T>(name, duckdb::StringValue::Get(it->second));
  }

  IcebergEndpoint Endpoint() const {
    return Chosen("endpoint_type", IcebergEndpoint::Rest);
  }

  IcebergLogin Login() const {
    return Chosen(kLogin, Endpoint() == IcebergEndpoint::Rest
                            ? IcebergLogin::OAuth2
                            : IcebergLogin::SigV4);
  }

 private:
  const catalog::Options& _options;
};

bool IsGlueCatalog(std::string_view name) noexcept {
  const auto account = name.substr(0, name.find(':'));
  if (account.size() == kAccountDigits &&
      absl::c_all_of(account, absl::ascii_isdigit)) {
    if (name.size() == kAccountDigits) {
      return true;
    }
    name.remove_prefix(kAccountDigits + 1);
  } else if (!name.contains('/')) {
    return name == ":";
  }
  return !name.empty() && !name.contains(':') && !name.starts_with('/') &&
         !name.ends_with('/');
}

void CheckGlueWarehouse(std::string_view warehouse) {
  if (!IsGlueCatalog(warehouse)) {
    catalog::ThrowInvalidOption(
      kWarehouse, warehouse,
      "Glue needs \":\", the 12 digits of an account, \"catalog1/catalog2\" or "
      "\"account:catalog1/catalog2\".");
  }
}

bool IsGiven(const catalog::ServerDefinition& server) {
  return absl::c_any_of(IcebergOptions(),
                        [&](const catalog::SourceOption& option) {
                          return option.login &&
                                 server.options.contains(option.name);
                        });
}

}  // namespace

IcebergCredentials::IcebergCredentials(const catalog::Options& options) {
  const Reader reader{options};
  if (const auto it = options.find("extra_http_headers");
      it != options.end()) {
    irs::http::MergeHeaders(it->second, headers);
  }
  token = reader.Text("token");
  client_id = reader.Text("client_id");
  client_secret = reader.Text("client_secret");
  refresh_token = reader.Text("refresh_token");
  client_email = reader.Text("client_email");
  private_key =
    absl::StrReplaceAll(reader.Text("private_key"), {{"\\n", "\n"}});
  private_key_id = reader.Text("private_key_id");
  token_uri = reader.Text("token_uri");
  scope = reader.Text("oauth2_scope");
  if (const auto it = options.find("expires_in"); it != options.end()) {
    expires_in = duckdb::IntegerValue::Get(it->second);
  }
  const auto grant = absl::AsciiStrToLower(reader.Text("oauth2_grant_type"));
  if (!grant.empty() && grant != "client_credentials" &&
      (grant != "refresh_token" || refresh_token.empty())) {
    catalog::ThrowInvalidOption(
      "oauth2_grant_type", grant,
      grant == "refresh_token"
        ? "It needs the option \"refresh_token\"."
        : "Available values: client_credentials, refresh_token.");
  }
  server_uri = reader.Text("oauth2_server_uri");
  if (server_uri.empty() && reader.Has("uri")) {
    server_uri = absl::StrCat(WithoutSlashes(reader.Text("uri")),
                              "/v1/oauth/tokens");
    guessed_server_uri = true;
  }
}

void CheckIcebergLogin(const IcebergCredentials& credentials) {
  const bool has_client =
    !credentials.client_id.empty() && !credentials.client_secret.empty();
  if (!credentials.token.empty()) {
    if (!credentials.refresh_token.empty() && !has_client) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                      ERR_MSG("Refresh-token credentials require both "
                              "'client_id' and 'client_secret'"));
    }
    return;
  }
  if (credentials.server_uri.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("AUTHORIZATION_TYPE is 'oauth2', yet no 'oauth2_server_uri' was "
              "provided, and no 'uri' was provided to fall back on. Please "
              "provide one or change the 'authorization_type'."));
  }
  if (!has_client) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("Missing required parameter '",
              credentials.client_id.empty() ? "client_id" : "client_secret",
              "' for authorization_type 'oauth2'"));
  }
}

IcebergSettings::IcebergSettings(const catalog::Options& options)
  : credentials{options} {
  const Reader reader{options};
  warehouse = reader.Text(kWarehouse);
  default_region = reader.Text("default_region");
  signing_service = reader.Text("sigv4_service");
  signing_region = reader.Text("sigv4_region");
  uri = WithoutSlashes(reader.Text("uri"));
  uri_secret = reader.Text(kUriSecret);
  endpoint = reader.Endpoint();
  const bool aws = endpoint != IcebergEndpoint::Rest;
  if (aws && reader.Has(kLogin)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("'authorization_type' can not be combined with "
                            "'endpoint_type'"));
  }
  login = reader.Login();
  if (aws) {
    const auto region = [&] {
      if (endpoint == IcebergEndpoint::S3Tables) {
        return RegionOfTables(warehouse);
      }
      CheckGlueWarehouse(warehouse);
      return signing_region.empty() ? reader.Text(kSignerRegion)
                                    : signing_region;
    }();
    const std::string_view service =
      endpoint == IcebergEndpoint::Glue ? "glue" : "s3tables";
    if (uri.empty()) {
      uri = absl::StrCat("https://", service, ".", region,
                         ".amazonaws.com/iceberg");
    }
    if (signing_region.empty()) {
      signing_region = region;
    }
    if (signing_service.empty()) {
      signing_service = service;
    }
  }
  if (uri.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
                    ERR_MSG("Missing 'uri' option for Iceberg attach"));
  }
  uri =
    WithScheme(uri, login == IcebergLogin::SigV4 ? "https://" : "http://");
  vended_credentials = reader.Chosen("access_delegation_mode",
                                     IcebergDelegation::VendedCredentials) ==
                       IcebergDelegation::VendedCredentials;
  describes_when_listing =
    reader.Chosen("table_resolution", IcebergResolution::Lazy) ==
    IcebergResolution::Eager;
  stage_create_tables = reader.Flag("stage_create_tables", !aws);
  remove_files_on_delete = reader.Flag("remove_files_on_delete", !aws);
  purge_requested = reader.Flag("purge_requested", aws);
  multi_table_commit = !reader.Flag("disable_multi_table_commit", false);
  skip_create_table_metadata_updates =
    reader.Flag("skip_create_table_metadata_updates", false);
  nested_namespaces = reader.Flag("support_nested_namespaces", false);
  location_from_namespace =
    reader.Flag("default_table_location_from_namespace", false);
  use_metadata_location = reader.Flag("use_metadata_location", false);
  encode_entire_prefix = reader.Flag("encode_entire_prefix", false);
}

std::span<const catalog::SourceOption> IcebergOptions() {
  static const catalog::SourceOption kOptions[] = {
    {.name = "uri", .type = duckdb::LogicalType::VARCHAR},
    {.name = kWarehouse, .type = duckdb::LogicalType::VARCHAR},
    {.name = "default_schema", .type = duckdb::LogicalType::VARCHAR},
    {.name = "endpoint_type", .type = duckdb::LogicalType::VARCHAR},
    {.name = kLogin, .type = duckdb::LogicalType::VARCHAR},
    {.name = "access_delegation_mode", .type = duckdb::LogicalType::VARCHAR},
    {.name = "table_resolution", .type = duckdb::LogicalType::VARCHAR},
    {.name = "stage_create_tables", .type = duckdb::LogicalType::BOOLEAN},
    {
      .name = "disable_multi_table_commit",
      .type = duckdb::LogicalType::BOOLEAN,
    },
    {
      .name = "skip_create_table_metadata_updates",
      .type = duckdb::LogicalType::BOOLEAN,
    },
    {.name = "remove_files_on_delete", .type = duckdb::LogicalType::BOOLEAN},
    {
      .name = "support_nested_namespaces",
      .type = duckdb::LogicalType::BOOLEAN,
    },
    {.name = "purge_requested", .type = duckdb::LogicalType::BOOLEAN},
    {
      .name = "default_table_location_from_namespace",
      .type = duckdb::LogicalType::BOOLEAN,
    },
    {.name = "use_metadata_location", .type = duckdb::LogicalType::BOOLEAN},
    {.name = "encode_entire_prefix", .type = duckdb::LogicalType::BOOLEAN},
    {.name = "default_region", .type = duckdb::LogicalType::VARCHAR},
    {.name = "sigv4_service", .type = duckdb::LogicalType::VARCHAR},
    {.name = "sigv4_region", .type = duckdb::LogicalType::VARCHAR},
    {
      .name = "extra_http_headers",
      .type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR,
                                       duckdb::LogicalType::VARCHAR),
    },
    {
      .name = "token",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .login = true,
    },
    {
      .name = "client_id",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .login = true,
    },
    {
      .name = "client_secret",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .login = true,
    },
    {
      .name = "refresh_token",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .login = true,
    },
    {
      .name = "expires_in",
      .type = duckdb::LogicalType::INTEGER,
      .login = true,
    },
    {
      .name = "oauth2_scope",
      .type = duckdb::LogicalType::VARCHAR,
      .login = true,
    },
    {
      .name = "oauth2_server_uri",
      .type = duckdb::LogicalType::VARCHAR,
      .login = true,
    },
    {
      .name = "oauth2_grant_type",
      .type = duckdb::LogicalType::VARCHAR,
      .login = true,
    },
    {
      .name = "client_email",
      .type = duckdb::LogicalType::VARCHAR,
      .login = true,
    },
    {
      .name = "private_key",
      .type = duckdb::LogicalType::VARCHAR,
      .password = true,
      .login = true,
    },
    {
      .name = "private_key_id",
      .type = duckdb::LogicalType::VARCHAR,
      .login = true,
    },
    {
      .name = "token_uri",
      .type = duckdb::LogicalType::VARCHAR,
      .login = true,
    },
  };
  return kOptions;
}

void CompleteIceberg(catalog::RemoteCall& call,
                     const duckdb::KeyValueSecret* secret,
                     catalog::Options& settings) {
  const Reader reader{settings};
  const auto& server = call.server.As<catalog::ServerDefinition>();
  const auto login = reader.Login();
  if (login == IcebergLogin::SigV4) {
    const auto signer = SigningSecret(call);
    const auto& definition = signer->As<catalog::SecretDefinition>();
    auto text = absl::StrCat(definition.type, " ", definition.provider);
    for (const auto& [name, value] : definition.options) {
      const auto printed = value.ToString();
      absl::StrAppend(&text, " ", name, " ", printed.size(), " ", printed);
    }
    const auto region =
      reader.Has("sigv4_region")
        ? duckdb::Value{}
        : catalog::ValuesOf(&call.session, *signer)->TryGetValue("region");
    if (!region.IsNull()) {
      settings.insert_or_assign(std::string{kSignerRegion}, region);
    } else if (!reader.Has("sigv4_region") &&
               reader.Endpoint() == IcebergEndpoint::Glue) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
        ERR_MSG("secret \"", signer->header.name, "\" has no region"),
        ERR_DETAIL("The endpoint of Glue is in the region of its secret."));
    }
    settings.insert_or_assign(std::string{kSigner},
                              duckdb::Value{std::move(text)});
    return;
  }
  if (server.secret != 0 &&
      (!secret || std::string_view{secret->GetType()} != "iceberg")) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("the secret of server \"", call.server.header.name,
                            "\" is not of type iceberg"));
  }
  const bool given = IsGiven(server);
  const bool google = secret && !given &&
                      std::string_view{secret->GetProvider()} == "google";
  if (google) {
    settings.insert_or_assign(std::string{kLogin}, duckdb::Value{"google"});
  }
  if (login != IcebergLogin::OAuth2) {
    return;
  }
  if (server.secret != 0 && given) {
    std::vector<std::string_view> names;
    for (const auto& option : IcebergOptions()) {
      if (option.login && server.options.contains(option.name)) {
        names.push_back(option.name);
      }
    }
    absl::c_sort(names);
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Both 'secret' and the following oauth2 option(s) were given: ",
              absl::StrJoin(names, ", "), ". These are mutually exclusive"));
  }
  if (!secret && !given) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("AUTHORIZATION_TYPE is 'oauth2', yet no 'secret' was provided, "
              "and no client_id+client_secret were provided. Please provide "
              "one of the listed options or change the "
              "'authorization_type'."));
  }
  if (secret && !reader.Has("uri")) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FDW_OPTION_NAME_NOT_FOUND),
      ERR_MSG("No 'uri' was given to attach, and no 'uri' could be retrieved "
              "from the ICEBERG secret!"));
  }
  if (!google) {
    CheckIcebergLogin(IcebergCredentials{settings});
  }
  if (secret && !server.options.contains("uri")) {
    settings.insert_or_assign(
      std::string{kUriSecret},
      duckdb::Value{secret->GetName().GetIdentifierName()});
  }
}

catalog::ObjectPtr SigningSecret(catalog::RemoteCall& call) {
  const auto accepted = [](const catalog::Object& secret) {
    return absl::c_linear_search(kStorageTypes,
                                 secret.As<catalog::SecretDefinition>().type);
  };
  const auto& server = call.server.As<catalog::ServerDefinition>();
  if (server.secret != 0) {
    auto secret = call.session.View().Find(server.secret);
    if (!secret || !accepted(*secret)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
        ERR_MSG("the secret of server \"", call.server.header.name,
                "\" is not of type s3 or aws"),
        ERR_DETAIL("Requests to this server are signed with AWS keys."));
    }
    return secret;
  }
  for (const auto type : kStorageTypes) {
    if (auto secret = catalog::FindSecretByName(
          call.session, call.secrets, absl::StrCat("__default_", type))) {
      return secret;
    }
    if (auto secret =
          catalog::FindSecret(&call.session, call.secrets, type,
                              absl::StrCat(type, "://"))) {
      return secret;
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
    ERR_MSG("no secret of type s3 or aws exists for server \"",
            call.server.header.name, "\""),
    ERR_HINT("Requests to this server are signed with AWS keys. Create such a "
             "secret and name it with the option \"secret\"."));
}

std::string RegionOfTables(std::string_view warehouse) {
  const std::vector<std::string_view> parts =
    absl::StrSplit(warehouse, absl::MaxSplits(':', 5));
  if (parts.size() != 6 || parts[0] != "arn" || parts[1].empty() ||
      parts[2].empty() || parts[3].empty() || parts[5].empty()) {
    catalog::ThrowInvalidOption(
      kWarehouse, warehouse,
      "S3 Tables need the ARN of the table bucket: "
      "arn:<partition>:s3tables:<region>:<account>:bucket/<name>.");
  }
  return std::string{parts[3]};
}

std::string WithScheme(std::string_view uri, std::string_view scheme) {
  return WithoutScheme(uri).size() == uri.size() ? absl::StrCat(scheme, uri)
                                                 : std::string{uri};
}

std::string_view WithoutScheme(std::string_view uri) noexcept {
  for (const std::string_view scheme : {"https://", "http://"}) {
    if (absl::StartsWithIgnoreCase(uri, scheme)) {
      return uri.substr(scheme.size());
    }
  }
  return uri;
}

std::string_view WithoutSlashes(std::string_view uri) noexcept {
  return uri.substr(0, uri.find_last_not_of('/') + 1);
}

}  // namespace sdb::remote
