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

#include "iresearch/httpfs/settings.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <cstdlib>
#include <iresearch/common/exception.hpp>
#include <iresearch/common/local_file_system.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/httpfs/s3/config.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/secret/secret.hpp>

namespace irs::httpfs {
namespace {

void MergeHeaders(const duckdb::Value& headers, http::Options& options) {
  if (headers.IsNull()) {
    return;
  }
  if (headers.type().id() != duckdb::LogicalTypeId::MAP) {
    throw duckdb::InvalidInputException(
      "extra_http_headers must be a MAP(VARCHAR, VARCHAR), got \"%s\"",
      headers.type().ToString());
  }
  for (const auto& child : duckdb::MapValue::GetChildren(headers)) {
    const auto& pair = duckdb::StructValue::GetChildren(child);
    auto name = pair[0].GetValue<std::string>();
    if (pair[1].IsNull()) {
      throw duckdb::InvalidInputException(
        "extra_http_headers value for \"%s\" must not be NULL", name);
    }
    auto value = pair[1].GetValue<std::string>();
    auto it = absl::c_find_if(options.extra_headers, [&](const auto& header) {
      return absl::EqualsIgnoreCase(header.first, name);
    });
    if (it != options.extra_headers.end()) {
      it->second = std::move(value);
    } else {
      options.extra_headers.emplace_back(std::move(name), std::move(value));
    }
  }
}

void GlobalOnly(duckdb::SetScope scope, std::string_view setting) {
  if (scope == duckdb::SetScope::SESSION || scope == duckdb::SetScope::LOCAL) {
    throw duckdb::InvalidInputException("%s can only be set globally",
                                        std::string{setting});
  }
}

bool Disabled(const duckdb::Value& value) {
  return !value.IsNull() && !value.GetValue<bool>();
}

void ChangeUrlParameters(duckdb::ClientContext& context,
                         const duckdb::Value& next) {
  duckdb::Value current;
  if (!Disabled(next) &&
      duckdb::DBConfig::GetConfig(context).TryGetCurrentSetting(
        duckdb::Identifier{s3::kUrlParameters}, current) &&
      Disabled(current)) {
    throw duckdb::InvalidInputException(
      "%s cannot be changed after being explicitly disabled",
      s3::kUrlParameters);
  }
}

void AtLeastOne(const duckdb::Value& value, const char* setting) {
  if (value.IsNull() || value.GetValue<uint64_t>() == 0) {
    throw duckdb::InvalidInputException("%s must be at least 1", setting);
  }
}

void SetFromEnvironment(duckdb::DBConfig& config, const char* setting,
                        const char* variable) {
  const char* value = std::getenv(variable);
  if (!value) {
    return;
  }
  const auto lower = absl::AsciiStrToLower(value);
  if (lower == "true" || lower == "false") {
    config.SetOption(duckdb::Identifier{setting},
                     duckdb::Value::BOOLEAN(lower == "true"));
  } else {
    config.SetOption(duckdb::Identifier{setting}, duckdb::Value{value});
  }
}

}  // namespace

http::Options HttpOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                          duckdb::FileOpenerInfo& info,
                          std::span<const char* const> secret_types) {
  auto options = http::ReadOptions(opener, &info);
  if (!opener) {
    return options;
  }
  if (!Setting(opener, "httpfs_connection_caching", true)) {
    options.keep_alive = false;
  }
  if (secret_types.empty()) {
    return options;
  }
  duckdb::KeyValueSecretReader reader{
    *opener, &info, const_cast<const char**>(secret_types.data()),
    secret_types.size()};
  duckdb::Value value;
  if (reader.TryGetSecretKey(duckdb::Identifier{"http_proxy"}, value) &&
      !value.IsNull()) {
    if (auto proxy = value.ToString(); !proxy.empty()) {
      http::ParseProxy(proxy, options.proxy);
    }
  }
  if (reader.TryGetSecretKey(duckdb::Identifier{"verify_ssl"}, value) &&
      !value.IsNull()) {
    options.verify = value.GetValue<bool>();
  }
  reader.TryGetSecretKey(duckdb::Identifier{"http_proxy_username"},
                         options.proxy.username);
  reader.TryGetSecretKey(duckdb::Identifier{"http_proxy_password"},
                         options.proxy.password);
  reader.TryGetSecretKey(duckdb::Identifier{"bearer_token"},
                         options.bearer_token);
  if (reader.TryGetSecretKey(duckdb::Identifier{"extra_http_headers"}, value)) {
    MergeHeaders(value, options);
  }
  return options;
}

void RegisterSettings(duckdb::DBConfig& config) {
  using duckdb::LogicalType;
  using duckdb::Value;
  const http::Options defaults;
  config.AddExtensionOption(
    "http_timeout",
    "HTTP timeout read/write/connection/retry (in seconds), 0 for none; a "
    "ranged read fails after this many seconds plus one per MiB it asks for",
    LogicalType::UBIGINT,
    Value::UBIGINT(static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::seconds>(defaults.timeout)
        .count())));
  config.AddExtensionOption(
    "http_connect_timeout_ms",
    "How long connecting to an HTTP server, TLS included, may take before the "
    "request is retried (in milliseconds), 0 for no limit; never longer than "
    "http_timeout",
    LogicalType::UBIGINT,
    Value::UBIGINT(static_cast<uint64_t>(defaults.connect_timeout.count())));
  config.AddExtensionOption("http_retries", "HTTP retries on I/O error",
                            LogicalType::UBIGINT,
                            Value::UBIGINT(defaults.retries));
  config.AddExtensionOption(
    "http_retry_wait_ms", "Time between retries", LogicalType::UBIGINT,
    Value::UBIGINT(static_cast<uint64_t>(defaults.retry_wait.count())));
  config.AddExtensionOption(
    "http_retry_backoff",
    "Backoff factor for exponentially increasing retry wait time",
    LogicalType::FLOAT, Value::FLOAT(defaults.retry_backoff));
  config.AddExtensionOption(
    "http_keep_alive",
    "Keep alive connections. Setting this to false can help when running into "
    "connection failures",
    LogicalType::BOOLEAN, Value::BOOLEAN(defaults.keep_alive));
  config.AddExtensionOption(
    "extra_http_headers", "Extra HTTP headers added to every request",
    LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
    Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, {}, {}),
    [](duckdb::ClientContext&, duckdb::SetScope, Value& parameter) {
      if (parameter.IsNull()) {
        throw duckdb::InvalidInputException(
          "NULL is not a valid option for extra_http_headers");
      }
      http::Options options;
      MergeHeaders(parameter, options);
    },
    duckdb::SetScope::GLOBAL);
  config.AddExtensionOption("force_download", "Forces upfront download of file",
                            LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption(
    "force_download_threshold",
    "Forces upfront download of files smaller than the given size in bytes",
    LogicalType::UBIGINT, Value::UBIGINT(0));
  config.AddExtensionOption(
    "auto_fallback_to_full_download",
    "Allows automatically falling back to full file downloads when possible.",
    LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption("allow_asterisks_in_http_paths",
                            "Allow '*' character in URLs users can query",
                            LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption(
    "enable_curl_server_cert_verification",
    "Verify the certificates of HTTPS servers; a secret's VERIFY_SSL "
    "overrides it for its paths.",
    LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(
    "enable_server_cert_verification",
    "Has no effect; enable_curl_server_cert_verification turns certificate "
    "verification off.",
    LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption(
    "ca_cert_file",
    "Path to a custom certificate file for self-signed certificates.",
    LogicalType::VARCHAR, Value{""},
    [](duckdb::ClientContext& context, duckdb::SetScope, Value& parameter) {
      if (parameter.IsNull()) {
        throw duckdb::InvalidInputException(
          "NULL is not a valid option for ca_cert_file");
      }
      const auto& value = duckdb::StringValue::Get(parameter);
      if (value.empty()) {
        return;
      }
      duckdb::LocalFileSystem fs;
      duckdb::ClientContextFileOpener opener{context};
      parameter = Value{fs.CanonicalizePath(value, &opener)};
    });
  config.AddExtensionOption("unsafe_disable_etag_checks",
                            "Disable checks on ETag consistency",
                            LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption(
    "hf_endpoint",
    "Hugging Face Hub that hf:// paths read from; empty means the "
    "HF_ENDPOINT environment variable, else https://huggingface.co",
    LogicalType::VARCHAR, Value(""));
  config.AddExtensionOption(
    "hf_max_per_page",
    "Debug option to limit number of items returned in list requests",
    LogicalType::UBIGINT, Value::UBIGINT(0));
  config.AddExtensionOption(
    "httpfs_connection_caching",
    "Keep HTTP connections open between requests to the same server; off, "
    "every request opens its own connection.",
    LogicalType::BOOLEAN, Value::BOOLEAN(true),
    [](duckdb::ClientContext&, duckdb::SetScope scope, Value&) {
      GlobalOnly(scope, "httpfs_connection_caching");
    },
    duckdb::SetScope::GLOBAL);

  config.AddExtensionOption("s3_region", "S3 Region", LogicalType::VARCHAR);
  config.AddExtensionOption("s3_access_key_id", "S3 Access Key ID",
                            LogicalType::VARCHAR);
  config.AddExtensionOption("s3_secret_access_key", "S3 Access Key",
                            LogicalType::VARCHAR);
  config.AddExtensionOption("s3_session_token", "S3 Session Token",
                            LogicalType::VARCHAR);
  config.AddExtensionOption("s3_endpoint", "S3 Endpoint", LogicalType::VARCHAR);
  config.AddExtensionOption(
    "s3_url_style", "S3 URL style", LogicalType::VARCHAR, Value{"vhost"},
    [](duckdb::ClientContext&, duckdb::SetScope, Value& parameter) {
      if (parameter.IsNull()) {
        throw duckdb::InvalidInputException(
          "s3_url_style must be 'vhost', 'virtual', 'path' or an empty string, "
          "not NULL");
      }
      s3::ParseStyle(duckdb::StringValue::Get(parameter));
    });
  config.AddExtensionOption("s3_use_ssl", "S3 use SSL", LogicalType::BOOLEAN,
                            Value::BOOLEAN(true));
  config.AddExtensionOption("s3_kms_key_id", "S3 KMS Key ID",
                            LogicalType::VARCHAR);
  config.AddExtensionOption("s3_url_compatibility_mode",
                            "Disable Globs and Query Parameters on S3 URLs",
                            LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption(
    s3::kUrlParameters,
    "Enable deprecated S3 URL parameters. NULL disables them by default; "
    "false permanently disables them for this database instance.",
    LogicalType::BOOLEAN, Value{LogicalType::BOOLEAN},
    [](duckdb::ClientContext& context, duckdb::SetScope, Value& parameter) {
      ChangeUrlParameters(context, parameter);
    },
    [](duckdb::ClientContext& context, duckdb::SetScope) {
      ChangeUrlParameters(context, Value{LogicalType::BOOLEAN});
    },
    duckdb::SetScope::GLOBAL);
  config.AddExtensionOption("s3_requester_pays", "S3 use requester pays mode",
                            LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption("gcs_user_project",
                            "GCS billing project for Requester Pays",
                            LogicalType::VARCHAR);
  config.AddExtensionOption(
    "s3_url_scheme_aliases",
    "Additional URL schemes routed to the S3-compatible filesystem (e.g. "
    "['oss', 'cos']). Can only be set globally; secrets for aliased schemes "
    "need an explicit SCOPE.",
    LogicalType::LIST(LogicalType::VARCHAR),
    Value::LIST(LogicalType::VARCHAR, duckdb::vector<Value>{}),
    [](duckdb::ClientContext&, duckdb::SetScope scope, Value& parameter) {
      GlobalOnly(scope, "s3_url_scheme_aliases");
      parameter = s3::NormalizeAliases(parameter);
    },
    duckdb::SetScope::GLOBAL);
  config.AddExtensionOption(
    "s3_allow_recursive_globbing",
    "Whether globs on S3-like storage are optimized with recursive strategy "
    "(alternative is listing)",
    LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(
    "s3_list_concurrency",
    "Maximum number of concurrent LIST requests issued while expanding an S3 "
    "glob. The window is also bounded by async_threads + 1 and shrinks "
    "automatically when the server throttles.",
    LogicalType::UBIGINT, Value::UBIGINT(kListConcurrency),
    [](duckdb::ClientContext&, duckdb::SetScope, Value& parameter) {
      AtLeastOne(parameter, "s3_list_concurrency");
    });
  config.AddExtensionOption("s3_uploader_max_filesize",
                            "Maximum size of an S3 upload",
                            LogicalType::VARCHAR, Value{"80GB"});
  config.AddExtensionOption("s3_uploader_max_parts_per_file",
                            "Maximum number of parts in an S3 multipart upload",
                            LogicalType::UBIGINT, Value::UBIGINT(10000));
  config.AddExtensionOption(
    "s3_uploader_parts_in_flight",
    "Parts of one S3 multipart upload sent at the same time, on the async "
    "threads; 1 sends each part from the write that fills it",
    LogicalType::UBIGINT, Value::UBIGINT(kPartsInFlight),
    [](duckdb::ClientContext&, duckdb::SetScope, Value& parameter) {
      AtLeastOne(parameter, "s3_uploader_parts_in_flight");
    });
  config.AddExtensionOption(
    "s3_upload_checksum",
    "Send the CRC32C of every S3 upload, which the store checks against the "
    "bytes it receives and keeps with the object; for stores that refuse "
    "checksums, turn it off",
    LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(
    "s3_version_id_pinning",
    "Pin S3 reads to a specific object version for consistency",
    LogicalType::BOOLEAN, Value::BOOLEAN(false));
  config.AddExtensionOption("merge_http_secret_into_s3_request",
                            "Merges HTTP secret parameters into S3 requests",
                            LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption("httpfs_enable_credential_refresh",
                            "Enable credential refresh for HTTPFS S3 secrets",
                            LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(
    "enable_global_s3_configuration",
    "Automatically fetch AWS credentials from environment variables.",
    LogicalType::BOOLEAN, Value::BOOLEAN(true));

  SetFromEnvironment(config, "s3_region", "AWS_DEFAULT_REGION");
  SetFromEnvironment(config, "s3_region", "AWS_REGION");
  SetFromEnvironment(config, "s3_endpoint", "SDB_S3_ENDPOINT");
  SetFromEnvironment(config, "s3_use_ssl", "SDB_S3_USE_SSL");
  SetFromEnvironment(config, "s3_url_style", "SDB_S3_URL_STYLE");
  SetFromEnvironment(config, "s3_kms_key_id", "SDB_S3_KMS_KEY_ID");
  SetFromEnvironment(config, "s3_requester_pays", "SDB_S3_REQUESTER_PAYS");
}

}  // namespace irs::httpfs
