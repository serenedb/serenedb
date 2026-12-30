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

#include "server/remote/files/s3/store.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <iterator>
#include <utility>
#include <vector>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/remote/cloud/xml_reader.hpp"
#include "server/remote/files/upload.hpp"

namespace irs::httpfs::s3 {
namespace {

struct OpInfo {
  std::string_view verb;
  bool kms = false;
  bool sse = false;
  bool retry_timeout = false;
  bool retry_received = false;
};

constexpr OpInfo kOps[] = {
  {"checking", false, true, true, false},
  {"reading", false, true, true, false},
  {"uploading to", true, true, true, false},
  {"deleting", false, false, true, false},
  {"listing", false, false, true, false},
  {"bulk-deleting from", false, false, false, false},
  {"initializing multipart upload for", true, true, false, false},
  {"uploading to", false, true, true, false},
  {"completing multipart upload for", false, true, false, true},
  {"aborting multipart upload for", false, false, true, false},
  {"copying to", true, true, true, false},
};

const OpInfo& Info(Op op) { return kOps[static_cast<size_t>(op)]; }

constexpr std::string_view kOwned[] = {
  "Host",
  "Authorization",
  "Content-Length",
  "Content-Type",
  "Content-MD5",
  "Range",
  "If-Match",
  "If-None-Match",
  "x-amz-date",
  "x-amz-content-sha256",
  "x-amz-security-token",
  "x-amz-request-payer",
  "x-amz-server-side-encryption",
  "x-amz-server-side-encryption-aws-kms-key-id",
  "x-amz-server-side-encryption-customer-algorithm",
  "x-amz-server-side-encryption-customer-key",
  "x-amz-server-side-encryption-customer-key-md5",
  "x-amz-copy-source",
  "x-amz-copy-source-server-side-encryption-customer-algorithm",
  "x-amz-copy-source-server-side-encryption-customer-key",
  "x-amz-copy-source-server-side-encryption-customer-key-md5",
};

constexpr std::string_view kGcsOwned[] = {
  "x-goog-user-project",
  "x-goog-if-generation-match",
  "x-goog-copy-source",
};

std::optional<std::string_view> Owned(std::string_view name, Kind kind) {
  for (const auto owned : kOwned) {
    if (absl::EqualsIgnoreCase(owned, name)) {
      return owned;
    }
  }
  if (kind == Kind::Gcs) {
    for (const auto owned : kGcsOwned) {
      if (absl::EqualsIgnoreCase(owned, name)) {
        return owned;
      }
    }
  }
  return std::nullopt;
}

bool Signed(std::string_view name) {
  return absl::EqualsIgnoreCase(name, "content-md5") ||
         absl::EqualsIgnoreCase(name, "content-type") ||
         (absl::StartsWithIgnoreCase(name, "x-amz-") &&
          !absl::EqualsIgnoreCase(name, "x-amz-date") &&
          !absl::EqualsIgnoreCase(name, "x-amz-content-sha256") &&
          !absl::EqualsIgnoreCase(name, "x-amz-security-token")) ||
         absl::StartsWithIgnoreCase(name, "x-goog-");
}

struct S3Error {
  std::string code;
  std::string message;
  std::string access_key;
};

std::optional<S3Error> ParseError(std::string_view body) {
  if (body.empty()) {
    return std::nullopt;
  }
  bool error = false;
  S3Error result;
  const bool parsed = cloud::ReadXml(
    body,
    [&](int depth, std::string_view name) {
      if (depth == 0) {
        error = name == "Error";
      }
    },
    [&](int depth, std::string_view name, std::string_view text) {
      if (depth != 1 || !error) {
        return;
      }
      if (name == "Code") {
        result.code = text;
      } else if (name == "Message") {
        result.message = text;
      } else if (name == "AWSAccessKeyId") {
        result.access_key = text;
      }
    });
  if (!parsed || !error) {
    return std::nullopt;
  }
  return result;
}

struct XmlRoot {
  std::string name;
  std::string code;
  std::string message;
  std::string value;
};

std::optional<XmlRoot> ParseRoot(std::string_view body,
                                 std::string_view value) {
  XmlRoot root;
  const bool parsed = cloud::ReadXml(
    body,
    [&](int depth, std::string_view name) {
      if (depth == 0) {
        root.name = name;
      }
    },
    [&](int depth, std::string_view name, std::string_view text) {
      if (depth != 1) {
        return;
      }
      if (name == "Code") {
        root.code = text;
      } else if (name == "Message") {
        root.message = text;
      } else if (name == value) {
        root.value = text;
      }
    });
  if (!parsed) {
    return std::nullopt;
  }
  return root;
}

std::string CompletionXml(std::span<const UploadPart> parts, bool checksums) {
  std::string xml =
    "<CompleteMultipartUpload "
    "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";
  for (size_t i = 0; i != parts.size(); ++i) {
    xml += "<Part>";
    if (checksums) {
      absl::StrAppend(&xml, "<ChecksumCRC32C>",
                      Upload::EncodeChecksum(absl::crc32c_t{parts[i].crc}),
                      "</ChecksumCRC32C>");
    }
    absl::StrAppend(&xml, "<ETag>",
                    duckdb::EntityEscaper::Xml().Escaped(parts[i].id),
                    "</ETag><PartNumber>", i + 1, "</PartNumber></Part>");
  }
  xml += "</CompleteMultipartUpload>";
  return xml;
}

bool WantsPartChecksums(std::string_view body) {
  const auto error = ParseError(body);
  return error && error->code == "InvalidPart";
}

bool AuthFailure(const Failure& failure) {
  if (failure.status == 401 || failure.status == 403) {
    return true;
  }
  if (failure.status != 400) {
    return false;
  }
  auto error = ParseError(failure.body);
  return error &&
         (error->code == "ExpiredToken" || error->code == "InvalidToken" ||
          error->code == "TokenRefreshRequired");
}

bool Retryable(const Failure& failure) {
  if (failure.status == 429 ||
      (failure.status >= 500 && failure.status < 600)) {
    return true;
  }
  auto error = ParseError(failure.body);
  if (!error) {
    return false;
  }
  const auto& code = error->code;
  return code == "InternalError" || code == "OperationAborted" ||
         code == "SlowDown" || code == "ServiceUnavailable" ||
         code == "TooManyRequests" || code == "RequestTimeout";
}

Recovery WaitForRetry(const Failure& failure, Attempts& attempts) {
  const bool throttled = failure.status == 429 || failure.status == 503;
  if (!attempts.budget.Allows(throttled)) {
    return Recovery::Fail;
  }
  if (!attempts.budget.Wait(throttled,
                            failure.Header("Retry-After").value_or(""))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                    ERR_MSG(irs::pg::kCanceledByUser));
  }
  return Recovery::Retry;
}

void AppendPath(std::string& out, std::string_view value) {
  aws::AppendUriEncoded(out, value, false);
}

void AppendBasePath(std::string& out, std::string_view base) {
  for (size_t i = 0; i < base.size(); ++i) {
    if (base[i] == '%' && i + 2 < base.size()) {
      out.append(base.substr(i, 3));
      i += 2;
    } else {
      aws::AppendUriEncoded(out, base.substr(i, 1), false);
    }
  }
}

bool SameAuth(const Config& lhs, const Config& rhs) {
  return lhs.credentials == rhs.credentials && lhs.bearer == rhs.bearer &&
         lhs.provider == rhs.provider && lhs.tokens == rhs.tokens &&
         lhs.region == rhs.region &&
         lhs.endpoint.Canonical() == rhs.endpoint.Canonical() &&
         lhs.style == rhs.style && lhs.kms_key_id == rhs.kms_key_id &&
         lhs.sse == rhs.sse && lhs.requester_pays == rhs.requester_pays &&
         lhs.user_project == rhs.user_project;
}

auto TakeHeaders(http::Options& options, Kind kind) {
  options.follow_redirects = false;
  auto extra = std::exchange(options.extra_headers, {});
  absl::c_sort(extra, [](const auto& lhs, const auto& rhs) {
    const auto left = absl::AsciiStrToLower(lhs.first);
    const auto right = absl::AsciiStrToLower(rhs.first);
    return left != right ? left < right : lhs.first < rhs.first;
  });
  for (size_t i = 0; i != extra.size(); ++i) {
    const auto& name = extra[i].first;
    if (i != 0 && absl::EqualsIgnoreCase(extra[i - 1].first, name)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Configured S3 headers \"", extra[i - 1].first,
                              "\" and \"", name, "\" differ only by case"));
    }
    if (auto owned = Owned(name, kind)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Configured S3 header \"", name,
                "\" conflicts with HTTPFS-owned header \"", *owned, "\""));
    }
  }
  return extra;
}

}  // namespace

S3Store::S3Store(Config config, std::string bucket, http::Options options,
                 duckdb::optional_ptr<duckdb::FileOpener> opener,
                 std::string refresh_path)
  : _config{std::make_shared<const Config>(std::move(config))},
    _bucket{std::move(bucket)},
    _refresh_path{std::move(refresh_path)},
    _unused_secret{sdb::catalog::WhySecretIsUnused(
      duckdb::FileOpener::TryGetClientContext(opener).get_mutable(),
      kSecretTypes, _refresh_path)},
    _session{opener} {
  _options = std::move(options);
  _extra = TakeHeaders(_options, _config->route.kind);
}

std::shared_ptr<const Config> S3Store::Settings() const {
  absl::MutexLock lock{&_mutex};
  return _config;
}

bool S3Store::Redirected() const {
  absl::MutexLock lock{&_mutex};
  return _redirected;
}

void S3Store::SetRegion(std::string_view region) {
  absl::MutexLock lock{&_mutex};
  if (_config->region == region) {
    return;
  }
  auto config = std::make_shared<Config>(*_config);
  config->region = region;
  if (config->route.kind == Kind::S3 && config->automatic) {
    config->endpoint.host = absl::StrCat("s3.", region, ".amazonaws.com");
  }
  _config = std::move(config);
  _redirected = true;
}

std::string S3Store::Display(std::string_view key) const {
  const auto config = Settings();
  return absl::StrCat(config->route.prefix, _bucket, "/", key);
}

std::string_view S3Store::Verb(Op op) const { return Info(op).verb; }

void S3Store::Annotate(duckdb::OpenFileInfo& file) const {
  absl::MutexLock lock{&_mutex};
  if (_redirected) {
    file.extended_info->options["s3_region"] = duckdb::Value{_config->region};
  }
}

void S3Store::Prepare(const Call& call, std::string& url,
                      http::HeaderMap& headers, Attempts& attempts) {
  const auto config = Settings();
  attempts.prepared = config;
  const auto* transport = config->refreshed.get();
  attempts.options = transport ? &transport->options : nullptr;
  const auto& endpoint = config->endpoint;
  const bool bucket_level = call.op == Op::List || call.op == Op::DeleteMany;
  const bool vhost =
    config->style == Style::Virtual && !endpoint.Address() &&
    !(endpoint.https && _bucket.find('.') != std::string::npos);
  std::string host = vhost ? absl::StrCat(_bucket, ".", endpoint.Authority())
                           : endpoint.Authority();
  std::string path;
  AppendBasePath(path, endpoint.base_path);
  if (!vhost) {
    path += '/';
    AppendPath(path, _bucket);
  }
  path += '/';
  if (!bucket_level) {
    AppendPath(path, call.key);
  }
  std::vector<std::pair<std::string, std::string>> query;
  query.reserve(call.query.size());
  for (const auto& [name, value] : call.query) {
    auto& entry = query.emplace_back();
    aws::AppendUriEncoded(entry.first, name, true);
    aws::AppendUriEncoded(entry.second, value, true);
  }
  absl::c_sort(query);
  std::string canonical_query;
  for (const auto& [name, value] : query) {
    if (!canonical_query.empty()) {
      canonical_query += '&';
    }
    absl::StrAppend(&canonical_query, name, "=", value);
  }
  absl::StrAppend(&url, endpoint.https ? "https://" : "http://", host, path);
  if (!canonical_query.empty()) {
    absl::StrAppend(&url, "?", canonical_query);
  }

  for (const auto& [name, value] : transport ? transport->extra : _extra) {
    headers.Set(name, value);
  }
  for (const auto& [name, value] : call.headers) {
    headers.Set(name, value);
  }
  if (config->route.kind == Kind::Gcs && !config->user_project.empty()) {
    headers.Set("x-goog-user-project", config->user_project);
  }
  headers.Set("Host", host);
  if (config->Bearer()) {
    auto token = config->tokens ? config->tokens->Current() : nullptr;
    headers.Set("Authorization",
                absl::StrCat("Bearer ", token ? token->value : config->bearer));
    attempts.credential = std::move(token);
    return;
  }
  std::shared_ptr<const aws::Credentials> chained;
  const aws::Credentials* credentials = &config->credentials;
  if (config->provider) {
    chained = config->provider->Current();
    credentials = chained.get();
    attempts.credential = chained;
  }
  if (!credentials || credentials->Empty()) {
    return;
  }
  ApplyEncryption(*config, call.op, headers);
  if (config->requester_pays && config->route.kind != Kind::Gcs) {
    headers.Set("x-amz-request-payer", "requester");
  }
  std::vector<http::Header> signed_headers;
  signed_headers.reserve(
    static_cast<size_t>(std::distance(headers.begin(), headers.end())));
  for (const auto& [name, value] : headers) {
    if (Signed(name)) {
      signed_headers.push_back({name, value});
    }
  }
  decltype(aws::PayloadHash(call.body)) hash;
  auto payload_hash = call.payload_hash;
  if (payload_hash.empty() && !call.body.empty()) {
    hash = aws::PayloadHash(call.body);
    payload_hash = std::string_view{hash};
  }
  const auto signature = aws::Sign(
    *credentials,
    {.method = http::MethodName(call.method),
     .host = host,
     .path = path,
     .query = canonical_query,
     .headers = signed_headers,
     .payload_hash = payload_hash,
     .region = config->region.empty() ? std::string_view{"us-east-1"}
                                      : std::string_view{config->region},
     .service = "s3"},
    absl::Now(), &_keys);
  headers.Set("x-amz-date", signature.Datetime());
  headers.Set("x-amz-content-sha256",
              payload_hash.empty() ? aws::kEmptyPayloadHash : payload_hash);
  if (!credentials->session_token.empty()) {
    headers.Set("x-amz-security-token", credentials->session_token);
  }
  headers.Set("Authorization", signature.authorization);
}

void S3Store::ApplyEncryption(const Config& config, Op op,
                              http::HeaderMap& headers) const {
  const auto& info = Info(op);
  if (info.kms && !config.kms_key_id.empty()) {
    headers.Set("x-amz-server-side-encryption", "aws:kms");
    headers.Set("x-amz-server-side-encryption-aws-kms-key-id",
                config.kms_key_id);
  }
  if (info.sse && config.sse) {
    headers.Set("x-amz-server-side-encryption-customer-algorithm", "AES256");
    headers.Set("x-amz-server-side-encryption-customer-key", config.sse->key);
    headers.Set("x-amz-server-side-encryption-customer-key-md5",
                config.sse->md5);
  }
}

Recovery S3Store::Recover(const Call& call, const Failure& failure,
                          Attempts& attempts) {
  if (!failure.Received()) {
    return Recovery::Fail;
  }
  const auto config = std::static_pointer_cast<const Config>(attempts.prepared);
  if (!attempts.refreshed && AuthFailure(failure)) {
    attempts.refreshed = true;
    if (Refresh(*config, attempts.credential.get())) {
      return Recovery::Retry;
    }
  }
  if (!attempts.redirected &&
      (failure.status == 301 || failure.status == 400)) {
    auto region = failure.Header("x-amz-bucket-region");
    if (region && !region->empty() && *region != config->region) {
      attempts.redirected = true;
      if (_options.logger) {
        DUCKDB_LOG_WARNING(
          _options.logger,
          absl::StrCat("S3 request to \"", Display(call.key),
                       "\" went to incorrect region \"", config->region,
                       "\" - retrying with updated region \"", *region,
                       "\".\nConsider setting the S3 region to this "
                       "explicitly to avoid extra round-trips."));
      }
      SetRegion(*region);
      return Recovery::Retry;
    }
  }
  const auto& info = Info(call.op);
  bool retry = false;
  if (info.retry_timeout && failure.status == 400) {
    auto error = ParseError(failure.body);
    retry = error && error->code == "RequestTimeout";
  }
  retry = retry || (info.retry_received && Retryable(failure));
  return retry ? WaitForRetry(failure, attempts) : Recovery::Fail;
}

std::string S3Store::Explain(const Call& call, const Failure& failure) const {
  std::string result;
  if (auto error = ParseError(failure.body); error && !error->code.empty()) {
    absl::StrAppend(&result, "\n\n", error->code);
    if (!error->message.empty()) {
      absl::StrAppend(&result, ": ", error->message);
    }
    if (error->code == "InvalidAccessKeyId" && !error->access_key.empty()) {
      absl::StrAppend(&result, "\nInvalid Access Key: \"", error->access_key,
                      "\"");
    }
  }
  const auto config = Settings();
  const bool credentials = !config->Anonymous();
  if (failure.status == 400 && config->profile == Kind::S3) {
    absl::StrAppend(
      &result,
      "\n\nBad Request - this can be caused by the S3 region being set "
      "incorrectly.",
      config->region.empty()
        ? std::string{"\n* No region is provided."}
        : absl::StrCat("\n* Provided region is: \"", config->region, "\""));
    if (auto region = failure.Header("x-amz-bucket-region");
        region && !region->empty()) {
      absl::StrAppend(&result, "\n* Correct region is: \"", *region, "\"");
    }
  }
  if (failure.status == 401 || failure.status == 403) {
    if (config->route.kind == Kind::Gcs) {
      result += "\n\nAuthentication Failure - GCS authentication failed.";
      if (!credentials) {
        result +=
          "\n* No credentials provided.\n* For OAuth2: CREATE SECRET (TYPE "
          "GCS, bearer_token 'your-token')\n* For HMAC: CREATE SECRET (TYPE "
          "GCS, key_id 'key', secret 'secret')";
      } else if (config->Bearer()) {
        result +=
          "\n* Bearer token was provided but authentication failed.\n* "
          "Ensure your OAuth2 token is valid and not expired.";
      } else {
        result +=
          "\n* HMAC credentials were provided but authentication failed.\n* "
          "Ensure your HMAC key_id and secret are correct.";
      }
    } else if (config->route.kind == Kind::R2) {
      result += "\n\nAuthentication Failure - R2 authentication failed.";
      result += credentials
                  ? "\n* Credentials were provided, but they did not work."
                  : "\n* No credentials are provided.\n* Create an R2 secret "
                    "with account_id, key_id, and secret.";
    } else {
      result +=
        "\n\nAuthentication Failure - this is usually caused by invalid or "
        "missing credentials.";
      result += credentials
                  ? "\n* Credentials are provided, but they did not work."
                  : "\n* No credentials are provided.";
      result +=
        "\n* Configure credentials with CREATE SECRET (TYPE S3, key_id "
        "'your-key', secret 'your-secret', region 'your-region').";
    }
    result += _unused_secret;
  }
  result += LegacyUrlHint(*config, call.key);
  return result + Store::Explain(call, failure);
}

bool S3Store::Refresh(const Config& failed, const void* used) {
  if (!failed.refresh) {
    return false;
  }
  absl::MutexLock refresh{&_refresh};
  if (Settings().get() != &failed) {
    return true;
  }
  if (failed.provider) {
    const auto* stale = static_cast<const aws::Credentials*>(used);
    auto fresh = failed.provider->Refresh(stale);
    return fresh && (!stale || *fresh != *stale);
  }
  if (failed.tokens) {
    const auto* stale = static_cast<const cloud::Token*>(used);
    auto fresh = failed.tokens->Refresh(stale);
    return fresh && (!stale || fresh->value != stale->value);
  }
  return _session.With([&](duckdb::FileOpener& opener) {
    auto config = Resolve(&opener, _refresh_path, failed.secret.get());
    if (Redirected()) {
      config.region = failed.region;
      config.endpoint = failed.endpoint;
    }
    if (SameAuth(config, failed)) {
      return false;
    }
    auto transport = std::make_shared<Config::Transport>();
    transport->options = RequestOptions(&opener, _refresh_path);
    transport->options.stats = _options.stats;
    transport->extra = TakeHeaders(transport->options, config.route.kind);
    config.refreshed = std::move(transport);
    absl::MutexLock lock{&_mutex};
    _config = std::make_shared<const Config>(std::move(config));
    return true;
  });
}

void S3Store::Select(Call& call, const ReadOptions& read) const {
  const auto kind = Settings()->route.kind;
  if (read.version && read.version->IsSet()) {
    if (read.version->kind == VersionKind::GcsGeneration && kind != Kind::Gcs) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("GCS generation selection requires a GCS provider"));
    }
    call.query.emplace_back(read.version->kind == VersionKind::S3VersionId
                              ? "versionId"
                              : "generation",
                            read.version->value);
  }
  if (read.condition == Condition::ETag) {
    call.headers.Set("If-Match", read.condition_value);
  } else if (read.condition == Condition::Generation) {
    if (kind != Kind::Gcs) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("GCS generation checks require a GCS provider"));
    }
    call.headers.Set("x-goog-if-generation-match", read.condition_value);
  }
}

Version S3Store::VersionOf(const http::Headers& headers) const {
  if (Settings()->route.kind == Kind::Gcs) {
    Version result;
    for (size_t i = 0; i != headers.size(); ++i) {
      const auto header = headers[i];
      if (!absl::EqualsIgnoreCase(header.name, "x-goog-generation")) {
        continue;
      }
      uint64_t generation = 0;
      if (!absl::SimpleAtoi(header.value, &generation) || generation == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
          ERR_MSG("gcs_generation must be a positive uint64 decimal"));
      }
      Version version{VersionKind::GcsGeneration, absl::StrCat(generation)};
      if (result.IsSet() && result != version) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
          ERR_MSG("Conflicting x-goog-generation response headers"));
      }
      result = std::move(version);
    }
    if (result.IsSet()) {
      return result;
    }
  }
  auto version = headers.Find("x-amz-version-id");
  if (!version || version->empty()) {
    return {};
  }
  return {VersionKind::S3VersionId, std::string{*version}};
}

void S3Store::List(std::string_view prefix, bool delimited,
                   std::string_view token, uint32_t max_keys, ListPage& page) {
  Call call{.method = http::Method::Get, .op = Op::List};
  if (!token.empty()) {
    call.query.emplace_back("continuation-token", token);
  }
  if (delimited) {
    call.query.emplace_back("delimiter", "/");
  }
  call.query.emplace_back("encoding-type", "url");
  call.query.emplace_back("list-type", "2");
  if (max_keys != 0) {
    call.query.emplace_back("max-keys", absl::StrCat(max_keys));
  }
  call.query.emplace_back("prefix", prefix);
  std::string body;
  http::StringSink sink{body};
  Failure failure;
  Attempts attempts{_options};
  while (true) {
    if (!Execute(call, sink, failure, attempts)) {
      Throw(call, failure);
    }
    enum class Entry {
      None,
      Contents,
      Common,
    };
    bool listing = false;
    Entry entry = Entry::None;
    bool has_key = false;
    std::string key;
    std::string etag;
    std::string size;
    std::string modified;
    std::string common;
    ListPage result;
    const bool read = cloud::ReadXml(
      body,
      [&](int depth, std::string_view name) {
        if (depth == 0) {
          listing = name == "ListBucketResult";
        } else if (depth == 1) {
          entry = name == "Contents"         ? Entry::Contents
                  : name == "CommonPrefixes" ? Entry::Common
                                             : Entry::None;
          has_key = false;
          key.clear();
          etag.clear();
          size = "0";
          modified.clear();
          common.clear();
        }
      },
      [&](int depth, std::string_view name, std::string_view text) {
        if (!listing) {
          return;
        }
        if (depth == 2 && entry == Entry::Contents) {
          if (name == "Key") {
            has_key = true;
            key = text;
          } else if (name == "ETag") {
            etag = text;
          } else if (name == "Size") {
            size = text;
          } else if (name == "LastModified") {
            modified = text;
          }
          return;
        }
        if (depth == 2 && entry == Entry::Common && name == "Prefix") {
          common = text;
          return;
        }
        if (depth != 1) {
          return;
        }
        if (name == "NextContinuationToken") {
          result.token = text;
        } else if (entry == Entry::Contents) {
          if (!has_key || key.empty()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                            ERR_MSG("Malformed S3 list response for \"",
                                    Display(prefix), "\""));
          }
          auto& object = result.objects.emplace_back();
          object.key = duckdb::StringUtil::URLDecode(key, true);
          object.etag = std::move(etag);
          if (!absl::SimpleAtoi(size, &object.size)) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
              ERR_MSG("Malformed S3 list response for key \"", key, "\""));
          }
          if (!modified.empty() &&
              duckdb::Timestamp::TryConvertTimestamp(
                modified.data(), modified.size(), object.last_modified, true) !=
                duckdb::TimestampCastResult::SUCCESS) {
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
              ERR_MSG("Malformed S3 list response for key \"", key, "\""));
          }
        } else if (entry == Entry::Common && !common.empty()) {
          result.prefixes.push_back(
            duckdb::StringUtil::URLDecode(common, true));
        }
        entry = Entry::None;
      });
    if (read && listing) {
      page = std::move(result);
      page.throttled = attempts.budget.ThrottledRetries();
      return;
    }
    if (WaitForRetry(failure, attempts) == Recovery::Fail) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("Malformed S3 list response for \"", Display(prefix), "\""));
    }
  }
}

void S3Store::Delete(std::string_view key) {
  Call call{.method = http::Method::Delete, .op = Op::Delete, .key = key};
  std::string body;
  Failure failure;
  if (!Execute(call, body, failure)) {
    Throw(call, failure);
  }
}

void S3Store::DeleteMany(std::span<const std::string> keys) {
  const auto config = Settings();
  if (config->route.kind == Kind::Gcs) {
    Store::DeleteMany(keys);
    return;
  }
  const auto batch = config->DeleteBatch();
  for (size_t begin = 0; begin < keys.size(); begin += batch) {
    const auto end = std::min<size_t>(begin + batch, keys.size());
    std::string xml =
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Delete "
      "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">";
    for (size_t i = begin; i != end; ++i) {
      absl::StrAppend(&xml, "<Object><Key>",
                      duckdb::EntityEscaper::Xml().Escaped(keys[i]),
                      "</Key></Object>");
    }
    xml += "<Quiet>true</Quiet></Delete>";
    Call call{.method = http::Method::Post, .op = Op::DeleteMany};
    call.query.emplace_back("delete", "");
    call.headers.Set("Content-Type", "application/xml");
    call.headers.Set("Content-MD5", Md5Base64(xml));
    const auto response = PostXml(call, xml);
    bool deleted = false;
    bool in_error = false;
    std::string failed_key;
    std::string failed_code;
    std::string failed_message;
    std::string errors;
    const bool parsed = cloud::ReadXml(
      response,
      [&](int depth, std::string_view name) {
        if (depth == 0) {
          deleted = name == "DeleteResult";
        } else if (depth == 1) {
          in_error = name == "Error";
          failed_key.clear();
          failed_code.clear();
          failed_message.clear();
        }
      },
      [&](int depth, std::string_view name, std::string_view text) {
        if (!deleted || !in_error) {
          return;
        }
        if (depth == 2) {
          if (name == "Key") {
            failed_key = text;
          } else if (name == "Code") {
            failed_code = text;
          } else if (name == "Message") {
            failed_message = text;
          }
          return;
        }
        if (depth == 1) {
          if (!errors.empty()) {
            errors += "; ";
          }
          absl::StrAppend(&errors, "\"", failed_key, "\": ", failed_code);
          if (!failed_message.empty()) {
            absl::StrAppend(&errors, ": ", failed_message);
          }
          in_error = false;
        }
      });
    if (!parsed || !deleted) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("Malformed S3 bulk delete response for \"", Display({}), "\""));
    }
    if (!errors.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_IO_ERROR),
        ERR_MSG("S3 bulk delete for \"", Display({}), "\" failed: ", errors));
    }
  }
}

bool S3Store::TryPostXml(Call& call, std::string_view xml, std::string& body,
                         Failure& failure) {
  const std::span<const char> piece{xml};
  call.body = {&piece, 1};
  const auto hash = aws::PayloadHash(call.body);
  call.payload_hash = std::string_view{hash};
  if (Execute(call, body, failure)) {
    return true;
  }
  if (!failure.Received() && !failure.unsent &&
      (call.op == Op::Complete || call.op == Op::Begin)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
      ERR_MSG("S3 ", Verb(call.op), " \"", Display(call.key),
              "\" has an unknown outcome because the response was not "
              "received; the request was not retried: ",
              failure.error));
  }
  return false;
}

std::string S3Store::PostXml(Call& call, std::string_view xml) {
  std::string body;
  Failure failure;
  if (!TryPostXml(call, xml, body, failure)) {
    Throw(call, failure);
  }
  return body;
}

void S3Store::Copy(std::string_view source, std::string_view target) {
  const auto config = Settings();
  Call call{.method = http::Method::Put, .op = Op::Copy, .key = target};
  std::string copy_source = "/";
  AppendPath(copy_source, source);
  call.headers.Set(config->route.kind == Kind::Gcs ? "x-goog-copy-source"
                                                   : "x-amz-copy-source",
                   copy_source);
  if (config->sse) {
    call.headers.Set(
      "x-amz-copy-source-server-side-encryption-customer-algorithm", "AES256");
    call.headers.Set("x-amz-copy-source-server-side-encryption-customer-key",
                     config->sse->key);
    call.headers.Set(
      "x-amz-copy-source-server-side-encryption-customer-key-md5",
      config->sse->md5);
  }
  call.payload_hash = aws::kEmptyPayloadHash;
  std::string body;
  Failure failure;
  if (!Execute(call, body, failure)) {
    Throw(call, failure);
  }
  if (auto error = ParseError(body)) {
    failure.status = 200;
    failure.body = std::move(body);
    Throw(call, failure);
  }
}

bool S3Store::MakeDirectory(std::string_view key) {
  constexpr std::string_view kCreateId = "x-amz-meta-duckdb-create-id";
  const auto create_id =
    duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
  Call call{.method = http::Method::Put, .op = Op::Put, .key = key};
  call.headers.Set("If-None-Match", "*");
  call.headers.Set(kCreateId, create_id);
  if (Policy().checksum) {
    call.headers.Set("x-amz-checksum-crc32c",
                     Upload::EncodeChecksum(absl::crc32c_t{0}));
  }
  call.payload_hash = aws::kEmptyPayloadHash;
  std::string body;
  Failure failure;
  if (Execute(call, body, failure)) {
    return true;
  }
  if (failure.status != 412) {
    Throw(call, failure);
  }
  ObjectMeta meta;
  struct Sink {
    std::string id;
    char scratch[64];
    bool OnHead(const http::Head& head) {
      id = head.headers.Find("x-amz-meta-duckdb-create-id").value_or("");
      return true;
    }
    std::span<char> Body(uint64_t) { return scratch; }
    void Commit(size_t) {}
  } sink;
  Call head{.method = http::Method::Head, .op = Op::Head, .key = key};
  if (Execute(head, sink, failure)) {
    return sink.id == create_id;
  }
  if (failure.status == 404) {
    return false;
  }
  Throw(head, failure);
}

UploadPolicy S3Store::Policy() const { return Settings()->Policy(); }

std::string S3Store::UploadBegin(std::string_view key, bool checksum,
                                 bool exclusive) {
  Call call{.method = http::Method::Post, .op = Op::Begin, .key = key};
  call.query.emplace_back("uploads", "");
  call.headers.Set("Content-Type", "application/octet-stream");
  if (checksum) {
    call.headers.Set("x-amz-checksum-algorithm", "CRC32C");
    call.headers.Set("x-amz-checksum-type", "FULL_OBJECT");
  }
  const auto response = PostXml(call, {});
  auto root = ParseRoot(response, "UploadId");
  auto upload = root && root->name == "InitiateMultipartUploadResult"
                  ? std::optional<std::string>{std::move(root->value)}
                  : std::nullopt;
  if (!upload || upload->empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
      ERR_MSG("S3 multipart upload initialization for \"", Display(key),
              "\" returned an unrecognized response; the request was not "
              "retried and cannot be aborted without an upload ID"));
  }
  return std::string{*upload};
}

UploadPart S3Store::Upload(std::string_view key, std::string_view upload,
                           uint32_t number, uint64_t, Body body, uint32_t crc,
                           bool checksum) {
  Call call{
    .method = http::Method::Put, .op = Op::Part, .key = key, .body = body};
  call.query.emplace_back("partNumber", absl::StrCat(number));
  call.query.emplace_back("uploadId", upload);
  UploadPart part{.crc = crc};
  decltype(aws::PayloadHash(body)) hash;
  if (checksum) {
    call.headers.Set("x-amz-checksum-crc32c",
                     Upload::EncodeChecksum(absl::crc32c_t{crc}));
    call.payload_hash = aws::kUnsignedPayload;
  } else {
    hash = aws::PayloadHash(body);
    call.payload_hash = std::string_view{hash};
  }
  struct Sink {
    std::string& etag;
    char scratch[256];
    bool OnHead(const http::Head& head) {
      etag = head.headers.Find("ETag").value_or("");
      return true;
    }
    std::span<char> Body(uint64_t) { return scratch; }
    void Commit(size_t) {}
  } sink{part.id};
  Failure failure;
  if (!Execute(call, sink, failure)) {
    Throw(call, failure);
  }
  if (part.id.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("Unexpected response when uploading to S3"));
  }
  return part;
}

std::string S3Store::UploadComplete(std::string_view key,
                                    std::string_view upload,
                                    std::span<const UploadPart> parts,
                                    uint32_t crc, uint64_t, bool checksum,
                                    bool exclusive, bool) {
  Call call{.method = http::Method::Post, .op = Op::Complete, .key = key};
  call.query.emplace_back("uploadId", upload);
  call.headers.Set("Content-Type", "application/octet-stream");
  if (checksum) {
    call.headers.Set("x-amz-checksum-crc32c",
                     Upload::EncodeChecksum(absl::crc32c_t{crc}));
    call.headers.Set("x-amz-checksum-type", "FULL_OBJECT");
  }
  if (exclusive) {
    call.headers.Set("If-None-Match", "*");
  }
  std::string response;
  Failure failure;
  bool completed =
    TryPostXml(call, CompletionXml(parts, false), response, failure);
  if (checksum && WantsPartChecksums(completed ? response : failure.body)) {
    response.clear();
    failure = {};
    completed = TryPostXml(call, CompletionXml(parts, true), response, failure);
  }
  if (!completed) {
    if (exclusive && failure.status == 412) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_FILE),
        ERR_MSG("Cannot create file \"", Display(key), "\": File exists"));
    }
    Throw(call, failure);
  }
  auto root = ParseRoot(response, "ETag");
  if (!root) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
      ERR_MSG("S3 multipart upload completion for \"", Display(key),
              "\" returned malformed XML; the request was not retried or "
              "aborted"));
  }
  if (root->name == "Error") {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FDW_ERROR),
                    ERR_MSG("S3 multipart upload completion for \"",
                            Display(key), "\" failed: ",
                            root->code.empty() ? "S3 returned an embedded error"
                                               : std::string_view{root->code},
                            root->message.empty() ? "" : ": ", root->message));
  }
  auto etag = root->name == "CompleteMultipartUploadResult"
                ? std::optional<std::string>{std::move(root->value)}
                : std::nullopt;
  if (!etag || etag->empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
      ERR_MSG("S3 multipart upload completion for \"", Display(key),
              "\" returned an unrecognized response; the request was not "
              "retried or aborted"));
  }
  return std::string{*etag};
}

void S3Store::UploadAbort(std::string_view key, std::string_view upload) {
  Call call{.method = http::Method::Delete, .op = Op::Abort, .key = key};
  call.query.emplace_back("uploadId", upload);
  std::string body;
  Failure failure;
  if (!Execute(call, body, failure)) {
    Throw(call, failure);
  }
}

std::string S3Store::Put(std::string_view key, Body body, uint32_t crc,
                         bool checksum, bool exclusive) {
  Call call{
    .method = http::Method::Put, .op = Op::Put, .key = key, .body = body};
  call.headers.Set("Content-Type", "application/octet-stream");
  decltype(aws::PayloadHash(body)) hash;
  if (checksum) {
    call.headers.Set("x-amz-checksum-crc32c",
                     Upload::EncodeChecksum(absl::crc32c_t{crc}));
    call.payload_hash = aws::kUnsignedPayload;
  } else {
    hash = aws::PayloadHash(body);
    call.payload_hash = std::string_view{hash};
  }
  if (exclusive) {
    call.headers.Set("If-None-Match", "*");
  }
  struct Sink {
    std::string& etag;
    char scratch[256];
    bool OnHead(const http::Head& head) {
      etag = head.headers.Find("ETag").value_or("");
      return true;
    }
    std::span<char> Body(uint64_t) { return scratch; }
    void Commit(size_t) {}
  };
  std::string etag;
  Sink sink{etag};
  Failure failure;
  if (!Execute(call, sink, failure)) {
    if (exclusive && failure.status == 412) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_FILE),
        ERR_MSG("Cannot create file \"", Display(key), "\": File exists"));
    }
    Throw(call, failure);
  }
  return etag;
}

}  // namespace irs::httpfs::s3
