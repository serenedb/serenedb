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

#include "server/remote/files/azure/store.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>
#include <absl/time/time.h>

#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/object.hpp"
#include "server/catalog/secret/secret.hpp"
#include "server/remote/cloud/aws/sigv4.hpp"
#include "server/remote/cloud/xml_reader.hpp"

namespace irs::httpfs::azure {
namespace {

constexpr const char* kSecretTypes[] = {"azure"};
constexpr std::string_view kVersion = "2023-11-03";
constexpr std::string_view kCreateId = "x-ms-meta-duckdb_create_id";
constexpr uint64_t kMaxBlock = uint64_t{4000} << 20;
constexpr uint32_t kMaxBlocks = 50000;

constexpr std::string_view kVerbs[] = {
  "checking",   "reading",       "uploading to", "deleting",
  "listing",    "deleting from", "creating",     "uploading to",
  "committing", "deleting",      "copying to",
};

int Rank(char c) noexcept {
  if (c == '_') {
    return 1;
  }
  if (absl::ascii_isdigit(static_cast<unsigned char>(c))) {
    return 2 + (c - '0');
  }
  if (absl::ascii_isalpha(static_cast<unsigned char>(c))) {
    return 12 + (absl::ascii_tolower(static_cast<unsigned char>(c)) - 'a');
  }
  return 100 + static_cast<unsigned char>(c);
}

bool CultureLess(std::string_view lhs, std::string_view rhs) noexcept {
  size_t i = 0;
  size_t j = 0;
  while (true) {
    while (i < lhs.size() && lhs[i] == '-') {
      ++i;
    }
    while (j < rhs.size() && rhs[j] == '-') {
      ++j;
    }
    if (i == lhs.size() || j == rhs.size()) {
      if (i == lhs.size() && j == rhs.size()) {
        return lhs < rhs;
      }
      return i == lhs.size();
    }
    const auto left = Rank(lhs[i]);
    const auto right = Rank(rhs[j]);
    if (left != right) {
      return left < right;
    }
    ++i;
    ++j;
  }
}

std::string BlockId(uint32_t index) {
  char bytes[sizeof(index)];
  absl::big_endian::Store32(bytes, index);
  return absl::Base64Escape({bytes, sizeof(bytes)});
}

std::string Quoted(std::string_view etag) {
  if (etag.empty() || etag.front() == '"') {
    return std::string{etag};
  }
  return absl::StrCat("\"", etag, "\"");
}

uint64_t BodySize(Body body) {
  uint64_t size = 0;
  for (const auto& piece : body) {
    size += piece.size();
  }
  return size;
}

struct EtagSink {
  std::string& etag;
  char scratch[256];

  bool OnHead(const http::Head& head) {
    etag = head.headers.Find("ETag").value_or("");
    return true;
  }
  std::span<char> Body(uint64_t) { return scratch; }
  void Commit(size_t) {}
};

}  // namespace

AzureStore::AzureStore(Config config, Service service, Url url,
                       duckdb::optional_ptr<duckdb::FileOpener> opener,
                       std::string refresh_path, Layout layout)
  : _config{std::make_shared<const Config>(std::move(config))},
    _service{service},
    _url{std::move(url)},
    _root{_url.Root()},
    _refresh_path{std::move(refresh_path)},
    _unused_secret{sdb::catalog::WhySecretIsUnused(
      duckdb::FileOpener::TryGetClientContext(opener).get_mutable(),
      kSecretTypes, _refresh_path)},
    _session{opener},
    _layout{layout} {
  _options = _config->options;
  _options.follow_redirects = false;
}

std::shared_ptr<const Config> AzureStore::Settings() const {
  absl::MutexLock lock{&_mutex};
  return _config;
}

std::string AzureStore::Display(std::string_view key) const {
  return absl::StrCat(_root, key);
}

std::string_view AzureStore::Verb(Op op) const {
  return kVerbs[static_cast<size_t>(op)];
}

bool AzureStore::Directory(std::string_view key,
                           const http::Headers& headers) const {
  if (_service == Service::Dfs) {
    return absl::EqualsIgnoreCase(
      headers.Find("x-ms-resource-type").value_or(""), "directory");
  }
  return (!key.empty() && key.back() == '/') ||
         absl::EqualsIgnoreCase(
           headers.Find("x-ms-meta-hdi_isfolder").value_or(""), "true");
}

void AzureStore::Prepare(const Call& call, std::string& url,
                         http::HeaderMap& headers, Attempts& attempts) {
  const auto config = Settings();
  attempts.prepared = config;
  attempts.options = config->refreshed ? &config->options : nullptr;
  const auto scheme = config->base.find("://");
  const auto slash = config->base.find('/', scheme + 3);
  const std::string_view origin =
    std::string_view{config->base}.substr(0, slash);
  std::string path{slash == std::string::npos
                     ? std::string_view{}
                     : std::string_view{config->base}.substr(slash)};
  path += '/';
  aws::AppendUriEncoded(path, _url.container, false);
  if (call.op != Op::List && call.op != Op::DeleteMany) {
    path += '/';
    aws::AppendUriEncoded(path, call.key, false);
  }
  std::string query;
  for (const auto& [name, value] : call.query) {
    if (!query.empty()) {
      query += '&';
    }
    aws::AppendUriEncoded(query, name, true);
    query += '=';
    aws::AppendUriEncoded(query, value, true);
  }
  if (config->auth == AuthKind::Sas) {
    if (!query.empty()) {
      query += '&';
    }
    query += config->sas;
  }
  absl::StrAppend(&url, origin, path);
  if (!query.empty()) {
    absl::StrAppend(&url, "?", query);
  }
  for (const auto& [name, value] : call.headers) {
    headers.Set(name, value);
  }
  headers.Set("x-ms-version", kVersion);
  switch (config->auth) {
    case AuthKind::SharedKey:
      headers.Set("x-ms-date",
                  absl::FormatTime("%a, %d %b %Y %H:%M:%S GMT", absl::Now(),
                                   absl::UTCTimeZone()));
      Sign(*config, call, path, query, headers);
      break;
    case AuthKind::Bearer: {
      auto token = config->tokens ? config->tokens->Current() : nullptr;
      headers.Set(
        "Authorization",
        absl::StrCat("Bearer ", token ? token->value : config->bearer));
      attempts.credential = std::move(token);
      break;
    }
    case AuthKind::Sas:
    case AuthKind::Anonymous:
      break;
  }
}

void AzureStore::Sign(const Config& config, const Call& call,
                      std::string_view path, std::string_view,
                      http::HeaderMap& headers) const {
  auto header = [&](std::string_view name) {
    return headers.Find(name).value_or("");
  };
  const auto length = BodySize(call.body);
  std::string text =
    absl::StrCat(http::MethodName(call.method), "\n",
                 header("Content-Encoding"), "\n", header("Content-Language"),
                 "\n", length == 0 ? std::string{} : absl::StrCat(length), "\n",
                 header("Content-MD5"), "\n", header("Content-Type"), "\n\n",
                 header("If-Modified-Since"), "\n", header("If-Match"), "\n",
                 header("If-None-Match"), "\n", header("If-Unmodified-Since"),
                 "\n", header("Range"), "\n");
  std::vector<std::pair<std::string, std::string_view>> canonical;
  for (const auto& [name, value] : headers) {
    if (absl::StartsWithIgnoreCase(name, "x-ms-")) {
      canonical.emplace_back(absl::AsciiStrToLower(name), value);
    }
  }
  absl::c_sort(canonical, [](const auto& lhs, const auto& rhs) {
    return CultureLess(lhs.first, rhs.first);
  });
  for (const auto& [name, value] : canonical) {
    absl::StrAppend(&text, name, ":", value, "\n");
  }
  absl::StrAppend(&text, "/", config.account, path);
  std::vector<std::pair<std::string, std::string_view>> parameters;
  parameters.reserve(call.query.size());
  for (const auto& [name, value] : call.query) {
    parameters.emplace_back(absl::AsciiStrToLower(name), value);
  }
  absl::c_sort(parameters);
  for (const auto& [name, value] : parameters) {
    absl::StrAppend(&text, "\n", name, ":", value);
  }
  headers.Set("Authorization", absl::StrCat("SharedKey ", config.account, ":",
                                            azure::Sign(config.key, text)));
}

Recovery AzureStore::Recover(const Call&, const Failure& failure,
                             Attempts& attempts) {
  if (!failure.Received() || attempts.refreshed ||
      (failure.status != 401 && failure.status != 403)) {
    return Recovery::Fail;
  }
  attempts.refreshed = true;
  const auto config = std::static_pointer_cast<const Config>(attempts.prepared);
  return Refresh(*config, attempts.credential.get()) ? Recovery::Retry
                                                     : Recovery::Fail;
}

bool AzureStore::Refresh(const Config& failed, const void* used) {
  absl::MutexLock refresh{&_refresh};
  if (Settings().get() != &failed) {
    return true;
  }
  if (failed.tokens) {
    const auto* stale = static_cast<const cloud::Token*>(used);
    auto fresh = failed.tokens->Refresh(stale);
    return fresh && (!stale || fresh->value != stale->value);
  }
  return _session.With([&](duckdb::FileOpener& opener) {
    auto config = Resolve(&opener, _refresh_path, _url, _service);
    if (config.SameAuth(failed)) {
      return false;
    }
    auto options = _options;
    options.proxy = std::move(config.options.proxy);
    config.options = std::move(options);
    config.refreshed = true;
    absl::MutexLock lock{&_mutex};
    _config = std::make_shared<const Config>(std::move(config));
    return true;
  });
}

std::string AzureStore::Explain(const Call& call,
                                const Failure& failure) const {
  std::string code{failure.Header("x-ms-error-code").value_or("")};
  std::string message;
  bool xml_error = false;
  std::string xml_code;
  const bool xml = cloud::ReadXml(
    failure.body,
    [&](int depth, std::string_view name) {
      if (depth == 0) {
        xml_error = name == "Error";
      }
    },
    [&](int depth, std::string_view name, std::string_view text) {
      if (depth == 1 && xml_error && name == "Code") {
        xml_code = text;
      } else if (depth == 1 && xml_error && name == "Message") {
        message = text;
      }
    });
  if (xml && xml_error) {
    if (code.empty()) {
      code = std::move(xml_code);
    }
  } else if (message.clear(); auto json = cloud::Json::Parse(failure.body)) {
    const auto* error = cloud::Json::Member(json->Root(), "error");
    if (code.empty()) {
      code = cloud::Json::Text(error, "code");
    }
    message = cloud::Json::Text(error, "message");
  }
  message = message.substr(0, message.find('\n'));
  std::string result;
  if (!code.empty()) {
    absl::StrAppend(&result, "\n\n", code);
    if (!message.empty()) {
      absl::StrAppend(&result, ": ", message);
    }
  }
  if (failure.status == 401 || failure.status == 403) {
    result += _unused_secret;
  }
  return result + Store::Explain(call, failure);
}

std::string AzureStore::Send(Call& call, Failure& failure, bool& ok) {
  std::string body;
  ok = Execute(call, body, failure);
  return body;
}

std::string AzureStore::Must(Call& call) {
  Failure failure;
  bool ok = false;
  auto body = Send(call, failure, ok);
  if (!ok) {
    Throw(call, failure);
  }
  return body;
}

void AzureStore::Exclusive(const Call& call, const Failure& failure) const {
  if (failure.status == 409 || failure.status == 412) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DUPLICATE_FILE),
      ERR_MSG("Cannot create file \"", Display(call.key), "\": File exists"));
  }
  Throw(call, failure);
}

void AzureStore::List(std::string_view prefix, bool delimited,
                      std::string_view token, uint32_t max_keys,
                      ListPage& page) {
  if (_service == Service::Blob) {
    ListBlobs(prefix, delimited, token, max_keys, page);
  } else {
    ListPaths(prefix, delimited, token, max_keys, page);
  }
}

void AzureStore::ListBlobs(std::string_view prefix, bool delimited,
                           std::string_view token, uint32_t max_keys,
                           ListPage& page) {
  Call call{.method = http::Method::Get, .op = Op::List};
  call.query.emplace_back("restype", "container");
  call.query.emplace_back("comp", "list");
  call.query.emplace_back("prefix", prefix);
  if (delimited) {
    call.query.emplace_back("delimiter", "/");
  }
  if (!token.empty()) {
    call.query.emplace_back("marker", token);
  }
  if (max_keys != 0) {
    call.query.emplace_back("maxresults", absl::StrCat(max_keys));
  }
  const auto body = Must(call);
  enum class Entry {
    None,
    Prefix,
    Blob,
  };
  bool results = false;
  bool blobs = false;
  bool properties = false;
  bool blobs_seen = false;
  Entry entry = Entry::None;
  std::string name;
  std::string length;
  std::string modified;
  std::string etag;
  ListPage result;
  const bool parsed = cloud::ReadXml(
    body,
    [&](int depth, std::string_view element) {
      if (depth == 0) {
        results = element == "EnumerationResults";
      } else if (depth == 1) {
        blobs = !blobs_seen && element == "Blobs";
        blobs_seen = blobs_seen || blobs;
      } else if (depth == 2 && blobs) {
        entry = element == "BlobPrefix" ? Entry::Prefix
                : element == "Blob"     ? Entry::Blob
                                        : Entry::None;
        name.clear();
        properties = false;
        length = "0";
        modified.clear();
        etag.clear();
      } else if (depth == 3 && entry == Entry::Blob &&
                 element == "Properties") {
        properties = true;
      }
    },
    [&](int depth, std::string_view element, std::string_view text) {
      if (depth == 1) {
        if (element == "NextMarker") {
          result.token = text;
        }
        blobs = false;
      } else if (depth == 2 && blobs) {
        if (entry == Entry::Prefix && !name.empty()) {
          result.prefixes.push_back(std::move(name));
        } else if (entry == Entry::Blob) {
          auto& object = result.objects.emplace_back();
          object.key = std::move(name);
          if (properties) {
            if (!absl::SimpleAtoi(length, &object.size)) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                              ERR_MSG("Malformed Azure list response for \"",
                                      Display(object.key), "\""));
            }
            ParseHttpDate(modified, object.last_modified);
            object.etag = Quoted(etag);
          }
        }
        entry = Entry::None;
      } else if (depth == 3 && entry != Entry::None && element == "Name") {
        name = text;
      } else if (depth == 4 && entry == Entry::Blob && properties) {
        if (element == "Content-Length") {
          length = text;
        } else if (element == "Last-Modified") {
          modified = text;
        } else if (element == "Etag") {
          etag = text;
        }
      }
    });
  if (!parsed || !results) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("Malformed Azure list response for \"", Display(prefix), "\""));
  }
  page = std::move(result);
}

void AzureStore::ListPaths(std::string_view prefix, bool delimited,
                           std::string_view token, uint32_t max_keys,
                           ListPage& page) {
  const auto slash = prefix.rfind('/');
  const auto directory = slash == std::string_view::npos
                           ? std::string_view{}
                           : prefix.substr(0, slash);
  Call call{.method = http::Method::Get, .op = Op::List};
  call.query.emplace_back("resource", "filesystem");
  if (!directory.empty()) {
    call.query.emplace_back("directory", directory);
  }
  call.query.emplace_back("recursive", delimited ? "false" : "true");
  if (!token.empty()) {
    call.query.emplace_back("continuation", token);
  }
  if (max_keys != 0) {
    call.query.emplace_back("maxResults", absl::StrCat(max_keys));
  }
  std::string body;
  std::string next;
  struct Sink {
    http::StringSink body;
    std::string& next;

    bool OnHead(const http::Head& head) {
      next = head.headers.Find("x-ms-continuation").value_or("");
      return body.OnHead(head);
    }
    std::span<char> Body(uint64_t size) { return body.Body(size); }
    void Commit(size_t size) { body.Commit(size); }
  } sink{{body}, next};
  Failure failure;
  page = {};
  if (!Execute(call, sink, failure)) {
    if (failure.status == 404) {
      return;
    }
    Throw(call, failure);
  }
  page.token = std::move(next);
  auto json = cloud::Json::Parse(body);
  const auto* paths =
    json ? cloud::Json::Member(json->Root(), "paths") : nullptr;
  if (!paths || paths->type != duckdb::JSONValueType::ARRAY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
      ERR_MSG("Malformed Azure list response for \"", Display(prefix), "\""));
  }
  for (const auto& entry : paths->Elements()) {
    const auto name = cloud::Json::Text(&entry, "name");
    if (!absl::StartsWith(name, prefix)) {
      continue;
    }
    const auto* folder = cloud::Json::Member(&entry, "isDirectory");
    const bool is_directory =
      folder &&
      ((folder->type == duckdb::JSONValueType::STRING &&
        folder->GetString() == "true") ||
       (folder->type == duckdb::JSONValueType::BOOLEAN && folder->boolean));
    if (is_directory) {
      if (delimited) {
        page.prefixes.push_back(absl::StrCat(name, "/"));
      }
      continue;
    }
    auto& object = page.objects.emplace_back();
    object.key = name;
    object.size = static_cast<uint64_t>(
      cloud::Json::Integer(&entry, "contentLength").value_or(0));
    ParseHttpDate(cloud::Json::Text(&entry, "lastModified"),
                  object.last_modified);
    object.etag = Quoted(cloud::Json::Text(&entry, "etag"));
  }
}

void AzureStore::Delete(std::string_view key) {
  Call call{.method = http::Method::Delete, .op = Op::Delete, .key = key};
  Must(call);
}

bool AzureStore::TryDelete(std::string_view key, bool recursive) {
  Call call{.method = http::Method::Delete, .op = Op::Delete, .key = key};
  if (recursive) {
    call.query.emplace_back("recursive", "true");
  }
  Failure failure;
  bool ok = false;
  Send(call, failure, ok);
  if (!ok && failure.status != 404) {
    Throw(call, failure);
  }
  return ok;
}

bool AzureStore::MakeDirectory(std::string_view key) {
  if (_service == Service::Dfs) {
    Call call{.method = http::Method::Put, .op = Op::Put, .key = key};
    call.query.emplace_back("resource", "directory");
    call.headers.Set("If-None-Match", "*");
    Failure failure;
    bool ok = false;
    Send(call, failure, ok);
    if (!ok && failure.status != 409) {
      Throw(call, failure);
    }
    return ok;
  }
  const auto create_id =
    duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
  Call call{.method = http::Method::Put, .op = Op::Put, .key = key};
  call.headers.Set("x-ms-blob-type", "BlockBlob");
  call.headers.Set("If-None-Match", "*");
  call.headers.Set(kCreateId, create_id);
  Failure failure;
  bool ok = false;
  Send(call, failure, ok);
  if (ok) {
    return true;
  }
  if (failure.status != 409 && failure.status != 412) {
    Throw(call, failure);
  }
  struct Sink {
    std::string id;
    char scratch[64];
    bool OnHead(const http::Head& head) {
      id = head.headers.Find(kCreateId).value_or("");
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

UploadPolicy AzureStore::Policy() const {
  return {.adaptive = false,
          .max_parts = kMaxBlocks,
          .min_part = _layout.block_size,
          .max_part = std::max(kMaxBlock, _layout.block_size),
          .checksum = false,
          .incremental = true,
          .commit_every = _layout.commit_every};
}

std::string AzureStore::Create(std::string_view key, bool exclusive) {
  Call call{.method = http::Method::Put, .op = Op::Begin, .key = key};
  if (_service == Service::Dfs) {
    call.query.emplace_back("resource", "file");
  } else {
    call.headers.Set("x-ms-blob-type", "BlockBlob");
  }
  if (exclusive) {
    call.headers.Set("If-None-Match", "*");
  }
  std::string etag;
  EtagSink sink{etag};
  Failure failure;
  if (!Execute(call, sink, failure)) {
    Exclusive(call, failure);
  }
  return etag;
}

std::string AzureStore::UploadBegin(std::string_view key, bool,
                                    bool exclusive) {
  if (_service == Service::Dfs) {
    Create(key, exclusive);
    return "created";
  }
  if (exclusive) {
    Create(key, true);
    return "created";
  }
  return "blocks";
}

UploadPart AzureStore::Upload(std::string_view key, std::string_view,
                              uint32_t number, uint64_t offset, Body body,
                              uint32_t, bool) {
  Call call{.method = _service == Service::Dfs ? http::Method::Patch
                                               : http::Method::Put,
            .op = Op::Part,
            .key = key,
            .body = body,
            .expected_bytes = 0};
  UploadPart part;
  if (_service == Service::Dfs) {
    call.query.emplace_back("action", "append");
    call.query.emplace_back("position", absl::StrCat(offset));
    part.id = absl::StrCat(number);
  } else {
    part.id = BlockId(number - 1);
    call.query.emplace_back("comp", "block");
    call.query.emplace_back("blockid", part.id);
  }
  Must(call);
  return part;
}

std::string AzureStore::Flush(std::string_view key, uint64_t size, bool close) {
  Call call{.method = http::Method::Patch, .op = Op::Complete, .key = key};
  call.query.emplace_back("action", "flush");
  call.query.emplace_back("position", absl::StrCat(size));
  if (close) {
    call.query.emplace_back("close", "true");
  }
  std::string etag;
  EtagSink sink{etag};
  Failure failure;
  if (!Execute(call, sink, failure)) {
    Throw(call, failure);
  }
  return etag;
}

std::string AzureStore::UploadComplete(std::string_view key, std::string_view,
                                       std::span<const UploadPart> parts,
                                       uint32_t, uint64_t size, bool, bool,
                                       bool last) {
  if (_service == Service::Dfs) {
    return Flush(key, size, last);
  }
  std::string xml = R"(<?xml version="1.0" encoding="utf-8"?><BlockList>)";
  for (const auto& part : parts) {
    absl::StrAppend(&xml, "<Latest>", part.id, "</Latest>");
  }
  xml += "</BlockList>";
  const std::span<const char> piece{xml};
  Call call{.method = http::Method::Put,
            .op = Op::Complete,
            .key = key,
            .body = {&piece, 1}};
  call.query.emplace_back("comp", "blocklist");
  call.headers.Set("Content-Type", "application/xml");
  std::string etag;
  EtagSink sink{etag};
  Failure failure;
  if (!Execute(call, sink, failure)) {
    Throw(call, failure);
  }
  return etag;
}

void AzureStore::UploadAbort(std::string_view key, std::string_view upload) {
  if (upload != "created") {
    return;
  }
  Call call{.method = http::Method::Delete, .op = Op::Abort, .key = key};
  Failure failure;
  bool ok = false;
  Send(call, failure, ok);
  if (!ok && failure.status != 404) {
    Throw(call, failure);
  }
}

std::string AzureStore::Put(std::string_view key, Body body, uint32_t, bool,
                            bool exclusive) {
  if (_service == Service::Dfs) {
    Create(key, exclusive);
    const auto size = BodySize(body);
    if (size != 0) {
      Upload(key, "created", 1, 0, body, 0, false);
    }
    return Flush(key, size, true);
  }
  Call call{
    .method = http::Method::Put, .op = Op::Put, .key = key, .body = body};
  call.headers.Set("x-ms-blob-type", "BlockBlob");
  if (exclusive) {
    call.headers.Set("If-None-Match", "*");
  }
  std::string etag;
  EtagSink sink{etag};
  Failure failure;
  if (!Execute(call, sink, failure)) {
    if (exclusive) {
      Exclusive(call, failure);
    }
    Throw(call, failure);
  }
  return etag;
}

}  // namespace irs::httpfs::azure
