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

#include "server/remote/files/http_file_system.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <algorithm>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/json/object.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/url.hpp"
#include "server/catalog/secret/key_value_secret.hpp"
#include "server/network/http/status.hpp"
#include "server/remote/cloud/command.hpp"
#include "server/remote/files/glob.hpp"
#include "server/remote/files/settings.hpp"

namespace irs::httpfs {
namespace {

constexpr const char* kHttpSecret[] = {"http"};

std::string Join(std::string_view base, std::string_view segment) {
  while (segment.starts_with('/')) {
    segment.remove_prefix(1);
  }
  return absl::StrCat(url::WithoutSlashes(base), "/", segment);
}

[[noreturn]] void HfUrlError(std::string_view url) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Failed to parse '", url,
            "'. Please format url like: "
            "'hf://datasets/my-username/my-dataset/path/to/file.parquet'"));
}

std::string NextPage(std::string_view link) {
  for (const auto part : absl::StrSplit(absl::StripSuffix(link, ","), ',')) {
    std::vector<std::string_view> pieces =
      absl::StrSplit(absl::StripSuffix(part, ";"), ';');
    if (pieces.size() != 2) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("Unexpected link header for huggingface pagination: ", link));
    }
    if (absl::StripAsciiWhitespace(pieces[1]) != "rel=\"next\"") {
      continue;
    }
    auto target = absl::StripAsciiWhitespace(pieces[0]);
    if (!absl::StartsWith(target, "<") || !absl::EndsWith(target, ">")) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("Unexpected link header for huggingface pagination: ", link));
    }
    return std::string{target.substr(1, target.size() - 2)};
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                  ERR_MSG("Failed to parse Link header for paginated response, "
                          "pagination support"));
}

HfUrl ParseHf(std::string_view path,
              duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto url = HfUrl::Parse(path);
  auto endpoint = Setting<duckdb::HfEndpointSetting>(opener);
  if (endpoint.empty()) {
    endpoint = cloud::Env("HF_ENDPOINT");
  }
  if (const auto host = url::WithoutSlashes(endpoint); !host.empty()) {
    url.endpoint = host;
  }
  return url;
}

http::Options HfOptions(duckdb::optional_ptr<duckdb::FileOpener> opener,
                        std::string_view path) {
  auto options = HttpOptions(opener, path, kHttpSecret);
  if (opener) {
    duckdb::KeyValueSecretReader reader{*opener, path, "huggingface"};
    reader.TryGetSecretKey("token", options.bearer_token);
  }
  return options;
}

}  // namespace

HttpStore::HttpStore(std::string url, std::string display,
                     http::Options options)
  : _url{std::move(url)}, _display{std::move(display)} {
  _options = std::move(options);
}

void HttpStore::Prepare(const Call& call, std::string& url,
                        http::HeaderMap& headers, Attempts&) {
  url = _url;
  for (const auto& [name, value] : call.headers) {
    headers.Set(name, value);
  }
}

bool HttpFileSystem::CanHandleFile(const std::string& path) {
  return absl::StartsWith(path, "https://") ||
         absl::StartsWith(path, "http://");
}

irs::TrackedVector<duckdb::OpenFileInfo> HttpFileSystem::Glob(
  const std::string& path, duckdb::FileOpener* opener) {
  if (path.contains('*') && opener &&
      !Setting<duckdb::AllowAsterisksInHttpPathsSetting>(opener)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "Globs (`*`) for generic HTTP file is are not supported.\nConsider "
        "`SET allow_asterisks_in_http_paths = true;` to allow this behaviour"));
  }
  return {duckdb::OpenFileInfo{path}};
}

std::unique_ptr<RemoteHandle> HttpFileSystem::CreateHandle(
  const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  auto options = HttpOptions(opener, file.path, kHttpSecret);
  options.follow_redirects = OpensAnyFile(opener);
  auto store =
    std::make_shared<HttpStore>(file.path, file.path, std::move(options));
  return std::make_unique<RemoteHandle>(*this, file, flags, std::move(store),
                                        file.path);
}

HfUrl HfUrl::Parse(std::string_view url) {
  if (!absl::StartsWith(url, "hf://")) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Not an hf url"));
  }
  HfUrl result;
  const auto type_end = url.find('/', 5);
  if (type_end == std::string_view::npos) {
    HfUrlError(url);
  }
  result.repo_type = url.substr(5, type_end - 5);
  if (result.repo_type != "datasets" && result.repo_type != "spaces" &&
      !result.Bucket()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Failed to parse: '", url,
              "'. Only Hugging Face datasets, spaces, or buckets are "
              "supported, so the url should start with 'hf://datasets', "
              "'hf://spaces', or 'hf://buckets'"));
  }
  const auto owner_end = url.find('/', type_end + 1);
  if (owner_end == std::string_view::npos) {
    HfUrlError(url);
  }
  const auto at = url.find('@', owner_end + 1);
  const auto slash = url.find('/', owner_end + 1);
  if (slash == std::string_view::npos) {
    HfUrlError(url);
  }
  if (at != std::string_view::npos && at < slash) {
    if (result.Bucket()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Hugging Face buckets do not support revisions: '", url, "'"));
    }
    result.repository = url.substr(type_end + 1, at - type_end - 1);
    result.revision = url.substr(at + 1, slash - at - 1);
  } else {
    result.repository = url.substr(type_end + 1, slash - type_end - 1);
  }
  if (result.Bucket()) {
    result.revision.clear();
  }
  result.path = url.substr(slash);
  return result;
}

std::string HfUrl::Hf() const {
  if (Bucket() || revision == "main") {
    return absl::StrCat("hf://", repo_type, "/", repository, path);
  }
  return absl::StrCat("hf://", repo_type, "/", repository, "@", revision, path);
}

std::string HfUrl::Tree(uint64_t limit) const {
  auto url =
    Join(Join(Join(Join(endpoint, "api"), repo_type), repository), "tree");
  if (!Bucket()) {
    url = Join(url, revision);
  }
  url += path;
  if (Bucket()) {
    url += "?recursive=false";
  }
  if (limit != 0) {
    absl::StrAppend(&url, Bucket() ? "&limit=" : "?limit=", limit);
  }
  return url;
}

std::string HfUrl::File() const {
  auto url = Join(Join(Join(endpoint, repo_type), repository), "resolve");
  if (!Bucket()) {
    url = Join(url, revision);
  }
  url += path;
  return url;
}

bool HfFileSystem::CanHandleFile(const std::string& path) {
  return absl::StartsWith(path, "hf://");
}

std::unique_ptr<RemoteHandle> HfFileSystem::CreateHandle(
  const duckdb::OpenFileInfo& file, duckdb::FileOpenFlags flags,
  duckdb::optional_ptr<duckdb::FileOpener> opener) {
  const auto url = ParseHf(file.path, opener);
  auto store = std::make_shared<HttpStore>(url.File(), file.path,
                                           HfOptions(opener, file.path));
  return std::make_unique<RemoteHandle>(*this, file, flags, std::move(store),
                                        file.path);
}

void HfFileSystem::ParseListing(std::string_view body,
                                std::vector<std::string>& files,
                                std::vector<std::string>& directories) {
  auto json = cloud::Json::Parse(body, duckdb::JSONValueType::ARRAY);
  if (!json) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                    ERR_MSG("Failed to parse list result"));
  }
  for (const auto& entry : json->Root()->Elements()) {
    const auto type = cloud::Json::Text(&entry, "type");
    const auto* path = cloud::Json::Member(&entry, "path");
    if (!path || path->type != duckdb::JSONValueType::STRING ||
        (type != "file" && type != "directory")) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("Failed to parse list result"));
    }
    auto& target = type == "file" ? files : directories;
    target.push_back(absl::StrCat("/", path->GetString()));
  }
}

irs::TrackedVector<duckdb::OpenFileInfo> HfFileSystem::Glob(
  const std::string& path, duckdb::FileOpener* opener) {
  auto url = ParseHf(path, opener);
  if (!IsGlob(url.path)) {
    return {duckdb::OpenFileInfo{path}};
  }
  const auto slash = LiteralPrefix(url.path).rfind('/');
  const auto pattern = url.path;
  const auto pattern_parts = SplitPath(pattern);
  auto options = HfOptions(opener, path);
  const auto limit = Setting<duckdb::HfMaxPerPageSetting>(opener);
  std::vector<std::string> files;
  std::vector<std::string> directories{
    slash == std::string::npos ? std::string{} : url.path.substr(0, slash)};
  std::string page;
  while (!page.empty() || !directories.empty()) {
    if (page.empty()) {
      url.path = std::move(directories.back());
      directories.pop_back();
      page = url.Tree(limit);
    }
    auto response = http::Fetch({.url = page}, options);
    if (response.status == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_FAILURE),
                      ERR_MSG(response.error, " for HTTP GET to '", page, "'"));
    }
    if (response.status != 200) {
      const std::string_view body{response.body};
      THROW_SQL_ERROR(
        ERR_REMOTE(), ERR_CODE(sdb::network::http::ErrcodeOf(response.status)),
        ERR_MSG("HTTP GET error listing '", page, "' (HTTP ", response.status,
                " ", sdb::network::http::ReasonPhrase(response.status), ")"),
        ERR_DETAIL(
          body.substr(0, irs::utf8_utils::ValidPrefixLength(
                           body.data(), std::min<size_t>(body.size(), 500)))));
    }
    auto link = response.Find("Link");
    page = link ? NextPage(*link) : std::string{};
    if (!page.empty() && !absl::StartsWith(page, url.endpoint)) {
      page = Join(url.endpoint, page);
    }
    const auto listed = directories.size();
    ParseListing(response.body, files, directories);
    directories.erase(
      std::remove_if(
        directories.begin() + static_cast<ptrdiff_t>(listed), directories.end(),
        [&](const std::string& directory) {
          return !MatchGlob(SplitPath(directory), pattern_parts, true);
        }),
      directories.end());
  }
  irs::TrackedVector<duckdb::OpenFileInfo> result;
  for (auto& file : files) {
    const auto parts = SplitPath(file);
    if (MatchGlob(parts, pattern_parts, false)) {
      url.path = std::move(file);
      result.emplace_back(url.Hf());
    }
  }
  return result;
}

}  // namespace irs::httpfs
