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

#include "server/remote/files/store.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/network/http/status.hpp"
#include "server/remote/files/http_exception.hpp"

namespace irs::httpfs {
namespace {

constexpr int64_t kMicrosPerSecond = duckdb::Interval::MICROS_PER_SEC;

bool ParseSeconds(std::string_view text, int64_t& result) {
  text = absl::StripAsciiWhitespace(text);
  if (text.size() >= 2 && text.front() == '"' && text.back() == '"') {
    text = text.substr(1, text.size() - 2);
  }
  return absl::SimpleAtoi(text, &result) && result >= 0;
}

template<typename Visit>
void ForEachDirective(const http::Headers& headers, std::string_view header,
                      Visit&& visit) {
  for (size_t i = 0; i != headers.size(); ++i) {
    const auto entry = headers[i];
    if (!absl::EqualsIgnoreCase(entry.name, header)) {
      continue;
    }
    for (auto directive : absl::StrSplit(entry.value, ',')) {
      directive = absl::StripAsciiWhitespace(directive);
      const auto equals = directive.find('=');
      visit(absl::StripAsciiWhitespace(directive.substr(0, equals)),
            equals == std::string_view::npos ? std::string_view{}
                                             : directive.substr(equals + 1));
    }
  }
}

}  // namespace

Recovery Store::Recover(const Call&, const Failure&, Attempts&) {
  return Recovery::Fail;
}

std::string_view Store::Verb(Op) const { return "on"; }

void Store::Annotate(duckdb::OpenFileInfo&) const {}

void Store::Select(Call& call, const ReadOptions& read) const {
  if (read.condition == Condition::ETag) {
    call.headers.Set("If-Match", read.condition_value);
  }
}

Version Store::VersionOf(const http::Headers&) const { return {}; }

bool Store::Directory(std::string_view, const http::Headers&) const {
  return false;
}

void Store::Unsupported(std::string_view what) const {
  throw duckdb::NotImplementedException("%s is not supported for '%s'",
                                        std::string{what}, Display({}));
}

void Store::List(std::string_view, bool, std::string_view, uint32_t,
                 ListPage&) {
  Unsupported("Listing");
}

void Store::Delete(std::string_view) { Unsupported("Deleting files"); }

void Store::DeleteMany(std::span<const std::string> keys) {
  for (const auto& key : keys) {
    Delete(key);
  }
}

void Store::Copy(std::string_view, std::string_view) {
  Unsupported("Copying files");
}

bool Store::MakeDirectory(std::string_view) {
  Unsupported("Creating directories");
}

UploadPolicy Store::Policy() const { Unsupported("Writing files"); }

std::string Store::UploadBegin(std::string_view, bool, bool) {
  Unsupported("Writing files");
}

UploadPart Store::Upload(std::string_view, std::string_view, uint32_t, uint64_t,
                         Body, uint32_t, bool) {
  Unsupported("Writing files");
}

std::string Store::UploadComplete(std::string_view, std::string_view,
                                  std::span<const UploadPart>, uint32_t,
                                  uint64_t, bool, bool, bool) {
  Unsupported("Writing files");
}

void Store::UploadAbort(std::string_view, std::string_view) {}

std::string Store::Put(std::string_view, Body, uint32_t, bool, bool) {
  Unsupported("Writing files");
}

std::string Store::Explain(const Call&, const Failure& failure) const {
  if (failure.status == 416) {
    return " This could mean the file was changed. Try disabling the duckdb "
           "http metadata cache if enabled, and confirm the server supports "
           "range requests.";
  }
  return {};
}

bool Store::Execute(const Call& call, std::string& body, Failure& failure) {
  http::StringSink sink{body};
  return Execute(call, sink, failure);
}

bool Store::AlreadyExists(const Failure& failure) const {
  return failure.status == 412;
}

void Store::ThrowCreate(const Call& call, const Failure& failure,
                        bool exclusive) const {
  if (exclusive && AlreadyExists(failure)) {
    throw duckdb::IOException("Cannot create file \"%s\": File exists",
                              Display(call.key));
  }
  Throw(call, failure);
}

std::string Store::Must(const Call& call) {
  std::string body;
  Failure failure;
  if (!Execute(call, body, failure)) {
    Throw(call, failure);
  }
  return body;
}

bool Store::Try(const Call& call, uint16_t tolerated) {
  std::string body;
  Failure failure;
  if (Execute(call, body, failure)) {
    return true;
  }
  if (failure.status != tolerated) {
    Throw(call, failure);
  }
  return false;
}

std::string Store::MustReturn(const Call& call, std::string_view header,
                              bool exclusive) {
  HeaderSink sink{.name = header};
  Failure failure;
  if (!Execute(call, sink, failure)) {
    ThrowCreate(call, failure, exclusive);
  }
  return std::move(sink.value);
}

bool Store::CreateMarker(Call& call, std::string_view id_header) {
  const auto id = duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID());
  call.headers.Set("If-None-Match", "*");
  call.headers.Set(id_header, id);
  std::string body;
  Failure failure;
  if (Execute(call, body, failure)) {
    return true;
  }
  if (!AlreadyExists(failure)) {
    Throw(call, failure);
  }
  HeaderSink sink{.name = id_header};
  const Call head{
    .method = http::Method::Head, .op = Op::Head, .key = call.key};
  if (Execute(head, sink, failure)) {
    return sink.value == id;
  }
  if (failure.status == 404) {
    return false;
  }
  Throw(head, failure);
}

void Store::Throw(const Call& call, const Failure& failure) const {
  const auto method = http::MethodName(call.method);
  const auto display = Display(call.key);
  if (!failure.Received()) {
    throw duckdb::IOException("%s for HTTP %s to '%s'", failure.error,
                              std::string{method},
                              failure.url.empty() ? display : failure.url);
  }
  const std::string reason{sdb::network::http::ReasonPhrase(failure.status)};
  std::vector<std::pair<std::string, std::string>> headers;
  headers.reserve(failure.headers.size());
  for (const auto& [name, value] : failure.headers) {
    headers.emplace_back(name, value);
  }
  throw duckdb::HTTPException(failure.status, failure.body, headers, reason,
                              "HTTP %s error %s '%s' (HTTP %d %s)%s",
                              std::string{method}, std::string{Verb(call.op)},
                              display, static_cast<int>(failure.status), reason,
                              Explain(call, failure));
}

bool ParseHttpDate(std::string_view text, duckdb::timestamp_t& result) {
  static const auto kFormat = [] {
    duckdb::StrpTimeFormat format;
    const auto error =
      duckdb::StrTimeFormat::ParseFormatSpecifier("%a, %d %h %Y %T %Z", format);
    SDB_ASSERT(error.empty());
    return format;
  }();
  duckdb::StrpTimeFormat::ParseResult parsed;
  return kFormat.Parse(text.data(), text.size(), parsed) &&
         parsed.TryToTimestamp(result);
}

std::optional<duckdb::timestamp_t> FreshUntil(const http::Headers& headers,
                                              duckdb::timestamp_t requested,
                                              const http::Options& options) {
  const auto received = duckdb::Timestamp::GetCurrentTimestamp();
  const auto never = duckdb::timestamp_t::ninfinity();
  bool uncacheable = false;
  bool invalid = false;
  std::optional<int64_t> shared_max_age;
  std::optional<int64_t> max_age;
  auto read_age = [&](std::optional<int64_t>& target, std::string_view value) {
    int64_t seconds = 0;
    if (target || !ParseSeconds(value, seconds)) {
      invalid = true;
      return;
    }
    target = seconds;
  };
  ForEachDirective(headers, "Cache-Control",
                   [&](std::string_view name, std::string_view value) {
                     if (absl::EqualsIgnoreCase(name, "no-cache") ||
                         absl::EqualsIgnoreCase(name, "no-store") ||
                         absl::EqualsIgnoreCase(name, "private")) {
                       uncacheable = true;
                     } else if (absl::EqualsIgnoreCase(name, "s-maxage")) {
                       read_age(shared_max_age, value);
                     } else if (absl::EqualsIgnoreCase(name, "max-age")) {
                       read_age(max_age, value);
                     }
                   });
  ForEachDirective(headers, "Vary", [&](std::string_view name, auto) {
    uncacheable = uncacheable || name == "*" ||
                  absl::c_any_of(options.extra_headers, [&](const auto& sent) {
                    return absl::EqualsIgnoreCase(sent.first, name);
                  });
  });
  if (uncacheable || invalid) {
    return never;
  }
  std::optional<int64_t> lifetime = shared_max_age ? shared_max_age : max_age;
  const auto expires = headers.Find("Expires");
  if (!lifetime && !expires) {
    return std::nullopt;
  }
  std::optional<duckdb::timestamp_t> date;
  if (auto value = headers.Find("Date")) {
    duckdb::timestamp_t parsed;
    if (ParseHttpDate(*value, parsed)) {
      date = parsed;
    }
  }
  if (!lifetime) {
    duckdb::timestamp_t until;
    if (!ParseHttpDate(*expires, until)) {
      return never;
    }
    const auto reference = date ? *date : received;
    lifetime = (until.value - reference.value) / kMicrosPerSecond;
  }
  int64_t age = 0;
  if (auto value = headers.Find("Age"); !value || !ParseSeconds(*value, age)) {
    age = 0;
  }
  if (age > INT64_MAX / kMicrosPerSecond ||
      *lifetime > INT64_MAX / kMicrosPerSecond) {
    return never;
  }
  int64_t current_age = age * kMicrosPerSecond +
                        std::max<int64_t>(0, received.value - requested.value);
  if (date) {
    current_age = std::max(current_age, received.value - date->value);
  }
  const auto freshness = *lifetime * kMicrosPerSecond;
  if (freshness <= 0 || current_age >= freshness ||
      received.value > INT64_MAX - (freshness - current_age)) {
    return never;
  }
  return duckdb::timestamp_t{received.value + freshness - current_age};
}

void ReadMeta(const http::Head& head, ObjectMeta& meta) {
  meta.size = 0;
  bool sized = false;
  if (auto range = head.headers.Find("Content-Range")) {
    const auto slash = range->rfind('/');
    if (slash != std::string_view::npos) {
      sized = absl::SimpleAtoi(range->substr(slash + 1), &meta.size);
    }
  }
  if (!sized && head.content_length) {
    meta.size = *head.content_length;
  } else if (!sized) {
    if (auto length = head.headers.Find("Content-Length")) {
      sized = absl::SimpleAtoi(*length, &meta.size);
    }
  }
  meta.last_modified = duckdb::timestamp_t{0};
  if (auto modified = head.headers.Find("Last-Modified")) {
    ParseHttpDate(*modified, meta.last_modified);
  }
  meta.etag = std::string{head.headers.Find("ETag").value_or("")};
  if (auto ranges = head.headers.Find("Accept-Ranges")) {
    meta.ranges =
      absl::EqualsIgnoreCase(absl::StripAsciiWhitespace(*ranges), "bytes");
  }
}

}  // namespace irs::httpfs
