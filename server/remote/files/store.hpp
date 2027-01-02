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

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/network/http/client.hpp"

namespace irs::httpfs {

enum class VersionKind : uint8_t {
  None,
  S3VersionId,
  GcsGeneration,
};

struct Version {
  VersionKind kind = VersionKind::None;
  std::string value;

  bool IsSet() const noexcept { return kind != VersionKind::None; }
  bool operator==(const Version&) const = default;
};

struct ObjectMeta {
  uint64_t size = 0;
  duckdb::timestamp_t last_modified{0};
  std::string etag;
  Version version;
  std::optional<duckdb::timestamp_t> valid_until;
  bool directory = false;
  bool ranges = false;
};

enum class Condition : uint8_t {
  None,
  ETag,
  Generation,
};

struct ReadOptions {
  Condition condition = Condition::None;
  std::string_view condition_value;
  const Version* version = nullptr;
};

using Query = std::vector<std::pair<std::string, std::string>>;

enum class Op : uint8_t {
  Head,
  Get,
  Put,
  Delete,
  List,
  DeleteMany,
  Begin,
  Part,
  Complete,
  Abort,
  Copy,
};

constexpr bool Settles(Op op) noexcept {
  return op == Op::Put || op == Op::Begin || op == Op::Complete;
}

struct Call {
  http::Method method = http::Method::Get;
  Op op = Op::Get;
  std::string_view key;
  Query query;
  http::HeaderMap headers;
  std::span<const std::span<const char>> body;
  std::string_view payload_hash;
  uint64_t expected_bytes = 0;
};

struct Failure {
  uint16_t status = 0;
  bool unsent = false;
  std::string error;
  std::string url;
  std::string body;
  http::HeaderMap headers;

  bool Received() const noexcept { return status != 0; }
  std::optional<std::string_view> Header(std::string_view name) const {
    return headers.Find(name);
  }
};

enum class Recovery : uint8_t {
  Fail,
  Retry,
};

struct Attempts {
  explicit Attempts(const http::Options& options) noexcept
    : budget{options.retries, options.retry_wait, options.retry_backoff} {}

  http::RetryBudget budget;
  std::shared_ptr<const void> prepared;
  std::shared_ptr<const void> credential;
  const http::Options* options = nullptr;
  bool refreshed = false;
  bool redirected = false;
};

struct Listed {
  std::string key;
  uint64_t size = 0;
  duckdb::timestamp_t last_modified{0};
  std::string etag;
};

struct ListPage {
  std::vector<Listed> objects;
  std::vector<std::string> prefixes;
  std::string token;
  uint32_t throttled = 0;
};

struct UploadPolicy {
  bool adaptive = true;
  uint32_t max_parts = 0;
  uint64_t min_part = 0;
  uint64_t max_part = 0;
  uint64_t max_object = 0;
  bool checksum = false;
  bool incremental = false;
  uint32_t commit_every = 0;
};

struct UploadPart {
  std::string id;
  uint32_t crc = 0;
};

using Body = std::span<const std::span<const char>>;

class Store {
 public:
  virtual ~Store() = default;

  const http::Options& Options() const noexcept { return _options; }
  http::Options& MutableOptions() noexcept { return _options; }

  virtual std::string Display(std::string_view key) const = 0;
  virtual void Prepare(const Call& call, std::string& url,
                       http::HeaderMap& headers, Attempts& attempts) = 0;
  virtual Recovery Recover(const Call&, const Failure&, Attempts&) {
    return Recovery::Fail;
  }
  virtual std::string_view Verb(Op) const { return "on"; }
  virtual std::string Explain(const Call& call, const Failure& failure) const;

  virtual void Annotate(duckdb::OpenFileInfo&) const {}
  virtual void Select(Call& call, const ReadOptions& read) const;
  virtual Version VersionOf(const http::Headers& headers) const;
  virtual bool Directory(std::string_view, const http::Headers&) const {
    return false;
  }

  virtual void List(std::string_view, bool, std::string_view, uint32_t,
                    ListPage&) {
    Unsupported("Listing");
  }
  virtual void Delete(std::string_view) { Unsupported("Deleting files"); }
  virtual void DeleteMany(std::span<const std::string> keys);
  virtual void Copy(std::string_view, std::string_view) {
    Unsupported("Copying files");
  }
  virtual bool MakeDirectory(std::string_view) {
    Unsupported("Creating directories");
  }

  virtual UploadPolicy Policy() const { Unsupported("Writing files"); }
  virtual std::string UploadBegin(std::string_view, bool, bool) {
    Unsupported("Writing files");
  }
  virtual UploadPart Upload(std::string_view, std::string_view, uint32_t,
                            uint64_t, Body, uint32_t, bool) {
    Unsupported("Writing files");
  }
  virtual std::string UploadComplete(std::string_view, std::string_view,
                                     std::span<const UploadPart>, uint32_t,
                                     uint64_t, bool, bool, bool) {
    Unsupported("Writing files");
  }
  virtual void UploadAbort(std::string_view, std::string_view) {}
  virtual std::string Put(std::string_view, Body, uint32_t, bool, bool) {
    Unsupported("Writing files");
  }

  template<typename Sink>
  bool Execute(const Call& call, Sink& sink, Failure& failure,
               Attempts& attempts);

  template<typename Sink>
  bool Execute(const Call& call, Sink& sink, Failure& failure) {
    Attempts attempts{_options};
    return Execute(call, sink, failure, attempts);
  }

  bool Execute(const Call& call, std::string& body, Failure& failure);

  [[noreturn]] void Throw(const Call& call, const Failure& failure) const;

 protected:
  virtual bool AlreadyExists(const Failure& failure) const {
    return failure.status == 412;
  }
  [[noreturn]] void ThrowCreate(const Call& call, const Failure& failure,
                                bool exclusive) const;
  std::string Must(const Call& call);
  bool Try(const Call& call, uint16_t tolerated);
  std::string MustReturn(const Call& call, std::string_view header,
                         bool exclusive);
  bool CreateMarker(Call& call, std::string_view id_header);

  [[noreturn]] void Unsupported(std::string_view what) const;

  http::Options _options;
};

template<typename Sink>
class Capture {
 public:
  Capture(Sink& sink, Failure& failure) noexcept
    : _sink{sink}, _failure{failure} {}

  bool OnHead(const http::Head& head) {
    _failure.status = head.status;
    _failure.body.clear();
    _failure.headers = {};
    _committed = 0;
    _passing = head.status >= 200 && head.status < 300;
    if (_passing) {
      return _sink.OnHead(head);
    }
    for (size_t i = 0; i != head.headers.size(); ++i) {
      const auto header = head.headers[i];
      _failure.headers.Insert(header.name, header.value);
    }
    return true;
  }

  std::span<char> Body(uint64_t size) {
    if (_passing) {
      return _sink.Body(size);
    }
    const auto grow = static_cast<size_t>(std::min<uint64_t>(
      size == http::kUnknownSize ? 16 * 1024 : size, 1 << 20));
    _failure.body.resize(_committed + grow);
    return {_failure.body.data() + _committed, grow};
  }

  void Commit(size_t size) {
    if (_passing) {
      _sink.Commit(size);
      return;
    }
    _committed += size;
    _failure.body.resize(_committed);
  }

 private:
  Sink& _sink;
  Failure& _failure;
  size_t _committed = 0;
  bool _passing = false;
};

struct HeaderSink {
  std::string_view name;
  std::string value;
  char scratch[256];

  bool OnHead(const http::Head& head) {
    value = head.headers.Find(name).value_or("");
    return true;
  }
  std::span<char> Body(uint64_t) { return scratch; }
  void Commit(size_t) {}
};

template<typename Sink>
bool Store::Execute(const Call& call, Sink& sink, Failure& failure,
                    Attempts& attempts) {
  std::string url;
  http::HeaderMap headers;
  while (true) {
    url.clear();
    headers = {};
    Prepare(call, url, headers, attempts);
    failure = {};
    Capture<Sink> capture{sink, failure};
    auto result =
      http::Send({.method = call.method,
                  .settles = Settles(call.op),
                  .url = url,
                  .headers = headers.View(),
                  .body = call.body,
                  .expected_bytes = call.expected_bytes,
                  .budget = &attempts.budget},
                 attempts.options ? *attempts.options : _options, capture);
    if (result.interrupted) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                      ERR_MSG(irs::pg::kCanceledByUser));
    }
    if (result.status == 0) {
      failure.status = 0;
      failure.error = std::move(result.error);
      failure.unsent = result.unsent;
      failure.url = std::move(url);
    }
    if (failure.status >= 200 && failure.status < 300) {
      return true;
    }
    if (Recover(call, failure, attempts) == Recovery::Fail) {
      return false;
    }
  }
}

bool ParseHttpDate(std::string_view text, duckdb::timestamp_t& result);

std::optional<duckdb::timestamp_t> FreshUntil(const http::Headers& headers,
                                              duckdb::timestamp_t requested,
                                              const http::Options& options);

void ReadMeta(const http::Head& head, ObjectMeta& meta);

std::string Base64BigEndian(uint32_t value);

}  // namespace irs::httpfs
