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
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/open_file_info.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/http/client.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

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

struct Call {
  http::Method method = http::Method::Get;
  Op op = Op::Get;
  std::string_view key;
  Query query;
  http::HeaderMap headers;
  std::span<const std::span<const char>> body;
  std::string_view payload_hash;
  uint64_t expected_bytes = 0;
  std::span<const std::span<char>> destination;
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
  uint64_t min_part = 0;
  uint64_t max_part = 0;
  uint32_t max_parts = 0;
  uint64_t max_object = 0;
  bool checksum = false;
  bool incremental = false;
  uint32_t commit_every = 0;
};

struct UploadPart {
  std::string id;
  std::string checksum;
};

class AmbiguousUpload : public duckdb::IOException {
 public:
  explicit AmbiguousUpload(const std::string& message)
    : duckdb::IOException{message} {}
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
  virtual Recovery Recover(const Call& call, const Failure& failure,
                           Attempts& attempts);
  virtual std::string_view Verb(Op op) const;
  virtual std::string Explain(const Call& call, const Failure& failure) const;

  virtual void Annotate(duckdb::OpenFileInfo& file) const;
  virtual void Select(Call& call, const ReadOptions& read) const;
  virtual Version VersionOf(const http::Headers& headers) const;
  virtual bool Directory(std::string_view key,
                         const http::Headers& headers) const;

  virtual void List(std::string_view prefix, bool delimited,
                    std::string_view token, uint32_t max_keys, ListPage& page);
  virtual void Delete(std::string_view key);
  virtual void DeleteMany(std::span<const std::string> keys);
  virtual void Copy(std::string_view source, std::string_view target);
  virtual bool MakeDirectory(std::string_view key);

  virtual UploadPolicy Policy() const;
  virtual std::string UploadBegin(std::string_view key, bool checksum,
                                  bool exclusive);
  virtual UploadPart Upload(std::string_view key, std::string_view upload,
                            uint32_t number, uint64_t offset, Body body,
                            uint32_t crc, bool checksum);
  virtual std::string UploadComplete(std::string_view key,
                                     std::string_view upload,
                                     std::span<const UploadPart> parts,
                                     uint32_t crc, uint64_t size, bool checksum,
                                     bool exclusive, bool last);
  virtual void UploadAbort(std::string_view key, std::string_view upload);
  virtual std::string Put(std::string_view key, Body body, uint32_t crc,
                          bool checksum, bool exclusive);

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

struct StringSink {
  std::string& out;
  size_t committed = 0;

  bool OnHead(const http::Head& head) {
    out.clear();
    committed = 0;
    if (head.content_length) {
      out.reserve(*head.content_length);
    }
    return true;
  }
  std::span<char> Body(uint64_t size) {
    const auto grow = size == http::kUnknownSize
                        ? std::max<size_t>(16 * 1024, committed)
                        : static_cast<size_t>(size);
    out.resize(committed + grow);
    return {out.data() + committed, grow};
  }
  void Commit(size_t size) {
    committed += size;
    out.resize(committed);
  }
};

struct HeadSink {
  ObjectMeta& meta;
  char scratch[256];

  bool OnHead(const http::Head& head);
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
    auto result = http::Send({.method = call.method,
                              .url = url,
                              .headers = headers.View(),
                              .body = call.body,
                              .expected_bytes = call.expected_bytes,
                              .budget = &attempts.budget,
                              .destination = call.destination},
                             _options, capture);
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

std::string_view StripQuotes(std::string_view etag) noexcept;

}  // namespace irs::httpfs
