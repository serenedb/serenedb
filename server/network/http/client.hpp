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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/network/http/method.hpp"

namespace duckdb {

class Logger;
class SchedulerAccount;

}  // namespace duckdb
namespace irs::http {

using Clock = std::chrono::steady_clock;

inline constexpr uint64_t kUnknownSize = std::numeric_limits<uint64_t>::max();

struct Header {
  std::string_view name;
  std::string_view value;
};

std::string BasicCredentials(std::string_view user, std::string_view password);
std::string RedactUrl(std::string_view url);
bool SecureUrl(std::string_view url);
bool IsRefusal(const pg::SqlErrorData& error) noexcept;
bool IsRetryable(uint16_t status) noexcept;
std::optional<absl::Duration> RetryAfter(std::string_view seconds) noexcept;

struct Stats {
  std::atomic<uint64_t> requests[kMethods] = {};
  std::atomic<uint64_t> bytes_sent = 0;
  std::atomic<uint64_t> bytes_received = 0;
};

class RetryBudget {
 public:
  RetryBudget(uint32_t retries, std::chrono::milliseconds wait,
              float backoff) noexcept
    : _retries{retries}, _backoff{backoff}, _wait{wait} {}

  bool Allows(bool throttled) const noexcept;
  bool Wait(bool throttled, std::string_view retry_after);
  std::chrono::milliseconds Delay(bool throttled, std::string_view retry_after);

  uint32_t ThrottledRetries() const noexcept { return _throttled; }

 private:
  uint32_t _retries;
  float _backoff;
  std::chrono::milliseconds _wait;
  uint32_t _used = 0;
  uint32_t _throttled = 0;
};

struct Proxy {
  std::string host;
  uint16_t port = 0;
  std::string username;
  std::string password;

  bool operator==(const Proxy&) const = default;

  template<typename H>
  friend H AbslHashValue(H h, const Proxy& proxy) {
    return H::combine(std::move(h), proxy.host, proxy.port, proxy.username,
                      proxy.password);
  }
};

struct Options {
  std::chrono::milliseconds connect_timeout{2000};
  std::chrono::milliseconds timeout{30000};
  uint32_t retries = 3;
  std::chrono::milliseconds retry_wait{100};
  float retry_backoff = 4;
  bool retry_throttled = true;
  bool keep_alive = true;
  bool follow_redirects = true;
  bool verify = true;
  std::string ca_file;
  Proxy proxy;
  std::string bearer_token;
  std::string user_agent;
  std::vector<std::pair<std::string, std::string>> extra_headers;
  Stats* stats = nullptr;
  std::shared_ptr<duckdb::Logger> logger;
};

struct Request {
  Method method = Method::Get;
  bool once = false;
  bool settles = false;
  std::string_view url;
  std::span<const Header> headers;
  std::span<const std::span<const char>> body;
  uint64_t expected_bytes = 0;
  RetryBudget* budget = nullptr;
};

class Headers {
 public:
  struct Range {
    uint32_t name;
    uint32_t name_size;
    uint32_t value;
    uint32_t value_size;
  };

  Headers(const char* data, std::span<const Range> ranges) noexcept
    : _data{data}, _ranges{ranges} {}

  std::optional<std::string_view> Find(std::string_view name) const noexcept;

  size_t size() const noexcept { return _ranges.size(); }
  Header operator[](size_t i) const noexcept {
    const auto& range = _ranges[i];
    return {{_data + range.name, range.name_size},
            {_data + range.value, range.value_size}};
  }

 private:
  const char* _data;
  std::span<const Range> _ranges;
};

struct Head {
  uint16_t status = 0;
  Headers headers;
  std::optional<uint64_t> content_length;
};

struct Result {
  uint16_t status = 0;
  bool unsent = false;
  bool interrupted = false;
  std::string error;
};

namespace detail {

class Connection;

enum class Body : uint8_t {
  None,
  Length,
  Parsed,
};

class Exchange final : public duckdb::InterruptListener {
 public:
  Exchange(const Request& request, const Options& options);
  ~Exchange();

  Exchange(const Exchange&) = delete;
  Exchange& operator=(const Exchange&) = delete;

  void Interrupted() noexcept final;

  bool Next();
  const Head& GetHead() const noexcept {
    SDB_ASSERT(_connection);
    return *_head;
  }
  Body BodyKind() const noexcept { return _body; }
  uint64_t BodyLength() const noexcept { return *_head->content_length; }

  size_t TakeBuffered(std::span<char> into) noexcept;
  bool ReadExactly(std::span<char> into);
  size_t ReadSome(std::span<char> into);
  int More();
  ptrdiff_t ReadBody(std::span<char> into);

  bool Done(bool keep = true);
  void Fail();
  bool Failed();
  Result Finish();

 private:
  bool Attempt();
  void Adopt(std::unique_ptr<Connection> connection) noexcept;
  void Drop(bool keep) noexcept;
  bool Retry(bool throttled, std::string_view retry_after) {
    return _budget.Wait(throttled, retry_after) && !Stopped();
  }
  bool Repeatable() const noexcept {
    return _method != Method::Post && !_request.once;
  }
  bool Stopped();
  bool Logged() const;
  void Log();

  const Request& _request;
  const Options& _options;
  RetryBudget _own_budget;
  RetryBudget& _budget;
  std::string_view _url;
  std::string _redirected;
  std::span<const std::span<const char>> _body_out;
  uint64_t _body_size = 0;
  std::shared_ptr<duckdb::SchedulerAccount> _account;
  absl::Mutex _mutex;
  bool _interrupted ABSL_GUARDED_BY(_mutex) = false;
  Body _body = Body::None;
  bool _finished = false;
  bool _foreign = false;
  Method _method;
  std::unique_ptr<Connection> _connection;
  std::optional<Head> _head;
  std::vector<std::pair<std::string, std::string>> _head_headers;
  Result _result{.unsent = true};
  Clock::time_point _attempt_started;
  int64_t _attempt_started_us = 0;
  size_t _accounted_sent = 0;
  size_t _accounted_received = 0;
};

}  // namespace detail

template<typename Handler>
Result Send(const Request& request, const Options& options, Handler& handler) {
  detail::Exchange exchange{request, options};
  while (exchange.Next()) {
    if (!handler.OnHead(exchange.GetHead())) {
      exchange.Done(false);
      break;
    }
    bool ok = true;
    switch (exchange.BodyKind()) {
      case detail::Body::None:
        break;
      case detail::Body::Length:
        for (auto left = exchange.BodyLength(); ok && left != 0;) {
          auto into = handler.Body(left);
          into = into.first(
            static_cast<size_t>(std::min<uint64_t>(into.size(), left)));
          const auto buffered = exchange.TakeBuffered(into);
          ok = buffered == into.size() ||
               exchange.ReadExactly(into.subspan(buffered));
          if (ok) {
            handler.Commit(into.size());
            left -= into.size();
          }
        }
        break;
      case detail::Body::Parsed:
        for (;;) {
          if (const auto more = exchange.More(); more <= 0) {
            ok = more == 0;
            break;
          }
          const auto read = exchange.ReadBody(handler.Body(kUnknownSize));
          handler.Commit(read > 0 ? static_cast<size_t>(read) : 0);
          if (read <= 0) {
            ok = read == 0;
            break;
          }
        }
        break;
    }
    if (ok ? exchange.Done() : !exchange.Failed()) {
      break;
    }
  }
  return exchange.Finish();
}

class BodyReader {
 public:
  BodyReader(const Request& request, const Options& options)
    : _exchange{request, options} {}

  bool Open();
  const Head& GetHead() const noexcept { return _exchange.GetHead(); }
  ptrdiff_t Read(std::span<char> into);
  Result Finish() { return _exchange.Finish(); }

 private:
  detail::Exchange _exchange;
  detail::Body _body = detail::Body::None;
  bool _done = false;
  bool _failed = false;
  uint64_t _left = 0;
};

struct StringSink {
  std::string& out;
  size_t committed = 0;

  bool OnHead(const Head& head);
  std::span<char> Body(uint64_t size);
  void Commit(size_t size);
};

struct Response {
  uint16_t status = 0;
  bool unsent = false;
  std::string url;
  std::string error;
  std::vector<std::pair<std::string, std::string>> headers;
  std::string body;

  std::optional<std::string_view> Find(std::string_view name) const noexcept;
  bool Success() const noexcept {
    return (status >= 200 && status < 300) || status == 304;
  }
};

//! Throws irs::QueryCanceled when the running query is cancelled meanwhile
Response Fetch(const Request& request, const Options& options);
Response Fetch(Request request, std::string_view body, const Options& options);

void SetPoolCapacity(std::optional<size_t> capacity);
void FitPoolCapacity(int64_t async_threads);
size_t PoolCapacity();

class HeaderMap {
 public:
  void Insert(std::string_view name, std::string_view value);
  void Set(std::string_view name, std::string_view value);
  void Erase(std::string_view name) noexcept;
  std::optional<std::string_view> Find(std::string_view name) const noexcept;
  bool Contains(std::string_view name) const noexcept {
    return Find(name).has_value();
  }

  std::span<const Header> View();

  auto begin() const noexcept { return _entries.begin(); }
  auto end() const noexcept { return _entries.end(); }
  size_t size() const noexcept { return _entries.size(); }

 private:
  std::vector<std::pair<std::string, std::string>> _entries;
  std::vector<Header> _view;
};

}  // namespace irs::http
