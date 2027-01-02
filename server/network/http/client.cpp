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

#include "server/network/http/client.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/no_destructor.h>
#include <absl/strings/ascii.h>
#include <absl/strings/charset.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>
#include <ada.h>
#include <llhttp.h>
#include <sys/resource.h>
#include <unistd.h>

#include <cmath>
#include <thread>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/string/parse_number.hpp"
#include "iresearch/utils/string/url.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"
#include "iresearch/utils/system/timeout.hpp"
#include "server/app/async_runtime.hpp"
#include "server/network/http/status.hpp"
#include "server/network/io/asio_ns.hpp"
#include "server/network/stream.hpp"
#include "server/session/log_types.hpp"

namespace irs::http {
namespace {

constexpr size_t kHeadLimit = 64 * 1024;
constexpr size_t kBufferSize = 16 * 1024;
constexpr uint32_t kMaxRedirects = 30;
constexpr size_t kDefaultPoolCapacity = 256;
constexpr auto kIdleLimit = std::chrono::seconds{60};
constexpr uint64_t kDrainLimit = 64 * 1024;
constexpr uint32_t kThrottleExtraRetries = 5;
constexpr std::chrono::milliseconds kThrottleMaxWait{10000};
constexpr uint64_t kMinBytesPerSecond = uint64_t{1} << 20;
constexpr auto kSettleTime = std::chrono::seconds{3};

struct Url {
  bool tls = false;
  uint16_t port = 0;
  std::string_view scheme;
  std::string_view authority;
  std::string_view host;
  std::string_view target;
};

constexpr auto kUrlBytes =
  absl::CharSet::AsciiPrintable() & ~absl::CharSet(" \"<>");

bool SplitsRequestLine(char c) {
  return absl::ascii_iscntrl(c) || absl::ascii_isspace(c);
}

bool ParseUrl(std::string_view url, Url& out) {
  const auto scheme_end = url.find("://");
  if (scheme_end == std::string_view::npos) {
    return false;
  }
  out.scheme = url.substr(0, scheme_end);
  if (absl::EqualsIgnoreCase(out.scheme, "https")) {
    out.tls = true;
  } else if (absl::EqualsIgnoreCase(out.scheme, "http")) {
    out.tls = false;
  } else {
    return false;
  }
  url.remove_prefix(scheme_end + 3);
  const auto authority_end = url.find_first_of("/?#");
  out.authority = url.substr(0, authority_end);
  out.target = authority_end == std::string_view::npos
                 ? std::string_view{}
                 : url.substr(authority_end);
  out.target = out.target.substr(0, out.target.find('#'));
  if (const auto at = out.authority.rfind('@'); at != std::string_view::npos) {
    out.authority.remove_prefix(at + 1);
  }
  if (absl::c_any_of(out.authority, SplitsRequestLine)) {
    return false;
  }
  auto host = out.authority;
  std::string_view port;
  if (host.starts_with('[')) {
    const auto close = host.find(']');
    if (close == std::string_view::npos ||
        (close + 1 < host.size() && host[close + 1] != ':')) {
      return false;
    }
    if (close + 1 < host.size()) {
      port = host.substr(close + 2);
    }
    host = host.substr(1, close - 1);
  } else if (const auto colon = host.rfind(':');
             colon != std::string_view::npos) {
    port = host.substr(colon + 1);
    host = host.substr(0, colon);
  }
  if (host.empty()) {
    return false;
  }
  out.host = host;
  if (port.empty()) {
    out.port = out.tls ? 443 : 80;
    return true;
  }
  const auto parsed = ParsePort(port);
  if (!parsed) {
    return false;
  }
  out.port = *parsed;
  return true;
}

std::string ResolveLocation(std::string_view base, const Url& url,
                            std::string_view location) {
  if (location.contains("://")) {
    return std::string{location};
  }
  if (location.starts_with("//")) {
    return absl::StrCat(url.scheme, ":", location);
  }
  const auto origin =
    base.substr(0, static_cast<size_t>(url.authority.data() +
                                       url.authority.size() - base.data()));
  if (location.starts_with('/')) {
    return absl::StrCat(origin, location);
  }
  auto path = url.target.substr(0, url.target.find('?'));
  path = path.substr(0, path.rfind('/') + 1);
  return absl::StrCat(origin, path.empty() ? "/" : path, location);
}

bool IsRedirect(uint16_t status) noexcept {
  return status == 301 || status == 302 || status == 303 || status == 307 ||
         status == 308;
}

bool Credential(std::string_view name) noexcept {
  return absl::EqualsIgnoreCase(name, "Authorization") ||
         absl::EqualsIgnoreCase(name, "Cookie") ||
         absl::EqualsIgnoreCase(name, "Host");
}

constexpr std::string_view kUserAgent = "User-Agent";

bool IsUserAgent(std::string_view name) noexcept {
  return absl::EqualsIgnoreCase(name, kUserAgent);
}

std::optional<std::string_view> SentUserAgent(std::span<const Header> headers,
                                              const Options& options) {
  for (const auto& header : headers) {
    if (IsUserAgent(header.name)) {
      return header.value;
    }
  }
  for (const auto& [name, value] : options.extra_headers) {
    if (IsUserAgent(name)) {
      return value;
    }
  }
  if (options.user_agent.empty()) {
    return std::nullopt;
  }
  return options.user_agent;
}

bool IsSent(std::string_view name, bool foreign) noexcept {
  return !name.empty() && !IsUserAgent(name) && (!foreign || !Credential(name));
}

bool Secret(std::string_view name) noexcept {
  static constexpr std::string_view kSecrets[] = {
    "Authorization",
    "Proxy-Authorization",
    "Cookie",
    "x-amz-security-token",
    "x-amz-server-side-encryption-customer-key",
    "x-amz-copy-source-server-side-encryption-customer-key",
    "x-ms-encryption-key",
    "x-goog-encryption-key",
  };
  return absl::c_any_of(kSecrets, [&](std::string_view secret) {
    return absl::EqualsIgnoreCase(name, secret);
  });
}

void LogConnection(const Options& options, std::string_view type,
                   const Url& url) {
  if (options.logger) {
    DUCKDB_LOG_INTERNAL(
      options.logger, duckdb::HTTPFSInfoLogType::NAME,
      duckdb::HTTPFSInfoLogType::LEVEL,
      absl::StrCat(R"({"type":")", type, R"(","host":")", url.scheme, "://",
                   url.authority, R"("})"));
  }
}

bool SameOrigin(const Url& lhs, std::string_view next) {
  Url rhs;
  return ParseUrl(next, rhs) && lhs.tls == rhs.tls && lhs.port == rhs.port &&
         absl::EqualsIgnoreCase(lhs.host, rhs.host);
}

bool IsRetryable(uint16_t status) noexcept {
  switch (status) {
    case 408:
    case 418:
    case 429:
    case 500:
    case 502:
    case 503:
    case 504:
      return true;
    default:
      return false;
  }
}

std::optional<std::string_view> FindHeader(
  std::span<const std::pair<std::string, std::string>> headers,
  std::string_view name) noexcept {
  for (const auto& [key, value] : headers) {
    if (absl::EqualsIgnoreCase(key, name)) {
      return value;
    }
  }
  return std::nullopt;
}

Clock::duration Limit(std::chrono::milliseconds timeout) noexcept {
  return timeout.count() == 0 ? Clock::duration::max() : timeout;
}

}  // namespace

std::string RedactUrl(std::string_view url) {
  static constexpr std::string_view kSecrets[] = {
    "sig",
    "X-Amz-Signature",
    "X-Amz-Credential",
    "X-Amz-Security-Token",
    "X-Goog-Signature",
    "X-Goog-Credential",
    "WebIdentityToken",
  };
  const auto question = url.find('?');
  if (question == std::string_view::npos) {
    return std::string{url};
  }
  std::string result{url.substr(0, question + 1)};
  auto query = url.substr(question + 1);
  for (bool first = true; !query.empty(); first = false) {
    const auto amp = query.find('&');
    const auto parameter = query.substr(0, amp);
    query = amp == std::string_view::npos ? std::string_view{}
                                          : query.substr(amp + 1);
    if (!first) {
      result += '&';
    }
    const auto equals = parameter.find('=');
    const auto name = parameter.substr(0, equals);
    if (equals != std::string_view::npos &&
        absl::c_any_of(kSecrets, [&](std::string_view secret) {
          return absl::EqualsIgnoreCase(name, secret);
        })) {
      absl::StrAppend(&result, name, "=REDACTED");
    } else {
      result += parameter;
    }
  }
  return result;
}

std::string BasicCredentials(std::string_view user, std::string_view password) {
  return absl::StrCat("Basic ",
                      absl::Base64Escape(absl::StrCat(user, ":", password)));
}

bool IsRefusal(const pg::SqlErrorData& error) noexcept {
  return error.http_status != 0 && !IsRetryable(error.http_status);
}

bool SecureUrl(std::string_view url) {
  const auto parsed = ada::parse<ada::url_aggregator>(url);
  if (!parsed) {
    return false;
  }
  if (parsed->get_protocol() == "https:") {
    return true;
  }
  std::string_view host = parsed->get_hostname();
  if (host.starts_with('[')) {
    host = host.substr(1, host.size() - 2);
  }
  asio_ns::error_code ec;
  const auto address = asio_ns::ip::make_address(host, ec);
  return parsed->get_protocol() == "http:" &&
         (host == "localhost" || (!ec && address.is_loopback()));
}

bool RetryBudget::Allows(bool throttled) const noexcept {
  const auto extra = throttled ? kThrottleExtraRetries : 0;
  return _used < _retries || _used - _retries < extra;
}

bool RetryBudget::Wait(bool throttled, std::string_view retry_after) {
  const auto sleep = Delay(throttled, retry_after);
  if (sleep.count() <= 0) {
    return true;
  }
  const auto account = duckdb::TaskScheduler::CurrentAccount();
  duckdb::TaskScheduler::BlockingScope blocking;
  if (!account) {
    std::this_thread::sleep_for(sleep);
    return true;
  }
  return account->interrupts.Sleep(absl::FromChrono(sleep));
}

std::chrono::milliseconds RetryBudget::Delay(bool throttled,
                                             std::string_view retry_after) {
  ++_used;
  _throttled += throttled ? 1 : 0;
  if (_used == 1 && !throttled) {
    return {};
  }
  const auto exponent = static_cast<double>(throttled ? _used - 1 : _used - 2);
  const auto wait =
    std::min(static_cast<double>(_wait.count()) *
               std::pow(static_cast<double>(_backoff), exponent),
             absl::ToDoubleMilliseconds(kLongestTimeout));
  std::chrono::milliseconds sleep{static_cast<int64_t>(wait)};
  if (throttled) {
    sleep = std::min(sleep, kThrottleMaxWait);
    if (uint64_t seconds = 0; absl::SimpleAtoi(retry_after, &seconds)) {
      sleep = std::max(sleep, std::chrono::milliseconds{std::min<uint64_t>(
                                seconds * 1000, kThrottleMaxWait.count())});
    }
    duckdb::RandomEngine random;
    sleep -=
      std::chrono::milliseconds{random.NextRandomInteger64() %
                                (static_cast<uint64_t>(sleep.count()) / 2 + 1)};
  }
  return sleep;
}

std::optional<std::string_view> Headers::Find(
  std::string_view name) const noexcept {
  for (size_t i = 0; i != _ranges.size(); ++i) {
    const auto header = (*this)[i];
    if (absl::EqualsIgnoreCase(header.name, name)) {
      return header.value;
    }
  }
  return std::nullopt;
}

std::optional<std::string_view> Response::Find(
  std::string_view name) const noexcept {
  return FindHeader(headers, name);
}

void HeaderMap::Insert(std::string_view name, std::string_view value) {
  if (!Contains(name)) {
    _entries.emplace_back(name, value);
  }
}

void HeaderMap::Set(std::string_view name, std::string_view value) {
  for (auto& [key, existing] : _entries) {
    if (absl::EqualsIgnoreCase(key, name)) {
      existing.assign(value);
      return;
    }
  }
  _entries.emplace_back(name, value);
}

void HeaderMap::Erase(std::string_view name) noexcept {
  std::erase_if(_entries, [&](const auto& entry) {
    return absl::EqualsIgnoreCase(entry.first, name);
  });
}

std::optional<std::string_view> HeaderMap::Find(
  std::string_view name) const noexcept {
  return FindHeader(_entries, name);
}

std::span<const Header> HeaderMap::View() {
  _view.clear();
  _view.reserve(_entries.size());
  for (const auto& [name, value] : _entries) {
    _view.push_back({name, value});
  }
  return _view;
}

namespace detail {

class Connection {
 public:
  explicit Connection(network::IoExecutor& io)
    : stream{io}, _data{std::make_unique_for_overwrite<char[]>(kBufferSize)} {
    llhttp_settings_init(&_settings);
    _settings.on_header_field = &OnHeaderField;
    _settings.on_header_value = &OnHeaderValue;
    _settings.on_headers_complete = &OnHeadersComplete;
    _settings.on_chunk_header = &OnChunkHeader;
    _settings.on_message_complete = &OnMessageComplete;
  }

  network::Stream stream;
  std::string key;
  std::string head;
  std::string error;
  Clock::time_point idle_since;
  Connection* older = nullptr;
  Connection* newer = nullptr;
  bool reusable = false;

  bool Open(const Url& url, const Options& options);
  void WriteHead(const Url& url, Method method, std::span<const Header> headers,
                 uint64_t body_size, const Options& options, bool foreign);
  bool ReadHead(bool head_request);
  Head MakeHead() const noexcept;
  bool HasBody(bool head_request) const noexcept;
  bool Chunked() const noexcept { return (_parser.flags & F_CHUNKED) != 0; }
  size_t TakeBuffered(std::span<char> into) noexcept;
  int More();
  ptrdiff_t ReadBody(std::span<char> into);
  bool Drain(uint64_t length);

 private:
  static Connection& Self(llhttp_t* parser) noexcept {
    return *static_cast<Connection*>(parser->data);
  }

  uint32_t Offset(const char* at) const noexcept {
    return static_cast<uint32_t>(at - _data.get());
  }

  static int OnHeaderField(llhttp_t* parser, const char* at, size_t size);
  static int OnHeaderValue(llhttp_t* parser, const char* at, size_t size);
  static int OnHeadersComplete(llhttp_t* parser);
  static int OnChunkHeader(llhttp_t* parser);
  static int OnMessageComplete(llhttp_t* parser);

  bool Execute();
  bool ReadMore(bool keep);
  bool Finish();

  bool _in_value = false;
  bool _interim = false;
  bool _head_done = false;
  bool _message_done = false;
  bool _closed = false;
  bool _head_request = false;
  llhttp_settings_t _settings;
  llhttp_t _parser;
  std::unique_ptr<char[]> _data;
  size_t _capacity = kBufferSize;
  size_t _parsed = 0;
  size_t _end = 0;
  uint64_t _left = 0;
  std::vector<Headers::Range> _ranges;
};

int Connection::OnHeaderField(llhttp_t* parser, const char* at, size_t size) {
  auto& self = Self(parser);
  if (self._in_value || self._ranges.empty()) {
    self._ranges.push_back(
      {self.Offset(at), static_cast<uint32_t>(size), 0, 0});
    self._in_value = false;
  } else {
    self._ranges.back().name_size += static_cast<uint32_t>(size);
  }
  return 0;
}

int Connection::OnHeaderValue(llhttp_t* parser, const char* at, size_t size) {
  auto& self = Self(parser);
  auto& range = self._ranges.back();
  if (self._in_value) {
    range.value_size += static_cast<uint32_t>(size);
  } else {
    range.value = self.Offset(at);
    range.value_size = static_cast<uint32_t>(size);
    self._in_value = true;
  }
  return 0;
}

int Connection::OnHeadersComplete(llhttp_t* parser) {
  auto& self = Self(parser);
  if (parser->status_code / 100 == 1 && parser->status_code != 101) {
    self._interim = true;
    self._ranges.clear();
    self._in_value = false;
    return 0;
  }
  self._head_done = true;
  self.reusable = llhttp_should_keep_alive(parser) != 0;
  return self._head_request ? 1 : HPE_PAUSED;
}

int Connection::OnChunkHeader(llhttp_t* parser) {
  auto& self = Self(parser);
  self._left = parser->content_length;
  return self._left != 0 ? HPE_PAUSED : 0;
}

int Connection::OnMessageComplete(llhttp_t* parser) {
  auto& self = Self(parser);
  if (self._interim) {
    self._interim = false;
    return 0;
  }
  self._message_done = true;
  return HPE_PAUSED;
}

bool Connection::Open(const Url& url, const Options& options) {
  const bool proxied = !options.proxy.host.empty();
  const auto connect =
    std::min(Limit(options.connect_timeout), Limit(options.timeout));
  stream.SetTimeouts(Clock::duration::max(), connect == Clock::duration::max()
                                               ? Clock::time_point::max()
                                               : Clock::now() + connect);
  if (!(proxied ? stream.Connect(options.proxy.host, options.proxy.port)
                : stream.Connect(url.host, url.port))) {
    error = stream.Error();
    return false;
  }
  if (proxied && url.tls) {
    head.clear();
    absl::StrAppend(&head, "CONNECT ", url.host, ":", url.port,
                    " HTTP/1.1\r\nHost: ", url.host, ":", url.port, "\r\n");
    if (!options.proxy.username.empty()) {
      absl::StrAppend(
        &head, "Proxy-Authorization: ",
        BasicCredentials(options.proxy.username, options.proxy.password),
        "\r\n");
    }
    head += "\r\n";
    const asio_ns::const_buffer piece{head.data(), head.size()};
    if (!stream.Write({&piece, 1})) {
      error = stream.Error();
      return false;
    }
    if (!ReadHead(true)) {
      return false;
    }
    if (_parser.status_code / 100 != 2) {
      error = absl::StrCat("Proxy CONNECT aborted: HTTP ", _parser.status_code);
      return false;
    }
  }
  if (url.tls && !stream.StartTls(
                   url.host, url.port,
                   {.verify = options.verify, .ca_file = options.ca_file})) {
    error = stream.Error();
    return false;
  }
  return true;
}

void Connection::WriteHead(const Url& url, Method method,
                           std::span<const Header> headers, uint64_t body_size,
                           const Options& options, bool foreign) {
  const bool absolute = !options.proxy.host.empty() && !url.tls;
  head.clear();
  absl::StrAppend(&head, MethodName(method), " ");
  if (absolute) {
    absl::StrAppend(&head, url.scheme, "://", url.authority);
  }
  if (!url.target.starts_with('/')) {
    head += '/';
  }
  irs::url::AppendEncoded(head, url.target, kUrlBytes);
  head += " HTTP/1.1\r\n";
  bool has_host = false;
  bool has_accept = false;
  bool has_authorization = false;
  const auto add = [&](std::string_view name, std::string_view value) {
    if (!IsSent(name, foreign)) {
      return;
    }
    absl::StrAppend(&head, name, value.empty() ? ":" : ": ", value, "\r\n");
    has_host = has_host || absl::EqualsIgnoreCase(name, "Host");
    has_accept = has_accept || absl::EqualsIgnoreCase(name, "Accept");
    has_authorization =
      has_authorization || absl::EqualsIgnoreCase(name, "Authorization");
  };
  for (const auto& header : headers) {
    add(header.name, header.value);
  }
  for (const auto& [name, value] : options.extra_headers) {
    if (absl::c_none_of(headers, [&](const Header& header) {
          return absl::EqualsIgnoreCase(header.name, name);
        })) {
      add(name, value);
    }
  }
  if (!has_host) {
    absl::StrAppend(&head, "Host: ", url.authority, "\r\n");
  }
  if (!has_accept) {
    head += "Accept: */*\r\n";
  }
  if (!has_authorization && !foreign && !options.bearer_token.empty()) {
    absl::StrAppend(&head, "Authorization: Bearer ", options.bearer_token,
                    "\r\n");
  }
  if (const auto agent = SentUserAgent(headers, options)) {
    absl::StrAppend(&head, kUserAgent, agent->empty() ? ":" : ": ", *agent,
                    "\r\n");
  }
  if (body_size != 0 || method == Method::Put || method == Method::Post ||
      method == Method::Patch) {
    absl::StrAppend(&head, "Content-Length: ", body_size, "\r\n");
  }
  if (absolute && !options.proxy.username.empty()) {
    absl::StrAppend(
      &head, "Proxy-Authorization: ",
      BasicCredentials(options.proxy.username, options.proxy.password), "\r\n");
  }
  head += "\r\n";
}

bool Connection::ReadMore(bool keep) {
  if (!keep) {
    _parsed = 0;
    _end = 0;
  } else if (_end == _capacity) {
    if (_capacity >= kHeadLimit) {
      error = "Response head too large";
      return false;
    }
    auto grown = std::make_unique_for_overwrite<char[]>(_capacity * 2);
    std::copy_n(_data.get(), _end, grown.get());
    _data = std::move(grown);
    _capacity *= 2;
  }
  const auto read = stream.ReadSome({_data.get() + _end, _capacity - _end});
  if (read < 0) {
    error = stream.Error();
    return false;
  }
  if (read == 0) {
    _closed = true;
    error = "Connection closed";
    return false;
  }
  _end += static_cast<size_t>(read);
  return true;
}

bool Connection::Execute() {
  const auto result =
    llhttp_execute(&_parser, _data.get() + _parsed, _end - _parsed);
  if (result == HPE_PAUSED) {
    _parsed = static_cast<size_t>(llhttp_get_error_pos(&_parser) - _data.get());
    llhttp_resume(&_parser);
    return true;
  }
  if (result != HPE_OK) {
    error = absl::StrCat("Malformed HTTP response: ",
                         llhttp_get_error_reason(&_parser));
    return false;
  }
  _parsed = _end;
  return true;
}

bool Connection::ReadHead(bool head_request) {
  llhttp_init(&_parser, HTTP_RESPONSE, &_settings);
  _parser.data = this;
  _parsed = 0;
  _end = 0;
  _ranges.clear();
  _in_value = false;
  _interim = false;
  _head_done = false;
  _message_done = false;
  _closed = false;
  _head_request = head_request;
  while (!_head_done) {
    if (_parsed == _end && !ReadMore(true)) {
      if (_closed && _end == 0) {
        error = "Empty reply from server";
      }
      return false;
    }
    if (!Execute()) {
      return false;
    }
  }
  _left = Chunked() ? 0 : kUnknownSize;
  return true;
}

Head Connection::MakeHead() const noexcept {
  Head result{.status = _parser.status_code, .headers = {_data.get(), _ranges}};
  if ((_parser.flags & F_CONTENT_LENGTH) != 0 && !Chunked()) {
    result.content_length = _parser.content_length;
  }
  return result;
}

bool Connection::HasBody(bool head_request) const noexcept {
  const auto status = _parser.status_code;
  return !head_request && status != 204 && status != 304 &&
         !((_parser.flags & F_CONTENT_LENGTH) != 0 &&
           _parser.content_length == 0 && !Chunked());
}

size_t Connection::TakeBuffered(std::span<char> into) noexcept {
  const auto taken = std::min(into.size(), _end - _parsed);
  std::copy_n(_data.get() + _parsed, taken, into.data());
  _parsed += taken;
  return taken;
}

bool Connection::Finish() {
  reusable = false;
  _left = 0;
  if (!Execute()) {
    return false;
  }
  if (const auto finished = llhttp_finish(&_parser);
      (finished != HPE_OK && finished != HPE_PAUSED) || !_message_done) {
    error = "Connection closed before the end of the body";
    return false;
  }
  return true;
}

int Connection::More() {
  while (_left == 0) {
    if (_message_done) {
      return 0;
    }
    if (_parsed == _end && !ReadMore(false)) {
      return _closed && Finish() ? 0 : -1;
    }
    if (!Execute()) {
      return -1;
    }
  }
  return 1;
}

ptrdiff_t Connection::ReadBody(std::span<char> into) {
  SDB_ASSERT(!into.empty() && _left != 0);
  const auto want = static_cast<size_t>(std::min<uint64_t>(into.size(), _left));
  size_t got = 0;
  if (_parsed != _end) {
    got = std::min(want, _end - _parsed);
    std::copy_n(_data.get() + _parsed, got, into.data());
    _parsed += got;
  } else {
    const auto read = stream.ReadSome(into.first(want));
    if (read < 0) {
      error = stream.Error();
      return -1;
    }
    if (read == 0) {
      _closed = true;
      return Finish() ? 0 : -1;
    }
    got = static_cast<size_t>(read);
  }
  if (llhttp_execute(&_parser, into.data(), got) != HPE_OK) {
    error = absl::StrCat("Malformed HTTP response: ",
                         llhttp_get_error_reason(&_parser));
    return -1;
  }
  if (_left != kUnknownSize) {
    _left -= got;
  }
  return static_cast<ptrdiff_t>(got);
}

bool Connection::Drain(uint64_t length) {
  char sink[4096];
  while (length != 0) {
    const auto size =
      static_cast<size_t>(std::min<uint64_t>(length, sizeof(sink)));
    const auto taken = TakeBuffered({sink, size});
    if (taken != size && !stream.ReadExactly({sink + taken, size - taken})) {
      error = stream.Error();
      return false;
    }
    length -= size;
  }
  return true;
}

namespace {

class Pool {
 public:
  static Pool& Get() {
    static absl::NoDestructor<Pool> pool;
    return *pool;
  }

  std::unique_ptr<Connection> Take(std::string_view key) {
    const auto now = Clock::now();
    while (true) {
      std::unique_ptr<Connection> connection;
      {
        absl::MutexLock lock{&_mutex};
        auto it = _idle.find(key);
        if (it == _idle.end() || it->second.empty()) {
          return nullptr;
        }
        connection = std::move(it->second.back());
        it->second.pop_back();
        Unlink(*connection);
      }
      if (now - connection->idle_since < kIdleLimit &&
          connection->stream.Alive()) {
        return connection;
      }
    }
  }

  void Put(std::unique_ptr<Connection> connection) {
    connection->idle_since = Clock::now();
    std::unique_ptr<Connection> evicted;
    absl::MutexLock lock{&_mutex};
    if (_count >= _capacity) {
      evicted = EvictOldest();
    }
    Link(*connection);
    _idle[connection->key].push_back(std::move(connection));
  }

  void Choose(std::optional<size_t> capacity) {
    std::vector<std::unique_ptr<Connection>> evicted;
    absl::MutexLock lock{&_mutex};
    _chosen = capacity;
    Resize(evicted);
  }

  void Fit(int64_t async_threads) {
    std::vector<std::unique_ptr<Connection>> evicted;
    absl::MutexLock lock{&_mutex};
    _async_threads = async_threads;
    Resize(evicted);
  }

  size_t Capacity() {
    absl::MutexLock lock{&_mutex};
    return _capacity;
  }

 private:
  static size_t CapacityFor(int64_t async_threads) {
    const size_t requests =
      async_threads < 0 ? duckdb::RuntimeConfig::GetSystemMaxAsyncThreads()
                        : static_cast<size_t>(async_threads);
    const auto capacity =
      std::max(std::clamp<size_t>(2 * CountLogicalCores(), 16, 256), requests);
    rlimit limit;
    if (getrlimit(RLIMIT_NOFILE, &limit) != 0 ||
        limit.rlim_cur == RLIM_INFINITY) {
      return capacity;
    }
    return std::min<size_t>(capacity, limit.rlim_cur / 8);
  }

  void Resize(std::vector<std::unique_ptr<Connection>>& evicted)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    _capacity =
      std::max<size_t>(_chosen ? *_chosen : CapacityFor(_async_threads), 1);
    while (_count > _capacity) {
      evicted.push_back(EvictOldest());
    }
  }

  void Link(Connection& connection) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    connection.older = _newest;
    connection.newer = nullptr;
    (_newest ? _newest->newer : _oldest) = &connection;
    _newest = &connection;
    ++_count;
  }

  void Unlink(Connection& connection) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    (connection.older ? connection.older->newer : _oldest) = connection.newer;
    (connection.newer ? connection.newer->older : _newest) = connection.older;
    --_count;
  }

  std::unique_ptr<Connection> EvictOldest()
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    auto it = _idle.find(_oldest->key);
    auto& idle = it->second;
    auto connection = std::move(idle.front());
    idle.erase(idle.begin());
    if (idle.empty()) {
      _idle.erase(it);
    }
    Unlink(*connection);
    return connection;
  }

  absl::Mutex _mutex;
  containers::FlatHashMap<std::string, std::vector<std::unique_ptr<Connection>>>
    _idle ABSL_GUARDED_BY(_mutex);
  Connection* _oldest ABSL_GUARDED_BY(_mutex) = nullptr;
  Connection* _newest ABSL_GUARDED_BY(_mutex) = nullptr;
  size_t _count ABSL_GUARDED_BY(_mutex) = 0;
  std::optional<size_t> _chosen ABSL_GUARDED_BY(_mutex);
  int64_t _async_threads ABSL_GUARDED_BY(_mutex) = -1;
  size_t _capacity ABSL_GUARDED_BY(_mutex) = kDefaultPoolCapacity;
};

std::string ConnectionKey(const Url& url, const Options& options) {
  return absl::StrCat(url.tls ? "https://" : "http://", url.host, ":", url.port,
                      "|", options.verify ? "1" : "0", options.ca_file, "|",
                      options.proxy.host, ":", options.proxy.port, ":",
                      options.proxy.username, ":", options.proxy.password);
}

}  // namespace

Exchange::Exchange(const Request& request, const Options& options)
  : _request{request},
    _options{options},
    _own_budget{options.retries, options.retry_wait, options.retry_backoff},
    _budget{request.budget ? *request.budget : _own_budget},
    _url{request.url},
    _body_out{request.body},
    _account{duckdb::TaskScheduler::CurrentAccount()},
    _method{request.method} {
  for (const auto& piece : _body_out) {
    _body_size += piece.size();
  }
  if (_account) {
    _account->interrupts.Listen(*this);
  }
}

Exchange::~Exchange() {
  Drop(false);
  if (_account) {
    _account->interrupts.Unlisten(*this);
  }
}

void Exchange::Interrupted() noexcept {
  absl::MutexLock lock{&_mutex};
  _interrupted = true;
  if (_connection) {
    _connection->stream.Interrupt();
  }
}

bool Exchange::Stopped() {
  absl::MutexLock lock{&_mutex};
  return _interrupted;
}

void Exchange::Adopt(std::unique_ptr<Connection> connection) noexcept {
  absl::MutexLock lock{&_mutex};
  _connection = std::move(connection);
  if (_connection) {
    _accounted_sent = _connection->stream.BytesSent();
    _accounted_received = _connection->stream.BytesReceived();
    if (_interrupted) {
      _connection->stream.Interrupt();
    }
  }
}

void Exchange::Drop(bool keep) noexcept {
  std::unique_ptr<Connection> connection;
  {
    absl::MutexLock lock{&_mutex};
    connection = std::move(_connection);
    keep = keep && !_interrupted;
  }
  if (!connection) {
    return;
  }
  if (auto* stats = _options.stats) {
    stats->bytes_sent.fetch_add(
      connection->stream.BytesSent() - _accounted_sent,
      std::memory_order_relaxed);
    stats->bytes_received.fetch_add(
      connection->stream.BytesReceived() - _accounted_received,
      std::memory_order_relaxed);
  }
  if (keep && connection->reusable && _options.keep_alive) {
    Pool::Get().Put(std::move(connection));
  }
}

bool Exchange::Attempt() {
  _result = {};
  _attempt_started = Clock::now();
  _attempt_started_us = duckdb::Timestamp::GetCurrentTimestamp().value;
  for (uint32_t redirects = 0;; ++redirects) {
    Url url;
    if (!ParseUrl(_url, url)) {
      _result.error = absl::StrCat("URL rejected: ", RedactUrl(_url));
      _result.unsent = true;
      return false;
    }
    auto key = ConnectionKey(url, _options);
    if (_connection &&
        (_connection->key != key || !_connection->stream.IsOpen())) {
      Drop(false);
    }
    bool reused = _connection != nullptr;
    if (!reused) {
      Adopt(Pool::Get().Take(key));
      reused = _connection != nullptr;
    }
    if (reused) {
      LogConnection(_options, "connection_cache_hit", url);
      SDB_IF_FAILURE("http_reused_connection_closed") {
        _connection->stream.Close();
      }
    }
    for (bool fresh = !reused;; fresh = true) {
      if (fresh) {
        LogConnection(_options, "connection_cache_miss", url);
        Adopt(
          std::make_unique<Connection>(AsyncRuntime::Get().IoPool().Next()));
        _connection->key = std::move(key);
        if (!_connection->Open(url, _options)) {
          _result.error = std::move(_connection->error);
          _result.unsent = true;
          Drop(false);
          return false;
        }
      }
      auto& connection = *_connection;
      const auto sent_before = connection.stream.BytesSent();
      const auto received_before = connection.stream.BytesReceived();
      connection.stream.SetTimeouts(
        Limit(_options.timeout),
        _request.expected_bytes == 0 || _options.timeout.count() == 0
          ? Clock::time_point::max()
          : Clock::now() + _options.timeout +
              std::chrono::seconds{_request.expected_bytes /
                                   kMinBytesPerSecond},
        _request.settles ? kSettleTime : Clock::duration::zero());
      connection.WriteHead(url, _method, _request.headers, _body_size, _options,
                           _foreign);
      auto& pieces = connection.stream.Outgoing();
      pieces.clear();
      pieces.reserve(_body_out.size() + 1);
      pieces.emplace_back(connection.head.data(), connection.head.size());
      for (const auto& piece : _body_out) {
        pieces.emplace_back(piece.data(), piece.size());
      }
      connection.error.clear();
      const bool written = connection.stream.Write();
      if (written && connection.ReadHead(_method == Method::Head)) {
        break;
      }
      const bool unsent = connection.stream.BytesSent() == sent_before;
      if (!fresh && connection.stream.BytesReceived() == received_before &&
          (unsent || Repeatable())) {
        key = std::move(connection.key);
        Drop(false);
        continue;
      }
      _result.error = std::move(connection.error);
      if (_result.error.empty()) {
        _result.error = connection.stream.Error();
      }
      _result.unsent = unsent;
      Drop(false);
      return false;
    }
    auto& connection = *_connection;
    _head = connection.MakeHead();
    _head_headers.clear();
    if (Logged()) {
      _head_headers.reserve(_head->headers.size());
      for (size_t i = 0; i != _head->headers.size(); ++i) {
        const auto header = _head->headers[i];
        _head_headers.emplace_back(header.name, header.value);
      }
    }
    const auto status = _head->status;
    if (_options.follow_redirects && IsRedirect(status) &&
        redirects < kMaxRedirects) {
      if (auto location = _head->headers.Find("Location")) {
        auto next = ResolveLocation(_url, url, *location);
        _foreign = _foreign || !SameOrigin(url, next);
        const bool drained = connection.reusable && !connection.Chunked() &&
                             _head->content_length &&
                             *_head->content_length <= kDrainLimit &&
                             connection.Drain(*_head->content_length);
        if (!drained) {
          Drop(false);
        }
        if (status == 303 ||
            ((status == 301 || status == 302) && _method == Method::Post)) {
          if (_method != Method::Head) {
            _method = Method::Get;
          }
          _body_out = {};
          _body_size = 0;
        }
        _redirected = std::move(next);
        _url = _redirected;
        _head.reset();
        continue;
      }
    }
    _body = !connection.HasBody(_method == Method::Head) ? Body::None
            : _head->content_length                      ? Body::Length
                                                         : Body::Parsed;
    _result.status = status;
    return true;
  }
}

bool Exchange::Next() {
  while (!_finished && !Stopped()) {
    _head.reset();
    if (!Attempt()) {
      Log();
      if ((Repeatable() || _result.unsent) && _budget.Allows(false) &&
          Retry(false, {})) {
        continue;
      }
      break;
    }
    const auto status = _head->status;
    const bool throttled = status == 429 || status == 503;
    if (IsRetryable(status) && Repeatable() &&
        (!throttled || _options.retry_throttled) && _budget.Allows(throttled)) {
      const std::string retry_after{
        _head->headers.Find("Retry-After").value_or("")};
      Log();
      Drop(false);
      _head.reset();
      if (Retry(throttled, retry_after)) {
        continue;
      }
      break;
    }
    return true;
  }
  _finished = true;
  if (Stopped()) {
    _result.status = 0;
  }
  return false;
}

size_t Exchange::TakeBuffered(std::span<char> into) noexcept {
  return _connection->TakeBuffered(into);
}

bool Exchange::ReadExactly(std::span<char> into) {
  return _connection->stream.ReadExactly(into);
}

size_t Exchange::ReadSome(std::span<char> into) {
  const auto read = _connection->stream.ReadSome(into);
  if (read == 0) {
    _connection->error = "Connection closed before the end of the body";
  }
  return read > 0 ? static_cast<size_t>(read) : 0;
}

int Exchange::More() { return _connection->More(); }

ptrdiff_t Exchange::ReadBody(std::span<char> into) {
  return _connection->ReadBody(into);
}

bool Exchange::Done(bool keep) {
  Log();
  Drop(keep);
  _finished = true;
  return true;
}

void Exchange::Fail() {
  _result.error = std::move(_connection->error);
  if (_result.error.empty()) {
    _result.error = _connection->stream.Error();
  }
  _result.status = 0;
  Log();
  Drop(false);
  _head.reset();
  _finished = true;
}

bool Exchange::Failed() {
  Fail();
  if (!Repeatable() || !_budget.Allows(false) || !Retry(false, {})) {
    return false;
  }
  _finished = false;
  return true;
}

Result Exchange::Finish() {
  _finished = true;
  if (_result.status == 0 && Stopped()) {
    _result.interrupted = true;
    _result.error = "Interrupted";
  }
  return std::move(_result);
}

bool Exchange::Logged() const {
  return _options.logger &&
         _options.logger->ShouldLog(duckdb::HTTPLogType::NAME,
                                    duckdb::HTTPLogType::LEVEL);
}

void Exchange::Log() {
  if (auto* stats = _options.stats) {
    stats->requests[static_cast<size_t>(_method)].fetch_add(
      1, std::memory_order_relaxed);
  }
  if (!Logged()) {
    return;
  }
  SDB_IF_FAILURE("slow_http_log") { absl::SleepFor(absl::Milliseconds(500)); }
  auto* logger = _options.logger.get();
  auto map = [](auto&& each) {
    std::vector<std::pair<std::string, std::string>> fields;
    each([&](std::string_view name, std::string_view value) {
      auto it = absl::c_find_if(fields, [&](const auto& field) {
        return absl::EqualsIgnoreCase(field.first, name);
      });
      if (it == fields.end()) {
        fields.emplace_back(name, value);
      } else {
        absl::StrAppend(&it->second, ", ", value);
      }
    });
    std::vector<duckdb::Value> keys;
    keys.reserve(fields.size());
    std::vector<duckdb::Value> values;
    values.reserve(fields.size());
    for (auto& [name, value] : fields) {
      keys.emplace_back(std::move(name));
      values.emplace_back(std::move(value));
    }
    return duckdb::Value::MAP(duckdb::LogicalType::VARCHAR,
                              duckdb::LogicalType::VARCHAR, std::move(keys),
                              std::move(values));
  };
  duckdb::child_list_t<duckdb::Value> request = {
    {"type", duckdb::Value(std::string{MethodName(_method)})},
    {"url", duckdb::Value(RedactUrl(_url))},
    {"headers", map([&](auto&& add) {
       for (const auto& [name, value] : _request.headers) {
         if (IsSent(name, _foreign)) {
           add(name, Secret(name) ? "REDACTED" : value);
         }
       }
       if (const auto agent = SentUserAgent(_request.headers, _options)) {
         add(kUserAgent, *agent);
       }
     })},
    {"start_time",
     duckdb::Value::TIMESTAMP(duckdb::timestamp_t{_attempt_started_us})},
    {"duration_ms", duckdb::Value::BIGINT(
                      std::chrono::duration_cast<std::chrono::milliseconds>(
                        Clock::now() - _attempt_started)
                        .count())},
    {"request_body_length",
     _body_size != 0 ? duckdb::Value::UBIGINT(_body_size) : duckdb::Value()}};
  duckdb::Value response;
  if (_head) {
    const auto status = _head->status;
    const auto name =
      magic_enum::enum_name(sdb::network::http::HttpStatus{status});
    duckdb::child_list_t<duckdb::Value> fields = {
      {"status", duckdb::Value(name.empty() ? absl::StrCat(status)
                                            : absl::StrCat(name, "_", status))},
      {"reason",
       duckdb::Value(std::string{sdb::network::http::ReasonPhrase(status)})},
      {"headers", map([&](auto&& add) {
         for (const auto& [name, value] : _head_headers) {
           add(name, value);
         }
       })},
    };
    response = duckdb::Value::STRUCT(std::move(fields));
  } else if (!_result.error.empty()) {
    duckdb::child_list_t<duckdb::Value> fields = {
      {"status", duckdb::Value()},
      {"reason", duckdb::Value(_result.error)},
      {"headers", duckdb::Value()}};
    response = duckdb::Value::STRUCT(std::move(fields));
  }
  duckdb::child_list_t<duckdb::Value> entry = {
    {"request", duckdb::Value::STRUCT(std::move(request))},
    {"response", std::move(response)}};
  logger->WriteLog(duckdb::HTTPLogType::NAME, duckdb::HTTPLogType::LEVEL,
                   duckdb::Value::STRUCT(std::move(entry)).ToString());
}

}  // namespace detail

void SetPoolCapacity(std::optional<size_t> capacity) {
  detail::Pool::Get().Choose(capacity);
}

void FitPoolCapacity(int64_t async_threads) {
  detail::Pool::Get().Fit(async_threads);
}

size_t PoolCapacity() { return detail::Pool::Get().Capacity(); }

bool BodyReader::Open() {
  if (!_exchange.Next()) {
    _done = true;
    _failed = true;
    return false;
  }
  _body = _exchange.BodyKind();
  _left = _body == detail::Body::Length ? _exchange.BodyLength() : 0;
  return true;
}

ptrdiff_t BodyReader::Read(std::span<char> into) {
  if (_done) {
    return _failed ? -1 : 0;
  }
  if (into.empty()) {
    return 0;
  }
  if (_body == detail::Body::Length && _left != 0) {
    into =
      into.first(static_cast<size_t>(std::min<uint64_t>(into.size(), _left)));
    auto read = _exchange.TakeBuffered(into);
    if (read == 0 && (read = _exchange.ReadSome(into)) == 0) {
      _exchange.Fail();
      _done = true;
      _failed = true;
      return -1;
    }
    _left -= read;
    return static_cast<ptrdiff_t>(read);
  }
  if (_body == detail::Body::Parsed) {
    const auto more = _exchange.More();
    const auto read = more > 0 ? _exchange.ReadBody(into) : more;
    if (read < 0) {
      _exchange.Fail();
      _done = true;
      _failed = true;
      return -1;
    }
    if (read != 0) {
      return read;
    }
  }
  _exchange.Done();
  _done = true;
  return 0;
}

bool StringSink::OnHead(const Head& head) {
  out.clear();
  committed = 0;
  if (head.content_length) {
    out.reserve(*head.content_length);
  }
  return true;
}

std::span<char> StringSink::Body(uint64_t size) {
  const auto grow = size == kUnknownSize
                      ? std::max<size_t>(kBufferSize, committed)
                      : static_cast<size_t>(size);
  out.resize_and_overwrite(committed + grow, [](char*, size_t n) { return n; });
  return {out.data() + committed, grow};
}

void StringSink::Commit(size_t size) {
  committed += size;
  out.resize(committed);
}

Response Fetch(const Request& request, const Options& options) {
  struct Sink {
    Response& response;
    StringSink body{response.body};

    bool OnHead(const Head& head) {
      response.headers.clear();
      response.headers.reserve(head.headers.size());
      for (size_t i = 0; i != head.headers.size(); ++i) {
        const auto header = head.headers[i];
        response.headers.emplace_back(header.name, header.value);
      }
      return body.OnHead(head);
    }

    std::span<char> Body(uint64_t size) { return body.Body(size); }

    void Commit(size_t written) { body.Commit(written); }
  };
  Response response;
  response.url = request.url;
  Sink sink{response};
  auto result = Send(request, options, sink);
  const bool may_have_acted = request.once && !result.unsent;
  if (result.interrupted && !may_have_acted) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                    ERR_MSG(irs::pg::kCanceledByUser));
  }
  response.status = result.status;
  response.unsent = result.unsent;
  response.error = std::move(result.error);
  return response;
}

Response Fetch(Request request, std::string_view body, const Options& options) {
  const std::span<const char> piece{body};
  request.body = {&piece, body.empty() ? size_t{0} : size_t{1}};
  return Fetch(request, options);
}

}  // namespace irs::http
