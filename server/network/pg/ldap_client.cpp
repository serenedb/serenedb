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

#include "network/pg/ldap_client.h"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <array>
#include <iresearch/network/asio_awaitable.hpp>
#include <iresearch/utils/log.hpp>
#include <memory>
#include <tuple>
#include <vector>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>

#include "network/tls_context.h"

namespace sdb::network::pg {
namespace {

constexpr uint8_t kSequence = 0x30;
constexpr uint8_t kInteger = 0x02;
constexpr uint8_t kOctetString = 0x04;
constexpr uint8_t kEnumerated = 0x0A;
constexpr uint8_t kBoolean = 0x01;
constexpr uint8_t kBindRequest = 0x60;
constexpr uint8_t kBindResponse = 0x61;
constexpr uint8_t kUnbindRequest = 0x42;
constexpr uint8_t kSearchRequest = 0x63;
constexpr uint8_t kSearchEntry = 0x64;
constexpr uint8_t kSearchDone = 0x65;
constexpr uint8_t kExtendedRequest = 0x77;
constexpr uint8_t kExtendedResponse = 0x78;
constexpr uint8_t kSimpleAuth = 0x80;
constexpr std::string_view kStartTlsOid = "1.3.6.1.4.1.1466.20037";

class BerWriter {
 public:
  void Open(uint8_t tag) {
    _out.push_back(static_cast<char>(tag));
    _open.push_back(_out.size());
    _out.append(5, '\0');
  }

  void Close() {
    const auto at = _open.back();
    _open.pop_back();
    _out[at] = static_cast<char>(0x84);
    absl::big_endian::Store32(_out.data() + at + 1,
                              static_cast<uint32_t>(_out.size() - at - 5));
  }

  void Add(uint8_t tag, std::string_view value) {
    _out.push_back(static_cast<char>(tag));
    if (value.size() < 0x80) {
      _out.push_back(static_cast<char>(value.size()));
    } else {
      _out.push_back(static_cast<char>(0x84));
      char length[4];
      absl::big_endian::Store32(length, static_cast<uint32_t>(value.size()));
      _out.append(length, sizeof(length));
    }
    _out.append(value);
  }

  void AddInt(uint8_t tag, uint32_t value) {
    char bytes[5] = {};
    absl::big_endian::Store32(bytes + 1, value);
    size_t first = 0;
    while (first < 4 && bytes[first] == 0 &&
           (static_cast<uint8_t>(bytes[first + 1]) & 0x80) == 0) {
      ++first;
    }
    Add(tag, std::string_view{bytes + first, sizeof(bytes) - first});
  }

  std::string Take() { return std::move(_out); }

 private:
  std::string _out;
  std::vector<size_t> _open;
};

bool ReadTlv(std::string_view& data, uint8_t& tag, std::string_view& value) {
  if (data.size() < 2) {
    return false;
  }
  tag = static_cast<uint8_t>(data[0]);
  size_t length = static_cast<uint8_t>(data[1]);
  size_t header = 2;
  if (length & 0x80) {
    const size_t bytes = length & 0x7F;
    if (bytes == 0 || bytes > 4 || data.size() < 2 + bytes) {
      return false;
    }
    length = 0;
    for (size_t i = 0; i < bytes; ++i) {
      length = (length << 8) | static_cast<uint8_t>(data[2 + i]);
    }
    header += bytes;
  }
  if (data.size() - header < length) {
    return false;
  }
  value = data.substr(header, length);
  data.remove_prefix(header + length);
  return true;
}

int64_t ReadInt(std::string_view value) {
  int64_t result = value.empty() || !(value[0] & 0x80) ? 0 : -1;
  for (const char byte : value) {
    result = (result << 8) | static_cast<uint8_t>(byte);
  }
  return result;
}

bool Unescape(std::string_view value, std::string& out) {
  out.clear();
  for (size_t i = 0; i < value.size(); ++i) {
    if (value[i] != '\\') {
      out.push_back(value[i]);
      continue;
    }
    if (i + 2 >= value.size()) {
      return false;
    }
    const auto hex = [](char c) -> int {
      if (c >= '0' && c <= '9') {
        return c - '0';
      }
      c = static_cast<char>(c | 0x20);
      return c >= 'a' && c <= 'f' ? c - 'a' + 10 : -1;
    };
    const int high = hex(value[i + 1]);
    const int low = hex(value[i + 2]);
    if (high < 0 || low < 0) {
      return false;
    }
    out.push_back(static_cast<char>(high * 16 + low));
    i += 2;
  }
  return true;
}

class FilterEncoder {
 public:
  FilterEncoder(std::string_view text, BerWriter& out)
    : _text{text}, _out{out} {}

  bool Encode() {
    if (!_text.starts_with('(')) {
      return Item(_text);
    }
    return Filter() && _pos == _text.size();
  }

 private:
  bool Filter() {
    if (_pos >= _text.size() || _text[_pos] != '(') {
      return false;
    }
    ++_pos;
    bool ok = false;
    switch (_pos < _text.size() ? _text[_pos] : ')') {
      case '&':
        ++_pos;
        ok = List(0xA0);
        break;
      case '|':
        ++_pos;
        ok = List(0xA1);
        break;
      case '!':
        ++_pos;
        _out.Open(0xA2);
        ok = Filter();
        _out.Close();
        break;
      default: {
        const auto end = _text.find(')', _pos);
        ok =
          end != std::string_view::npos && Item(_text.substr(_pos, end - _pos));
        _pos = end;
      }
    }
    if (!ok || _pos >= _text.size() || _text[_pos] != ')') {
      return false;
    }
    ++_pos;
    return true;
  }

  bool List(uint8_t tag) {
    _out.Open(tag);
    do {
      if (!Filter()) {
        return false;
      }
    } while (_pos < _text.size() && _text[_pos] == '(');
    _out.Close();
    return true;
  }

  bool Item(std::string_view item) {
    const auto eq = item.find('=');
    if (eq == std::string_view::npos || eq == 0) {
      return false;
    }
    auto attribute = item.substr(0, eq);
    uint8_t tag = 0xA3;
    if (attribute.ends_with('~')) {
      tag = 0xA8;
    } else if (attribute.ends_with('>')) {
      tag = 0xA5;
    } else if (attribute.ends_with('<')) {
      tag = 0xA6;
    }
    if (tag != 0xA3) {
      attribute.remove_suffix(1);
    }
    if (attribute.empty() || attribute.contains(':')) {
      return false;
    }
    const auto value = item.substr(eq + 1);
    std::string decoded;
    if (tag == 0xA3 && value == "*") {
      _out.Add(0x87, attribute);
      return true;
    }
    if (tag == 0xA3 && value.contains('*')) {
      _out.Open(0xA4);
      _out.Add(kOctetString, attribute);
      _out.Open(kSequence);
      const std::vector<std::string_view> parts = absl::StrSplit(value, '*');
      for (size_t i = 0; i < parts.size(); ++i) {
        if (parts[i].empty()) {
          continue;
        }
        if (!Unescape(parts[i], decoded)) {
          return false;
        }
        _out.Add(i == 0 ? 0x80 : i + 1 == parts.size() ? 0x82 : 0x81, decoded);
      }
      _out.Close();
      _out.Close();
      return true;
    }
    if (!Unescape(value, decoded)) {
      return false;
    }
    _out.Open(tag);
    _out.Add(kOctetString, attribute);
    _out.Add(kOctetString, decoded);
    _out.Close();
    return true;
  }

  std::string_view _text;
  size_t _pos = 0;
  BerWriter& _out;
};

asio_ns::ssl::context& ClientTls() {
  static asio_ns::ssl::context gContext =
    BuildClientTlsContext({.verify_peer = true});
  return gContext;
}

struct Result {
  int64_t code = -1;
  std::string message;
};

class Connection {
 public:
  explicit Connection(asio_ns::io_context& io)
    : _io{io}, _stream{io, ClientTls()} {}

  void Close() {
    asio_ns::error_code ec;
    _stream.next_layer().close(ec);
  }

  yaclib::Task<bool> Connect(std::string_view host, uint16_t port) {
    asio_ns::ip::tcp::resolver resolver{_io};
    auto [ec, endpoints] =
      co_await irs::network::Async<asio_ns::ip::tcp::resolver::results_type>(
        [&](auto&& handler) {
          resolver.async_resolve(host, absl::StrCat(port),
                                 std::forward<decltype(handler)>(handler));
        })
        .NoThrow();
    if (ec) {
      SDB_INFO(GENERAL, "could not resolve LDAP server \"", host,
               "\": ", ec.message());
      co_return false;
    }
    auto [connect_ec, endpoint] =
      co_await irs::network::Async<asio_ns::ip::tcp::endpoint>(
        [&](auto&& handler) {
          asio_ns::async_connect(_stream.next_layer(), endpoints,
                                 std::forward<decltype(handler)>(handler));
        })
        .NoThrow();
    if (connect_ec) {
      SDB_INFO(GENERAL, "could not connect to LDAP server \"", host,
               "\": ", connect_ec.message());
      co_return false;
    }
    co_return true;
  }

  yaclib::Task<bool> Handshake(std::string_view host) {
    if (!_buffer.empty()) {
      SDB_INFO(GENERAL,
               "could not start LDAP TLS session: the server sent data after "
               "its StartTLS response");
      co_return false;
    }
    const std::string name{host};
    auto* ssl = _stream.native_handle();
    asio_ns::error_code not_ip;
    std::ignore = asio_ns::ip::make_address(name, not_ip);
    if (not_ip) {
      SSL_set_tlsext_host_name(ssl, name.c_str());
      SSL_set1_host(ssl, name.c_str());
    } else {
      X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), name.c_str());
    }
    const auto ec =
      co_await irs::network::Async<void>([&](auto&& handler) {
        _stream.async_handshake(asio_ns::ssl::stream_base::client,
                                std::forward<decltype(handler)>(handler));
      }).NoThrow();
    if (ec) {
      SDB_INFO(GENERAL, "could not start LDAP TLS session: ", ec.message());
      co_return false;
    }
    _tls = true;
    co_return true;
  }

  yaclib::Task<bool> Send(std::string message) {
    const auto buffer = asio_ns::buffer(message);
    const auto [ec, written] =
      co_await irs::network::Async<size_t>([&](auto&& handler) {
        if (_tls) {
          asio_ns::async_write(_stream, buffer,
                               std::forward<decltype(handler)>(handler));
        } else {
          asio_ns::async_write(_stream.next_layer(), buffer,
                               std::forward<decltype(handler)>(handler));
        }
      }).NoThrow();
    co_return !ec;
  }

  yaclib::Task<bool> Receive(uint8_t& op, std::string& body) {
    for (;;) {
      std::string_view data = _buffer;
      uint8_t tag = 0;
      std::string_view message;
      if (ReadTlv(data, tag, message)) {
        const size_t consumed = _buffer.size() - data.size();
        uint8_t id_tag = 0;
        std::string_view id;
        std::string_view op_body;
        const bool ok = tag == kSequence && ReadTlv(message, id_tag, id) &&
                        id_tag == kInteger && ReadInt(id) == _id &&
                        ReadTlv(message, op, op_body);
        body.assign(op_body);
        _buffer.erase(0, consumed);
        co_return ok;
      }
      std::array<char, 4096> chunk;
      const auto into = asio_ns::buffer(chunk);
      const auto [ec, read] =
        co_await irs::network::Async<size_t>([&](auto&& handler) {
          if (_tls) {
            _stream.async_read_some(into,
                                    std::forward<decltype(handler)>(handler));
          } else {
            _stream.next_layer().async_read_some(
              into, std::forward<decltype(handler)>(handler));
          }
        }).NoThrow();
      if (ec || read == 0) {
        co_return false;
      }
      _buffer.append(chunk.data(), read);
    }
  }

  yaclib::Task<Result> Await(uint8_t expected) {
    uint8_t op = 0;
    std::string body;
    if (!co_await Receive(op, body) || op != expected) {
      co_return Result{};
    }
    co_return ParseResult(body);
  }

  BerWriter Message() {
    BerWriter writer;
    writer.Open(kSequence);
    writer.AddInt(kInteger, ++_id);
    return writer;
  }

  static yaclib::Task<bool> Done(Connection& connection, BerWriter writer) {
    writer.Close();
    co_return co_await connection.Send(writer.Take());
  }

  static Result ParseResult(std::string_view body) {
    uint8_t tag = 0;
    std::string_view code;
    std::string_view matched;
    std::string_view message;
    if (!ReadTlv(body, tag, code) || tag != kEnumerated ||
        !ReadTlv(body, tag, matched) || !ReadTlv(body, tag, message)) {
      return {};
    }
    return {.code = ReadInt(code), .message = std::string{message}};
  }

 private:
  asio_ns::io_context& _io;
  asio_ns::ssl::stream<asio_ns::ip::tcp::socket> _stream;
  bool _tls = false;
  uint32_t _id = 0;
  std::string _buffer;
};

yaclib::Task<Result> Bind(Connection& connection, std::string_view dn,
                          std::string_view password) {
  auto writer = connection.Message();
  writer.Open(kBindRequest);
  writer.AddInt(kInteger, 3);
  writer.Add(kOctetString, dn);
  writer.Add(kSimpleAuth, password);
  writer.Close();
  if (!co_await Connection::Done(connection, std::move(writer))) {
    co_return Result{};
  }
  co_return co_await connection.Await(kBindResponse);
}

yaclib::Task<Result> StartTls(Connection& connection) {
  auto writer = connection.Message();
  writer.Open(kExtendedRequest);
  writer.Add(0x80, kStartTlsOid);
  writer.Close();
  if (!co_await Connection::Done(connection, std::move(writer))) {
    co_return Result{};
  }
  co_return co_await connection.Await(kExtendedResponse);
}

struct Search {
  Result result;
  std::vector<std::string> dns;
};

yaclib::Task<Search> SearchUser(Connection& connection,
                                const hba::LdapOptions& options,
                                std::string_view filter) {
  auto writer = connection.Message();
  writer.Open(kSearchRequest);
  writer.Add(kOctetString, options.basedn);
  writer.AddInt(kEnumerated, static_cast<uint32_t>(options.scope));
  writer.AddInt(kEnumerated, 0);
  writer.AddInt(kInteger, 0);
  writer.AddInt(kInteger, 0);
  writer.Add(kBoolean, std::string_view{"\0", 1});
  Search search;
  if (!FilterEncoder{filter, writer}.Encode()) {
    search.result.message = "invalid search filter";
    co_return search;
  }
  writer.Open(kSequence);
  writer.Add(kOctetString, "1.1");
  writer.Close();
  writer.Close();
  if (!co_await Connection::Done(connection, std::move(writer))) {
    co_return search;
  }
  for (;;) {
    uint8_t op = 0;
    std::string body;
    if (!co_await connection.Receive(op, body)) {
      co_return search;
    }
    if (op == kSearchDone) {
      search.result = Connection::ParseResult(body);
      co_return search;
    }
    if (op == kSearchEntry) {
      std::string_view entry = body;
      uint8_t tag = 0;
      std::string_view dn;
      if (ReadTlv(entry, tag, dn)) {
        search.dns.emplace_back(dn);
      }
    }
  }
}

}  // namespace

yaclib::Task<std::string> LdapLogin(asio_ns::io_context& io,
                                    const hba::LdapOptions& options,
                                    std::string_view user,
                                    std::string_view password,
                                    std::chrono::milliseconds timeout) {
  const bool ldaps = options.scheme == "ldaps";
  const uint16_t port = options.port != 0 ? options.port : ldaps ? 636 : 389;
  auto connection = std::make_shared<Connection>(io);
  asio_ns::steady_timer timer{io};
  if (timeout.count() > 0) {
    timer.expires_after(timeout);
    timer.async_wait([connection](const asio_ns::error_code& ec) {
      if (!ec) {
        connection->Close();
      }
    });
  }
  absl::Cleanup stop = [&] {
    timer.cancel();
    connection->Close();
  };

  std::string_view server;
  for (const std::string_view candidate :
       absl::StrSplit(options.server, ' ', absl::SkipEmpty())) {
    if (co_await connection->Connect(candidate, port)) {
      server = candidate;
      break;
    }
  }
  if (server.empty()) {
    co_return std::string{};
  }
  if (!ldaps && options.tls) {
    const auto started = co_await StartTls(*connection);
    if (started.code != 0) {
      SDB_INFO(GENERAL, "could not start LDAP TLS session: result ",
               started.code, " ", started.message);
      co_return std::string{};
    }
  }
  if ((ldaps || options.tls) && !co_await connection->Handshake(server)) {
    co_return std::string{};
  }

  std::string dn;
  if (!options.basedn.empty()) {
    if (user.find_first_of("*()\\/") != std::string_view::npos) {
      SDB_INFO(GENERAL,
               "invalid character in user name for LDAP authentication");
      co_return std::string{};
    }
    const auto bound =
      co_await Bind(*connection, options.binddn, options.bindpasswd);
    if (bound.code != 0) {
      SDB_INFO(GENERAL, "could not perform initial LDAP bind for ldapbinddn \"",
               options.binddn, "\" on server \"", server, "\": result ",
               bound.code, " ", bound.message);
      co_return std::string{};
    }
    const std::string filter =
      options.search_filter.empty()
        ? absl::StrCat("(",
                       options.search_attribute.empty()
                         ? std::string_view{"uid"}
                         : std::string_view{options.search_attribute},
                       "=", user, ")")
        : absl::StrReplaceAll(options.search_filter, {{"$username", user}});
    auto search = co_await SearchUser(*connection, options, filter);
    if (search.result.code != 0) {
      SDB_INFO(GENERAL, "could not search LDAP for filter \"", filter,
               "\" on server \"", server, "\": result ", search.result.code,
               " ", search.result.message);
      co_return std::string{};
    }
    if (search.dns.size() != 1) {
      SDB_INFO(GENERAL, "LDAP user \"", user, "\" ",
               search.dns.empty() ? "does not exist" : "is not unique",
               ": LDAP search for filter \"", filter, "\" on server \"", server,
               "\" returned ", search.dns.size(), " entries");
      co_return std::string{};
    }
    dn = std::move(search.dns[0]);
  } else {
    dn = absl::StrCat(options.prefix, user, options.suffix);
  }

  const auto login = co_await Bind(*connection, dn, password);
  if (login.code != 0) {
    SDB_INFO(GENERAL, "LDAP login failed for user \"", dn, "\" on server \"",
             server, "\": result ", login.code, " ", login.message);
    co_return std::string{};
  }
  auto unbind = connection->Message();
  unbind.Add(kUnbindRequest, {});
  co_await Connection::Done(*connection, std::move(unbind));
  co_return dn;
}

}  // namespace sdb::network::pg
