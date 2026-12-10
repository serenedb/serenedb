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

#include "network/pg/ident_client.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <iresearch/network/asio_awaitable.hpp>
#include <iresearch/utils/log.hpp>
#include <memory>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/coro.hpp>

namespace sdb::network::pg {
namespace {

constexpr uint16_t kIdentPort = 113;
constexpr size_t kIdentUsernameMax = 512;

bool IsBlank(char c) { return c == ' ' || c == '\t'; }

}  // namespace

std::string ParseIdentResponse(std::string_view response) {
  if (response.size() < 2 || response[response.size() - 2] != '\r') {
    return {};
  }
  auto pos = response.find_first_of(":\r");
  if (response[pos] != ':') {
    return {};
  }
  for (++pos; IsBlank(response[pos]); ++pos) {
  }
  const auto type_begin = pos;
  while (response[pos] != ':' && response[pos] != '\r' &&
         !IsBlank(response[pos])) {
    ++pos;
  }
  const auto type = response.substr(type_begin, pos - type_begin);
  while (IsBlank(response[pos])) {
    ++pos;
  }
  if (type != "USERID" || response[pos] != ':') {
    return {};
  }
  pos = response.find_first_of(":\r", pos + 1);
  if (response[pos] != ':') {
    return {};
  }
  for (++pos; IsBlank(response[pos]); ++pos) {
  }
  const auto end = response.find('\r', pos);
  return std::string{
    response.substr(pos, std::min(end - pos, kIdentUsernameMax))};
}

yaclib::Task<std::string> QueryIdent(asio_ns::io_context& io,
                                     asio_ns::ip::tcp::endpoint local,
                                     asio_ns::ip::tcp::endpoint remote,
                                     std::chrono::milliseconds timeout) {
  auto socket = std::make_shared<asio_ns::ip::tcp::socket>(io);
  asio_ns::steady_timer timer{io};
  if (timeout.count() > 0) {
    timer.expires_after(timeout);
    timer.async_wait([socket](const asio_ns::error_code& ec) {
      if (!ec) {
        asio_ns::error_code ignored;
        socket->close(ignored);
      }
    });
  }
  absl::Cleanup stop = [&] {
    timer.cancel();
    asio_ns::error_code ignored;
    socket->close(ignored);
  };
  const asio_ns::ip::tcp::endpoint server{remote.address(), kIdentPort};
  const auto host = remote.address().to_string();
  asio_ns::error_code ec;
  socket->open(server.protocol(), ec);
  if (!ec) {
    socket->bind({local.address(), 0}, ec);
  }
  if (ec) {
    SDB_INFO(GENERAL, "could not bind to local address \"",
             local.address().to_string(), "\": ", ec.message());
    co_return std::string{};
  }
  ec =
    co_await irs::network::Async<void>([&](auto&& handler) {
      socket->async_connect(server, std::forward<decltype(handler)>(handler));
    }).NoThrow();
  if (ec) {
    SDB_INFO(GENERAL, "could not connect to Ident server at address \"", host,
             "\", port ", kIdentPort, ": ", ec.message());
    co_return std::string{};
  }
  const auto query = absl::StrCat(remote.port(), ",", local.port(), "\r\n");
  const auto [write_ec, written] =
    co_await irs::network::Async<size_t>([&](auto&& handler) {
      asio_ns::async_write(*socket, asio_ns::buffer(query),
                           std::forward<decltype(handler)>(handler));
    }).NoThrow();
  if (write_ec) {
    SDB_INFO(GENERAL, "could not send query to Ident server at address \"",
             host, "\", port ", kIdentPort, ": ", write_ec.message());
    co_return std::string{};
  }
  std::array<char, 80 + kIdentUsernameMax> response;
  const auto [read_ec, read] =
    co_await irs::network::Async<size_t>([&](auto&& handler) {
      socket->async_read_some(asio_ns::buffer(response),
                              std::forward<decltype(handler)>(handler));
    }).NoThrow();
  if (read_ec) {
    SDB_INFO(GENERAL,
             "could not receive response from Ident server at address \"", host,
             "\", port ", kIdentPort, ": ", read_ec.message());
    co_return std::string{};
  }
  const std::string_view text{response.data(), read};
  auto user = ParseIdentResponse(text);
  if (user.empty()) {
    SDB_INFO(GENERAL, "invalidly formatted response from Ident server: \"",
             text, "\"");
  }
  co_return user;
}

}  // namespace sdb::network::pg
