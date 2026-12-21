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

#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/notification.h>
#include <grp.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/network/asio_awaitable.hpp>
#include <iresearch/network/asio_ns.hpp>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <yaclib/async/future.hpp>
#include <yaclib/coro/coro.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/task.hpp>

namespace sdb::network {

class AcceptorBase {
 public:
  virtual ~AcceptorBase() = default;
  virtual void Start() = 0;
  virtual void Stop() noexcept = 0;
};

struct AcceptorOptions {
  bool v6_only = false;
  std::optional<bool> reuseport;
  std::optional<int> backlog;
  // Per-accepted-connection TCP keepalive (ignored on unix):
  std::optional<bool> keepalive;
  std::optional<uint32_t> keepidle;
  std::optional<uint32_t> keepintvl;
  std::optional<uint32_t> keepcnt;
  // Unix-domain only:
  std::optional<uint32_t> unix_mode;
  std::string unix_group;
};

template<typename Session, bool kUnix = false>
class Acceptor final
  : public AcceptorBase,
    public std::enable_shared_from_this<Acceptor<Session, kUnix>> {
  using Protocol = std::conditional_t<kUnix, asio_ns::local::stream_protocol,
                                      asio_ns::ip::tcp>;
  using EndpointType = typename Protocol::endpoint;

 public:
  Acceptor(irs::network::IoThreadPool& pool, const EndpointType& bind,
           typename Session::Deps& deps, const AcceptorOptions& opts = {})
    : _pool{pool}, _acceptor{pool.Next().Context()}, _deps{deps}, _opts{opts} {
    asio_ns::error_code ec;
    if constexpr (kUnix) {
      const std::string path = bind.path();
      const bool abstract = !path.empty() && path.front() == '\0';
      if (!abstract) {
        ::unlink(path.c_str());
      }
      _acceptor.open();
      _acceptor.bind(bind);
      ListenWith(opts);
      if (!abstract) {
        if (opts.unix_mode && ::chmod(path.c_str(), static_cast<::mode_t>(
                                                      *opts.unix_mode)) != 0) {
          SDB_FATAL(GENERAL, "cannot chmod unix socket '", path,
                    "': ", std::strerror(errno));
        }
        if (!opts.unix_group.empty()) {
          const struct group* gr = ::getgrnam(opts.unix_group.c_str());
          if (gr == nullptr) {
            SDB_FATAL(GENERAL, "cannot find group '", opts.unix_group,
                      "' for unix socket '", path, "'");
          }
          if (::chown(path.c_str(), static_cast<::uid_t>(-1), gr->gr_gid) !=
              0) {
            SDB_FATAL(GENERAL, "cannot chown unix socket '", path,
                      "' to group '", opts.unix_group,
                      "': ", std::strerror(errno));
          }
        }
      }
    } else {
      _acceptor.open(bind.protocol());
      _acceptor.set_option(asio_ns::socket_base::reuse_address{true});
      if (bind.address().is_v6() && opts.v6_only) {
        _acceptor.set_option(asio_ns::ip::v6_only{true}, ec);
        if (ec) {
          SDB_FATAL(GENERAL, "cannot set IPV6_V6ONLY on ",
                    bind.address().to_string(), ":", bind.port(), ": ",
                    ec.message());
        }
      }
#ifdef SO_REUSEPORT
      if (opts.reuseport.value_or(false)) {
        using ReusePort =
          asio_ns::detail::socket_option::boolean<SOL_SOCKET, SO_REUSEPORT>;
        _acceptor.set_option(ReusePort{true}, ec);
        if (ec) {
          SDB_FATAL(GENERAL, "cannot set SO_REUSEPORT on ",
                    bind.address().to_string(), ":", bind.port(), ": ",
                    ec.message());
        }
      }
#endif
      _acceptor.bind(bind);
      ListenWith(opts);
    }
  }

  Acceptor(const Acceptor&) = delete;
  Acceptor& operator=(const Acceptor&) = delete;

  void Start() override {
    _deps.sessions->Add();
    asio_ns::post(_acceptor.get_executor(),
                  [self = this->shared_from_this()] { self->Run().Detach(); });
  }

  // Blocks until the listener is closed on its strand: accept completions run
  // FIFO before the posted close, so afterwards every accepted session holds
  // its WaitGroup slot (Add below) and no further session can appear.
  void Stop() noexcept override {
    absl::Notification done;
    asio_ns::post(_acceptor.get_executor(), [this, &done] {
      _running = false;
      asio_ns::error_code ec;
      _acceptor.close(ec);
      _pause.cancel();
      done.Notify();
    });
    done.WaitForNotification();
  }

  EndpointType LocalEndpoint() const { return _acceptor.local_endpoint(); }

 private:
  void ListenWith(const AcceptorOptions& opts) {
    if (opts.backlog) {
      _acceptor.listen(*opts.backlog);
    } else {
      _acceptor.listen();
    }
  }

  yaclib::Task<> Run() {
    auto self = this->shared_from_this();
    absl::Cleanup restart_guard = [this] {
      if (_running) {
        Start();
      }
      _deps.sessions->Done();
    };
    bool accept_failing = false;
    std::shared_ptr<Session> connection;
    while (_running) {
      if (!connection) {
        connection = std::make_shared<Session>(_deps, _pool.Next());
      }
      if (const auto ec = co_await AcceptInto(connection->Lowest()).NoThrow()) {
        if (!_running) {
          break;
        }
        if (!std::exchange(accept_failing, true)) {
          SDB_WARN(GENERAL, "accept failed: ", ec.message());
        }
        if (OutOfResources(ec)) {
          _pause.expires_after(kAcceptPause);
          co_await irs::network::Async<void>([this](auto&& handler) {
            _pause.async_wait(std::forward<decltype(handler)>(handler));
          }).NoThrow();
        }
        continue;
      }
      accept_failing = false;
      if (!_running) {
        // Stop() ran between the accept and this resume: drop the connection.
        break;
      }
      SDB_IF_FAILURE("acceptor_throw") {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("intentional debug error"));
      }
      if constexpr (!kUnix) {
        // Sessions batch writes themselves (message::Buffer); Nagle on top only
        // adds delayed-ACK stalls to multi-write responses. Not valid on unix.
        asio_ns::error_code ignored;
        connection->Lowest().set_option(asio_ns::ip::tcp::no_delay{true},
                                        ignored);
        if (_opts.keepalive) {
          connection->Lowest().set_option(
            asio_ns::socket_base::keep_alive{*_opts.keepalive}, ignored);
        }
        const int fd = connection->Lowest().native_handle();
        if (_opts.keepidle) {
          const int v = static_cast<int>(*_opts.keepidle);
#ifdef TCP_KEEPIDLE
          ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &v, sizeof(v));
#elif defined(TCP_KEEPALIVE)
          ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &v, sizeof(v));
#endif
        }
        if (_opts.keepintvl) {
          const int v = static_cast<int>(*_opts.keepintvl);
          ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &v, sizeof(v));
        }
        if (_opts.keepcnt) {
          const int v = static_cast<int>(*_opts.keepcnt);
          ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &v, sizeof(v));
        }
      }
      // Take the WaitGroup slot before starting the session: Stop() above is
      // synchronous on this strand, so once Server::stop() releases the
      // group's hold every session-to-be is already counted.
      _deps.sessions->Add();
      absl::Cleanup release_slot = [this] { _deps.sessions->Done(); };
      Session::Start(std::exchange(connection, nullptr));
      std::move(release_slot).Cancel();
    }
    co_return {};
  }

  static bool OutOfResources(const asio_ns::error_code& ec) noexcept {
    if (ec.category() != asio_ns::error::get_system_category()) {
      return false;
    }
    switch (ec.value()) {
      case EMFILE:
      case ENFILE:
      case ENOBUFS:
      case ENOMEM:
        return true;
      default:
        return false;
    }
  }

  template<typename Socket>
  [[nodiscard]] auto AcceptInto(Socket& peer) {
    return irs::network::Async<void>([this, &peer](auto&& handler) {
      SDB_IF_FAILURE("acceptor_out_of_descriptors") {
        asio_ns::post(
          _acceptor.get_executor(),
          [handler = std::forward<decltype(handler)>(handler)]() mutable {
            handler(asio_ns::error::no_descriptors);
          });
        return;
      }
      _acceptor.async_accept(peer, std::forward<decltype(handler)>(handler));
    });
  }

  static constexpr auto kAcceptPause = std::chrono::milliseconds{100};

  irs::network::IoThreadPool& _pool;
  typename Protocol::acceptor _acceptor;
  asio_ns::steady_timer _pause{_acceptor.get_executor()};
  typename Session::Deps& _deps;
  AcceptorOptions _opts;
  bool _running{true};
};

}  // namespace sdb::network
