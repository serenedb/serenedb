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

#include <openssl/evp.h>
#include <openssl/objects.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "network/asio_awaitable.h"
#include "server/utils/asio_ns.h"
#include "server/utils/message_sequence_view.h"

namespace sdb::network {

// MaybeTls is a single connection that starts plaintext and may upgrade to TLS
// in-band (pg-wire SSLRequest / STARTTLS style). It carries the same asio type
// as Ssl but flips a runtime flag at the handshake. Ssl is TLS-from-first-byte
// (HTTPS). Tcp/Unix are plaintext.
enum class SocketKind : uint8_t {
  Tcp,
  Ssl,
  Unix,
  MaybeTls,
  Client,
};

template<SocketKind Kind>
struct StreamTraits;

template<>
struct StreamTraits<SocketKind::Tcp> {
  using Stream = asio_ns::ip::tcp::socket;
};

template<>
struct StreamTraits<SocketKind::Ssl> {
  using Stream = asio_ns::ssl::stream<asio_ns::ip::tcp::socket>;
};

template<>
struct StreamTraits<SocketKind::MaybeTls> {
  using Stream = asio_ns::ssl::stream<asio_ns::ip::tcp::socket>;
};

template<>
struct StreamTraits<SocketKind::Client> {
  using Stream =
    asio_ns::ssl::stream<asio_ns::generic::stream_protocol::socket>;
};

#ifdef ASIO_HAS_LOCAL_SOCKETS
template<>
struct StreamTraits<SocketKind::Unix> {
  using Stream = asio_ns::local::stream_protocol::socket;
};
#endif

template<SocketKind Kind>
class Socket final {
 public:
  using Stream = typename StreamTraits<Kind>::Stream;

  // True for the ssl::stream-backed kinds (Ssl always-TLS, MaybeTls
  // upgradeable).
  static constexpr bool kSslBacked = Kind == SocketKind::Ssl ||
                                     Kind == SocketKind::MaybeTls ||
                                     Kind == SocketKind::Client;
  static constexpr bool kUpgradeable =
    Kind == SocketKind::MaybeTls || Kind == SocketKind::Client;

  explicit Socket(asio_ns::io_context& io)
    requires(!kSslBacked)
    : _stream{io} {}

  Socket(asio_ns::io_context& io, asio_ns::ssl::context& ssl)
    requires(kSslBacked)
    : _stream{io, ssl} {}

  Socket(const Socket&) = delete;
  Socket& operator=(const Socket&) = delete;

  auto& Lowest() noexcept {
    if constexpr (kSslBacked) {
      // next_layer() is the concrete tcp::socket (basic_stream_socket) -- the
      // same object as lowest_layer() but the type async_accept/set_option
      // want.
      return _stream.next_layer();
    } else {
      return _stream;
    }
  }

  // For Ssl: always TLS. For MaybeTls: true only after a successful upgrade.
  [[nodiscard]] bool IsTls() const noexcept {
    if constexpr (Kind == SocketKind::Ssl) {
      return true;
    } else if constexpr (kUpgradeable) {
      return _tls;
    } else {
      return false;
    }
  }

  [[nodiscard]] auto ReadSome(std::span<uint8_t> into) {
    return Async<std::size_t>([this, into](auto&& handler) {
      const auto buffer = asio_ns::buffer(into.data(), into.size());
      if constexpr (kUpgradeable) {
        if (!_tls) {
          _stream.next_layer().async_read_some(
            buffer, std::forward<decltype(handler)>(handler));
          return;
        }
      }
      _stream.async_read_some(buffer, std::forward<decltype(handler)>(handler));
    });
  }

  [[nodiscard]] auto ReadSomeRaw(std::span<uint8_t> into) {
    return Async<std::size_t>([this, into](auto&& handler) {
      Lowest().async_read_some(asio_ns::buffer(into.data(), into.size()),
                               std::forward<decltype(handler)>(handler));
    });
  }

  [[nodiscard]] bool HasPendingInput() {
    asio_ns::error_code ec;
    if (Lowest().available(ec) != 0 && !ec) {
      return true;
    }
    if constexpr (kSslBacked) {
      return IsTls() && SSL_pending(_stream.native_handle()) > 0;
    }
    return false;
  }

  [[nodiscard]] auto Write(message::SequenceView view) {
    return Async<std::size_t>([this, view](auto&& handler) {
      const message::AsioBuffers data{view};
      if constexpr (kUpgradeable) {
        if (!_tls) {
          asio_ns::async_write(_stream.next_layer(), data,
                               std::forward<decltype(handler)>(handler));
          return;
        }
      }
      asio_ns::async_write(_stream, data,
                           std::forward<decltype(handler)>(handler));
    });
  }

  [[nodiscard]] auto Handshake(asio_ns::ssl::stream_base::handshake_type type =
                                 asio_ns::ssl::stream_base::server,
                               std::string_view received = {})
    requires(kSslBacked)
  {
    // TCP_NODELAY is set once at accept time (Acceptor::Run) for all sessions.
    return Async<void>([this, type, received](auto&& handler) {
      if (received.empty()) {
        _stream.async_handshake(type, std::forward<decltype(handler)>(handler));
        return;
      }
      _stream.async_handshake(
        type, asio_ns::buffer(received.data(), received.size()),
        [handler = std::forward<decltype(handler)>(handler)](
          const asio_ns::error_code& ec, std::size_t) mutable { handler(ec); });
    });
  }

  [[nodiscard]] Stream& TlsStream() noexcept
    requires(kSslBacked)
  {
    return _stream;
  }

  // Call after a successful in-band Handshake() so subsequent IO routes through
  // the TLS layer. Set only on success (a failed handshake must stay plaintext
  // and close).
  void MarkTls() noexcept
    requires(kUpgradeable)
  {
    _tls = true;
  }

  // RFC 5929 tls-server-end-point, for SCRAM-SHA-256-PLUS. The cert's signature
  // hash is upgraded to SHA-256 when it is MD5/SHA-1/absent (RFC 5929 4.1).
  // X509_get_signature_info (not the sig OID) so RSA-PSS resolves to the real
  // hash, matching PG/libpq -- else the binding would mismatch the client.
  // Empty when not TLS. Non-const: asio's native_handle() is non-const.
  [[nodiscard]] std::vector<uint8_t> ChannelBinding() {
    if constexpr (kSslBacked) {
      X509* cert = SSL_get_certificate(_stream.native_handle());
      if (cert == nullptr) {
        return {};
      }
      int hash_nid = NID_undef;
      if (X509_get_signature_info(cert, &hash_nid, nullptr, nullptr, nullptr) ==
            0 ||
          hash_nid == NID_undef || hash_nid == NID_md5 ||
          hash_nid == NID_sha1) {
        hash_nid = NID_sha256;
      }
      const EVP_MD* md = EVP_get_digestbynid(hash_nid);
      if (md == nullptr) {
        md = EVP_sha256();
      }
      unsigned char* der = nullptr;
      const int der_len = i2d_X509(cert, &der);
      if (der_len <= 0) {
        return {};
      }
      std::vector<uint8_t> digest(EVP_MAX_MD_SIZE);
      unsigned int digest_len = 0;
      const int ok = EVP_Digest(der, static_cast<size_t>(der_len),
                                digest.data(), &digest_len, md, nullptr);
      OPENSSL_free(der);
      if (ok == 0) {
        return {};
      }
      digest.resize(digest_len);
      return digest;
    } else {
      return {};
    }
  }

  void Close() noexcept {
    auto& lowest = Lowest();
    if (lowest.is_open()) {
      asio_ns::error_code ec;
      lowest.cancel(ec);
      lowest.close(ec);
    }
  }

 private:
  Stream _stream;
  bool _tls = false;
};

}  // namespace sdb::network
