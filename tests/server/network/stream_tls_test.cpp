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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/fault_points.hpp"
#include "server/network/io/thread_pool.hpp"
#include "server/network/stream.hpp"
#include "tests/server/network/http/test_server.hpp"

namespace irs::network {
namespace {

using TimePtr = std::unique_ptr<ASN1_TIME, decltype(&ASN1_TIME_free)>;

int Listen(uint16_t& port) {
  const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  EXPECT_EQ(
    ::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
    0);
  socklen_t size = sizeof(address);
  EXPECT_EQ(
    ::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size), 0);
  EXPECT_EQ(::listen(listener, 4), 0);
  port = ntohs(address.sin_port);
  return listener;
}

std::string Pattern(size_t size) {
  std::string body(size, '\0');
  for (size_t i = 0; i < size; ++i) {
    body[i] = static_cast<char>('a' + i % 23);
  }
  return body;
}

std::string Receive(SSL* ssl, size_t size) {
  std::string received;
  char chunk[16 * 1024];
  size_t got = 0;
  while (received.size() < size &&
         SSL_read_ex(ssl, chunk, sizeof(chunk), &got) == 1) {
    received.append(chunk, got);
  }
  return received;
}

struct Authority {
  EVP_PKEY* key = EVP_EC_gen("P-256");
  X509* cert = X509_new();

  Authority() {
    X509_set_version(cert, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
    X509_gmtime_adj(X509_getm_notBefore(cert), -60);
    X509_gmtime_adj(X509_getm_notAfter(cert), 3600);
    X509_set_pubkey(cert, key);
    auto* name = X509_get_subject_name(cert);
    X509_NAME_add_entry_by_txt(
      name, "CN", MBSTRING_ASC,
      reinterpret_cast<const unsigned char*>("stream tls test ca"), -1, -1, 0);
    X509_set_issuer_name(cert, name);
    X509V3_CTX context;
    X509V3_set_ctx_nodb(&context);
    X509V3_set_ctx(&context, cert, cert, nullptr, nullptr, 0);
    auto* constraints = X509V3_EXT_conf_nid(
      nullptr, &context, NID_basic_constraints, "critical,CA:TRUE");
    X509_add_ext(cert, constraints, -1);
    X509_EXTENSION_free(constraints);
    X509_sign(cert, key, EVP_sha256());
  }

  ~Authority() {
    X509_free(cert);
    EVP_PKEY_free(key);
  }

  void Issue(X509* leaf) const {
    X509_set_version(leaf, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(leaf), 2);
    X509_set_issuer_name(leaf, X509_get_subject_name(cert));
    X509_sign(leaf, key, EVP_sha256());
  }

  bool Revoke(X509* leaf, FILE* out) const {
    std::unique_ptr<X509_CRL, decltype(&X509_CRL_free)> crl{X509_CRL_new(),
                                                            &X509_CRL_free};
    X509_CRL_set_version(crl.get(), 1);
    X509_CRL_set_issuer_name(crl.get(), X509_get_subject_name(cert));
    TimePtr now{X509_gmtime_adj(nullptr, 0), &ASN1_TIME_free};
    TimePtr later{X509_gmtime_adj(nullptr, 3600), &ASN1_TIME_free};
    X509_CRL_set1_lastUpdate(crl.get(), now.get());
    X509_CRL_set1_nextUpdate(crl.get(), later.get());
    auto* revoked = X509_REVOKED_new();
    X509_REVOKED_set_serialNumber(revoked, X509_get_serialNumber(leaf));
    X509_REVOKED_set_revocationDate(revoked, now.get());
    X509_CRL_add0_revoked(crl.get(), revoked);
    X509_CRL_sort(crl.get());
    return X509_CRL_sign(crl.get(), key, EVP_sha256()) > 0 &&
           PEM_write_X509_CRL(out, crl.get()) > 0;
  }
};

class StreamTlsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::filesystem::create_directories(_dir / "crls");
    _authority.Issue(_leaf.cert);
    _ca = Write(_dir / "ca.pem", [&](FILE* out) {
      return PEM_write_X509(out, _authority.cert) > 0;
    });
    _server.emplace([](const std::string&,
                       const std::string&) { return http::test::Reply{}; },
                    &_leaf);
    _pool.Start();
  }

  void TearDown() override {
    _pool.Stop();
    _server.reset();
    std::filesystem::remove_all(_dir);
  }

  template<typename Serve>
  std::thread Peer(int listener, Serve serve) {
    return std::thread{[this, listener, serve = std::move(serve)] {
      const int fd = ::accept(listener, nullptr, nullptr);
      const int on = 1;
      ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
      auto* context = SSL_CTX_new(TLS_server_method());
      SSL_CTX_use_certificate(context, _leaf.cert);
      SSL_CTX_use_PrivateKey(context, _leaf.key);
      auto* ssl = SSL_new(context);
      SSL_set_fd(ssl, fd);
      serve(ssl);
      SSL_free(ssl);
      SSL_CTX_free(context);
      ::close(fd);
    }};
  }

  template<typename Writer>
  std::string Write(const std::filesystem::path& path, Writer writer) {
    FILE* out = std::fopen(path.c_str(), "w");
    EXPECT_NE(out, nullptr);
    EXPECT_TRUE(writer(out));
    std::fclose(out);
    return path.string();
  }

  bool Handshake(const TlsOptions& options) {
    Stream stream{_pool.Next()};
    const bool done = stream.Connect("127.0.0.1", _server->Port()) &&
                      stream.StartTls("127.0.0.1", _server->Port(), options);
    _error = stream.Error();
    stream.Close();
    return done;
  }

  const std::filesystem::path _dir =
    std::filesystem::temp_directory_path() /
    absl::StrCat(
      "sdb_stream_tls_", ::getpid(), "_",
      ::testing::UnitTest::GetInstance()->current_test_info()->name());
  Authority _authority;
  http::test::Certificate _leaf;
  std::optional<http::test::Server> _server;
  IoThreadPool _pool{1};
  std::string _ca;
  std::string _error;
};

TEST_F(StreamTlsTest, EncryptedClientKeyNeedsItsPassword) {
  const auto cert = Write(_dir / "client.pem", [&](FILE* out) {
    return PEM_write_X509(out, _authority.cert) > 0;
  });
  const std::string_view password = "open sesame";
  const auto key = Write(_dir / "client.key", [&](FILE* out) {
    return PEM_write_PrivateKey(
             out, _authority.key, EVP_aes_256_cbc(),
             reinterpret_cast<const unsigned char*>(password.data()),
             static_cast<int>(password.size()), nullptr, nullptr) > 0;
  });
  TlsOptions options{.ca_file = _ca,
                     .cert_file = cert,
                     .key_file = key,
                     .key_password = password};
  EXPECT_TRUE(Handshake(options)) << _error;
  options.key_password = "wrong";
  EXPECT_FALSE(Handshake(options));
  EXPECT_TRUE(absl::StartsWith(_error, "could not load private key file"))
    << _error;
}

TEST_F(StreamTlsTest, RevocationListRejectsARevokedServer) {
  TlsOptions options{.ca_file = _ca};
  EXPECT_TRUE(Handshake(options)) << _error;

  const auto crl = Write(_dir / "revoked.crl", [&](FILE* out) {
    return _authority.Revoke(_leaf.cert, out);
  });
  options.crl_file = crl;
  EXPECT_FALSE(Handshake(options));
  EXPECT_EQ(_error, "SSL certificate problem: certificate revoked");

  const auto hash = X509_NAME_hash_ex(X509_get_subject_name(_authority.cert),
                                      nullptr, nullptr, nullptr);
  const auto crl_dir = (_dir / "crls").string();
  Write(std::filesystem::path{crl_dir} /
          absl::StrCat(absl::Hex(hash, absl::kZeroPad8), ".r0"),
        [&](FILE* out) { return _authority.Revoke(_leaf.cert, out); });
  options.crl_file = {};
  options.crl_dir = crl_dir;
  EXPECT_FALSE(Handshake(options));
  EXPECT_EQ(_error, "SSL certificate problem: certificate revoked");
}

TEST_F(StreamTlsTest, AWriteHoldsOneChunkOfCiphertextWhileThePeerStalls) {
  uint16_t port = 0;
  const int listener = Listen(port);
  absl::Cleanup close_listener = [&] { ::close(listener); };

  const auto body = Pattern(32 << 20);
  absl::Notification read;
  std::string received;
  auto peer = Peer(listener, [&](SSL* ssl) {
    if (SSL_accept(ssl) != 1) {
      return;
    }
    read.WaitForNotification();
    received = Receive(ssl, body.size());
  });
  absl::Cleanup join = [&] {
    ::shutdown(listener, SHUT_RDWR);
    if (!read.HasBeenNotified()) {
      read.Notify();
    }
    peer.join();
  };

  Stream stream{_pool.Next()};
  ASSERT_TRUE(stream.Connect("127.0.0.1", port)) << stream.Error();
  ASSERT_TRUE(stream.StartTls("127.0.0.1", port, {.ca_file = _ca}))
    << stream.Error();
  stream.Outgoing().emplace_back(body.data(), body.size());
  EXPECT_EQ(stream.TryWrite(), Stream::Status::Again);
  EXPECT_LE(stream.PendingOutput(), Stream::kInputSize + 1024);
  const auto unencrypted =
    stream.Outgoing().empty() ? 0 : stream.Outgoing().back().size();
  EXPECT_GE(unencrypted, body.size() / 2);

  read.Notify();
  EXPECT_TRUE(stream.Write()) << stream.Error();
  std::move(join).Invoke();
  EXPECT_EQ(received.size(), body.size());
  EXPECT_TRUE(received == body);
}

TEST_F(StreamTlsTest, OnlyTheLastRecordOfAWriteIsLimited) {
  struct Case {
    std::vector<size_t> pieces;
    std::vector<size_t> records;
    size_t limit = 8192;
  };
  const std::vector<Case> cases{
    {{100}, {100}},
    {{0, 32, 1022, 0, 9}, {1063}},
    {{8192}, {8192}},
    {{8193}, {1, 8192}},
    {{16384}, {8192, 8192}},
    {{16385}, {16384, 1}},
    {{20000}, {16384, 3616}},
    {{24577}, {16384, 1, 8192}},
    {{100000}, {16384, 16384, 16384, 16384, 16384, 16384, 1696}},
    {{70000}, {16384, 16384, 16384, 16384, 4464}},
    {{200, 30000}, {16384, 5624, 8192}},
    {{9000, 5}, {813, 8192}},
    {{9000, 0, 0}, {808, 8192}},
    {{200, 16184}, {16384}, SSL3_RT_MAX_PLAIN_LENGTH},
    {{200, 30000}, {16384, 13816}, SSL3_RT_MAX_PLAIN_LENGTH},
  };
  uint16_t port = 0;
  const int listener = Listen(port);
  std::vector<std::vector<size_t>> received;
  auto peer = Peer(listener, [&](SSL* ssl) {
    std::vector<size_t> records;
    SSL_set_msg_callback(
      ssl, [](int, int, int type, const void* data, size_t, SSL*, void* arg) {
        if (type == SSL3_RT_HEADER) {
          constexpr size_t kTypeAndTag = 17;
          const auto* header = static_cast<const uint8_t*>(data);
          static_cast<std::vector<size_t>*>(arg)->push_back(
            header[3] * 256 + header[4] - kTypeAndTag);
        }
      });
    SSL_set_msg_callback_arg(ssl, &records);
    if (SSL_accept(ssl) != 1) {
      return;
    }
    records.clear();
    std::vector<char> chunk(64 * 1024);
    for (const auto& expected : cases) {
      size_t left = absl::c_accumulate(expected.pieces, size_t{0});
      while (left != 0) {
        const int got =
          SSL_read(ssl, chunk.data(), static_cast<int>(chunk.size()));
        if (got <= 0) {
          break;
        }
        left -= static_cast<size_t>(got);
      }
      received.push_back(std::exchange(records, {}));
    }
  });
  absl::Cleanup stop = [&] {
    ::shutdown(listener, SHUT_RDWR);
    peer.join();
    ::close(listener);
  };

  Stream stream{_pool.Next()};
  ASSERT_TRUE(stream.Connect("127.0.0.1", port)) << stream.Error();
  ASSERT_TRUE(stream.StartTls("127.0.0.1", port, {.ca_file = _ca}))
    << stream.Error();
  const std::string body(100000, 'x');
  for (const auto& expected : cases) {
    stream.LimitLastRecord(expected.limit);
    for (const size_t size : expected.pieces) {
      stream.Outgoing().emplace_back(body.data(), size);
    }
    ASSERT_TRUE(stream.Write()) << stream.Error();
  }
  std::move(stop).Invoke();
  ASSERT_EQ(received.size(), cases.size());
  for (size_t i = 0; i < cases.size(); ++i) {
    EXPECT_EQ(received[i], cases[i].records) << i;
  }
}

#ifdef __linux__
TEST_F(StreamTlsTest, TheLastTwoRecordsOfAWriteLeaveTogether) {
  const std::vector<size_t> sizes{100, 8193, 9000, 16384, 20000, 24576};
  uint16_t port = 0;
  const int listener = Listen(port);
  auto peer = Peer(listener, [&](SSL* ssl) {
    if (SSL_accept(ssl) != 1) {
      return;
    }
    char chunk[16 * 1024];
    for (const size_t size : sizes) {
      for (size_t left = size, got = 0; left != 0; left -= got) {
        if (SSL_read_ex(ssl, chunk, sizeof(chunk), &got) != 1) {
          return;
        }
      }
      SSL_key_update(ssl, SSL_KEY_UPDATE_REQUESTED);
      SSL_write(ssl, chunk, 1);
    }
  });
  absl::Cleanup stop = [&] {
    ::shutdown(listener, SHUT_RDWR);
    peer.join();
    ::close(listener);
  };

  Stream stream{_pool.Next()};
  ASSERT_TRUE(stream.Connect("127.0.0.1", port)) << stream.Error();
  ASSERT_TRUE(stream.StartTls("127.0.0.1", port, {.ca_file = _ca}))
    << stream.Error();
  stream.LimitLastRecord(8192);
  const auto segments = [&] {
    constexpr size_t kDataSegsOut = 39;
    uint32_t info[64]{};
    socklen_t size = sizeof(info);
    EXPECT_EQ(::getsockopt(stream.Lowest().native_handle(), IPPROTO_TCP,
                           TCP_INFO, info, &size),
              0);
    return info[kDataSegsOut];
  };
  const std::string body(32 * 1024, 'x');
  for (const size_t size : sizes) {
    stream.Outgoing().emplace_back(body.data(), size / 9);
    stream.Outgoing().emplace_back(body.data(), size - size / 9);
    const auto before = segments();
    ASSERT_TRUE(stream.Write()) << stream.Error();
    EXPECT_EQ(segments() - before, 1) << size;
    char reply;
    ASSERT_TRUE(stream.ReadExactly({&reply, 1})) << stream.Error();
  }
}
#endif

TEST_F(StreamTlsTest, PartlySentWritesArriveInOrder) {
  uint16_t port = 0;
  const int listener = Listen(port);
  const int small = 16 * 1024;
  ::setsockopt(listener, SOL_SOCKET, SO_RCVBUF, &small, sizeof(small));
  const auto body = Pattern(4 << 20);
  std::string received;
  auto peer = Peer(listener, [&](SSL* ssl) {
    if (SSL_accept(ssl) != 1) {
      return;
    }
    received = Receive(ssl, body.size());
  });
  absl::Cleanup stop = [&] {
    ::shutdown(listener, SHUT_RDWR);
    peer.join();
    ::close(listener);
  };

  Stream stream{_pool.Next()};
  ASSERT_TRUE(stream.Connect("127.0.0.1", port)) << stream.Error();
  ASSERT_TRUE(stream.StartTls("127.0.0.1", port, {.ca_file = _ca}))
    << stream.Error();
  ::setsockopt(stream.Lowest().native_handle(), SOL_SOCKET, SO_SNDBUF, &small,
               sizeof(small));
  stream.LimitLastRecord(8192);
  for (size_t at = 0, size = 7000; at != body.size(); size += 97) {
    for (const size_t piece : {size / 9, size / 2, size / 3}) {
      const auto bytes = std::min(piece, body.size() - at);
      stream.Outgoing().emplace_back(body.data() + at, bytes);
      at += bytes;
    }
    ASSERT_TRUE(stream.Write()) << stream.Error();
  }
  std::move(stop).Invoke();
  EXPECT_TRUE(received == body);
}

TEST_F(StreamTlsTest, AnAlertWaitsForTheWriteInFlight) {
  if (!duckdb::FaultPoints::Arm("pause_write_completed")) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  uint16_t port = 0;
  const int listener = Listen(port);
  int reason = 0;
  auto peer = Peer(listener, [&](SSL* ssl) {
    if (SSL_accept(ssl) != 1) {
      return;
    }
    constexpr std::string_view kBroken{
      "\x17\x03\x03\x00\x14no valid record here", 25};
    ::send(SSL_get_fd(ssl), kBroken.data(), kBroken.size(), MSG_NOSIGNAL);
    Receive(ssl, 1);
    reason = ERR_GET_REASON(ERR_peek_last_error());
  });
  absl::Cleanup stop = [&] {
    ::shutdown(listener, SHUT_RDWR);
    peer.join();
    ::close(listener);
  };

  absl::Notification written;
  Stream stream{_pool.Next()};
  ASSERT_TRUE(stream.Connect("127.0.0.1", port)) << stream.Error();
  ASSERT_TRUE(stream.StartTls("127.0.0.1", port, {.ca_file = _ca}))
    << stream.Error();
  stream.ArmWrite(
    [&](const asio_ns::error_code&, size_t) { written.Notify(); });
  char byte;
  size_t read = 0;
  auto status = Stream::Status::Again;
  while (status == Stream::Status::Again) {
    status = stream.TryRead({&byte, 1}, read);
  }
  EXPECT_EQ(status, Stream::Status::Failed);
  EXPECT_NE(stream.PendingOutput(), 0);
  duckdb::FaultPoints::Clear();
  written.WaitForNotification();
  ASSERT_EQ(stream.TryWrite(), Stream::Status::Done);
  std::move(stop).Invoke();
  EXPECT_EQ(reason, SSL_R_SSLV3_ALERT_BAD_RECORD_MAC);
}

TEST_F(StreamTlsTest, EachConnectionResumesWithASessionOfItsOwn) {
  uint16_t port = 0;
  const int listener = Listen(port);
  auto* context = SSL_CTX_new(TLS_server_method());
  SSL_CTX_use_certificate(context, _leaf.cert);
  SSL_CTX_use_PrivateKey(context, _leaf.key);
  std::vector<std::pair<int, SSL*>> served;
  std::thread peer{[&] {
    const auto serve = [&](int fd) {
      auto* ssl = SSL_new(context);
      SSL_set_fd(ssl, fd);
      if (SSL_accept(ssl) == 1) {
        SSL_write(ssl, "ok", 2);
      }
      served.emplace_back(fd, ssl);
    };
    serve(::accept(listener, nullptr, nullptr));
    const int left = ::accept(listener, nullptr, nullptr);
    const int right = ::accept(listener, nullptr, nullptr);
    char hello;
    ::recv(left, &hello, 1, MSG_PEEK);
    ::recv(right, &hello, 1, MSG_PEEK);
    serve(left);
    serve(right);
    serve(::accept(listener, nullptr, nullptr));
  }};
  absl::Cleanup stop = [&] {
    ::shutdown(listener, SHUT_RDWR);
    peer.join();
    for (const auto [fd, ssl] : served) {
      SSL_free(ssl);
      ::close(fd);
    }
    SSL_CTX_free(context);
    ::close(listener);
  };
  const auto open = [&](Stream& stream) {
    return stream.Connect("127.0.0.1", port) &&
           stream.StartTls("127.0.0.1", port, {.ca_file = _ca});
  };
  const auto read_ok = [](Stream& stream) {
    char ok[2];
    return stream.ReadExactly(ok) && std::string_view{ok, 2} == "ok";
  };

  Stream first{_pool.Next()};
  ASSERT_TRUE(open(first)) << first.Error();
  EXPECT_FALSE(SSL_session_reused(first.Tls()));
  ASSERT_TRUE(read_ok(first)) << first.Error();

  Stream one{_pool.Next()};
  Stream other{_pool.Next()};
  bool other_open = false;
  std::thread opener{[&] { other_open = open(other); }};
  const bool one_open = open(one);
  opener.join();
  ASSERT_TRUE(one_open) << one.Error();
  ASSERT_TRUE(other_open) << other.Error();
  EXPECT_TRUE(SSL_session_reused(one.Tls()));
  EXPECT_TRUE(SSL_session_reused(other.Tls()));
  EXPECT_NE(SSL_get_session(one.Tls()), SSL_get_session(other.Tls()));
  ASSERT_TRUE(read_ok(one)) << one.Error();
  ASSERT_TRUE(read_ok(other)) << other.Error();
  first.Close();
  one.Close();
  other.Close();

  Stream last{_pool.Next()};
  ASSERT_TRUE(open(last)) << last.Error();
  EXPECT_TRUE(SSL_session_reused(last.Tls()));
}

}  // namespace
}  // namespace irs::network
