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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/synchronization/notification.h>
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/network/stream.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "network/http_server.hpp"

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

  bool Revoke(X509* leaf, FILE* out, long age = 0) const {
    std::unique_ptr<X509_CRL, decltype(&X509_CRL_free)> crl{X509_CRL_new(),
                                                            &X509_CRL_free};
    X509_CRL_set_version(crl.get(), 1);
    X509_CRL_set_issuer_name(crl.get(), X509_get_subject_name(cert));
    TimePtr now{X509_gmtime_adj(nullptr, -age), &ASN1_TIME_free};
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
    Serve(nullptr);
    _pool.Start();
  }

  void TearDown() override {
    _pool.Stop();
    _server.reset();
    std::filesystem::remove_all(_dir);
  }

  template<typename Writer>
  std::string Write(const std::filesystem::path& path, Writer writer) {
    FILE* out = std::fopen(path.c_str(), "w");
    EXPECT_NE(out, nullptr);
    EXPECT_TRUE(writer(out));
    std::fclose(out);
    return path.string();
  }

  std::string RevocationList(int number) const {
    const auto hash = X509_NAME_hash_ex(X509_get_subject_name(_authority.cert),
                                        nullptr, nullptr, nullptr);
    return _dir / "crls" /
           absl::StrCat(absl::Hex(hash, absl::kZeroPad8), ".r", number);
  }

  void Serve(void (*configure)(SSL_CTX*)) {
    _server.emplace([](const std::string&,
                       const std::string&) { return http::test::Reply{}; },
                    &_leaf, configure);
  }

  bool Handshake(const TlsOptions& options,
                 std::string_view host = "127.0.0.1") {
    Stream stream{_pool.Next()};
    const bool done = stream.Connect("127.0.0.1", _server->Port()) &&
                      stream.StartTls(host, _server->Port(), options);
    _resumed = done && SSL_session_reused(stream.Tls()) == 1;
    _certificate_requested = done && stream.CertificateRequested();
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
  bool _resumed = false;
  bool _certificate_requested = false;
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

  const auto crl_dir = (_dir / "crls").string();
  const http::test::Certificate other;
  ASN1_INTEGER_set(X509_get_serialNumber(other.cert), 3);
  const auto first = Write(RevocationList(0), [&](FILE* out) {
    return _authority.Revoke(other.cert, out, 60);
  });
  options.crl_file = {};
  options.crl_dir = crl_dir;
  options.max_version = TLS1_2_VERSION;
  ASSERT_TRUE(Handshake(options)) << _error;
  ASSERT_TRUE(Handshake(options)) << _error;
  EXPECT_TRUE(_resumed);
  for (const auto* const name : {"ca.pem", "0123abcd.0", "0123abcd.r",
                                 "0123abcd.rx", "0123abcg.r0", "123abcd.r0"}) {
    Write(_dir / "crls" / name,
          [&](FILE* out) { return PEM_write_X509(out, _authority.cert) > 0; });
    ASSERT_TRUE(Handshake(options)) << _error;
    EXPECT_TRUE(_resumed) << name;
  }
  const auto second = Write(RevocationList(1), [&](FILE* out) {
    return _authority.Revoke(_leaf.cert, out);
  });
  EXPECT_FALSE(Handshake(options));
  EXPECT_EQ(_error, "SSL certificate problem: certificate revoked");

  std::filesystem::remove(second);
  ASSERT_TRUE(Handshake(options)) << _error;
  const auto written = std::filesystem::last_write_time(first);
  Write(first, [&](FILE* out) { return _authority.Revoke(_leaf.cert, out); });
  std::filesystem::last_write_time(first, written + std::chrono::seconds{1});
  EXPECT_FALSE(Handshake(options));
  EXPECT_EQ(_error, "SSL certificate problem: certificate revoked");
}

TEST_F(StreamTlsTest, AChangedRevocationListLeavesNoContextBehind) {
  static std::atomic<int> contexts{0};
  static const int index = SSL_CTX_get_ex_new_index(
    0, nullptr,
    [](void*, void*, CRYPTO_EX_DATA* data, int index, long, void*) {
      CRYPTO_set_ex_data(data, index, &contexts);
      ++contexts;
    },
    nullptr,
    [](void*, void* counted, CRYPTO_EX_DATA*, int, long, void*) {
      contexts -= counted != nullptr;
    });
  ASSERT_GE(index, 0);
  const auto crl_dir = (_dir / "crls").string();
  const TlsOptions options{.ca_file = _ca, .crl_dir = crl_dir};
  const http::test::Certificate other;
  ASN1_INTEGER_set(X509_get_serialNumber(other.cert), 3);
  const auto written = std::filesystem::last_write_time(_ca);
  int known = 0;
  for (int change = 0; change != 4; ++change) {
    const auto list = Write(RevocationList(0), [&](FILE* out) {
      return _authority.Revoke(other.cert, out, change);
    });
    std::filesystem::last_write_time(list,
                                     written + std::chrono::seconds{change});
    ASSERT_TRUE(Handshake(options)) << _error;
    if (change == 0) {
      known = contexts;
    }
    EXPECT_EQ(contexts, known);
  }
}

TEST_F(StreamTlsTest, AMissingRevocationDirectoryFailsOnlyItsOwnConnections) {
  const auto missing = (_dir / "missing").string();
  const TlsOptions without{.ca_file = _ca};
  const TlsOptions with{.ca_file = _ca, .crl_dir = missing};
  for (int round = 0; round != 2; ++round) {
    EXPECT_FALSE(Handshake(with));
    EXPECT_EQ(_error, "SSL certificate problem: unable to get certificate CRL");
    EXPECT_TRUE(Handshake(without)) << _error;
  }
}

TEST_F(StreamTlsTest, AnAddressWithAZoneIsCheckedWithoutTheZone) {
  TlsOptions options{.ca_file = _ca};
  EXPECT_TRUE(Handshake(options, "::1%lo")) << _error;
  for (const std::string_view host : {"::2", "::2%1", "fe80::1%lo"}) {
    EXPECT_FALSE(Handshake(options, host)) << host;
    EXPECT_EQ(_error, "SSL certificate problem: IP address mismatch") << host;
  }
}

TEST_F(StreamTlsTest, AWriteHoldsOneChunkOfCiphertextWhileThePeerStalls) {
  uint16_t port = 0;
  const int listener = Listen(port);
  absl::Cleanup close_listener = [&] { ::close(listener); };

  std::string body(32 << 20, '\0');
  for (size_t i = 0; i < body.size(); ++i) {
    body[i] = static_cast<char>('a' + i % 23);
  }
  absl::Notification read;
  std::string received;
  std::thread peer{[&] {
    const int fd = ::accept(listener, nullptr, nullptr);
    auto* context = SSL_CTX_new(TLS_server_method());
    SSL_CTX_use_certificate(context, _leaf.cert);
    SSL_CTX_use_PrivateKey(context, _leaf.key);
    auto* ssl = SSL_new(context);
    SSL_set_fd(ssl, fd);
    if (SSL_accept(ssl) == 1) {
      read.WaitForNotification();
      char chunk[64 * 1024];
      while (received.size() < body.size()) {
        const int got = SSL_read(ssl, chunk, sizeof(chunk));
        if (got <= 0) {
          break;
        }
        received.append(chunk, static_cast<size_t>(got));
      }
    }
    SSL_free(ssl);
    SSL_CTX_free(context);
    ::close(fd);
  }};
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

TEST_F(StreamTlsTest, AStoredSessionIsForTheHostsItsCertificateNames) {
  for (const std::string_view host : {"127.0.0.1", "serenedb.test"}) {
    const TlsOptions options{.ca_file = _ca, .max_version = TLS1_2_VERSION};
    ASSERT_TRUE(Handshake(options, host)) << _error;
    EXPECT_FALSE(_resumed);
    ASSERT_TRUE(Handshake(options, host)) << _error;
    EXPECT_TRUE(_resumed);
  }

  TlsOptions options{
    .verify_host = false, .ca_file = _ca, .max_version = TLS1_2_VERSION};
  ASSERT_TRUE(Handshake(options, "other.test")) << _error;
  ASSERT_TRUE(Handshake(options, "other.test")) << _error;
  EXPECT_TRUE(_resumed);
  options.verify_host = true;
  EXPECT_FALSE(Handshake(options, "other.test"));
  EXPECT_EQ(_error, "SSL certificate problem: hostname mismatch");
  options.verify_host = false;
  ASSERT_TRUE(Handshake(options, "other.test")) << _error;
  EXPECT_TRUE(_resumed);
}

TEST_F(StreamTlsTest, AResumedConnectionKnowsWhetherACertificateWasRequested) {
  const TlsOptions options{.ca_file = _ca, .max_version = TLS1_2_VERSION};
  for (const bool requests : {false, true}) {
    Serve(requests ? [](SSL_CTX* context) {
      SSL_CTX_set_verify(context, SSL_VERIFY_PEER, nullptr);
      SSL_CTX_set_session_id_context(
        context, reinterpret_cast<const unsigned char*>("test"), 4);
    } : nullptr);
    for (const bool resumed : {false, true, true}) {
      ASSERT_TRUE(Handshake(options)) << _error;
      EXPECT_EQ(_resumed, resumed);
      EXPECT_EQ(_certificate_requested, requests);
    }
  }
}

TEST_F(StreamTlsTest, AServerThatRefusesAStoredSessionIsNotAskedAgain) {
  Serve([](SSL_CTX* context) {
    SSL_CTX_set_verify(context, SSL_VERIFY_PEER, nullptr);
  });
  const TlsOptions options{.ca_file = _ca, .max_version = TLS1_2_VERSION};
  ASSERT_TRUE(Handshake(options)) << _error;
  EXPECT_FALSE(Handshake(options));
  for (int connection = 0; connection != 4; ++connection) {
    ASSERT_TRUE(Handshake(options)) << _error;
    EXPECT_FALSE(_resumed);
  }
}

}  // namespace
}  // namespace irs::network
