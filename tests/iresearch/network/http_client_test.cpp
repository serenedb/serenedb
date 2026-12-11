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

#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <iresearch/http/client.hpp>
#include <iresearch/http/settings.hpp>
#include <iresearch/main/client_context_file_opener.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace irs::http {
namespace {

struct Reply {
  std::string bytes;
  bool close = false;
  bool hang = false;
};

struct Certificate {
  EVP_PKEY* key = nullptr;
  X509* cert = nullptr;
  std::string path;

  Certificate() {
    key = EVP_EC_gen("P-256");
    cert = X509_new();
    ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
    X509_gmtime_adj(X509_getm_notBefore(cert), -60);
    X509_gmtime_adj(X509_getm_notAfter(cert), 3600);
    X509_set_pubkey(cert, key);
    auto* name = X509_get_subject_name(cert);
    X509_NAME_add_entry_by_txt(
      name, "CN", MBSTRING_ASC,
      reinterpret_cast<const unsigned char*>("127.0.0.1"), -1, -1, 0);
    X509_set_issuer_name(cert, name);
    X509V3_CTX context;
    X509V3_set_ctx_nodb(&context);
    X509V3_set_ctx(&context, cert, cert, nullptr, nullptr, 0);
    auto* san = X509V3_EXT_conf_nid(nullptr, &context, NID_subject_alt_name,
                                    "IP:127.0.0.1");
    X509_add_ext(cert, san, -1);
    X509_EXTENSION_free(san);
    auto* constraints = X509V3_EXT_conf_nid(
      nullptr, &context, NID_basic_constraints, "critical,CA:TRUE");
    X509_add_ext(cert, constraints, -1);
    X509_EXTENSION_free(constraints);
    X509_sign(cert, key, EVP_sha256());
    path = (std::filesystem::temp_directory_path() /
            absl::StrCat("http_client_test_", ::getpid(), ".pem"))
             .string();
    auto* file = std::fopen(path.c_str(), "w");
    PEM_write_X509(file, cert);
    std::fclose(file);
  }

  ~Certificate() {
    std::filesystem::remove(path);
    X509_free(cert);
    EVP_PKEY_free(key);
  }
};

class Server {
 public:
  using Script =
    std::function<Reply(const std::string& head, const std::string& body)>;

  explicit Server(Script script, const Certificate* tls = nullptr)
    : _script{std::move(script)} {
    if (tls != nullptr) {
      _ssl = SSL_CTX_new(TLS_server_method());
      SSL_CTX_use_certificate(_ssl, tls->cert);
      SSL_CTX_use_PrivateKey(_ssl, tls->key);
    }
    _listener = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ::bind(_listener, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    socklen_t size = sizeof(address);
    ::getsockname(_listener, reinterpret_cast<sockaddr*>(&address), &size);
    _port = ntohs(address.sin_port);
    ::listen(_listener, 64);
    _acceptor = std::thread{[this] { Accept(); }};
  }

  ~Server() {
    _stopping = true;
    ::shutdown(_listener, SHUT_RDWR);
    ::close(_listener);
    _acceptor.join();
    {
      std::lock_guard lock{_mutex};
      for (int fd : _open) {
        ::shutdown(fd, SHUT_RDWR);
      }
    }
    for (auto& thread : _sessions) {
      thread.join();
    }
    if (_ssl != nullptr) {
      SSL_CTX_free(_ssl);
    }
  }

  std::string Url(std::string_view path) const {
    return absl::StrCat(_ssl != nullptr ? "https" : "http",
                        "://127.0.0.1:", _port, path);
  }

  int Accepted() const { return _accepted.load(); }
  int Requests() const { return _requests.load(); }

 private:
  void Accept() {
    while (!_stopping) {
      const int fd = ::accept(_listener, nullptr, nullptr);
      if (fd < 0) {
        return;
      }
      ++_accepted;
      std::lock_guard lock{_mutex};
      _open.push_back(fd);
      _sessions.emplace_back([this, fd] { Serve(fd); });
    }
  }

  void Serve(int fd) {
    SSL* ssl = nullptr;
    if (_ssl != nullptr) {
      ssl = SSL_new(_ssl);
      SSL_set_fd(ssl, fd);
      if (SSL_accept(ssl) != 1) {
        SSL_free(ssl);
        ::close(fd);
        return;
      }
    }
    auto read = [&](char* data, size_t size) -> ptrdiff_t {
      return ssl != nullptr ? SSL_read(ssl, data, static_cast<int>(size))
                            : ::recv(fd, data, size, 0);
    };
    auto write = [&](std::string_view bytes) {
      while (!bytes.empty()) {
        const auto sent =
          ssl != nullptr
            ? SSL_write(ssl, bytes.data(), static_cast<int>(bytes.size()))
            : ::send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
        if (sent <= 0) {
          return;
        }
        bytes.remove_prefix(static_cast<size_t>(sent));
      }
    };
    std::string buffer;
    char chunk[16384];
    while (true) {
      size_t end;
      while ((end = buffer.find("\r\n\r\n")) == std::string::npos) {
        const auto got = read(chunk, sizeof(chunk));
        if (got <= 0) {
          goto done;
        }
        buffer.append(chunk, static_cast<size_t>(got));
      }
      {
        auto head = buffer.substr(0, end + 4);
        buffer.erase(0, end + 4);
        size_t length = 0;
        if (auto at = head.find("Content-Length: "); at != std::string::npos) {
          EXPECT_TRUE(absl::SimpleAtoi(
            head.substr(at + 16, head.find("\r\n", at) - at - 16), &length));
        }
        while (buffer.size() < length) {
          const auto got = read(chunk, sizeof(chunk));
          if (got <= 0) {
            goto done;
          }
          buffer.append(chunk, static_cast<size_t>(got));
        }
        auto body = buffer.substr(0, length);
        buffer.erase(0, length);
        ++_requests;
        auto reply = _script(head, body);
        if (reply.hang) {
          while (read(chunk, sizeof(chunk)) > 0) {
          }
          goto done;
        }
        write(reply.bytes);
        if (reply.close) {
          goto done;
        }
      }
    }
  done:
    if (ssl != nullptr) {
      SSL_free(ssl);
    }
    ::shutdown(fd, SHUT_RDWR);
    ::close(fd);
  }

  Script _script;
  SSL_CTX* _ssl = nullptr;
  int _listener = -1;
  uint16_t _port = 0;
  std::atomic<bool> _stopping = false;
  std::atomic<int> _accepted = 0;
  std::atomic<int> _requests = 0;
  std::thread _acceptor;
  std::mutex _mutex;
  std::vector<int> _open;
  std::vector<std::thread> _sessions;
};

std::string Ok(std::string_view body) {
  return absl::StrCat("HTTP/1.1 200 OK\r\nContent-Length: ", body.size(),
                      "\r\n\r\n", body);
}

Options Fast() {
  Options options;
  options.retry_wait = std::chrono::milliseconds{1};
  options.timeout = std::chrono::milliseconds{5000};
  return options;
}

TEST(HttpClientTest, KeepsTheConnectionAlive) {
  Server server{
    [](const std::string&, const std::string&) { return Reply{Ok("hello")}; }};
  const auto url = server.Url("/a");
  for (int i = 0; i < 3; ++i) {
    auto response = Fetch({.url = url}, Fast());
    ASSERT_EQ(response.status, 200) << response.error;
    EXPECT_EQ(response.body, "hello");
    EXPECT_EQ(response.Find("content-length"), "5");
  }
  EXPECT_EQ(server.Accepted(), 1);
  EXPECT_EQ(server.Requests(), 3);
}

TEST(HttpClientTest, DecodesChunkedAndCloseDelimitedBodies) {
  Server chunked{[](const std::string&, const std::string&) {
    return Reply{
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
      "5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"};
  }};
  auto response = Fetch({.url = chunked.Url("/")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "hello world");

  Server closing{[](const std::string&, const std::string&) {
    return Reply{"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nuntil close",
                 true};
  }};
  response = Fetch({.url = closing.Url("/")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "until close");
}

TEST(HttpClientTest, HeadHasNoBodyAndPostSendsOne) {
  Server server{[](const std::string& head, const std::string& body) {
    if (head.starts_with("HEAD ")) {
      return Reply{"HTTP/1.1 200 OK\r\nContent-Length: 1234\r\n\r\n"};
    }
    return Reply{Ok(absl::StrCat(head.substr(0, head.find(' ')), ":", body))};
  }};
  auto response =
    Fetch({.method = Method::Head, .url = server.Url("/")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.Find("Content-Length"), "1234");
  EXPECT_TRUE(response.body.empty());

  const std::string first = "abc";
  const std::string second = "defg";
  const std::span<const char> pieces[] = {{first.data(), first.size()},
                                          {second.data(), second.size()}};
  response = Fetch(
    {.method = Method::Post, .url = server.Url("/"), .body = pieces}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "POST:abcdefg");
  EXPECT_EQ(server.Accepted(), 1);
}

TEST(HttpClientTest, FollowsRedirectsAndRetriesThrottling) {
  std::atomic<int> calls = 0;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("GET /old ")) {
      return Reply{
        "HTTP/1.1 302 Found\r\nLocation: /new\r\nContent-Length: 0\r\n\r\n"};
    }
    if (calls++ < 2) {
      return Reply{"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n"};
    }
    return Reply{Ok("moved")};
  }};
  auto response = Fetch({.url = server.Url("/old")}, Fast());
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_EQ(response.body, "moved");
  EXPECT_EQ(calls.load(), 3);
}

TEST(HttpClientTest, ReportsTheLastStatusWhenRetriesRunOut) {
  Server server{[](const std::string&, const std::string&) {
    return Reply{"HTTP/1.1 500 Broken\r\nContent-Length: 4\r\n\r\noops"};
  }};
  auto options = Fast();
  options.retries = 2;
  auto response = Fetch({.url = server.Url("/")}, options);
  EXPECT_EQ(response.status, 500);
  EXPECT_EQ(response.body, "oops");
  EXPECT_EQ(server.Requests(), 3);
}

TEST(HttpClientTest, TimesOutAndFailsToConnect) {
  Server server{
    [](const std::string&, const std::string&) { return Reply{.hang = true}; }};
  auto options = Fast();
  options.retries = 0;
  options.timeout = std::chrono::milliseconds{200};
  const auto start = Clock::now();
  auto response = Fetch({.url = server.Url("/")}, options);
  EXPECT_EQ(response.status, 0);
  EXPECT_EQ(response.error, "Timeout was reached");
  EXPECT_LT(Clock::now() - start, std::chrono::seconds{5});

  const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  ::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address));
  socklen_t size = sizeof(address);
  ::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &size);
  ::close(listener);
  Result result;
  struct Sink {
    bool OnHead(const Head&) { return true; }
    std::span<char> Body(uint64_t) { return buffer; }
    void Commit(size_t) {}
    char buffer[16];
  } sink;
  const auto url =
    absl::StrCat("http://127.0.0.1:", ntohs(address.sin_port), "/");
  result = Send({.url = url}, options, sink);
  EXPECT_EQ(result.status, 0);
  EXPECT_TRUE(result.unsent);
  EXPECT_TRUE(absl::StartsWith(result.error, "Failed to connect"))
    << result.error;
}

TEST(HttpClientTest, ReadsBodiesAsTheyArrive) {
  Server server{[](const std::string& head, const std::string&) {
    if (head.starts_with("POST /chunked ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        "5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"};
    }
    if (head.starts_with("POST /empty ")) {
      return Reply{"HTTP/1.1 204 No Content\r\n\r\n"};
    }
    if (head.starts_with("POST /cut ")) {
      return Reply{"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort", true};
    }
    if (head.starts_with("POST /late ")) {
      std::this_thread::sleep_for(std::chrono::milliseconds{300});
    }
    return Reply{Ok("hello world")};
  }};
  const auto read = [&](std::string_view path, const Options& options) {
    const auto url = server.Url(path);
    const Request request{.method = Method::Post, .url = url};
    BodyReader reader{request, options};
    std::string body;
    if (!reader.Open()) {
      return std::pair{body, reader.Finish()};
    }
    EXPECT_NE(reader.GetHead().status, 0);
    char piece[3];
    for (ptrdiff_t got; (got = reader.Read(piece)) > 0;) {
      body.append(piece, static_cast<size_t>(got));
    }
    EXPECT_LE(reader.Read(piece), 0);
    return std::pair{body, reader.Finish()};
  };
  for (const auto* path : {"/length", "/chunked", "/empty"}) {
    const auto [body, result] = read(path, Fast());
    EXPECT_EQ(body, std::string_view{path} == "/empty" ? "" : "hello world");
    EXPECT_TRUE(result.error.empty()) << result.error;
  }
  EXPECT_EQ(server.Accepted(), 1);

  const auto [cut, failed] = read("/cut", Fast());
  EXPECT_EQ(cut, "short");
  EXPECT_EQ(failed.error, "Connection closed before the end of the body");

  auto options = Fast();
  options.retries = 0;
  options.timeout = std::chrono::milliseconds{100};
  EXPECT_EQ(read("/late", options).second.error, "Timeout was reached");
  options.timeout = std::chrono::milliseconds{0};
  options.connect_timeout = std::chrono::milliseconds{0};
  EXPECT_EQ(read("/late", options).first, "hello world");
}

TEST(HttpClientTest, ReconnectsWhenThePooledConnectionDied) {
  Server server{[](const std::string&, const std::string&) {
    return Reply{Ok("once"), true};
  }};
  for (int i = 0; i < 3; ++i) {
    auto response = Fetch({.url = server.Url("/")}, Fast());
    ASSERT_EQ(response.status, 200) << response.error;
    EXPECT_EQ(response.body, "once");
  }
  EXPECT_EQ(server.Requests(), 3);
}

TEST(HttpClientTest, VerifiesCertificatesAndStreamsLargeBodies) {
  Certificate certificate;
  std::string large(8 << 20, '\0');
  for (size_t i = 0; i < large.size(); ++i) {
    large[i] = static_cast<char>('a' + i % 26);
  }
  Server server{
    [&](const std::string&, const std::string&) { return Reply{Ok(large)}; },
    &certificate};
  auto options = Fast();
  options.retries = 0;
  auto response = Fetch({.url = server.Url("/")}, options);
  EXPECT_EQ(response.status, 0);
  EXPECT_TRUE(absl::StartsWith(response.error, "SSL certificate problem"))
    << response.error;

  options.ca_file = certificate.path;
  response = Fetch({.url = server.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(response.body == large);

  options.ca_file.clear();
  options.verify = false;
  response = Fetch({.url = server.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(response.body == large);

  Server plain{
    [&](const std::string&, const std::string&) { return Reply{Ok(large)}; }};
  response = Fetch({.url = plain.Url("/")}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(response.body == large);
}

TEST(HttpClientTest, ReadsOptionsFromSettings) {
  static constexpr std::string_view kSettings[] = {
    "http_timeout = 7",
    "http_connect_timeout_ms = 900",
    "http_retries = 5",
    "http_retry_wait_ms = 11",
    "http_retry_backoff = 2",
    "http_keep_alive = false",
    "enable_curl_server_cert_verification = false",
    "ca_cert_file = '/nowhere.pem'",
    "http_proxy = 'http://proxy.local:3128'",
    "http_proxy_username = 'user'",
    "http_proxy_password = 'secret'",
    "extra_http_headers = MAP {'X-One': '1'}"};
  auto connection = Runtime::Get().CreateConnection();
  for (auto setting : kSettings) {
    auto result = connection->Query(absl::StrCat("SET ", setting));
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }
  duckdb::ClientContextFileOpener opener{*connection->context};
  auto options = ReadOptions(&opener);
  for (auto setting : kSettings) {
    auto result = connection->Query(
      absl::StrCat("RESET ", setting.substr(0, setting.find(' '))));
    ASSERT_FALSE(result->HasError()) << result->GetError();
  }
  EXPECT_EQ(options.timeout, std::chrono::seconds{7});
  EXPECT_EQ(options.connect_timeout, std::chrono::milliseconds{900});
  EXPECT_EQ(options.retries, 5);
  EXPECT_EQ(options.retry_wait, std::chrono::milliseconds{11});
  EXPECT_EQ(options.retry_backoff, 2);
  EXPECT_FALSE(options.keep_alive);
  EXPECT_FALSE(options.verify);
  EXPECT_EQ(options.ca_file, "/nowhere.pem");
  EXPECT_EQ(options.proxy_host, "proxy.local");
  EXPECT_EQ(options.proxy_port, 3128);
  EXPECT_EQ(options.proxy_username, "user");
  EXPECT_EQ(options.proxy_password, "secret");
  ASSERT_EQ(options.extra_headers.size(), 1);
  EXPECT_EQ(options.extra_headers[0].first, "X-One");
  EXPECT_FALSE(options.user_agent.empty());
  EXPECT_NE(options.logger, nullptr);

  Server server{[](const std::string& head, const std::string&) {
    return Reply{Ok(head)};
  }};
  options = Fast();
  options.extra_headers = {{"X-One", "1"}, {"X-Two", ""}};
  const Header own[] = {{"X-Two", "mine"}};
  auto response = Fetch({.url = server.Url("/"), .headers = own}, options);
  ASSERT_EQ(response.status, 200) << response.error;
  EXPECT_TRUE(absl::StrContains(response.body, "\r\nX-One: 1\r\n"));
  EXPECT_TRUE(absl::StrContains(response.body, "\r\nX-Two: mine\r\n"));
  EXPECT_FALSE(absl::StrContains(response.body, "X-Two:\r\n"));
}

}  // namespace
}  // namespace irs::http
