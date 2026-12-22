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

#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace irs::http::test {

struct Reply {
  std::string bytes;
  bool close = false;
  bool hang = false;
  size_t piece = 0;
  std::chrono::milliseconds gap{0};
  bool hold = false;
  size_t cipher_piece = 0;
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
                                    "IP:127.0.0.1,IP:::1,DNS:serenedb.test");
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

  explicit Server(Script script, const Certificate* tls = nullptr,
                  void (*configure)(SSL_CTX*) = nullptr)
    : _script{std::move(script)} {
    if (tls != nullptr) {
      _ssl = SSL_CTX_new(TLS_server_method());
      SSL_CTX_use_certificate(_ssl, tls->cert);
      SSL_CTX_use_PrivateKey(_ssl, tls->key);
      if (configure != nullptr) {
        configure(_ssl);
      }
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

  uint16_t Port() const { return _port; }
  int Accepted() const { return _accepted.load(); }
  int Requests() const { return _requests.load(); }
  int Resumed() const { return _resumed.load(); }

 private:
  void Accept() {
    while (!_stopping) {
      const int fd = ::accept(_listener, nullptr, nullptr);
      if (fd < 0) {
        return;
      }
      const int on = 1;
      ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
      ++_accepted;
      std::lock_guard lock{_mutex};
      _open.push_back(fd);
      _sessions.emplace_back([this, fd] { Serve(fd); });
    }
  }

  void Serve(int fd) {
    sigset_t pipe;
    sigemptyset(&pipe);
    sigaddset(&pipe, SIGPIPE);
    pthread_sigmask(SIG_BLOCK, &pipe, nullptr);
    SSL* ssl = nullptr;
    if (_ssl != nullptr) {
      ssl = SSL_new(_ssl);
      SSL_set_fd(ssl, fd);
      if (SSL_accept(ssl) != 1) {
        SSL_free(ssl);
        ::close(fd);
        return;
      }
      _resumed += SSL_session_reused(ssl);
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
        if (ssl != nullptr && reply.cipher_piece != 0) {
          auto* socket = SSL_get_rbio(ssl);
          auto* memory = BIO_new(BIO_s_mem());
          SSL_set0_wbio(ssl, memory);
          SSL_write(ssl, reply.bytes.data(),
                    static_cast<int>(reply.bytes.size()));
          char* data = nullptr;
          const auto size =
            static_cast<size_t>(BIO_get_mem_data(memory, &data));
          for (size_t at = 0; at < size; at += reply.cipher_piece) {
            if (at != 0) {
              std::this_thread::sleep_for(reply.gap);
            }
            const auto take = std::min(reply.cipher_piece, size - at);
            for (size_t sent = 0; sent < take;) {
              const auto got =
                ::send(fd, data + at + sent, take - sent, MSG_NOSIGNAL);
              if (got <= 0) {
                break;
              }
              sent += static_cast<size_t>(got);
            }
          }
          BIO_up_ref(socket);
          SSL_set0_wbio(ssl, socket);
        } else if (reply.piece == 0) {
          write(reply.bytes);
        }
        for (size_t at = 0; reply.cipher_piece == 0 && reply.piece != 0 &&
                            at < reply.bytes.size();
             at += reply.piece) {
          if (at != 0) {
            std::this_thread::sleep_for(reply.gap);
          }
          write(std::string_view{reply.bytes}.substr(at, reply.piece));
        }
        if (reply.hold) {
          while (read(chunk, sizeof(chunk)) > 0) {
          }
          goto done;
        }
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
  std::atomic<int> _resumed = 0;
  std::thread _acceptor;
  std::mutex _mutex;
  std::vector<int> _open;
  std::vector<std::thread> _sessions;
};

inline std::string Ok(std::string_view body) {
  return absl::StrCat("HTTP/1.1 200 OK\r\nContent-Length: ", body.size(),
                      "\r\n\r\n", body);
}

}  // namespace irs::http::test
