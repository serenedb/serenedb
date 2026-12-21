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

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

long stamp(clockid_t clock = CLOCK_MONOTONIC) {
  timespec ts;
  clock_gettime(clock, &ts);
  return ts.tv_sec * 1000000000L + ts.tv_nsec;
}
void check(bool good, const char* op) {
  if (!good) {
    fprintf(stderr, "wire: %s\n", op);
    std::abort();
  }
}
void readChunks(int fd, auto& data, size_t pos, size_t& received) {
  size_t end = received;
  auto refill = [&] {
    if (pos == end) {
      auto bytes = recv(fd, data.data(), data.size(), 0);
      check(bytes > 0, "truncated chunk");
      pos = 0;
      end = bytes;
      received += end;
    }
  };
  auto take = [&] {
    refill();
    return data[pos++];
  };
  for (;;) {
    std::array<char, 16> digits;
    size_t n = 0;
    for (char c = take(); c != '\r'; c = take()) {
      check(n < digits.size(), "chunk size overflow");
      digits[n++] = c;
    }
    check(take() == '\n', "chunk header");
    size_t size;
    auto parsed = std::from_chars(digits.data(), digits.data() + n, size, 16);
    check(parsed.ec == std::errc{} && parsed.ptr == digits.data() + n,
          "chunk size");
    for (size_t left = size; left > 0;) {
      refill();
      const auto step = std::min(left, end - pos);
      left -= step;
      pos += step;
    }
    check(take() == '\r' && take() == '\n', "chunk terminator");
    if (!size) {
      check(pos == end, "unexpected trailing bytes");
      return;
    }
  }
}
int connectTo(int port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  check(fd != -1, "socket");
  int yes = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));
  sockaddr_in target{};
  target.sin_family = AF_INET;
  target.sin_port = htons(port);
  target.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  check(!connect(fd, reinterpret_cast<sockaddr*>(&target), sizeof(target)),
        "connect");
  return fd;
}
struct Record {
  int tid;
  long begin, up, header, first, end, cpu, took, bytes;
};
int main(int argc, char** argv) {
  check(argc == 8, "args");
  const int port = atoi(argv[1]);
  const std::string source = argv[2], url = argv[3];
  const int count = atoi(argv[4]), clients = atoi(argv[5]);
  const bool reuse = atoi(argv[6]);
  const bool sync = atoi(argv[7]);
  std::vector<std::string> requests(count);
  std::vector<Record> logs(count);
  for (int n = 0; n < count; ++n) {
    std::ifstream input(source + "-" + std::to_string(n),
                        std::ios::binary | std::ios::ate);
    check(bool(input), "input");
    const auto len = size_t(input.tellg());
    auto& buffer = requests[n];
    check(std::getenv("ES_LOCAL_BASIC") != nullptr, "ES_LOCAL_BASIC");
    buffer = "POST " + url +
             " HTTP/1.1\r\nHost: 127.0.0.1:" + std::to_string(port) +
             "\r\nAuthorization: Basic " + std::getenv("ES_LOCAL_BASIC") +
             "\r\nContent-Type: application/x-ndjson\r\nContent-Length: " +
             std::to_string(len) + "\r\n\r\n";
    size_t off = buffer.size();
    buffer.resize(off + len);
    check(bool(input.seekg(0).read(buffer.data() + off, len)), "read");
  }
  std::barrier gate(clients);
  std::atomic<int> next{0};
  std::vector<std::thread> senders;
  for (int i = 0; i < clients; ++i) {
    senders.emplace_back([&, i] {
      int fd = -1;
      std::array<char, 131072> data{};
      gate.arrive_and_wait();
      for (int k = 0;; ++k) {
        int n = sync ? clients * k + i : next.fetch_add(1);
        if (n >= count) {
          break;
        }
        if (sync) {
          gate.arrive_and_wait();
        }
        auto& row = logs[n];
        row.tid = i;
        long cpu = stamp(CLOCK_THREAD_CPUTIME_ID);
        row.begin = stamp();
        if (fd < 0) {
          fd = connectTo(port);
        }
        auto req = std::string_view(requests[n]);
        while (!req.empty()) {
          auto sent = send(fd, req.data(), req.size(), MSG_NOSIGNAL);
          check(sent > 0, "send");
          req.remove_prefix(sent);
        }
        row.up = stamp();
        size_t received = 0, expected = 0;
        do {
          auto bytes =
            recv(fd, data.data() + received, data.size() - received, 0);
          check(bytes > 0, "recv");
          if (received == 0) {
            row.header = stamp();
          }
          received += bytes;
          std::string_view view(data.data(), received);
          const auto end = view.find("\r\n\r\n");
          if (end == view.npos || received < end + 4 + 48) {
            continue;
          }
          if (!view.starts_with("HTTP/1.1 200") ||
              view.find("\"errors\":false") == view.npos) {
            fprintf(stderr, "unexpected %.350s\n", data.data());
            std::abort();
          }
          auto len = view.find("Content-Length:");
          if (len == view.npos) {
            len = view.find("content-length:");
          }
          auto took = view.find("\"took\":");
          check(took < received, "missing took");
          row.took = atol(data.data() + took + 7);
          if (len < end) {
            expected = end + 4 + atol(data.data() + len + 15);
          } else {
            check(view.substr(0, end).find("Transfer-Encoding: chunked") !=
                    view.npos,
                  "response framing");
            row.first = stamp();
            readChunks(fd, data, end + 4, received);
            expected = received;
          }
        } while (expected == 0);
        if (!row.first) {
          row.first = stamp();
        }
        while (received < expected) {
          auto bytes = recv(fd, data.data(), data.size(), 0);
          check(bytes > 0, "body");
          received += bytes;
        }
        row.end = stamp();
        row.cpu = stamp(CLOCK_THREAD_CPUTIME_ID) - cpu;
        row.bytes = received;
        check(received == expected, "content length");
        if (!reuse) {
          close(fd);
          fd = -1;
        }
      }
      if (fd >= 0) {
        close(fd);
      }
    });
  }
  for (auto& sender : senders) {
    sender.join();
  }
  puts("n,client,begin,up,header,first,end,cpu,took,bytes");
  for (int i = 0; i < count; ++i) {
    auto r = logs[i];
    printf("%d,%d,%ld,%ld,%ld,%ld,%ld,%ld,%ld,%ld\n", i, r.tid, r.begin, r.up,
           r.header, r.first, r.end, r.cpu, r.took, r.bytes);
  }
}
