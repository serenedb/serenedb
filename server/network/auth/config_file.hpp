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

#include <absl/strings/str_cat.h>
#include <absl/synchronization/mutex.h>
#include <re2/re2.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::network::pg {

inline constinit std::atomic<uint64_t> gPublishedRules{0};

struct AuthToken {
  std::string value;
  std::string written;
  bool quoted = false;
  std::unique_ptr<re2::RE2> regex;
};

using AuthField = std::vector<AuthToken>;

struct AuthFileLine {
  std::vector<AuthField> fields;
  uint32_t file = 0;
  uint32_t line_number = 0;
};

struct AuthFile {
  std::vector<std::string> files;
  std::vector<AuthFileLine> lines;
};

AuthFile TokenizeAuthFile(std::string_view text, std::string_view file,
                          std::string& error);

std::string AuthLineError(const AuthFile& file, const AuthFileLine& line,
                          std::string_view message);

bool CompileAuthToken(AuthToken& token, std::string& error);

inline bool IsKeyword(const AuthToken& token, std::string_view keyword) {
  return !token.quoted && token.value == keyword;
}

inline bool IsMemberCheck(const AuthToken& token) {
  return !token.quoted && token.value.starts_with('+');
}

std::string ToUtf8(std::string text);

std::vector<std::string> ToUtf8(std::vector<std::string> texts);

std::string LocateAuthPath(std::string_view from, std::string_view name);

std::string WriteAuthConfig(std::string_view what, const std::string& path,
                            std::string_view text);

std::string ReadAuthConfig(std::string_view what, const std::string& path,
                           std::string& text);

template<typename T>
class AuthConfig {
 public:
  using Parser = T (*)(std::string_view text, std::string_view file,
                       std::string& error);

  AuthConfig(std::string_view what, Parser parse)
    : _what{what}, _parse{parse}, _live{std::make_shared<const T>(Default())} {}

  void SetPath(std::string path) {
    absl::MutexLock lock{&_mutex};
    _path = std::move(path);
  }

  std::shared_ptr<const T> Get() const {
    absl::ReaderMutexLock lock{&_live_mutex};
    return _live;
  }

  std::string Set(std::string_view text) {
    absl::MutexLock lock{&_mutex};
    std::string error;
    auto parsed = _parse(text, _path, error);
    if (error.empty()) {
      error = WriteAuthConfig(_what, _path, text);
    }
    if (error.empty()) {
      Publish(std::move(parsed));
    }
    return ToUtf8(std::move(error));
  }

  std::string Load(std::string& text) {
    absl::MutexLock lock{&_mutex};
    auto error = ReadAuthConfig(_what, _path, text);
    if (!error.empty()) {
      return ToUtf8(std::move(error));
    }
    auto parsed = _parse(text, _path, error);
    text = ToUtf8(std::move(text));
    if (!error.empty()) {
      return ToUtf8(absl::StrCat(_what, " config file '", _path, "': ", error));
    }
    Publish(std::move(parsed));
    return {};
  }

 private:
  T Default() const {
    std::string error;
    return _parse({}, {}, error);
  }

  void Publish(T value) {
    auto live = std::make_shared<const T>(std::move(value));
    {
      absl::MutexLock lock{&_live_mutex};
      _live.swap(live);
    }
    gPublishedRules.fetch_add(1, std::memory_order_release);
  }

  std::string_view _what;
  Parser _parse;
  mutable absl::Mutex _live_mutex;
  std::shared_ptr<const T> _live ABSL_GUARDED_BY(_live_mutex);
  absl::Mutex _mutex;
  std::string _path ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::network::pg
