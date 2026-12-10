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

#include <dlfcn.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "paimon_ftindex.h"

namespace {

using Clock = std::chrono::steady_clock;

double Seconds(Clock::time_point from) {
  return std::chrono::duration<double>(Clock::now() - from).count();
}

int WriteString(void* ctx, const uint8_t* buf, size_t len) {
  static_cast<std::string*>(ctx)->append(reinterpret_cast<const char*>(buf),
                                         len);
  return 0;
}

int Flush(void*) { return 0; }

int ReadString(void* ctx, uint64_t pos, uint8_t* buf, size_t len) {
  const auto& data = *static_cast<std::string*>(ctx);
  if (pos > data.size() || len > data.size() - pos) {
    return -1;
  }
  std::memcpy(buf, data.data() + pos, len);
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    std::fprintf(stderr, "usage: bench <library> <documents> [key value]...\n");
    return 1;
  }
  void* library = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
  if (!library) {
    std::fprintf(stderr, "%s\n", dlerror());
    return 1;
  }
#define LOAD(name)                                                   \
  auto* name = reinterpret_cast<decltype(&::paimon_ftindex_##name)>( \
    dlsym(library, "paimon_ftindex_" #name))
  LOAD(last_error);
  LOAD(writer_open);
  LOAD(writer_add_document);
  LOAD(writer_write_index);
  LOAD(writer_free);
  LOAD(reader_open);
  LOAD(reader_search);
  LOAD(reader_free);
#undef LOAD
  const auto fail = [&](const char* what) {
    std::fprintf(stderr, "%s: %s\n", what, last_error());
    return 1;
  };

  constexpr int kWords = 40;
  constexpr int kVocabulary = 100000;
  const int documents = std::atoi(argv[2]);
  std::vector<double> weights(kVocabulary);
  for (int i = 0; i < kVocabulary; ++i) {
    weights[i] = 1.0 / (i + 1);
  }
  std::discrete_distribution<int> word{weights.begin(), weights.end()};
  std::mt19937 random{42};
  std::vector<std::string> texts(documents);
  size_t bytes = 0;
  for (auto& text : texts) {
    for (int i = 0; i < kWords; ++i) {
      text += "w" + std::to_string(word(random)) + " ";
    }
    bytes += text.size();
  }

  std::vector<const char*> keys;
  std::vector<const char*> values;
  for (int i = 3; i + 1 < argc; i += 2) {
    keys.push_back(argv[i]);
    values.push_back(argv[i + 1]);
  }

  std::string file;
  auto start = Clock::now();
  auto* writer = writer_open(keys.data(), values.data(), keys.size());
  if (!writer) {
    return fail("writer_open");
  }
  for (int i = 0; i < documents; ++i) {
    if (writer_add_document(writer, i, texts[i].c_str())) {
      return fail("add_document");
    }
  }
  if (writer_write_index(writer, {&file, WriteString, Flush})) {
    return fail("write_index");
  }
  const auto build = Seconds(start);
  writer_free(writer);

  start = Clock::now();
  auto* reader = reader_open({&file, ReadString});
  if (!reader) {
    return fail("reader_open");
  }
  const auto open = Seconds(start);

  std::printf("text %.0f MB, build %.1f s, index %.1f MB, open %.0f ms\n",
              bytes / 1e6, build, file.size() / 1e6, open * 1e3);

  const struct {
    const char* name;
    const char* query;
  } queries[] = {
    {"frequent word", R"({"match":{"query":"w0"}})"},
    {"medium word", R"({"match":{"query":"w100"}})"},
    {"rare word", R"({"match":{"query":"w20000"}})"},
    {"or of 3", R"({"match":{"query":"w3 w40 w500"}})"},
    {"and of 2", R"({"match":{"query":"w2 w7","operator":"And"}})"},
  };
  for (const auto& [name, query] : queries) {
    int64_t ids[10];
    float scores[10];
    size_t count = 0;
    std::vector<double> times;
    for (int i = 0; i < 301; ++i) {
      start = Clock::now();
      if (reader_search(reader, query, 10, ids, scores, 10, &count)) {
        return fail("search");
      }
      times.push_back(Seconds(start) * 1e6);
    }
    std::sort(times.begin(), times.end());
    std::printf("%-14s %8.0f us  hits %zu", name, times[times.size() / 2],
                count);
    const std::string_view q = query;
    const auto from = q.find(":\"w") + 2;
    const auto term = std::string{q.substr(from, q.find('"', from) - from)};
    if (term.find(' ') == std::string::npos) {
      const auto occurrences = [&](const std::string& text) {
        int n = 0;
        const auto needle = " " + term + " ";
        const auto padded = " " + text;
        for (auto at = padded.find(needle); at != std::string::npos;
             at = padded.find(needle, at + needle.size() - 1)) {
          ++n;
        }
        return n;
      };
      std::vector<int> expected;
      for (const auto& text : texts) {
        expected.push_back(occurrences(text));
      }
      std::sort(expected.rbegin(), expected.rend());
      expected.resize(count);
      std::vector<int> actual;
      for (size_t i = 0; i < count; ++i) {
        actual.push_back(occurrences(texts[ids[i]]));
      }
      std::sort(actual.rbegin(), actual.rend());
      std::printf("  %s", actual == expected ? "correct" : "WRONG");
    }
    std::printf("\n");
  }
  reader_free(reader);
  return 0;
}
