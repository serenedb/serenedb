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

#include <cstdint>
#include <fstream>
#include <string>
#include <string_view>
#include <vector>

namespace tests::fast_text {

struct Config {
  int32_t dim = 12;
  int32_t word_ngrams = 2;
  int32_t loss = 3;
  int32_t bucket = 101;
  int32_t minn = 2;
  int32_t maxn = 4;
  int32_t pruned = -1;
  bool quantized = false;
  bool quantized_output = false;
  bool qnorm = false;
  int32_t model = 3;
  uint64_t seed = 1;
};

inline constexpr std::string_view kWords[] = {
  "</s>", "salt",  "pepper", "oil",    "flour", "sugar",  "bake",
  "boil", "fry",   "crème",  "brûlée", "соль",  "перец",  "盐",
  "糖",   "naïve", "zest",   "dough",  "yeast", "butter", "honey"};
inline constexpr std::string_view kLabels[] = {
  "__label__baking", "__label__frying", "__label__salads", "__label__drinks",
  "__label__sauces"};
inline constexpr int64_t kLabelCounts[] = {50, 30, 20, 10, 5};

class Random {
 public:
  explicit Random(uint64_t seed) noexcept : _state{seed} {}

  uint64_t Next() noexcept {
    uint64_t z = (_state += 0x9E3779B97F4A7C15ULL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  }

  float Float() noexcept {
    return static_cast<float>(Next() >> 40) / static_cast<float>(1 << 24) *
             2.0f -
           1.0f;
  }

 private:
  uint64_t _state;
};

class Writer {
 public:
  explicit Writer(const std::string& path) : _out{path, std::ios::binary} {}

  template<typename T>
  void Put(T value) {
    _out.write(reinterpret_cast<const char*>(&value), sizeof(value));
  }

  void PutString(std::string_view value) {
    _out.write(value.data(), static_cast<std::streamsize>(value.size()));
    _out.put('\0');
  }

  void PutFloats(Random& random, int64_t count, float scale, float shift) {
    for (int64_t i = 0; i < count; ++i) {
      Put(random.Float() * scale + shift);
    }
  }

  void PutCodes(Random& random, int64_t count) {
    for (int64_t i = 0; i < count; ++i) {
      Put(static_cast<uint8_t>(random.Next()));
    }
  }

 private:
  std::ofstream _out;
};

inline void PutQuantizer(Writer& writer, Random& random, int32_t dim,
                         int32_t dsub, float scale, float shift) {
  const int32_t nsubq = (dim + dsub - 1) / dsub;
  const int32_t lastdsub = dim - dsub * (nsubq - 1);
  writer.Put(dim);
  writer.Put(nsubq);
  writer.Put(dsub);
  writer.Put(lastdsub);
  writer.PutFloats(random, int64_t{dim} * 256, scale, shift);
}

inline void PutMatrix(Writer& writer, Random& random, int64_t rows, int32_t dim,
                      bool quantized, bool qnorm) {
  if (!quantized) {
    writer.Put(rows);
    writer.Put(int64_t{dim});
    writer.PutFloats(random, rows * dim, 1.0f, 0.0f);
    return;
  }
  constexpr int32_t kDsub = 2;
  const int32_t nsubq = (dim + kDsub - 1) / kDsub;
  writer.Put(static_cast<uint8_t>(qnorm));
  writer.Put(rows);
  writer.Put(int64_t{dim});
  writer.Put(static_cast<int32_t>(rows * nsubq));
  writer.PutCodes(random, rows * nsubq);
  PutQuantizer(writer, random, dim, kDsub, 1.0f, 0.0f);
  if (qnorm) {
    writer.PutCodes(random, rows);
    PutQuantizer(writer, random, 1, 1, 0.5f, 1.0f);
  }
}

inline void WriteModel(const std::string& path, const Config& config) {
  Writer writer{path};
  Random random{config.seed};
  const bool supervised = config.model == 3;
  const auto nwords = static_cast<int32_t>(std::size(kWords));
  const auto nlabels =
    supervised ? static_cast<int32_t>(std::size(kLabels)) : int32_t{0};
  writer.Put(int32_t{793712314});
  writer.Put(int32_t{12});
  writer.Put(config.dim);
  writer.Put(int32_t{5});
  writer.Put(int32_t{5});
  writer.Put(int32_t{1});
  writer.Put(int32_t{5});
  writer.Put(config.word_ngrams);
  writer.Put(config.loss);
  writer.Put(config.model);
  writer.Put(config.bucket);
  writer.Put(config.minn);
  writer.Put(config.maxn);
  writer.Put(int32_t{100});
  writer.Put(1e-4);
  writer.Put(nwords + nlabels);
  writer.Put(nwords);
  writer.Put(nlabels);
  writer.Put(int64_t{1000});
  writer.Put(int64_t{config.pruned});
  for (int32_t i = 0; i < nwords; ++i) {
    writer.PutString(kWords[i]);
    writer.Put(int64_t{100 - i});
    writer.Put(int8_t{0});
  }
  for (int32_t i = 0; i < nlabels; ++i) {
    writer.PutString(kLabels[i]);
    writer.Put(kLabelCounts[i]);
    writer.Put(int8_t{1});
  }
  for (int32_t i = 0; i < config.pruned; ++i) {
    writer.Put(i * 3);
    writer.Put(i);
  }
  const int64_t buckets = config.pruned >= 0 ? config.pruned : config.bucket;
  writer.Put(static_cast<uint8_t>(config.quantized));
  PutMatrix(writer, random, nwords + buckets, config.dim, config.quantized,
            config.qnorm);
  writer.Put(static_cast<uint8_t>(config.quantized_output));
  PutMatrix(writer, random, supervised ? nlabels : nwords, config.dim,
            config.quantized && config.quantized_output, config.qnorm);
}

}  // namespace tests::fast_text
