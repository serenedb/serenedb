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
#include <iosfwd>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/shared_object_cache.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/ordering/top_k.hpp"

namespace irs::fast_text {

struct Prediction {
  float probability;
  int32_t label;
};

struct Neighbor {
  float similarity;
  int32_t word;
};

class Floats {
 public:
  Floats() = default;
  explicit Floats(size_t size);

  float* data() noexcept { return _data.get(); }
  const float* data() const noexcept { return _data.get(); }
  size_t size() const noexcept { return _size; }

 private:
  struct Free {
    void operator()(float* data) const noexcept;
  };

  std::unique_ptr<float[], Free> _data;
  size_t _size = 0;
};

class ProductQuantizer {
 public:
  void Load(std::istream& in);
  float MulCode(const float* x, const uint8_t* codes, int64_t row,
                float alpha) const noexcept;
  void AddCode(float* x, const uint8_t* codes, int64_t row,
               float alpha) const noexcept;
  float Centroid(uint8_t code) const noexcept { return Centroids(0, code)[0]; }
  int32_t Subquantizers() const noexcept { return _nsubq; }
  size_t Bytes() const noexcept { return _centroids.size() * sizeof(float); }

 private:
  const float* Centroids(int32_t m, uint8_t code) const noexcept;

  int32_t _dim = 0;
  int32_t _nsubq = 0;
  int32_t _dsub = 0;
  int32_t _lastdsub = 0;
  std::vector<float> _centroids;
};

class Matrix {
 public:
  void Load(std::istream& in, bool quantized);

  int64_t Rows() const noexcept { return _rows; }
  int64_t Cols() const noexcept { return _cols; }
  bool Quantized() const noexcept { return _quantized; }
  const float* Row(int64_t row) const noexcept {
    return _data.data() + row * _cols;
  }
  size_t Bytes() const noexcept;

  void AddRow(float* x, int64_t row) const noexcept;
  float DotRow(const float* x, int64_t row) const noexcept;
  void DotRows(const float* x, float* out) const noexcept;

 private:
  float Norm(int64_t row) const noexcept {
    return _qnorm ? _npq.Centroid(_norm_codes[row]) : 1.0f;
  }

  int64_t _rows = 0;
  int64_t _cols = 0;
  Floats _data;
  bool _quantized = false;
  bool _qnorm = false;
  std::vector<uint8_t> _codes;
  std::vector<uint8_t> _norm_codes;
  ProductQuantizer _pq;
  ProductQuantizer _npq;
};

class Model final : public duckdb::ObjectCacheEntry {
 public:
  static constexpr std::string_view ObjectType() {
    return "sdb_fasttext_model";
  }

  struct Scratch {
    std::vector<int32_t> ids;
    std::vector<int32_t> hashes;
    std::string word;
    std::vector<float> hidden;
    std::vector<float> output;
  };

  explicit Model(const std::string& location);

  std::string GetObjectType() final { return std::string{ObjectType()}; }
  duckdb::optional_idx GetEstimatedCacheMemory() const final;

  bool Supervised() const noexcept { return _kind == Kind::kSupervised; }
  void Predict(std::string_view text, int32_t k, float threshold,
               Scratch& scratch, std::vector<Prediction>& predictions) const;
  void Nearest(std::string_view word, int32_t k, Scratch& scratch,
               std::vector<Neighbor>& neighbors) const;

  template<typename Visitor>
  void ForEachToken(std::string_view text, Visitor&& visit) const;
  std::string_view Entry(int32_t id) const noexcept {
    return std::string_view{_strings}.substr(_offsets[id],
                                             _offsets[id + 1] - _offsets[id]);
  }
  std::string_view Label(int32_t label) const noexcept {
    return Entry(_nwords + label);
  }

 private:
  enum class Kind : int32_t {
    kCbow = 1,
    kSkipgram = 2,
    kSupervised = 3,
  };
  enum class Loss : int32_t {
    kHs = 1,
    kNs = 2,
    kSoftmax = 3,
    kOva = 4,
  };

  struct Node {
    int32_t left;
    int32_t right;
  };

  struct Scored {
    float score;
    int32_t id;
  };

  struct BetterScored {
    bool operator()(const Scored& lhs, const Scored& rhs) const noexcept {
      return lhs.score != rhs.score ? lhs.score > rhs.score : lhs.id < rhs.id;
    }
  };

  using Best = ordering::TopValues<Scored, BetterScored>;

  void LoadDictionary(std::istream& in);
  void BuildTree();
  void ComputeWordVectors();

  int32_t Find(std::string_view word, uint32_t hash) const noexcept;
  int32_t EntryId(std::string_view token, uint32_t hash) const noexcept;
  bool IsLabel(std::string_view token, int32_t id) const noexcept;
  void PushHash(std::vector<int32_t>& ids, int32_t id) const;
  void AddSubwords(std::string_view word, std::vector<int32_t>& ids) const;
  void AddUnknownSubwords(std::string_view token, Scratch& scratch) const;
  void AddToken(std::string_view token, Scratch& scratch) const;
  void AddWordNgrams(Scratch& scratch) const;
  void Average(const int32_t* ids, size_t count, float* out) const noexcept;
  float Sigmoid(float x) const noexcept;
  void Dfs(float threshold, int32_t node, float score, const float* hidden,
           Best& best) const;

  int32_t _dim = 0;
  int32_t _word_ngrams = 0;
  Loss _loss = Loss::kSoftmax;
  Kind _kind = Kind::kSupervised;
  int32_t _bucket = 0;
  int32_t _minn = 0;
  int32_t _maxn = 0;

  std::string _strings;
  std::vector<uint32_t> _offsets;
  std::vector<int64_t> _label_counts;
  int32_t _nwords = 0;
  int32_t _nlabels = 0;
  int64_t _pruned = -1;
  containers::FlatHashMap<int32_t, int32_t> _pruneidx;
  std::vector<int32_t> _word2int;
  std::vector<uint32_t> _subword_offsets;
  std::vector<int32_t> _subwords;

  Matrix _input;
  Matrix _output;
  Floats _word_vectors;
  std::vector<Node> _tree;
  std::vector<float> _sigmoid;
};

inline constexpr std::string_view kEndOfSentence = "</s>";

template<typename Visitor>
void Model::ForEachToken(std::string_view text, Visitor&& visit) const {
  const auto space = [](char c) {
    return c == ' ' || c == '\n' || c == '\r' || c == '\t' || c == '\v' ||
           c == '\f' || c == '\0';
  };
  size_t i = 0;
  while (i < text.size()) {
    if (space(text[i])) {
      if (text[i++] == '\n') {
        visit(kEndOfSentence);
        return;
      }
      continue;
    }
    const size_t begin = i;
    while (i < text.size() && !space(text[i])) {
      ++i;
    }
    const auto token = text.substr(begin, i - begin);
    visit(token);
    if (token == kEndOfSentence) {
      return;
    }
  }
}

std::shared_ptr<const Model> GetOrBuildModel(duckdb::SharedObjectCache& cache,
                                             const std::string& location);

}  // namespace irs::fast_text
