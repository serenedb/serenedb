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

#include "iresearch/analysis/fast_text/model.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <cmath>
#include <filesystem>
#include <fstream>
#include <limits>
#include <new>
#include <numeric>
#include <stdexcept>
#include <system_error>

#include "iresearch/index/vector_kernels.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::fast_text {
namespace {

constexpr int32_t kMagic = 793712314;
constexpr int32_t kVersion = 12;
constexpr int32_t kSigmoidTableSize = 512;
constexpr int32_t kMaxSigmoid = 8;
constexpr int32_t kCentroids = 256;
constexpr uint32_t kFnvBasis = 2166136261u;
constexpr uint32_t kFnvPrime = 16777619u;
constexpr uint64_t kNgramPrime = 116049371;
constexpr std::string_view kLabelPrefix = "__label__";
constexpr std::align_val_t kAlignment{64};
constexpr int32_t kMaxId = std::numeric_limits<int32_t>::max();
constexpr size_t kMinEntrySize = 1 + sizeof(int64_t) + sizeof(int8_t);

[[noreturn]] void Invalid(std::string_view reason) {
  throw std::invalid_argument(absl::StrCat("invalid fastText model: ", reason));
}

void PushOffset(std::vector<uint32_t>& offsets, size_t offset) {
  if (offset > std::numeric_limits<uint32_t>::max()) {
    Invalid("the dictionary is too large");
  }
  offsets.push_back(static_cast<uint32_t>(offset));
}

size_t Elements(int64_t rows, int64_t cols) {
  if (rows < 0 || cols < 0 ||
      (cols != 0 &&
       rows > static_cast<int64_t>(std::numeric_limits<size_t>::max() /
                                   sizeof(float)) /
                cols)) {
    Invalid("a matrix size is out of range");
  }
  return static_cast<size_t>(rows) * static_cast<size_t>(cols);
}

uint32_t HashStep(uint32_t hash, char c) noexcept {
  return (hash ^ static_cast<uint32_t>(static_cast<int8_t>(c))) * kFnvPrime;
}

uint32_t Hash(std::string_view word) noexcept {
  uint32_t hash = kFnvBasis;
  for (const char c : word) {
    hash = HashStep(hash, c);
  }
  return hash;
}

bool IsContinuation(char c) noexcept { return (c & 0xC0) == 0x80; }

float StdLog(float x) noexcept {
  return static_cast<float>(std::log(static_cast<double>(x) + 1e-5));
}

bool Greater(const std::pair<float, int32_t>& lhs,
             const std::pair<float, int32_t>& rhs) noexcept {
  return lhs.first > rhs.first;
}

void Push(int32_t k, float score, int32_t id,
          std::vector<std::pair<float, int32_t>>& heap) {
  heap.emplace_back(score, id);
  absl::c_push_heap(heap, Greater);
  if (heap.size() > static_cast<size_t>(k)) {
    absl::c_pop_heap(heap, Greater);
    heap.pop_back();
  }
}

float Norm(const float* x, int64_t size) noexcept {
  float sum = 0;
  for (int64_t i = 0; i < size; ++i) {
    sum += x[i] * x[i];
  }
  return std::sqrt(sum);
}

void Scale(float* x, int64_t size, float scale) noexcept {
  for (int64_t i = 0; i < size; ++i) {
    x[i] *= scale;
  }
}

}  // namespace

class ModelFile {
 public:
  explicit ModelFile(const std::string& location)
    : _in{location, std::ios::binary} {
    if (!_in.is_open()) {
      throw std::invalid_argument(
        absl::StrCat(location, " cannot be opened for loading!"));
    }
    std::error_code error;
    const auto size = std::filesystem::file_size(location, error);
    if (!error) {
      _left = size;
    }
  }

  void Expect(size_t count, size_t size) const {
    if (count > _left / size) {
      Invalid("the file ends early");
    }
  }

  void ReadInto(void* data, size_t bytes) {
    Expect(bytes, 1);
    _in.read(static_cast<char*>(data), static_cast<std::streamsize>(bytes));
    if (!_in) {
      Invalid("the file ends early");
    }
    _left -= bytes;
  }

  template<typename T>
  void ReadInto(std::vector<T>& values, size_t count) {
    Expect(count, sizeof(T));
    values.resize(count);
    ReadInto(values.data(), count * sizeof(T));
  }

  template<typename T>
  T Read() {
    T value;
    ReadInto(&value, sizeof(value));
    return value;
  }

  bool ReadFlag() { return Read<uint8_t>() != 0; }

  char ReadChar() {
    const auto c = _in.get();
    if (_left == 0 || c == std::char_traits<char>::eof()) {
      Invalid("the file ends early");
    }
    --_left;
    return static_cast<char>(c);
  }

 private:
  std::ifstream _in;
  uint64_t _left = std::numeric_limits<uint64_t>::max();
};

Floats::Floats(size_t size)
  : _data{size == 0 ? nullptr
                    : static_cast<float*>(::operator new[](
                        (size * sizeof(float) + 63) / 64 * 64, kAlignment))},
    _size{size} {}

void Floats::Free::operator()(float* data) const noexcept {
  ::operator delete[](data, kAlignment);
}

void ProductQuantizer::Load(ModelFile& in, int64_t dim) {
  _dim = in.Read<int32_t>();
  _nsubq = in.Read<int32_t>();
  _dsub = in.Read<int32_t>();
  _lastdsub = in.Read<int32_t>();
  if (_dim != dim || _dim <= 0 || _nsubq <= 0 || _dsub <= 0 || _lastdsub <= 0 ||
      int64_t{_dsub} * (_nsubq - 1) + _lastdsub != _dim) {
    Invalid("a product quantizer has inconsistent sizes");
  }
  in.ReadInto(_centroids, size_t{static_cast<uint32_t>(_dim)} * kCentroids);
}

const float* ProductQuantizer::Centroids(int32_t m,
                                         uint8_t code) const noexcept {
  if (m == _nsubq - 1) {
    return _centroids.data() + int64_t{m} * kCentroids * _dsub +
           int64_t{code} * _lastdsub;
  }
  return _centroids.data() + (int64_t{m} * kCentroids + code) * _dsub;
}

float ProductQuantizer::MulCode(const float* x, const uint8_t* codes,
                                int64_t row, float alpha) const noexcept {
  float result = 0;
  const uint8_t* code = codes + _nsubq * row;
  for (int32_t m = 0; m < _nsubq; ++m) {
    const float* c = Centroids(m, code[m]);
    const int32_t d = m == _nsubq - 1 ? _lastdsub : _dsub;
    for (int32_t n = 0; n < d; ++n) {
      result += x[m * _dsub + n] * c[n];
    }
  }
  return result * alpha;
}

void ProductQuantizer::AddCode(float* x, const uint8_t* codes, int64_t row,
                               float alpha) const noexcept {
  const uint8_t* code = codes + _nsubq * row;
  for (int32_t m = 0; m < _nsubq; ++m) {
    const float* c = Centroids(m, code[m]);
    const int32_t d = m == _nsubq - 1 ? _lastdsub : _dsub;
    for (int32_t n = 0; n < d; ++n) {
      x[m * _dsub + n] += alpha * c[n];
    }
  }
}

void Matrix::Load(ModelFile& in, bool quantized) {
  _quantized = quantized;
  if (!quantized) {
    _rows = in.Read<int64_t>();
    _cols = in.Read<int64_t>();
    const auto elements = Elements(_rows, _cols);
    in.Expect(elements, sizeof(float));
    _data = Floats{elements};
    in.ReadInto(_data.data(), elements * sizeof(float));
    return;
  }
  _qnorm = in.ReadFlag();
  _rows = in.Read<int64_t>();
  _cols = in.Read<int64_t>();
  const auto codes = in.Read<int32_t>();
  if (codes < 0) {
    Invalid("a quantized matrix has a negative code size");
  }
  in.ReadInto(_codes, static_cast<size_t>(codes));
  _pq.Load(in, _cols);
  if (Elements(_rows, _pq.Subquantizers()) != _codes.size()) {
    Invalid("a quantized matrix has the wrong number of codes");
  }
  if (_qnorm) {
    in.ReadInto(_norm_codes, Elements(_rows, 1));
    _npq.Load(in, 1);
  }
}

size_t Matrix::Bytes() const noexcept {
  return _data.size() * sizeof(float) + _codes.size() + _norm_codes.size() +
         _pq.Bytes() + _npq.Bytes();
}

void Matrix::AddRow(float* x, int64_t row) const noexcept {
  if (_quantized) {
    _pq.AddCode(x, _codes.data(), row, Norm(row));
    return;
  }
  const float* data = Row(row);
  for (int64_t j = 0; j < _cols; ++j) {
    x[j] += data[j];
  }
}

float Matrix::DotRow(const float* x, int64_t row) const noexcept {
  if (_quantized) {
    return _pq.MulCode(x, _codes.data(), row, Norm(row));
  }
  return InnerProduct(x, Row(row), static_cast<size_t>(_cols));
}

void Matrix::DotRows(const float* x, float* out) const noexcept {
  if (_quantized) {
    for (int64_t row = 0; row < _rows; ++row) {
      out[row] = DotRow(x, row);
    }
    return;
  }
  InnerProducts(x, _data.data(), static_cast<size_t>(_cols),
                static_cast<size_t>(_rows), out);
}

Model::Model(const std::string& location) {
  ModelFile in{location};
  const auto magic = in.Read<int32_t>();
  const auto version = in.Read<int32_t>();
  if (magic != kMagic || version > kVersion) {
    throw std::invalid_argument(
      absl::StrCat(location, " has wrong file format!"));
  }
  _dim = in.Read<int32_t>();
  in.Read<int32_t>();
  in.Read<int32_t>();
  in.Read<int32_t>();
  in.Read<int32_t>();
  _word_ngrams = in.Read<int32_t>();
  _loss = static_cast<Loss>(in.Read<int32_t>());
  _kind = static_cast<Kind>(in.Read<int32_t>());
  _bucket = in.Read<int32_t>();
  _minn = in.Read<int32_t>();
  _maxn = in.Read<int32_t>();
  in.Read<int32_t>();
  in.Read<double>();
  if (version == 11 && _kind == Kind::kSupervised) {
    _maxn = 0;
  }
  if (_dim <= 0 || _loss < Loss::kHs || _loss > Loss::kOva ||
      _kind < Kind::kCbow || _kind > Kind::kSupervised || _bucket < 0 ||
      _maxn < 0) {
    Invalid("the arguments are out of range");
  }
  if (_bucket == 0 && (_maxn > 0 || _word_ngrams > 1)) {
    Invalid("subwords or word n-grams need buckets");
  }
  LoadDictionary(in);
  const bool quantized = in.ReadFlag();
  _input.Load(in, quantized);
  if (!quantized && _pruned >= 0) {
    Invalid("a pruned dictionary needs a quantized input matrix");
  }
  const bool quantized_output = in.ReadFlag();
  _output.Load(in, quantized && quantized_output);

  int64_t max_row = _nwords - 1;
  if (_maxn > 0 || _word_ngrams > 1) {
    if (_pruned < 0) {
      max_row = int64_t{_nwords} + _bucket - 1;
    }
    for (const auto& [from, to] : _pruneidx) {
      max_row = std::max(max_row, int64_t{_nwords} + to);
    }
  }
  if (_input.Cols() != _dim || _input.Rows() <= max_row ||
      (_output.Rows() != 0 && _output.Cols() != _dim) ||
      (_kind == Kind::kSupervised && _output.Rows() != _nlabels)) {
    Invalid("the matrices do not match the dictionary");
  }
  if (_kind == Kind::kSupervised && _loss == Loss::kHs && _nlabels > 0) {
    BuildTree();
  }
  _sigmoid.reserve(kSigmoidTableSize + 1);
  for (int32_t i = 0; i <= kSigmoidTableSize; ++i) {
    const float x =
      static_cast<float>(i * 2 * kMaxSigmoid) / kSigmoidTableSize - kMaxSigmoid;
    _sigmoid.push_back(static_cast<float>(1.0 / (1.0 + std::exp(-x))));
  }
  ComputeWordVectors();
}

void Model::LoadDictionary(ModelFile& in) {
  const auto size = in.Read<int32_t>();
  _nwords = in.Read<int32_t>();
  _nlabels = in.Read<int32_t>();
  in.Read<int64_t>();
  _pruned = in.Read<int64_t>();
  if (size < 0 || _nwords < 0 || _nlabels < 0 ||
      int64_t{_nwords} + _nlabels != size) {
    Invalid("the dictionary sizes are inconsistent");
  }
  if (_bucket > kMaxId - _nwords || _nlabels > kMaxId / 2) {
    Invalid("the dictionary is too large");
  }
  in.Expect(static_cast<size_t>(size), kMinEntrySize);
  _offsets.reserve(static_cast<size_t>(size) + 1);
  _offsets.push_back(0);
  _label_counts.reserve(static_cast<size_t>(_nlabels));
  for (int32_t i = 0; i < size; ++i) {
    for (char c; (c = in.ReadChar()) != '\0';) {
      _strings.push_back(c);
    }
    const auto count = in.Read<int64_t>();
    const auto type = in.Read<int8_t>();
    if (type != (i < _nwords ? 0 : 1)) {
      Invalid("the dictionary entries are out of order");
    }
    if (type == 1) {
      _label_counts.push_back(count);
    }
    PushOffset(_offsets, _strings.size());
  }
  for (int64_t i = 0; i < _pruned; ++i) {
    const auto from = in.Read<int32_t>();
    const auto to = in.Read<int32_t>();
    if (to < 0 || to > kMaxId - _nwords) {
      Invalid("the pruned buckets are out of range");
    }
    _pruneidx[from] = to;
  }
  _word2int.assign(static_cast<size_t>(std::ceil(size / 0.7)), -1);
  for (int32_t i = 0; i < size; ++i) {
    const auto entry = Entry(i);
    _word2int[static_cast<size_t>(Find(entry, Hash(entry)))] = i;
  }
  _subword_offsets.reserve(static_cast<size_t>(_nwords) + 1);
  _subword_offsets.push_back(0);
  std::string word;
  for (int32_t i = 0; i < _nwords; ++i) {
    _subwords.push_back(i);
    const auto entry = Entry(i);
    if (entry != kEndOfSentence) {
      word.assign("<").append(entry).append(">");
      AddSubwords(word, _subwords);
    }
    PushOffset(_subword_offsets, _subwords.size());
  }
}

void Model::BuildTree() {
  const int32_t nodes = 2 * _nlabels - 1;
  auto counts = _label_counts;
  counts.reserve(static_cast<size_t>(nodes));
  _tree.assign(static_cast<size_t>(nodes), Node{.left = -1, .right = -1});
  int32_t leaf = _nlabels - 1;
  int32_t node = _nlabels;
  for (int32_t i = _nlabels; i < nodes; ++i) {
    int32_t mini[2];
    for (auto& m : mini) {
      if (leaf >= 0 && (node == i || counts[leaf] < counts[node])) {
        m = leaf--;
      } else {
        m = node++;
      }
    }
    _tree[i] = {.left = mini[0], .right = mini[1]};
    counts.push_back(std::saturating_add(counts[mini[0]], counts[mini[1]]));
  }
}

void Model::ComputeWordVectors() {
  _word_vectors = Floats{Elements(_nwords, _dim)};
  for (int32_t i = 0; i < _nwords; ++i) {
    float* row = _word_vectors.data() + int64_t{i} * _dim;
    const uint32_t begin = _subword_offsets[i];
    Average(_subwords.data() + begin, _subword_offsets[i + 1] - begin, row);
    const float norm = Norm(row, _dim);
    if (norm > 0) {
      Scale(row, _dim, static_cast<float>(1.0 / norm));
    }
  }
}

int32_t Model::Find(std::string_view word, uint32_t hash) const noexcept {
  const auto size = static_cast<uint32_t>(_word2int.size());
  if (size == 0) {
    return -1;
  }
  uint32_t slot = hash % size;
  while (_word2int[slot] != -1 && Entry(_word2int[slot]) != word) {
    slot = (slot + 1) % size;
  }
  return static_cast<int32_t>(slot);
}

int32_t Model::EntryId(std::string_view token, uint32_t hash) const noexcept {
  const auto slot = Find(token, hash);
  return slot < 0 ? -1 : _word2int[static_cast<size_t>(slot)];
}

bool Model::IsLabel(std::string_view token, int32_t id) const noexcept {
  return id < 0 ? token.starts_with(kLabelPrefix) : id >= _nwords;
}

void Model::PushHash(std::vector<int32_t>& ids, int32_t id) const {
  if (_pruned == 0 || id < 0) {
    return;
  }
  if (_pruned > 0) {
    const auto it = _pruneidx.find(id);
    if (it == _pruneidx.end()) {
      return;
    }
    id = it->second;
  }
  ids.push_back(_nwords + id);
}

void Model::AddSubwords(std::string_view word,
                        std::vector<int32_t>& ids) const {
  const auto bucket = static_cast<uint32_t>(_bucket);
  for (size_t i = 0; i < word.size(); ++i) {
    if (IsContinuation(word[i])) {
      continue;
    }
    uint32_t hash = kFnvBasis;
    for (size_t j = i, n = 1;
         j < word.size() && n <= static_cast<size_t>(_maxn); ++n) {
      hash = HashStep(hash, word[j++]);
      while (j < word.size() && IsContinuation(word[j])) {
        hash = HashStep(hash, word[j++]);
      }
      if (n >= static_cast<size_t>(_minn) &&
          !(n == 1 && (i == 0 || j == word.size()))) {
        PushHash(ids, static_cast<int32_t>(hash % bucket));
      }
    }
  }
}

void Model::AddUnknownSubwords(std::string_view token, Scratch& scratch) const {
  if (token != kEndOfSentence && _maxn > 0) {
    scratch.word.assign("<").append(token).append(">");
    AddSubwords(scratch.word, scratch.ids);
  }
}

void Model::AddToken(std::string_view token, Scratch& scratch) const {
  const uint32_t hash = Hash(token);
  const int32_t id = EntryId(token, hash);
  if (IsLabel(token, id)) {
    return;
  }
  if (id < 0) {
    AddUnknownSubwords(token, scratch);
  } else if (_maxn <= 0) {
    scratch.ids.push_back(id);
  } else {
    scratch.ids.insert(scratch.ids.end(),
                       _subwords.begin() + _subword_offsets[id],
                       _subwords.begin() + _subword_offsets[id + 1]);
  }
  scratch.hashes.push_back(static_cast<int32_t>(hash));
}

void Model::AddWordNgrams(Scratch& scratch) const {
  if (_word_ngrams <= 1) {
    return;
  }
  const auto& hashes = scratch.hashes;
  const auto count = static_cast<int32_t>(hashes.size());
  for (int32_t i = 0; i < count; ++i) {
    auto hash = static_cast<uint64_t>(hashes[i]);
    for (int32_t j = i + 1; j < count && j - i < _word_ngrams; ++j) {
      hash = hash * kNgramPrime + static_cast<uint64_t>(hashes[j]);
      PushHash(scratch.ids,
               static_cast<int32_t>(hash % static_cast<uint64_t>(_bucket)));
    }
  }
}

void Model::Average(const int32_t* ids, size_t count,
                    float* out) const noexcept {
  const float scale = static_cast<float>(1.0 / static_cast<double>(count));
  if (_input.Quantized()) {
    std::fill_n(out, _dim, 0.0f);
    for (size_t r = 0; r < count; ++r) {
      _input.AddRow(out, ids[r]);
    }
    Scale(out, _dim, scale);
    return;
  }
  using Lane = simd::F32x8;
  constexpr int32_t kLane = 8;
  constexpr int32_t kBlock = 4 * kLane;
  int32_t j = 0;
  for (; j + kBlock <= _dim; j += kBlock) {
    Lane a0{};
    Lane a1{};
    Lane a2{};
    Lane a3{};
    for (size_t r = 0; r < count; ++r) {
      const float* row = _input.Row(ids[r]) + j;
      a0 += simd::Load<Lane>(row);
      a1 += simd::Load<Lane>(row + kLane);
      a2 += simd::Load<Lane>(row + 2 * kLane);
      a3 += simd::Load<Lane>(row + 3 * kLane);
    }
    simd::Store(out + j, a0 * scale);
    simd::Store(out + j + kLane, a1 * scale);
    simd::Store(out + j + 2 * kLane, a2 * scale);
    simd::Store(out + j + 3 * kLane, a3 * scale);
  }
  for (; j + kLane <= _dim; j += kLane) {
    Lane a{};
    for (size_t r = 0; r < count; ++r) {
      a += simd::Load<Lane>(_input.Row(ids[r]) + j);
    }
    simd::Store(out + j, a * scale);
  }
  for (; j < _dim; ++j) {
    float a = 0;
    for (size_t r = 0; r < count; ++r) {
      a += _input.Row(ids[r])[j];
    }
    out[j] = a * scale;
  }
}

float Model::Sigmoid(float x) const noexcept {
  if (x < -kMaxSigmoid) {
    return 0.0f;
  }
  if (x > kMaxSigmoid) {
    return 1.0f;
  }
  return _sigmoid[static_cast<size_t>(static_cast<int64_t>(
    (x + kMaxSigmoid) * kSigmoidTableSize / kMaxSigmoid / 2))];
}

void Model::FindKBest(int32_t k, float threshold,
                      const std::vector<float>& output,
                      std::vector<std::pair<float, int32_t>>& heap) const {
  for (size_t i = 0; i < output.size(); ++i) {
    if (output[i] < threshold) {
      continue;
    }
    const float score = StdLog(output[i]);
    if (heap.size() == static_cast<size_t>(k) && score < heap.front().first) {
      continue;
    }
    Push(k, score, static_cast<int32_t>(i), heap);
  }
}

void Model::SearchTree(int32_t k, float threshold, Scratch& scratch) const {
  auto& heap = scratch.heap;
  auto& pending = scratch.pending;
  const float lowest = StdLog(threshold);
  pending.assign(1, {0.0f, 2 * _nlabels - 2});
  while (!pending.empty()) {
    const auto [score, node] = pending.back();
    pending.pop_back();
    if (score < lowest ||
        (heap.size() == static_cast<size_t>(k) && score < heap.front().first)) {
      continue;
    }
    const auto& [left, right] = _tree[static_cast<size_t>(node)];
    if (left == -1 && right == -1) {
      Push(k, score, node, heap);
      continue;
    }
    float f = _output.DotRow(scratch.hidden.data(), node - _nlabels);
    if (!_output.Quantized() && std::isnan(f)) {
      throw std::runtime_error("Encountered NaN.");
    }
    f = static_cast<float>(1. / (1 + std::exp(-f)));
    pending.emplace_back(score + StdLog(f), right);
    pending.emplace_back(score + StdLog(static_cast<float>(1.0 - f)), left);
  }
}

void Model::Predict(std::string_view text, int32_t k, float threshold,
                    Scratch& scratch,
                    std::vector<Prediction>& predictions) const {
  predictions.clear();
  scratch.ids.clear();
  scratch.hashes.clear();
  ForEachToken(text, [&](std::string_view token) { AddToken(token, scratch); });
  AddWordNgrams(scratch);
  SDB_ASSERT(Supervised());
  if (scratch.ids.empty() || _nlabels == 0) {
    return;
  }
  scratch.hidden.resize(static_cast<size_t>(_dim));
  Average(scratch.ids.data(), scratch.ids.size(), scratch.hidden.data());
  auto& heap = scratch.heap;
  heap.clear();
  heap.reserve(static_cast<size_t>(std::min(k, _nlabels)) + 1);
  if (_loss == Loss::kHs) {
    SearchTree(k, threshold, scratch);
  } else {
    auto& output = scratch.output;
    output.resize(static_cast<size_t>(_nlabels));
    _output.DotRows(scratch.hidden.data(), output.data());
    if (!_output.Quantized() &&
        absl::c_any_of(output, [](float x) { return std::isnan(x); })) {
      throw std::runtime_error("Encountered NaN.");
    }
    if (_loss == Loss::kSoftmax) {
      float max = output[0];
      for (const float x : output) {
        max = std::max(x, max);
      }
      float z = 0;
      for (auto& x : output) {
        x = std::exp(x - max);
        z += x;
      }
      for (auto& x : output) {
        x /= z;
      }
    } else {
      for (auto& x : output) {
        x = Sigmoid(x);
      }
    }
    FindKBest(k, threshold, output, heap);
  }
  absl::c_sort_heap(heap, Greater);
  predictions.reserve(heap.size());
  for (const auto& [score, label] : heap) {
    predictions.push_back({.probability = std::exp(score), .label = label});
  }
}

void Model::Nearest(std::string_view word, int32_t k, Scratch& scratch,
                    std::vector<Neighbor>& neighbors) const {
  neighbors.clear();
  const int32_t id = EntryId(word, Hash(word));
  if (IsLabel(word, id)) {
    return;
  }
  const float* query;
  if (id >= 0) {
    query = _word_vectors.data() + int64_t{id} * _dim;
  } else {
    scratch.ids.clear();
    AddUnknownSubwords(word, scratch);
    if (scratch.ids.empty()) {
      return;
    }
    scratch.hidden.resize(static_cast<size_t>(_dim));
    Average(scratch.ids.data(), scratch.ids.size(), scratch.hidden.data());
    query = scratch.hidden.data();
  }
  float query_norm = Norm(query, _dim);
  if (std::abs(query_norm) < 1e-8) {
    query_norm = 1;
  }
  auto& similarities = scratch.output;
  similarities.resize(static_cast<size_t>(_nwords));
  InnerProducts(query, _word_vectors.data(), static_cast<size_t>(_dim),
                static_cast<size_t>(_nwords), similarities.data());
  auto& heap = scratch.heap;
  heap.clear();
  heap.reserve(static_cast<size_t>(std::min(k, _nwords)) + 1);
  for (int32_t i = 0; i < _nwords; ++i) {
    if (i == id) {
      continue;
    }
    const float similarity = similarities[static_cast<size_t>(i)] / query_norm;
    if (heap.size() == static_cast<size_t>(k) &&
        similarity < heap.front().first) {
      continue;
    }
    Push(k, similarity, i, heap);
  }
  absl::c_sort_heap(heap, Greater);
  neighbors.reserve(heap.size());
  for (const auto& [similarity, id] : heap) {
    neighbors.push_back({.similarity = similarity, .word = id});
  }
}

std::shared_ptr<const Model> GetOrBuildModel(duckdb::SharedObjectCache& cache,
                                             const std::string& location) {
  try {
    return cache.GetOrBuild<Model>(
      location, [&] { return std::make_unique<Model>(location); });
  } catch (const std::exception& e) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                    ERR_MSG("failed to load fasttext model from: ", location,
                            ", error: ", e.what()));
  } catch (...) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONFIG_FILE_ERROR),
                    ERR_MSG("failed to load fasttext model from: ", location));
  }
}

duckdb::idx_t Model::GetEstimatedCacheMemory() const {
  return _input.Bytes() + _output.Bytes() +
         _word_vectors.size() * sizeof(float) + _strings.size() +
         (_offsets.size() + _subword_offsets.size() + _subwords.size() +
          _word2int.size()) *
           sizeof(int32_t) +
         _label_counts.size() * sizeof(int64_t) +
         _pruneidx.size() * 2 * sizeof(int32_t);
}

}  // namespace irs::fast_text
