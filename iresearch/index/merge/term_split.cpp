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

#include "iresearch/index/merge/term_split.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <utility>

#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/index/merge/merged_terms.tpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/memory.hpp"

namespace irs {
namespace {

uint32_t CommonKeyWidth(std::span<const SplitInput> inputs) noexcept {
  SDB_ASSERT(!inputs.empty());
  const auto width = inputs.front().terms->key_width;
  return absl::c_all_of(inputs,
                        [&](const SplitInput& input) {
                          return input.terms->key_width == width;
                        })
           ? width
           : 0;
}

uint64_t PrecomputedDocsCount(std::span<const SplitInput> inputs) noexcept {
  uint64_t docs = 0;
  for (const auto& input : inputs) {
    const auto live = LiveDocsWith(*input.segment, *input.terms);
    if (!live) {
      return 0;
    }
    docs += *live;
  }
  return docs;
}

uint32_t Stride(uint32_t width) noexcept {
  return width <= term_dict::kMaxStride ? width : 0;
}

template<typename Postings>
class PartTerms final : public SplitTerms {
 public:
  PartTerms(const SplitDict& dict, size_t part, const MergeProgress& progress)
    : _dict{dict}, _part{part}, _it{progress} {
    key_width = dict.KeyWidth();
  }

  TermOnlyIterator::ptr iterator() const final {
    _it.Reset(_dict.Meta());
    for (const auto& input : _dict.Inputs()) {
      _it.Add(*input.terms, *input.remap);
    }
    _it.Range(_dict.PartBegin(_part), _dict.PartEnd(_part));
    return memory::to_managed<TermOnlyIterator>(_it);
  }

  field_id id() const final { return _dict.Meta().id; }

  FieldProperties properties() const final { return _dict.Properties(); }

  void SampleTerms(
    uint64_t bytes,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final {
    _dict.SampleTerms(bytes, visit);
  }

  bool Failed() const noexcept final { return _it.Aborted(); }

 private:
  const SplitDict& _dict;
  size_t _part;
  mutable CompoundTermIterator<Postings> _it;
};

}  // namespace

uint64_t TermVolume(const TermReader& terms) noexcept {
  return terms.size() +
         std::max(terms.total_term_freq(), uint64_t{terms.docs_count()});
}

std::optional<uint64_t> LiveDocsWith(const SegmentView& segment,
                                     const TermReader& terms) noexcept {
  if (!segment.HasDeletes()) {
    return terms.docs_count();
  }
  if (terms.docs_count() == segment.Docs()) {
    return segment.LiveDocs();
  }
  return std::nullopt;
}

SplitDict::SplitDict(DictKey key, FieldProperties props,
                     std::vector<SplitInput> inputs, size_t parts,
                     const Target& target, const MergeProgress& progress)
  : _key{key},
    _meta{key.id, props.index_features},
    _props{props},
    _inputs{std::move(inputs)},
    _wanted{parts},
    _samples(_inputs.size()),
    _target{target},
    _progress{progress},
    _docs{target.docs, PrecomputedDocsCount(_inputs)},
    _terms{absl::c_accumulate(_inputs, uint64_t{0},
                              [](uint64_t terms, const SplitInput& input) {
                                return terms + input.terms->size();
                              })},
    _volume{absl::c_accumulate(_inputs, uint64_t{0},
                               [](uint64_t volume, const SplitInput& input) {
                                 return volume + TermVolume(*input.terms);
                               })},
    _key_width{CommonKeyWidth(_inputs)} {}

SplitDict::~SplitDict() {
  for (size_t part = 0; part != _parts.size(); ++part) {
    ReleasePart(part);
  }
}

void SplitDict::Sample(size_t input) {
  const auto& terms = *_inputs[input].terms;
  const uint64_t step =
    std::max<uint64_t>(1, _terms / (kSamplesPerPart * _wanted));
  const uint64_t offset =
    step * (2 * input + 1) / (2 * static_cast<uint64_t>(_inputs.size()));
  auto& samples = _samples[input];
  terms.SampleKeys(
    step, offset, [&](bytes_view before, bytes_view head, uint64_t weight) {
      samples.push_back({
        .key = bstring{head.substr(0, CommonPrefixLength(before, head) + 1)},
        .terms = weight,
      });
    });
}

void SplitDict::Cut() {
  struct Weighted {
    bytes_view key;
    size_t input;
    double weight;
  };
  std::vector<Weighted> samples;
  double total = 0;
  for (size_t i = 0; i != _inputs.size(); ++i) {
    for (const auto& sample : _samples[i]) {
      const auto weight = static_cast<double>(sample.terms);
      samples.push_back({.key = sample.key, .input = i, .weight = weight});
      total += weight;
    }
  }
  absl::c_sort(samples, [](const Weighted& lhs, const Weighted& rhs) {
    return lhs.key < rhs.key;
  });
  const auto target = [&](size_t part) {
    return total * static_cast<double>(part) / static_cast<double>(_wanted);
  };
  std::vector<double> last(_inputs.size());
  double passed = 0;
  double halves = 0;
  size_t part = 1;
  for (size_t i = 0; i != samples.size() && part < _wanted;) {
    const auto key = samples[i].key;
    auto end = i;
    double own = 0;
    for (; end != samples.size() && samples[end].key == key; ++end) {
      own += last[samples[end].input];
    }
    const double before = passed - halves + own / 2;
    if (before >= target(part)) {
      _cuts.emplace_back(key);
      while (part < _wanted && before >= target(part)) {
        ++part;
      }
    }
    for (; i != end; ++i) {
      const auto& sample = samples[i];
      passed += sample.weight;
      halves += (sample.weight - last[sample.input]) / 2;
      last[sample.input] = sample.weight;
    }
  }
  _samples = {};
  _parts.resize(_cuts.size() + 1);
}

void SplitDict::Train() {
  if (Stride(_key_width) != 0) {
    return;
  }
  _fsst = term_dict::TrainDictFsst(*MakeTerms(0));
}

void SplitDict::SampleTerms(
  uint64_t bytes,
  absl::FunctionRef<void(std::span<const bytes_view>)> visit) const {
  const uint64_t share = bytes / _inputs.size();
  for (const auto& input : _inputs) {
    input.terms->SampleTerms(share, visit);
  }
}

std::unique_ptr<SplitTerms> SplitDict::MakeTerms(size_t part) const {
  return Resolve(_target.order,
                 [&]<MergedDocOrder Order>() -> std::unique_ptr<SplitTerms> {
                   return std::make_unique<PartTerms<MergedPostingsOf<Order>>>(
                     *this, part, _progress);
                 });
}

std::unique_ptr<MergeItem> SplitDict::StartPart(size_t index,
                                                uint32_t ordinal_bytes) {
  auto& part = _parts[index];
  SDB_ASSERT(!part.writer);
  part.files = std::make_unique<FileTracker>(
    _target.fs, _target.root,
    absl::StrCat(_key.id, "_", static_cast<uint32_t>(_key.member), "_", index));
  part.terms = MakeTerms(index);
  const FlushState state{
    .tracker = *part.files,
    .norms = _target.norms,
    .scorer = _target.scorer,
    .doc_count = _target.docs,
    .index_features = _props.index_features,
  };
  part.writer = std::make_unique<term_dict::DictPart>(
    state, *part.terms, Stride(_key_width), _fsst, _docs, ordinal_bytes,
    index == 0);
  return std::make_unique<FunctionItem>([this, index, &writer = *part.writer] {
    if (writer.Step(PostingsStepBudget())) {
      return true;
    }
    HoldPart(index);
    return false;
  });
}

void SplitDict::HoldPart(size_t index) noexcept {
  auto& part = _parts[index];
  if (!_target.memory || part.held != 0) {
    return;
  }
  part.held = part.writer->RetainedBytes();
  _target.memory->Hold(part.held);
  if (!_docs_held.exchange(true, std::memory_order_relaxed)) {
    _target.memory->Hold(_docs.Bytes());
  }
}

void SplitDict::Release() noexcept {
  _docs.Release();
  _fsst = {};
  if (_target.memory && _docs_held.exchange(false, std::memory_order_relaxed)) {
    _target.memory->Release(_docs.Bytes());
  }
}

void SplitDict::ReleasePart(size_t index) noexcept {
  auto& part = _parts[index];
  if (part.held != 0) {
    _target.memory->Release(std::exchange(part.held, 0));
  }
  part.writer.reset();
  part.terms.reset();
  if (part.files) {
    part.files->Remove();
    part.files.reset();
  }
}

}  // namespace irs
