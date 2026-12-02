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

std::vector<duckdb::shared_ptr<TermKeys>> KeysOf(
  std::span<const SplitInput> inputs) {
  std::vector<duckdb::shared_ptr<TermKeys>> keys;
  keys.reserve(inputs.size());
  for (const auto& input : inputs) {
    keys.push_back(duckdb::make_shared_ptr<TermKeys>(*input.terms));
  }
  return keys;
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
    const auto inputs = _dict.Inputs();
    const auto keys = _dict.Keys();
    for (size_t i = 0; i != inputs.size(); ++i) {
      _it.AddInput(*inputs[i].terms, *inputs[i].remap, *keys[i]);
    }
    _it.Range(_dict.Merge(), _part);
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

SplitDict::SplitDict(DictKey key, FieldProperties props,
                     std::vector<SplitInput> inputs, const Target& target,
                     const MergeProgress& progress)
  : _key{key},
    _meta{key.id, props.index_features},
    _props{props},
    _inputs{std::move(inputs)},
    _keys{KeysOf(_inputs)},
    _merge{duckdb::vector<duckdb::shared_ptr<duckdb::PresortedMergeInput>>(
      _keys.begin(), _keys.end())},
    _target{target},
    _progress{progress},
    _docs{target.docs},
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

void SplitDict::BeginPartition(size_t parts) {
  _partition = _merge.BeginPartition(parts, true);
}

void SplitDict::Sample(size_t input) const {
  _merge.Sample(*_partition, input);
}

void SplitDict::Split() const { _merge.Split(*_partition); }

void SplitDict::Locate(size_t input) const {
  _merge.Locate(*_partition, input);
}

size_t SplitDict::EndPartition() {
  _merge.EndPartition(*_partition);
  _partition.reset();
  _parts.resize(_merge.PartitionCount());
  return _parts.size();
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
    absl::StrCat(_key.id, "_", static_cast<uint32_t>(_key.member), "_",
                 index));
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
  return std::make_unique<FunctionItem>(
    [this, index, &writer = *part.writer] {
      if (writer.Step(kMergeStepRows)) {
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
    _target.memory->Hold(term_dict::SplitDocs::Bytes(_target.docs));
  }
}

void SplitDict::Release() noexcept {
  _docs.Release();
  _fsst = {};
  if (_target.memory && _docs_held.exchange(false, std::memory_order_relaxed)) {
    _target.memory->Release(term_dict::SplitDocs::Bytes(_target.docs));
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
