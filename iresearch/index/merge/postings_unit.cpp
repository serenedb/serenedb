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

#include "iresearch/index/merge/postings_unit.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merge_progress.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/index/merge/merged_terms.tpp"
#include "iresearch/index/path_fields.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"

namespace irs {
namespace {

template<typename Postings>
class FieldsWriter {
 public:
  FieldsWriter(const FlushState& flush_state, const MergeDocMap& inputs,
               const MergeProgress& progress,
               const MergedNormIdMap& merged_norm_ids, uint64_t keyed_dicts,
               std::span<const bstring> paths,
               std::span<const std::unique_ptr<SplitDict>> splits,
               PostingsInputs& postings)
    : _fields{inputs, progress},
      _merged_norm_ids{merged_norm_ids},
      _paths{paths},
      _splits{splits},
      _postings{postings} {
    _writer.prepare(flush_state, keyed_dicts);
  }

  bool Step(size_t parts) {
    SDB_ASSERT(!_done);
    SDB_ASSERT(!_fields.Aborted());
    if (_writer.Step(MergeStepBudget())) {
      return !_fields.Aborted();
    }
    _fields.ReleaseTerms();
    if (_written) {
      _written->Release();
      _written = nullptr;
    }
    if (_split) {
      return StepSplit(parts);
    }
    if (_ended) {
      _postings = _writer.TakePostings();
      _done = true;
      return false;
    }
    while (_fields.Next()) {
      const auto& meta = _fields.Meta();
      const auto key = _fields.Key();
      if (IsSubsetOf(IndexFeatures::Vec, meta.index_features)) {
        continue;
      }
      if (!IsTermMember(meta.dict.member)) {
        auto& terms = _fields.iterator();
        if (!terms.next()) {
          continue;
        }
        SDB_ASSERT(terms.value() == kSlotTerm);
        _writer.StartSlot(key.id, meta.dict, terms.postings());
        return true;
      }
      _fields.SetProperties(
        MergedFieldProperties(key.id, meta.index_features, _merged_norm_ids));
      if (_next_split != _splits.size() && _splits[_next_split]->Key() == key) {
        _split = _splits[_next_split++].get();
        SDB_ASSERT(_fields.key_width == _split->KeyWidth());
        _split_part = 0;
        _writer.StartSplit(meta.dict, _fields, _split->Fsst(), _split->Docs());
        return true;
      }
      _writer.Start(meta.dict, _fields);
      return true;
    }
    if (_fields.Aborted()) {
      return false;
    }
    SDB_ASSERT(_next_split == _splits.size());
    if (!_paths_reader && StartPaths()) {
      return true;
    }
    _writer.StartEnd();
    _ended = true;
    return true;
  }

 private:
  bool StartPaths() {
    _written_paths.reserve(_paths.size());
    for (const auto& head : _writer.Heads()) {
      AddWrittenPath(_written_paths, _paths, head.id);
    }
    _paths_reader.emplace(_written_paths);
    if (_written_paths.empty()) {
      return false;
    }
    _writer.Start(StringLayout::kStrings, *_paths_reader);
    return true;
  }

  bool StepSplit(size_t parts) {
    if (_split_part != 0) {
      _split->ReleasePart(_split_part - 1);
    }
    if (_split_part == _split->PartCount()) {
      _writer.StartEndSplit();
      _written = std::exchange(_split, nullptr);
      return true;
    }
    SDB_ASSERT(_next_part <= parts);
    if (_next_part == parts) {
      return false;
    }
    _writer.StartAppend(_split->Part(_split_part++));
    ++_next_part;
    return true;
  }

  CompoundFieldIterator<Postings> _fields;
  term_dict::FieldWriter _writer{/*compaction=*/true};
  const MergedNormIdMap& _merged_norm_ids;
  std::span<const bstring> _paths;
  std::vector<PathEntry> _written_paths;
  std::optional<PathsReader> _paths_reader;
  std::span<const std::unique_ptr<SplitDict>> _splits;
  PostingsInputs& _postings;
  SplitDict* _split = nullptr;
  SplitDict* _written = nullptr;
  size_t _next_split = 0;
  size_t _split_part = 0;
  size_t _next_part = 0;
  bool _ended = false;
  bool _done = false;
};

}  // namespace

FieldProperties MergedFieldProperties(field_id id, IndexFeatures features,
                                      const MergedNormIdMap& merged_norm_ids) {
  FieldProperties props{.index_features = features};
  if (IsSubsetOf(IndexFeatures::Norm, features)) {
    if (const auto it = merged_norm_ids.find(id); it != merged_norm_ids.end()) {
      props.norm = it->second;
    }
  }
  return props;
}

PostingsSteps WritePostings(const FlushState& flush_state,
                            const MergeDocMap& inputs, MergedDocOrder order,
                            const MergeProgress& progress,
                            const MergedNormIdMap& merged_norm_ids,
                            uint64_t keyed_dicts,
                            std::span<const bstring> paths,
                            std::span<const std::unique_ptr<SplitDict>> splits,
                            PostingsInputs& postings) {
  return Resolve(order, [&]<MergedDocOrder Order>() -> PostingsSteps {
    auto writer = std::make_unique<FieldsWriter<MergedPostingsOf<Order>>>(
      flush_state, inputs, progress, merged_norm_ids, keyed_dicts, paths,
      splits, postings);
    return [writer = std::move(writer)](size_t parts) {
      return writer->Step(parts);
    };
  });
}

}  // namespace irs
