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

#include "iresearch/index/merge/term_ranges.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <atomic>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/main/database.hpp>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_ranges.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

uint64_t NextSinkId() noexcept {
  static std::atomic_uint64_t gNext{0};
  return gNext.fetch_add(1, std::memory_order_relaxed);
}

std::vector<duckdb::shared_ptr<TermKeys>> KeysOf(
  std::span<const TermRangeMerge::Input> inputs) {
  std::vector<duckdb::shared_ptr<TermKeys>> keys;
  keys.reserve(inputs.size());
  for (const auto& input : inputs) {
    keys.emplace_back(duckdb::make_shared_ptr<TermKeys>(*input.terms));
  }
  return keys;
}

bool Ranged(IndexFeatures features,
            std::span<const TermRangeMerge::Input> inputs) noexcept {
  if (!IsSubsetOf(IndexFeatures::Ranges, features) || inputs.empty()) {
    return false;
  }
  const auto width = inputs.front().terms->key_width;
  return width != 0 && width <= term_dict::kMaxStride &&
         absl::c_all_of(inputs, [&](const TermRangeMerge::Input& input) {
           return input.terms->key_width == width;
         });
}

template<typename Postings>
class TermRangeWriter {
 public:
  TermRangeWriter(std::span<const TermRangeMerge::Input> sources,
                  std::span<const duckdb::shared_ptr<TermKeys>> keys,
                  const FieldProperties& props,
                  const TermRangeMerge::Target& target, FileTracker& files,
                  const MergeProgress& progress, term_dict::RangeWriter* ranges)
    : _sources{sources},
      _keys{keys},
      _inputs(sources.size()),
      _props{props},
      _postings{progress},
      _terms{props.index_features},
      _ranges{ranges} {
    const FlushState state{
      .tracker = files,
      .norms = target.norms,
      .scorer = target.scorer,
      .doc_count = target.doc_count,
      .index_features = props.index_features,
    };
    _writer.Prepare(state);
    _writer.BeginField(props);
    if (_ranges) {
      _ranges->Begin(_writer, target.doc_count, props.index_features);
    }
  }

  bool Consume(std::span<const duckdb::PresortedRun> runs) {
    for (const auto& run : runs) {
      const auto i = static_cast<size_t>(run.input);
      SDB_ENSURE(i < _inputs.size(), "TermRangeWriter: run of input ", i,
                 " of ", _inputs.size());
      Position(i, run.begin);
      for (uint64_t k = 0; k != run.count; ++k) {
        Entry(i);
      }
      _inputs[i].next = run.begin + run.count;
    }
    return !_postings.Aborted();
  }

  bool Finish() {
    if (_open) {
      Close();
    }
    if (_ranges) {
      _ranges->Seal();
    }
    _writer.EndField();
    _writer.FinishPart();
    return !_postings.Aborted();
  }

  const bitset& Docs() const noexcept { return _writer.Docs(); }

  TermPartWriter& Terms() noexcept { return _terms; }

 private:
  struct InputState {
    SeekTermIterator::ptr it;
    TermPostings::ptr postings;
    const DocRemap* remap = nullptr;
    uint64_t next = 0;
    uint64_t group = 0;
  };

  void Position(size_t i, uint64_t row) {
    auto& input = _inputs[i];
    if (input.it) {
      SDB_ENSURE(input.next == row, "TermRangeWriter: input ", i,
                 " continues at row ", row, " instead of ", input.next);
      return;
    }
    input.it = _sources[i].terms->iterator();
    input.remap = _sources[i].remap;
    _keys[i]->SeekBefore(*input.it, row);
  }

  bytes_view Advance(size_t i) {
    auto& it = *_inputs[i].it;
    const bool next = it.next();
    SDB_ENSURE(next, "TermRangeWriter: input ", i, " ran out of terms");
    return it.value();
  }

  void Entry(size_t i) {
    if (_open) {
      if (_inputs[i].group == _groups) {
        Close();
      } else {
        const auto term = Advance(i);
        if (term == _current) {
          Join(i);
          return;
        }
        SDB_ASSERT(term > _current);
        Close();
        Open(i, term);
        return;
      }
    }
    Open(i, Advance(i));
  }

  void Open(size_t i, bytes_view term) {
    ++_groups;
    _current = term;
    _mask.clear();
    Join(i);
    _open = true;
  }

  void Join(size_t i) {
    _inputs[i].group = _groups;
    _mask.emplace_back(i);
  }

  void Close() {
    _open = false;
    if (_postings.Aborted()) {
      return;
    }
    _postings.Reset(_inputs, _mask, _props.index_features);
    PostingMeta meta;
    _writer.Write(_postings, meta, _ranges ? _ranges->Tee() : DocTee{});
    if (meta.docs_count != 0) {
      _terms.Add(_current, meta);
      if (_ranges) {
        _ranges->Add(_current, meta);
      }
    }
  }

  std::span<const TermRangeMerge::Input> _sources;
  std::span<const duckdb::shared_ptr<TermKeys>> _keys;
  std::vector<InputState> _inputs;
  FieldProperties _props;
  PostingsWriter _writer;
  Postings _postings;
  TermPartWriter _terms;
  term_dict::RangeWriter* _ranges;
  std::vector<size_t> _mask;
  bytes_view _current;
  uint64_t _groups = 0;
  bool _open = false;
};

}  // namespace

TermRangeSink::TermRangeSink(FileTracker& tracker,
                             duckdb::DatabaseInstance& db,
                             IndexFeatures features)
  : _part_fs{db.GetInternalFileSystem()},
    _part_root{absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "merge/",
                            NextSinkId())} {
  PostingsWriter::PrepareOutputs(_out, {
                                         .tracker = tracker,
                                         .doc_count = 0,
                                         .index_features = features,
                                       });
}

std::unique_ptr<FileTracker> TermRangeSink::PartFiles(DictKey key,
                                                      size_t part) const {
  return std::make_unique<FileTracker>(
    _part_fs, _part_root,
    absl::StrCat(key.id, "_", static_cast<uint32_t>(key.member), "_", part));
}

TermRangeMerge::TermRangeMerge(DictKey key, FieldProperties props,
                               std::vector<Input> inputs, MergedDocOrder order,
                               const MergeProgress& progress, size_t parts,
                               const Target& target,
                               const MergeWorkers& workers)
  : _key{key},
    _props{props},
    _inputs{std::move(inputs)},
    _keys{KeysOf(_inputs)},
    _merge{duckdb::vector<duckdb::shared_ptr<duckdb::PresortedMergeInput>>(
      _keys.begin(), _keys.end())},
    _target{target},
    _progress{progress},
    _order{order},
    _ranged{Ranged(_props.index_features, _inputs)},
    _docs(bitset::bits_to_words(target.doc_count + doc_limits::min())) {
  _merge.Partition(parts, true, &workers.scheduler, workers.threads,
                   MergeAccount(workers));
  for (size_t p = 1; p < _merge.PartitionCount(); ++p) {
    for (size_t i = 0; i != _keys.size(); ++i) {
      if (const auto row = _merge.PartitionBegin(p, i);
          row != 0 && row < _keys[i]->Count()) {
        _keys[i]->AddAnchor(row - 1);
      }
    }
  }
  _parts = std::vector<Part>(_merge.PartitionCount());
}

TermRangeMerge::~TermRangeMerge() {
  for (auto& part : _parts) {
    if (part.files) {
      part.files->Remove();
    }
  }
}

TermRangeMerge* FindTermRange(
  std::span<const std::unique_ptr<TermRangeMerge>> ranges,
  DictKey key) noexcept {
  const auto it = absl::c_find_if(
    ranges, [&](const auto& range) { return range->Key() == key; });
  return it == ranges.end() ? nullptr : it->get();
}

uint64_t TermVolume(const TermReader& terms) noexcept {
  return std::max(terms.total_term_freq(), uint64_t{terms.docs_count()});
}

uint64_t TermRangeMerge::Volume() const {
  return absl::c_accumulate(_inputs, uint64_t{0},
                            [](uint64_t volume, const Input& input) {
                              return volume + TermVolume(*input.terms);
                            });
}

bool TermRangeMerge::MergePart(size_t part) {
  SDB_ASSERT(part < _parts.size());
  switch (_order) {
    case MergedDocOrder::Concatenated:
      return WritePart<CompoundPostings>(part);
    case MergedDocOrder::Interleaved:
      return WritePart<SortedPostings>(part);
    case MergedDocOrder::Permuted:
      return WritePart<ReorderedPostings>(part);
  }
  SDB_UNREACHABLE();
}

template<typename Postings>
bool TermRangeMerge::WritePart(size_t index) {
  SDB_ASSERT(_target.sink);
  auto& part = _parts[index];
  part.files = _target.sink->PartFiles(_key, index);
  TermRangeWriter<Postings> writer{_inputs,
                                   _keys,
                                   _props,
                                   _target,
                                   *part.files,
                                   _progress,
                                   _ranged ? &part.ranges : nullptr};
  const auto state = _merge.BeginMerge(index);
  duckdb::vector<duckdb::PresortedRun> runs;
  while (!state->Done()) {
    if (!NextTermRuns(_merge, *state, runs, _progress, _key.id) ||
        !writer.Consume(runs)) {
      return false;
    }
  }
  if (!writer.Finish()) {
    return false;
  }
  auto& terms = writer.Terms();
  part.out.term_count = terms.Count();
  part.out.total_doc_freq = terms.TotalDocFreq();
  part.out.total_term_freq = terms.TotalTermFreq();
  part.out.inline_bytes = terms.InlineBytes();
  part.terms = std::move(terms).TakeTerms();
  part.terms.shrink_to_fit();
  const auto& docs = writer.Docs();
  absl::MutexLock lock{&_target.sink->Mutex()};
  SDB_ASSERT(docs.words() <= _docs.size());
  for (size_t w = 0; w != docs.words(); ++w) {
    _docs[w] |= docs.data()[w];
  }
  part.done = true;
  for (; _appended != _parts.size() && _parts[_appended].done; ++_appended) {
    auto& next = _parts[_appended];
    if (next.out.term_count != 0) {
      const auto& files = *next.files;
      const auto open = [&](std::string_view ext, uint8_t kind)
        -> duckdb::shared_ptr<duckdb::InputFile> {
        if ((files.Kinds() & kind) == 0) {
          return nullptr;
        }
        return files.Fs().OpenInputFile(
          files.Fs().JoinPath(files.Root(), FileName(files.Name(), ext)),
          duckdb::MappedFileAccess::SEQUENTIAL);
      };
      const auto doc = open(PostingsWriter::kDocExt, kDocFile);
      const auto pos = open(PostingsWriter::kPosExt, kPosFile);
      const auto pay = open(PostingsWriter::kPayExt, kPayFile);
      next.out.bases = AppendPostings(_target.sink->Outputs(), doc.get(),
                                      pos.get(), pay.get());
    }
    next.files->Remove();
    next.files.reset();
  }
  return true;
}

std::vector<TermPart> TermRangeMerge::Parts() const {
  SDB_ASSERT(_appended == _parts.size());
  std::vector<TermPart> parts;
  parts.reserve(_parts.size());
  for (const auto& part : _parts) {
    auto& out = parts.emplace_back(part.out);
    out.terms = part.terms;
    out.ranges = _ranged ? &part.ranges : nullptr;
  }
  return parts;
}

void TermRangeMerge::ReleaseParts() noexcept {
  for (auto& part : _parts) {
    part.terms.clear();
    part.terms.shrink_to_fit();
    part.ranges.Clear();
  }
  _docs.clear();
  _docs.shrink_to_fit();
}

uint64_t TermRangeMerge::DocCount() const noexcept {
  return math::Popcount(_docs.begin(), _docs.end());
}

}  // namespace irs
