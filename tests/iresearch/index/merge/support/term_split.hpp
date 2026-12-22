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

#include <absl/algorithm/container.h>
#include <absl/container/flat_hash_map.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include "iresearch/io/files/memory_file_system.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/work.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/merge/term_split.hpp"
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/host.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index/merge/support/segment_dump.hpp"
#include "tests/iresearch/index/merge/support/segment_gen.hpp"
#include "tests/iresearch/insert_field.hpp"

namespace tests::merge {

inline constexpr irs::field_id kKey = kFirstColumn;

inline constexpr size_t kDocs = 2500;

inline std::string Key(std::string_view prefix, size_t n) {
  return absl::StrCat(prefix, absl::Dec(n, absl::kZeroPad6));
}

inline char Letter(size_t n) { return static_cast<char>('a' + n % 26); }

inline int64_t KeyOf(size_t row) {
  return static_cast<int64_t>(row * 7919 % 1000003);
}

inline absl::flat_hash_map<irs::field_id, size_t> TermParts(
  const irs::MergePlan& plan) {
  absl::flat_hash_map<irs::field_id, size_t> parts;
  for (const auto& unit : plan.Units()) {
    if (unit.kind == irs::MergeUnitKind::TermPart) {
      ++parts[unit.id];
    }
  }
  return parts;
}

inline std::vector<std::string> MergePartFiles() {
  std::vector<std::string> files;
  Host::Get().MemoryFiles().ListFiles(
    absl::StrCat(duckdb::MemoryFileSystem::PREFIX, "merge"),
    [&](const std::string& name, bool) { files.push_back(name); });
  return files;
}

class StepRecorder {
 public:
  irs::MergeProgress Progress() {
    return [this] {
      _calls.push_back(_step);
      return true;
    };
  }

  bool Drive(irs::MergePlan& plan) {
    irs::MergeStages stages{plan, plan.Threads()};
    while (const auto unit = stages.Pick()) {
      stages.Start(*unit);
      const auto item = unit->stage == irs::MergeStage::Prep
                          ? plan.StartPrepUnit(unit->unit)
                          : plan.StartUnit(unit->unit);
      for (bool more = true; more;) {
        _step = static_cast<int64_t>(_units.size());
        _units.push_back(*unit);
        more = item->Step();
      }
      _step = -1;
      if (item->Failed()) {
        return false;
      }
      stages.Finish(*unit);
    }
    return stages.Done();
  }

  size_t Calls() const noexcept { return _calls.size(); }

  size_t RestOfStep(size_t call) const {
    if (_calls[call] < 0) {
      return 0;
    }
    return static_cast<size_t>(
      absl::c_count(std::span{_calls}.subspan(call + 1), _calls[call]));
  }

  std::vector<size_t> CallsOf(
    absl::FunctionRef<bool(irs::StageUnit)> unit) const {
    std::vector<size_t> calls;
    for (size_t call = 0; call != _calls.size(); ++call) {
      if (_calls[call] >= 0 && unit(_units[_calls[call]])) {
        calls.push_back(call);
      }
    }
    return calls;
  }

  size_t LargestSteps(size_t count) const {
    std::vector<size_t> calls(_units.size());
    for (const auto step : _calls) {
      if (step >= 0) {
        ++calls[step];
      }
    }
    absl::c_sort(calls, std::greater{});
    calls.resize(std::min(count, calls.size()));
    return absl::c_accumulate(calls, size_t{0});
  }

 private:
  int64_t _step = -1;
  std::vector<int64_t> _calls;
  std::vector<irs::StageUnit> _units;
};

class TermSplitTest : public ::testing::Test {
 protected:
  void Open(std::vector<irs::SortKey> sort = {}) {
    _writer = OpenWriter(_dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE,
                                             SketchedColumns, std::move(sort)));
  }

  void AddSegments(size_t segments,
                   irs::IndexFeatures text_features =
                     irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                     irs::IndexFeatures::Offs | irs::IndexFeatures::Norm) {
    for (size_t s = 0; s != segments; ++s) {
      auto batch = _writer->Session();
      for (size_t n = 0; n != kDocs; ++n) {
        auto doc = batch.Insert();
        tests::StringField id{"id", Key(absl::StrCat("s", s, "-"), n)};
        id.id = kIdField;
        tests::InsertField(doc, id);
        tests::StringField tag{"tag", Key("tag", s * 700 + n * (s % 3 + 1))};
        tag.id = kTagField;
        tests::InsertField(doc, tag);
        const auto rare = (n * 31 + s * 7) % 20000;
        tests::TextField<std::string> text{
          "text",
          absl::StrCat("all word", n % 7, " word", n % 3, " ",
                       std::string(1, Letter(rare)), rare, " ",
                       std::string(1, Letter(n)), "x", n % 3),
          false, irs::IndexFeatures::Norm};
        text.id = kTextField;
        text.index_features = text_features;
        tests::InsertField(doc, text);
        WriteValue(doc, kKey, duckdb::LogicalType::BIGINT,
                   duckdb::Value::BIGINT(KeyOf(s * kDocs + n)));
      }
      _writer->Commit(batch);
    }
    std::vector<std::string> removed;
    for (size_t n = 0; n < kDocs; n += 3) {
      removed.emplace_back(Key("s1-", n));
    }
    RemoveTerms(*_writer, kIdField, removed);
  }

  std::vector<const irs::SegmentView*> Snapshot() {
    _reader = _writer->GetSnapshot();
    return Segments(_reader);
  }

  void AddKeySegment(std::span<const std::string> keys) {
    auto batch = _writer->Session();
    for (const auto& key : keys) {
      auto doc = batch.Insert();
      tests::StringField id{"id", key};
      id.id = kIdField;
      tests::InsertField(doc, id);
    }
    _writer->Commit(batch);
  }

  void ExpectBalancedCuts(std::vector<std::string> terms, size_t parts) {
    absl::c_sort(terms);
    const auto inputs = Snapshot();
    irs::DocRemap remap;
    std::vector<irs::SplitInput> split_inputs;
    for (const auto* input : inputs) {
      split_inputs.push_back({
        .terms = input->Field(kIdField),
        .remap = &remap,
        .segment = input,
      });
    }
    const irs::MergeProgress progress;
    irs::SplitDict split{
      {.id = kIdField, .member = irs::DictMember::Strings},
      irs::FieldProperties{.index_features = irs::IndexFeatures::None},
      std::move(split_inputs),
      parts,
      irs::SplitDict::Target{
        .fs = Host::Get().MemoryFiles(),
        .root = "",
        .norms = nullptr,
        .scorer = nullptr,
        .docs = 0,
        .order = irs::MergedDocOrder::Concatenated,
      },
      progress};
    for (size_t i = 0; i != inputs.size(); ++i) {
      split.Sample(i);
    }
    split.Cut();
    ASSERT_EQ(parts, split.PartCount());
    const auto mean =
      static_cast<double>(terms.size()) / static_cast<double>(parts);
    for (size_t p = 0; p != parts; ++p) {
      SCOPED_TRACE(testing::Message("part ") << p);
      const auto begin = irs::ViewCast<char>(split.PartBegin(p));
      const auto end = irs::ViewCast<char>(split.PartEnd(p));
      EXPECT_EQ(p == 0, begin.empty());
      EXPECT_EQ(p + 1 == parts, end.empty());
      if (p != 0) {
        EXPECT_LT(irs::ViewCast<char>(split.PartBegin(p - 1)), begin);
      }
      const auto first = absl::c_lower_bound(terms, begin);
      const auto last =
        end.empty() ? terms.end() : absl::c_lower_bound(terms, end);
      EXPECT_NEAR(mean, static_cast<double>(last - first), mean / 4);
    }
  }

  irs::MergePlan& MakePlan(const tests::IndexDir& out,
                           std::span<const irs::SegmentView* const> inputs,
                           const std::vector<irs::SortKey>* spec = nullptr,
                           const irs::MergeProgress& progress = {},
                           bool presorted = true,
                           irs::ScorerPtr scorer = nullptr,
                           const irs::IndexFieldOptions* options = nullptr) {
    _plan.reset();
    _merged = nullptr;
    _doc_map.clear();
    for (const auto* input : inputs) {
      _doc_map.emplace_back(input);
    }
    _planned = PlanMerge(
      out, {.scorer = scorer,
            .field_options = options != nullptr ? options : &_field_options,
            .sort = spec});
    return _plan.emplace(out.Directory(), *_planned.tracker, _doc_map,
                         _planned.options, progress, presorted);
  }

  SegmentPtr Merged(const tests::IndexDir& out) {
    if (!_merged && _plan) {
      _merged = OpenMerged(out, _planned, *_plan);
    }
    return _merged;
  }

  std::string MergedDifference(const tests::IndexDir& out,
                               const SegmentDump& expected) {
    const auto merged = Merged(out);
    if (merged == nullptr) {
      return "merged segment did not open";
    }
    return FirstDifference(expected, Dump(*merged));
  }

  tests::IndexDir _dir = MemoryDir();
  std::unique_ptr<Writer> _writer;
  tests::Reader _reader;
  irs::FunctionFieldOptions _field_options{
    SketchedColumns,
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  irs::MergeDocMap _doc_map;
  PlannedMerge _planned;
  SegmentPtr _merged;
  std::optional<irs::MergePlan> _plan;
};

}  // namespace tests::merge
