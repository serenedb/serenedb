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

#include <cstddef>
#include <cstdint>
#include <iresearch/common/types/value.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/merge/merge_profile.hpp>
#include <iresearch/index/merge/merge_progress.hpp>
#include <iresearch/index/merge/sort_spec.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/main/client_context.hpp>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "index_dir.hpp"

namespace tests::merge {

inline constexpr irs::field_id kIdField = 1;
inline constexpr irs::field_id kTextField = 2;
inline constexpr irs::field_id kTagField = 3;
inline constexpr irs::field_id kNormField = 4;
inline constexpr irs::field_id kMixedField = 5;
inline constexpr irs::field_id kFirstColumn = 100;

std::span<const std::string_view> Words();

std::vector<duckdb::LogicalType> ColumnTypes();

class Generator {
 public:
  explicit Generator(uint64_t seed) : _rng{seed} {}

  size_t Uniform(size_t lo, size_t hi);

  bool Coin(double p);

  std::string Text(size_t max_words);

  duckdb::Value Value(const duckdb::LogicalType& type);

 private:
  std::mt19937_64 _rng;
};

struct SegmentShape {
  size_t docs = 0;
  double delete_ratio = 0;
  double null_ratio = 0;
  std::vector<size_t> columns;
  irs::IndexFeatures mixed = irs::IndexFeatures::None;
  bool has_tag = true;
  bool has_norm_field = true;
  double norm_ratio = 1;
};

struct GeneratedDoc {
  std::string key;
  std::string text;
  std::optional<std::string> tag;
  std::optional<std::string> normed;
  std::string_view mixed;
  std::vector<std::optional<duckdb::Value>> values;
};

class OwnedSegment final : private irs::WrittenSegment,
                           public irs::SegmentView {
 public:
  explicit OwnedSegment(irs::WrittenSegment written);

  const irs::WrittenSegment& Written() const noexcept { return *this; }
};

using SegmentPtr = std::shared_ptr<const OwnedSegment>;

SegmentPtr Own(irs::WrittenSegment written);
SegmentPtr Own(std::optional<irs::WrittenSegment> merged);

class Writer {
 public:
  Writer(tests::IndexDir dir, tests::IndexOptions options)
    : _dir{std::move(dir)}, _options{std::move(options)} {}

  irs::SegmentSession Session() const { return _dir.Session(_options); }

  void Commit(irs::SegmentSession& session) const { _dir.Commit(session); }

  tests::Reader GetSnapshot() const { return _dir.Read(); }

  size_t Compact(const irs::CompactionPolicy& policy,
                 const irs::MergeWriter::FlushProgress& progress = {}) const {
    return _dir.Merge(policy, _options, progress);
  }

  const tests::IndexDir& Dir() const noexcept { return _dir; }
  const tests::IndexOptions& Options() const noexcept { return _options; }

 private:
  tests::IndexDir _dir;
  tests::IndexOptions _options;
};

tests::IndexOptions WriterOptions(uint32_t row_group_size,
                                  irs::ColumnOptionsProvider columns,
                                  std::vector<irs::SortKey> sort = {},
                                  irs::AnnFieldsByColumn anns = {});

std::unique_ptr<Writer> OpenWriter(const tests::IndexDir& dir,
                                   tests::IndexOptions options);

void WriteValue(irs::SegmentWriter::Batch& doc, irs::field_id id,
                const duckdb::LogicalType& type, const duckdb::Value& value);

void RemoveTerms(const Writer& writer, irs::field_id field,
                 std::span<const std::string> terms);

int CompareKeyValues(const duckdb::Value& lhs, const duckdb::Value& rhs,
                     const irs::SortKey& key);

std::vector<GeneratedDoc> GenerateDocs(Generator& gen,
                                       const SegmentShape& shape,
                                       size_t& next_id);

void SortDocs(std::vector<GeneratedDoc>& docs, const SegmentShape& shape,
              const std::vector<irs::SortKey>& spec);

void InsertDocs(const Writer& writer, const SegmentShape& shape,
                std::span<const GeneratedDoc> docs);

void WriteSegment(const Writer& writer, Generator& gen,
                  const SegmentShape& shape, size_t& next_id,
                  const std::vector<irs::SortKey>* sort = nullptr);

SegmentShape RandomShape(Generator& gen);
SegmentShape RandomShape(Generator& gen, uint64_t seed);

irs::ColumnOptions SketchedColumns(irs::field_id id);

std::vector<const irs::SegmentView*> Segments(const tests::Reader& reader);

tests::IndexDir MemoryDir();

SegmentPtr MergeInto(const tests::IndexDir& out,
                     std::span<const irs::SegmentView* const> inputs,
                     const irs::SegmentWriterOptions& options,
                     size_t threads = 1,
                     const irs::MergeProgress& progress = {},
                     irs::MergeProfile* profile = nullptr,
                     bool presorted = true);

SegmentPtr MergeInto(duckdb::ClientContext& context, const tests::IndexDir& out,
                     std::span<const irs::SegmentView* const> inputs,
                     const irs::SegmentWriterOptions& options,
                     const irs::MergeProgress& progress = {});

struct PlannedMerge {
  uint64_t id = 0;
  irs::FileTracker* tracker = nullptr;
  irs::SegmentWriterOptions options;
};

PlannedMerge PlanMerge(const tests::IndexDir& out,
                       const irs::SegmentWriterOptions& options);

SegmentPtr OpenMerged(const tests::IndexDir& out, const PlannedMerge& planned,
                      irs::MergePlan& plan);

std::shared_ptr<const irs::SegmentView> AllDeleted(
  const irs::SegmentView& segment);
std::shared_ptr<const irs::SegmentView> WithEmptyMask(
  const irs::SegmentView& segment);

class MaskedSegment final : private irs::WrittenSegment,
                            public irs::SegmentView {
 public:
  MaskedSegment(uint32_t docs, uint64_t every);
};

struct ColumnlessBase {
  std::shared_ptr<const irs::Segment> segment;
};

class WithoutColumnStore final : private ColumnlessBase,
                                 public irs::SegmentView {
 public:
  explicit WithoutColumnStore(const irs::SegmentView& source);
};

}  // namespace tests::merge
