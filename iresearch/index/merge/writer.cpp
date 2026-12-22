////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/index/merge/writer.hpp"

#include <absl/cleanup/cleanup.h>

#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/field_sink.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/piece_fields.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/work.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/index/merge/merged_terms.tpp"
#include "iresearch/index/merge/norms_unit.hpp"
#include "iresearch/index/merge/postings_unit.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {
namespace {

const MergeProgress kProgressNoop = [] { return true; };

uint32_t PrepareInputs(MergeDocMap& inputs, MergedFieldMap& fields,
                       IndexFeatures& index_features,
                       const IndexFieldOptions* field_options) {
  uint32_t docs = 0;
  for (auto& input : inputs) {
    const auto& reader = *input.reader;
    SDB_ENSURE(reader.LiveDocs() <= doc_limits::kMaxDocs - docs,
               "a merge into one segment of more than ", doc_limits::kMaxDocs,
               " documents");
    input.remap.base_id = docs;
    if (reader.HasDeletes()) {
      const auto remap = RemapDocs(input);
      while (remap->Step()) {
      }
    }
    docs += reader.LiveDocs();
    ComputeFieldMeta(fields, index_features, reader, field_options);
  }
  return docs;
}

MergedNormIdMap MergeNorms(SegmentNormsWriter& norms,
                           std::span<const MergeSource> sources,
                           const MergedFieldMap& fields,
                           const IndexFieldOptions* field_options) {
  SDB_ASSERT(field_options);
  MergedNormIdMap out;
  for (const auto& [id, field] : fields) {
    const auto& strings =
      field.members[static_cast<size_t>(DictMember::Strings)];
    if (!strings.present ||
        !IsSubsetOf(IndexFeatures::Norm, strings.features) ||
        !HasNormColumn(sources, id)) {
      continue;
    }
    const auto out_id = field_options->GetNormColumnId(id);
    SDB_ENSURE(field_limits::valid(out_id),
               "MergeNorms: GetNormColumnId did not mint a valid id for field ",
               id);
    const auto item =
      MergeNormColumn(norms.Stream(out_id), id, sources, nullptr);
    while (item->Step()) {
    }
    out.emplace(id, out_id);
  }
  return out;
}

void WriteFields(FieldSink& field_writer, const FlushState& flush_state,
                 CompoundFieldIterator<CompoundPostings>& fields,
                 const MergedNormIdMap& merged_norm_ids, uint64_t keyed_dicts) {
  field_writer.prepare(flush_state, keyed_dicts);
  while (fields.Next()) {
    const auto& meta = fields.Meta();
    if (!IsTermMember(meta.dict.member)) {
      if (auto& terms = fields.iterator(); terms.next()) {
        SDB_ASSERT(terms.value() == kSlotTerm);
        field_writer.WriteSlot(meta.id, meta.dict, terms.postings());
      }
      continue;
    }
    fields.SetProperties(
      MergedFieldProperties(meta.id, meta.index_features, merged_norm_ids));
    field_writer.write(meta.dict, fields);
  }
  field_writer.end();
  SDB_ASSERT(!fields.Aborted());
}

}  // namespace

WrittenSegment OpenMerged(
  const std::shared_ptr<const SegmentDirectory>& directory,
  FileTracker& tracker, uint64_t id, MergePlan& plan) {
  if (plan.Docs() == 0) {
    return {};
  }
  return {.segment = OpenWritten(directory, tracker, id, plan.Docs(),
                                 plan.TakeColumns(), plan.TakeInputs(), {})};
}

std::optional<WrittenSegment> MergeSegments(
  const std::shared_ptr<const SegmentDirectory>& directory, uint64_t id,
  MergeDocMap& doc_map, const SegmentWriterOptions& options,
  const MergeProgress& progress, MergeProfile* profile, bool presorted) {
  FileTracker tracker{directory->Fs(), directory->Root(), FileName(id), 0,
                      directory->Released()};
  const absl::Cleanup remove = [&] { tracker.Remove(); };
  MergePlan plan{directory, tracker, doc_map, options, progress, presorted};
  const absl::Cleanup report = [&]() noexcept {
    if (profile) {
      *profile = plan.Profile();
    }
  };
  if (!RunStages(plan, options.workers ? *options.workers : kSerialWorkers)) {
    return std::nullopt;
  }
  return OpenMerged(directory, tracker, id, plan);
}

MergeWriter::MergeWriter(std::shared_ptr<const SegmentDirectory> directory,
                         const SegmentWriterOptions& options)
  : _directory{std::move(directory)}, _options{options} {}

void MergeWriter::Reset(std::span<const SegmentView> sources) {
  _readers.reserve(_readers.size() + sources.size());
  for (const auto& source : sources) {
    _readers.emplace_back(source);
  }
}

WrittenSegment MergeWriter::FlushPiece(uint64_t id) {
  FileTracker tracker{_directory->Fs(), _directory->Root(), FileName(id)};
  const absl::Cleanup remove = [&] { tracker.Remove(); };
  const auto* field_options = _options.field_options;
  MergedFieldMap fields;
  IndexFeatures index_features{IndexFeatures::None};
  const auto docs =
    PrepareInputs(_readers, fields, index_features, field_options);
  if (docs == 0) {
    return {};
  }

  const auto sources = MergeSources(_readers);
  SegmentNormsWriter norms_writer{tracker};
  const auto merged_norm_ids =
    MergeNorms(norms_writer, sources, fields, field_options);
  auto norms = norms_writer.Commit(docs);
  auto& buffers = _directory->Buffers();
  auto reader = std::make_shared<SegmentReader>(
    buffers, ConcatInMemory(buffers, sources, field_options));
  PieceFieldWriter field_writer{*reader, /*compaction=*/true};
  const FlushState state{
    .tracker = tracker,
    .doc_count = docs,
    .index_features = index_features,
  };
  CompoundFieldIterator<CompoundPostings> field_itr{_readers, kProgressNoop,
                                                    field_options};
  WriteFields(field_writer, state, field_itr, merged_norm_ids,
              KeyedDicts(fields));
  return MakePiece(tracker, id, docs, std::move(reader), std::move(norms.norms),
                   field_writer.TakePostings(), nullptr);
}

}  // namespace irs
