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

#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/index/inverter/fields_inverter.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <memory>
#include <vector>

#include "token_sink_utils.hpp"

namespace tests {

inline bool InvertTokens(irs::FieldInverter& inverter, irs::doc_id_t doc,
                         irs::TokenBatch& batch, bool ends_value) {
  const irs::DocRun runs[1] = {{doc, batch.count}};
  return inverter.InvertBlock(batch, {{runs, 1}, !ends_value});
}

template<typename InsertBlockFn>
class InsertSink final : public irs::TokenConsumer {
 public:
  InsertSink(irs::TokenLayout layout, InsertBlockFn& insert_block)
    : layout{layout}, _insert_block(insert_block) {
    writer.Bind(*this, nullptr);
  }

  void Consume(irs::TokenBatch& batch, irs::DocRuns runs) final {
    _ok = _ok && _insert_block(batch, runs);
  }

  bool ok() const noexcept { return _ok; }

  irs::LocalBudget budget;
  duckdb::Allocator allocator =
    irs::DuckAllocator(irs::TrackedAllocator<>{budget});
  irs::TokenSink writer{allocator};
  irs::TokenLayout layout;

 private:
  InsertBlockFn& _insert_block;
  bool _ok = true;
};

template<typename FieldT, typename InsertBlockFn>
bool InsertFieldImpl(irs::doc_id_t doc, FieldT&& field,
                     InsertBlockFn&& insert_block) {
  auto& analyzer = field.GetTokens();
  const auto layout = irs::LayoutFromFeatures(field.GetIndexFeatures());
  InsertSink<InsertBlockFn> sink{layout, insert_block};
  analyzer.Fill(tests::ToStringT(field.Value()), doc, sink.writer,
                {sink.layout});
  sink.writer.Finish();
  return sink.ok();
}

template<typename FieldT>
bool InsertFieldTokens(const irs::SegmentWriter::Batch& batch,
                       irs::doc_id_t doc, FieldT&& field) {
  return batch.WithTokens(
    field.Id(), irs::StringLayout::kStrings, field.GetIndexFeatures(), nullptr,
    [&](irs::FieldInverter& fld, irs::TokenSink& w) {
      fld.Configure(field.GetTokens().Traits());
      field.GetTokens().Fill(tests::ToStringT(field.Value()), doc, w,
                             {fld.Layout()});
    });
}

template<typename FieldT>
bool InsertField(const irs::SegmentWriter::Batch& batch, irs::doc_id_t doc,
                 FieldT&& field) {
  if constexpr (requires { field.InsertBlockInto(batch, doc); }) {
    return field.InsertBlockInto(batch, doc);
  } else {
    return InsertFieldTokens(batch, doc, field);
  }
}

template<typename FieldT>
bool InsertField(const irs::SegmentWriter::Batch& batch, FieldT&& field) {
  return InsertField(batch, batch.DocId(), field);
}

template<typename FieldT>
bool InsertField(irs::SegmentWriter& writer, irs::doc_id_t doc,
                 FieldT&& field) {
  return writer.WithField(
    field.Id(), irs::StringLayout::kStrings, field.GetIndexFeatures(),
    [&](irs::FieldInverter& fld) {
      fld.Configure(field.GetTokens().Traits());
      return InsertFieldImpl(doc, field,
                             [&](irs::TokenBatch& batch, auto& runs) {
                               return fld.InvertBlock(batch, runs);
                             });
    });
}

template<typename FieldT>
bool InsertField(const irs::SegmentWriter::Batch& batch, FieldT* field) {
  return InsertField(batch, *field);
}

template<typename Iterator>
bool InsertFields(const irs::SegmentWriter::Batch& batch, irs::doc_id_t doc,
                  Iterator begin, Iterator end) {
  for (; batch && begin != end; ++begin) {
    InsertField(batch, doc, *begin);
  }
  return static_cast<bool>(batch);
}

template<typename Iterator>
bool InsertFields(const irs::SegmentWriter::Batch& batch, Iterator begin,
                  Iterator end) {
  return InsertFields(batch, batch.DocId(), begin, end);
}

}  // namespace tests
