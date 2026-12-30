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

#include "tests/iresearch/formats/column/test_helpers.hpp"

#include <gtest/gtest.h>

#include "iresearch/formats/segment_file.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace tests {

std::unique_ptr<irs::ColWriter> MakeCsWriter(const IndexDir& dir,
                                             std::string_view segment_name) {
  return std::make_unique<irs::ColWriter>(dir.Tracker(segment_name));
}

std::unique_ptr<irs::SegmentReader> MakeCsReader(
  const IndexDir& dir, std::string_view segment_name) {
  if (!dir.Has(irs::FileName(segment_name, irs::kSegFile))) {
    return nullptr;
  }
  auto meta = dir.ReadMeta(segment_name);
  return std::make_unique<irs::SegmentReader>(
    irs::format_utils::OpenInput(dir.Fs(), dir.Root(),
                                 irs::FileName(segment_name, irs::kColFile),
                                 dir.Written(segment_name).Size(irs::kColFile),
                                 {}, duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta));
}

irs::SegmentReader OpenColReader(const IndexDir& dir,
                                 std::string_view segment_name) {
  auto meta = dir.Has(irs::FileName(segment_name, irs::kSegFile))
                ? dir.ReadMeta(segment_name)
                : irs::SegmentMeta{};
  return irs::SegmentReader{
    irs::format_utils::OpenInput(dir.Fs(), dir.Root(),
                                 irs::FileName(segment_name, irs::kColFile),
                                 dir.Written(segment_name).Size(irs::kColFile),
                                 {}, duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta)};
}

uint64_t ColCacheId(irs::SegmentReader& reader, const irs::ColumnReader& col) {
  irs::ReadContext ctx{reader};
  const auto segment =
    col.OpenSegment(col.Locate(0, irs::BlockWindow{}).block, ctx);
  return segment->cache_slot.cache_id;
}

irs::ColumnWriter& OpenBlobColumn(irs::ColWriter& w, irs::field_id id) {
  return w.OpenColumn(id, duckdb::LogicalType::BLOB);
}

namespace {

duckdb::Vector MakeOneRowBlobVector() {
  duckdb::Vector v{duckdb::LogicalType::BLOB, /*capacity=*/1};
  return v;
}

}  // namespace

void AppendBlob(irs::ColumnWriter& cw, irs::doc_id_t doc,
                irs::bytes_view payload) {
  SDB_ASSERT(irs::doc_limits::valid(doc));
  duckdb::Vector v = MakeOneRowBlobVector();
  auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
  slots[0] = duckdb::StringVector::AddStringOrBlob(
    v, reinterpret_cast<const char*>(payload.data()), payload.size());
  duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
  cw.Append(doc, v, /*count=*/1);
}

void AppendNullBlob(irs::ColumnWriter& cw, irs::doc_id_t doc) {
  SDB_ASSERT(irs::doc_limits::valid(doc));
  duckdb::Vector v = MakeOneRowBlobVector();
  duckdb::FlatVector::SetNull(v, 0, true);
  cw.Append(doc, v, /*count=*/1);
}

bool VisitBlobColumn(
  const irs::SegmentReader& cs_reader, const irs::ColumnReader& column,
  const std::function<bool(irs::doc_id_t, irs::bytes_view)>& visitor) {
  duckdb::Vector batch{duckdb::LogicalType::BLOB, STANDARD_VECTOR_SIZE};
  irs::ReadContext ctx{cs_reader};
  auto state = column.InitScan(ctx);
  for (uint64_t row_pos = 0; row_pos < column.RowCount();) {
    const auto take = std::min<duckdb::idx_t>(column.RowCount() - row_pos,
                                              STANDARD_VECTOR_SIZE);
    duckdb::FlatVector::ValidityMutable(batch).Reset(STANDARD_VECTOR_SIZE);
    column.ScanCount(state, batch, take, 0);
    const auto* slots = duckdb::FlatVector::GetData<duckdb::string_t>(batch);
    const auto& validity = duckdb::FlatVector::Validity(batch);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      if (!validity.RowIsValid(k)) {
        continue;
      }
      const irs::doc_id_t doc = row_pos + k;
      const auto& s = slots[k];
      const irs::bytes_view payload{
        reinterpret_cast<const irs::byte_type*>(s.GetData()),
        static_cast<size_t>(s.GetSize())};
      if (!visitor(doc, payload)) {
        return false;
      }
    }
    row_pos += take;
  }
  return true;
}

void AssertBlobColumn(const irs::SegmentReader& cs_reader,
                      const irs::ColumnReader& column,
                      std::span<const ExpectedBlobRow> expected) {
  size_t i = 0;
  VisitBlobColumn(cs_reader, column,
                  [&](irs::doc_id_t doc, irs::bytes_view payload) {
                    if (i >= expected.size()) {
                      ADD_FAILURE() << "extra cs row: doc=" << doc
                                    << " size=" << payload.size();
                      return false;
                    }
                    EXPECT_EQ(expected[i].doc, doc) << "row " << i;
                    EXPECT_EQ(expected[i].payload, payload) << "row " << i;
                    ++i;
                    return true;
                  });
  EXPECT_EQ(i, expected.size());
}

}  // namespace tests
