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
////////////////////////////////////////////////////////////////////////////////

#include "formats/column/test_cs_helpers.hpp"

#include <gtest/gtest.h>

#include <iresearch/common/serializer/binary_deserializer.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/type_limits.hpp>

#include "tests_shared.hpp"

namespace irs::tests {

std::unique_ptr<ColWriter> MakeCsWriter(const ::tests::IndexDir& dir,
                                        std::string_view segment_name) {
  return std::make_unique<ColWriter>(::irs::DuckDBEngine::Instance().instance(),
                                     dir.Tracker(segment_name), ::TestAlloc());
}

std::unique_ptr<SegmentReader> MakeCsReader(const ::tests::IndexDir& dir,
                                            std::string_view segment_name) {
  if (!dir.Has(FileName(segment_name, irs::kSegFile))) {
    return nullptr;
  }
  auto meta = dir.ReadMeta(segment_name);
  return std::make_unique<SegmentReader>(
    ::TestAccount(), dir.Db(),
    format_utils::OpenInput(dir.Fs(), dir.Root(),
                            FileName(segment_name, kColFile),
                            dir.Written(segment_name).Size(kColFile),
                            duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta));
}

SegmentReader OpenColReader(const ::tests::IndexDir& dir,
                            std::string_view segment_name) {
  auto meta = dir.Has(FileName(segment_name, irs::kSegFile))
                ? dir.ReadMeta(segment_name)
                : SegmentMeta{::TestAccount()};
  return SegmentReader{::TestAccount(), dir.Db(),
                       format_utils::OpenInput(
                         dir.Fs(), dir.Root(), FileName(segment_name, kColFile),
                         dir.Written(segment_name).Size(kColFile),
                         duckdb::MappedFileAccess::SEQUENTIAL),
                       std::move(meta)};
}

uint64_t ColCacheId(SegmentReader& reader, const ColumnReader& col) {
  ReadContext ctx{reader, ::TestAlloc()};
  const auto segment = col.OpenSegment(col.Locate(0, BlockWindow{}).block, ctx);
  return segment->cache_slot.cache_id;
}

ColumnWriter& OpenBlobColumn(ColWriter& w, field_id id) {
  return w.OpenColumn(id, duckdb::LogicalType::BLOB);
}

namespace {

duckdb::Vector MakeOneRowBlobVector() {
  duckdb::Vector v{duckdb::LogicalType::BLOB, /*capacity=*/1};
  return v;
}

}  // namespace

void AppendBlob(ColumnWriter& cw, doc_id_t doc, bytes_view payload) {
  SDB_ASSERT(doc_limits::valid(doc));
  duckdb::Vector v = MakeOneRowBlobVector();
  auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(v);
  slots[0] = duckdb::StringVector::AddStringOrBlob(
    v, reinterpret_cast<const char*>(payload.data()), payload.size());
  duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
  const uint64_t row = static_cast<uint64_t>(doc) - doc_limits::min();
  cw.Append(row, v, /*count=*/1);
}

void AppendNullBlob(ColumnWriter& cw, doc_id_t doc) {
  SDB_ASSERT(doc_limits::valid(doc));
  duckdb::Vector v = MakeOneRowBlobVector();
  duckdb::FlatVector::SetNull(v, 0, true);
  const uint64_t row = static_cast<uint64_t>(doc) - doc_limits::min();
  cw.Append(row, v, /*count=*/1);
}

bool VisitBlobColumn(const SegmentReader& cs_reader, const ColumnReader& column,
                     const std::function<bool(doc_id_t, bytes_view)>& visitor) {
  duckdb::Vector batch{duckdb::LogicalType::BLOB, STANDARD_VECTOR_SIZE};
  ReadContext ctx{cs_reader, ::TestAlloc()};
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
      const auto doc = static_cast<doc_id_t>(row_pos + k + doc_limits::min());
      const auto& s = slots[k];
      const bytes_view payload{reinterpret_cast<const byte_type*>(s.GetData()),
                               static_cast<size_t>(s.GetSize())};
      if (!visitor(doc, payload)) {
        return false;
      }
    }
    row_pos += take;
  }
  return true;
}

void AssertBlobColumn(const SegmentReader& cs_reader,
                      const ColumnReader& column,
                      std::span<const ExpectedBlobRow> expected) {
  size_t i = 0;
  VisitBlobColumn(cs_reader, column, [&](doc_id_t doc, bytes_view payload) {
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

}  // namespace irs::tests
