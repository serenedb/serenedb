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

#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/types/string_type.hpp>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/database.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/type_limits.hpp>

namespace irs::tests {

std::unique_ptr<ColWriter> MakeCsWriter(const ::tests::IndexDir& dir,
                                        std::string_view segment_name) {
  return std::make_unique<ColWriter>(::irs::DuckDBEngine::Instance().instance(),
                                     dir.Tracker(segment_name));
}

namespace {

struct OpenedColumns {
  duckdb::shared_ptr<duckdb::InputFile> file;
  ColFooter footer;
};

OpenedColumns OpenColumns(const ::tests::IndexDir& dir,
                          std::string_view segment_name,
                          duckdb::FileSystem* whole = nullptr) {
  const auto meta = dir.Meta(segment_name);
  if (meta.columns.empty()) {
    return {};
  }
  OpenedColumns opened;
  std::vector<FileStream> streams;
  for (const auto& stream : meta.streams) {
    if (stream.key.kind == StreamKind::Col) {
      streams.push_back({.stream = &stream});
    }
  }
  const auto name = ::tests::IndexDir::FileOf(segment_name);
  if (whole) {
    for (const auto& [file, stream] : streams) {
      for (size_t i = 0; i != stream->chunks.size(); ++i) {
        SDB_ENSURE(stream->chunks[i] == i * kChunkBytes,
                   "the columns do not lie at the start of their file");
      }
    }
    opened.file = whole->OpenInputFile(whole->JoinPath(dir.Root(), name),
                                       duckdb::MappedFileAccess::SEQUENTIAL);
  } else {
    const duckdb::shared_ptr<duckdb::InputFile> files[] = {
      dir.Open(name, duckdb::MappedFileAccess::SEQUENTIAL)};
    opened.file = OpenStreams(dir.Db(), files, streams, name).file;
  }
  format_utils::ReadMetaBlob(
    name, meta.columns, [&](duckdb::BinaryDeserializer& in) {
      opened.footer = ReadColMeta(
        dir.Db(), in, streams.empty() ? 0 : streams.front().stream->size);
    });
  return opened;
}

}  // namespace

std::unique_ptr<SegmentColumns> MakeCsReader(const ::tests::IndexDir& dir,
                                             std::string_view segment_name) {
  if (!dir.HasColumns(segment_name)) {
    return nullptr;
  }
  auto [file, footer] = OpenColumns(dir, segment_name);
  return std::make_unique<SegmentColumns>(dir.Db(), std::move(file),
                                          std::move(footer));
}

SegmentColumns OpenColReader(const ::tests::IndexDir& dir,
                             std::string_view segment_name) {
  auto [file, footer] = OpenColumns(dir, segment_name);
  return SegmentColumns{dir.Db(), std::move(file), std::move(footer)};
}

SegmentColumns OpenColReader(const ::tests::IndexDir& dir,
                             std::string_view segment_name,
                             duckdb::FileSystem& whole) {
  auto [file, footer] = OpenColumns(dir, segment_name, &whole);
  return SegmentColumns{dir.Db(), std::move(file), std::move(footer)};
}

uint64_t ColFileId(SegmentColumns& reader, const ColumnReader& col) {
  ReadContext ctx{reader};
  const auto segment = col.OpenSegment(col.Locate(0, BlockWindow{}).block, ctx);
  return segment->cache_slot.file_id;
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

bool VisitBlobColumn(const SegmentColumns& cs_reader,
                     const ColumnReader& column,
                     const std::function<bool(doc_id_t, bytes_view)>& visitor) {
  duckdb::Vector batch{duckdb::LogicalType::BLOB, STANDARD_VECTOR_SIZE};
  ReadContext ctx{cs_reader};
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

void AssertBlobColumn(const SegmentColumns& cs_reader,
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
