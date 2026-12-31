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

// Test-only helpers that let legacy-shape iresearch tests work against
// the new cs (`irs::*`). The legacy ColumnstoreWriter /
// ColumnReader / ColumnOutput interfaces are gone from production; ported
// tests use BLOB-typed cs columns through this thin layer.

#include <absl/algorithm/container.h>

#include <array>
#include <atomic>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/writer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/utils/write_helpers.hpp"

namespace tests {

inline constexpr std::array kCompressions{
  irs::Compression::Default,
  irs::Compression::Compact,
  irs::Compression::None,
};

inline irs::NormColumnIdProvider MakeNormColumnIdProvider() {
  return
    [next = std::make_shared<std::atomic<irs::field_id>>(0)](irs::field_id) {
      return next->fetch_add(1, std::memory_order_relaxed);
    };
}

// Convenience: construct a new-cs Writer over `dir`/`segment_name`, wired
// to the process-wide irs::Runtime.
std::unique_ptr<irs::ColWriter> MakeCsWriter(const IndexDir& dir,
                                             std::string_view segment_name);

// Convenience: construct a new-cs Reader. Returns nullptr if the `.seg`
// file does not exist.
std::unique_ptr<irs::SegmentReader> MakeCsReader(const IndexDir& dir,
                                                 std::string_view segment_name);

irs::SegmentReader OpenColReader(const IndexDir& dir,
                                 std::string_view segment_name);
uint64_t ColCacheId(irs::SegmentReader& reader, const irs::ColumnReader& col);

inline bool NullsInData(const irs::ColumnReader& column) {
  return !column.HasValidity() &&
         absl::c_any_of(column.DataBlocks(), [](const irs::ColumnBlockMeta& m) {
           return m.statistics.CanHaveNull();
         });
}

// Open a BLOB column on the given writer; convenience wrapper around
// Writer::OpenColumn(id, BLOB, ...). Most legacy tests stored bytes per
// doc -- BLOB matches that shape exactly.
irs::ColumnWriter& OpenBlobColumn(irs::ColWriter& w, irs::field_id id);

// Append one BLOB row at `doc`. Wraps the
// per-row-at-a-time append pattern legacy tests use (one Insert per
// doc). For tests that already have a typed Vector available, call
// ColumnWriter::Append directly.
void AppendBlob(irs::ColumnWriter& cw, irs::doc_id_t doc,
                irs::bytes_view payload);

// Append a null entry at `doc`. Same caveat as AppendBlob.
void AppendNullBlob(irs::ColumnWriter& cw, irs::doc_id_t doc);

// duckdb::WriteStream that appends bytes to an `irs::bstring`. Used by tests to
// capture a field's serialised STORE bytes for forwarding to a cs blob
// column.
class BstringDataOutput final : public duckdb::WriteStream {
 public:
  explicit BstringDataOutput(irs::bstring& buf) noexcept : _buf{&buf} {}

 private:
  void Overflow(const irs::byte_type* data, duckdb::idx_t size) final {
    _buf->append(data, size);
    write_offset += size;
  }

  irs::bstring* _buf;
};

// Serialise `field.Write(out)` bytes and append them as a single BLOB row
// to the cs column under `cs[id]`. Opens the column on first use, reuses
// it on subsequent calls. The field type only needs a
// `bool Write(duckdb::WriteStream&) const` method.
template<typename Field>
void StoreFieldAt(irs::ColWriter& cs, irs::field_id id, irs::doc_id_t doc,
                  const Field& field) {
  auto& cw = OpenBlobColumn(cs, id);
  irs::bstring buf;
  BstringDataOutput out{buf};
  field.Write(out);
  AppendBlob(cw, doc, {buf.data(), buf.size()});
}

// Visit a cs BLOB column doc-by-doc, calling visitor(doc_id, payload) for
// each row that is not null. Returns false if the visitor short-circuits.
bool VisitBlobColumn(
  const irs::SegmentReader& cs_reader, const irs::ColumnReader& column,
  const std::function<bool(irs::doc_id_t, irs::bytes_view)>& visitor);

struct ExpectedBlobRow {
  irs::doc_id_t doc;
  irs::bytes_view payload;
};

// Assert that `column` yields exactly the rows in `expected` (in order) and
// reports the same total `RowCount`. Rows in `expected` correspond to the
// non-null doc_ids the test wrote. Use `BlobPointReader` for per-doc lookups
// when the test only cares about specific rows.
void AssertBlobColumn(const irs::SegmentReader& cs_reader,
                      const irs::ColumnReader& column,
                      std::span<const ExpectedBlobRow> expected);

// Thin wrapper used by ported scoring / filter tests. Constructs a
// `ColumnReader::BlobPointReader` from a `SegmentView` +
// `ColumnReader` pair (the segment supplies the cs `Reader`). Exposes the
// legacy `Get(doc) -> bytes_view` shape callers were using.
class BlobPointReader {
 public:
  BlobPointReader(const irs::SegmentView& segment,
                  const irs::ColumnReader& column)
    : _impl(segment.Base().Reader(), column) {}

  BlobPointReader(const BlobPointReader&) = delete;
  BlobPointReader& operator=(const BlobPointReader&) = delete;

  irs::bytes_view Get(irs::doc_id_t doc) { return _impl.FetchDoc(doc); }
  bool IsNull(irs::doc_id_t doc) { return _impl.IsNullDoc(doc); }

 private:
  irs::ColumnReader::BlobPointReader _impl;
};

// Convenience: read a length-prefixed string (WriteStr layout) from
// `column` at `doc` via a BlobPointReader. Accepts both the wrapper above
// and the underlying `ColumnReader::BlobPointReader`.
template<typename StringType>
StringType ReadStoredStr(irs::ColumnReader::BlobPointReader& reader,
                         irs::doc_id_t doc) {
  return irs::ToString<StringType>(reader.FetchDoc(doc).data());
}
template<typename StringType>
StringType ReadStoredStr(BlobPointReader& reader, irs::doc_id_t doc) {
  return irs::ToString<StringType>(reader.Get(doc).data());
}

}  // namespace tests
