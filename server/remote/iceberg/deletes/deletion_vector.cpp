////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/deletes/deletion_vector.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <zlib.h>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/executor/unary.hpp"

namespace duckdb {

static constexpr std::string_view VECTOR_MAGIC = "\xD1\xD3\x39\x64";

static uint32_t Checksum(const_data_ptr_t data, idx_t length) {
  return static_cast<uint32_t>(crc32_z(0, data, length));
}

std::shared_ptr<IcebergDeleteData> IcebergDeletionVector::FromBlob(
  const IcebergFileIdentity& file, const_data_ptr_t blob, idx_t blob_length) {
  //! https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type

  using namespace roaring::api;
  constexpr idx_t MINIMUM_LENGTH =
    sizeof(uint32_t) + VECTOR_MAGIC.size() + sizeof(uint32_t);
  const auto checksummed_data = blob + sizeof(uint32_t);
  const auto checksummed_data_length = blob_length - 2 * sizeof(uint32_t);
  const auto bitmaps =
    reinterpret_cast<const char*>(checksummed_data + VECTOR_MAGIC.size());
  const auto bitmaps_length = blob_length - MINIMUM_LENGTH;

  auto result = std::make_shared<IcebergDeleteData>(
    IcebergDeleteType::DELETION_VECTOR, file);
  auto& rows = result->invalid_rows;
  std::string_view error;
  if (blob_length < MINIMUM_LENGTH ||
      absl::big_endian::Load32(blob) != checksummed_data_length) {
    error = "its length field does not match its length";
  } else if (absl::big_endian::Load32(checksummed_data +
                                      checksummed_data_length) !=
             Checksum(checksummed_data, checksummed_data_length)) {
    error = "its checksum does not match its content";
  } else if (memcmp(checksummed_data, VECTOR_MAGIC.data(),
                    VECTOR_MAGIC.size()) != 0) {
    error = "its magic bytes are wrong";
  } else if (roaring64_bitmap_portable_deserialize_size(
               bitmaps, bitmaps_length) != bitmaps_length) {
    error = "its bitmaps do not match its length";
  } else {
    rows.reset(
      roaring64_bitmap_portable_deserialize_safe(bitmaps, bitmaps_length));
    if (!rows || !roaring64_bitmap_internal_validate(rows.get(), nullptr) ||
        roaring64_bitmap_maximum(rows.get()) >
          std::numeric_limits<int64_t>::max()) {
      error = "its rows are out of order or out of range";
    }
  }
  if (!error.empty()) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Deletion vector at offset ", *file.content_offset, " of file '",
              file.file_path, "' is corrupt: ", error));
  }
  return result;
}

IcebergPuffinFile IcebergDeletionVector::ToPuffinFile(
  roaring::api::roaring64_bitmap_t& rows,
  std::string_view referenced_data_file) {
  constexpr std::string_view PUFFIN_MAGIC = "PFA1";
  roaring::api::roaring64_bitmap_run_optimize(&rows);
  const auto vector_size =
    VECTOR_MAGIC.size() +
    roaring::api::roaring64_bitmap_portable_size_in_bytes(&rows);
  IcebergPuffinFile file{
    .blob_offset = PUFFIN_MAGIC.size(),
    .blob_size =
      static_cast<int64_t>(sizeof(uint32_t) + vector_size + sizeof(uint32_t)),
  };

  JSONWriter writer;
  auto root = writer.CreateObject();
  writer.SetRoot(root);
  auto blobs = writer.CreateArray();
  root.Add("blobs", blobs);
  auto blob = writer.CreateObject();
  blobs.Append(blob);
  blob.AddString("type", "deletion-vector-v1");
  blob.Add("fields", writer.CreateArray());
  blob.Add("snapshot-id", writer.CreateSignedInteger(-1));
  blob.Add("sequence-number", writer.CreateSignedInteger(-1));
  blob.Add("offset", writer.CreateSignedInteger(file.blob_offset));
  blob.Add("length", writer.CreateSignedInteger(file.blob_size));
  auto properties = writer.CreateObject();
  blob.Add("properties", properties);
  properties.AddString("referenced-data-file", referenced_data_file);
  properties.AddString(
    "cardinality",
    absl::StrCat(roaring::api::roaring64_bitmap_get_cardinality(&rows)));
  const auto footer = writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);

  const auto size = PUFFIN_MAGIC.size() + file.blob_size + PUFFIN_MAGIC.size() +
                    footer.size() + sizeof(int32_t) + sizeof(uint32_t) +
                    PUFFIN_MAGIC.size();
  file.bytes.resize_and_overwrite(size, [&](char* out, size_t) {
    const auto add = [&](std::string_view text) {
      memcpy(out, text.data(), text.size());
      out += text.size();
    };
    const auto add_big_endian = [&](uint32_t number) {
      absl::big_endian::Store32(out, number);
      out += sizeof(number);
    };
    const auto add_little_endian = [&](uint32_t number) {
      absl::little_endian::Store32(out, number);
      out += sizeof(number);
    };
    add(PUFFIN_MAGIC);
    add_big_endian(static_cast<uint32_t>(vector_size));
    const auto* vector = const_data_ptr_cast(out);
    add(VECTOR_MAGIC);
    out += roaring::api::roaring64_bitmap_portable_serialize(&rows, out);
    add_big_endian(Checksum(vector, vector_size));
    add(PUFFIN_MAGIC);
    add(footer);
    add_little_endian(static_cast<uint32_t>(footer.size()));
    add_little_endian(0);
    add(PUFFIN_MAGIC);
    return size;
  });
  return file;
}

}  // namespace duckdb
