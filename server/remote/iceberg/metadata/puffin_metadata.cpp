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

#include "server/remote/iceberg/metadata/puffin_metadata.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace duckdb {
namespace {

constexpr data_t PUFFIN_MAGIC[4] = {0x50, 0x46, 0x41, 0x31};
constexpr idx_t FOOTER_TRAILER_SIZE =
  sizeof(int32_t) + sizeof(uint32_t) + sizeof(PUFFIN_MAGIC);
constexpr idx_t FOOTER_FIXED_SIZE = sizeof(PUFFIN_MAGIC) + FOOTER_TRAILER_SIZE;

std::string ParseProperties(
  std::optional<irs::containers::FlatHashMap<std::string, std::string>>& target,
  JSONValue properties_val) {
  if (!properties_val.IsObject()) {
    return "properties is not an object";
  }
  irs::containers::FlatHashMap<std::string, std::string> properties;
  std::string error;
  properties_val.IterateObject([&](std::string_view key, JSONValue val) {
    if (!val.IsString()) {
      error = "property value is not a string";
      return;
    }
    properties.emplace(key, val.GetString());
  });
  if (!error.empty()) {
    return error;
  }
  target = std::move(properties);
  return "";
}

std::string ParseBlobMetadata(IcebergPuffinBlobMetadata& result,
                              JSONValue obj) {
  auto type_val = obj.GetMember("type");
  if (!type_val.IsString()) {
    return "Puffin blob metadata property 'type' is missing or not a string";
  }
  result.type = type_val.GetString();

  auto fields_val = obj.GetMember("fields");
  if (!fields_val.IsArray()) {
    return "Puffin blob metadata property 'fields' is missing or not an array";
  }
  std::string fields_error;
  fields_val.IterateArray([&](JSONValue val) {
    if (!val.IsInteger()) {
      fields_error = "Puffin blob metadata field-id is not an integer";
      return;
    }
    result.fields.emplace_back(val.GetType() == JSONValueType::SIGNED_INTEGER
                                 ? val.GetSignedInteger()
                                 : val.GetUnsignedInteger());
  });
  if (!fields_error.empty()) {
    return fields_error;
  }

  auto parse_required_int = [&](const char* key,
                                int64_t& target) -> std::string {
    auto int_val = obj.GetMember(key);
    if (!int_val.IsValid()) {
      return absl::StrCat("Puffin blob metadata property '", key,
                          "' is missing");
    }
    if (int_val.GetType() == JSONValueType::SIGNED_INTEGER) {
      target = int_val.GetSignedInteger();
    } else if (int_val.GetType() == JSONValueType::UNSIGNED_INTEGER) {
      target = static_cast<int64_t>(int_val.GetUnsignedInteger());
    } else {
      return absl::StrCat("Puffin blob metadata property '", key,
                          "' is not an integer");
    }
    return "";
  };

  auto error = parse_required_int("snapshot-id", result.snapshot_id);
  if (!error.empty()) {
    return error;
  }
  error = parse_required_int("sequence-number", result.sequence_number);
  if (!error.empty()) {
    return error;
  }
  error = parse_required_int("offset", result.offset);
  if (!error.empty()) {
    return error;
  }
  error = parse_required_int("length", result.length);
  if (!error.empty()) {
    return error;
  }

  auto compression_val = obj.GetMember("compression-codec");
  if (compression_val.IsValid()) {
    if (!compression_val.IsString()) {
      return "Puffin blob metadata property 'compression-codec' is not a "
             "string";
    }
    result.compression_codec = compression_val.GetString();
  }

  auto properties_val = obj.GetMember("properties");
  if (properties_val.IsValid()) {
    error = ParseProperties(result.properties, properties_val);
    if (!error.empty()) {
      return absl::StrCat("Puffin blob metadata ", error);
    }
  }
  return "";
}

using IcebergPuffinFileMetadataResult =
  std::variant<IcebergPuffinFileMetadata, std::string>;

IcebergPuffinFileMetadataResult ParseFileMetadata(JSONValue root) {
  IcebergPuffinFileMetadata result;
  auto blobs_val = root.GetMember("blobs");
  if (!blobs_val.IsArray()) {
    return "Puffin file metadata property 'blobs' is missing or not an array";
  }
  std::string blobs_error;
  blobs_val.IterateArray([&](JSONValue val) {
    if (!blobs_error.empty()) {
      return;
    }
    IcebergPuffinBlobMetadata blob;
    auto error = ParseBlobMetadata(blob, val);
    if (!error.empty()) {
      blobs_error = std::move(error);
      return;
    }
    result.blobs.emplace_back(std::move(blob));
  });
  if (!blobs_error.empty()) {
    return blobs_error;
  }
  auto properties_val = root.GetMember("properties");
  if (properties_val.IsValid()) {
    auto error = ParseProperties(result.properties, properties_val);
    if (!error.empty()) {
      return absl::StrCat("Puffin file metadata ", error);
    }
  }
  return result;
}

}  // namespace

IcebergPuffinFileFooterResult IcebergPuffinReader::ReadFooter(
  FileSystem& fs, FileHandle& handle, const std::string& path,
  std::optional<int64_t> expected_file_size,
  std::optional<int64_t> expected_footer_size) {
  IcebergPuffinFileFooter result;

  const auto file_size = static_cast<int64_t>(handle.GetFileSize());
  if (expected_file_size && file_size != *expected_file_size) {
    return absl::StrCat("Puffin file '", path, "' size mismatch: expected ",
                        *expected_file_size, " bytes, found ", file_size,
                        " bytes");
  }
  if (file_size <
      static_cast<int64_t>(sizeof(PUFFIN_MAGIC) + FOOTER_FIXED_SIZE)) {
    return absl::StrCat("Puffin file '", path, "' is too small to be valid");
  }

  auto trailer_buffer =
    Allocator::DefaultAllocator().Allocate(FOOTER_TRAILER_SIZE);
  auto trailer = trailer_buffer.get();
  fs.Read(handle, trailer, FOOTER_TRAILER_SIZE,
          file_size - FOOTER_TRAILER_SIZE);
  if (memcmp(trailer + sizeof(int32_t) + sizeof(uint32_t), PUFFIN_MAGIC,
             sizeof(PUFFIN_MAGIC)) != 0) {
    return absl::StrCat("Puffin file '", path, "' has invalid trailing magic");
  }

  auto flags = Load<uint32_t>(trailer + sizeof(int32_t));
  if (flags & 0x1) {
    return absl::StrCat(
      "Puffin file '", path,
      "' uses a compressed footer payload, which is not supported");
  }

  auto footer_payload_size = Load<int32_t>(trailer);
  if (footer_payload_size < 0) {
    return absl::StrCat("Puffin file '", path,
                        "' has a negative footer payload size");
  }
  result.footer_payload_size = static_cast<idx_t>(footer_payload_size);
  result.footer_size = result.footer_payload_size + FOOTER_FIXED_SIZE;

  if (expected_footer_size &&
      result.footer_size != static_cast<idx_t>(*expected_footer_size)) {
    return absl::StrCat(
      "Puffin file '", path, "' footer size mismatch: expected ",
      *expected_footer_size, " bytes, found ", result.footer_size, " bytes");
  }
  if (result.footer_size > static_cast<idx_t>(file_size)) {
    return absl::StrCat("Puffin file '", path,
                        "' footer extends past the end of the file");
  }

  auto footer_payload_start =
    file_size - FOOTER_TRAILER_SIZE - result.footer_payload_size;
  if (footer_payload_start < static_cast<int64_t>(sizeof(PUFFIN_MAGIC))) {
    return absl::StrCat("Puffin file '", path,
                        "' has an invalid footer payload offset");
  }

  auto footer_buffer = Allocator::DefaultAllocator().Allocate(
    sizeof(PUFFIN_MAGIC) + result.footer_payload_size);
  auto footer = footer_buffer.get();
  fs.Read(handle, footer, sizeof(PUFFIN_MAGIC) + result.footer_payload_size,
          footer_payload_start - static_cast<int64_t>(sizeof(PUFFIN_MAGIC)));
  if (memcmp(footer, PUFFIN_MAGIC, sizeof(PUFFIN_MAGIC)) != 0) {
    return absl::StrCat("Puffin file '", path,
                        "' has invalid footer leading magic");
  }

  JSONParseError parse_error;
  auto doc = JSONDocument::TryParse(
    reinterpret_cast<const char*>(footer + sizeof(PUFFIN_MAGIC)),
    result.footer_payload_size, parse_error);
  if (!doc) {
    return absl::StrCat("Puffin file '", path,
                        "' has invalid footer JSON at byte ",
                        parse_error.position, ": ", parse_error.message);
  }
  auto metadata_result = ParseFileMetadata(doc->GetRoot());
  if (auto error = std::get_if<std::string>(&metadata_result)) {
    return absl::StrCat("Puffin file '", path,
                        "' has invalid metadata: ", *error);
  }
  result.file_metadata =
    std::get<IcebergPuffinFileMetadata>(std::move(metadata_result));
  return result;
}

}  // namespace duckdb
