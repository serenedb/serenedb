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
  const JSONNode& object) {
  if (object.type != JSONValueType::OBJECT) {
    return "properties is not an object";
  }
  irs::containers::FlatHashMap<std::string, std::string> properties;
  for (const auto& key : object.Keys()) {
    const auto& value = *(&key + 1);
    if (value.type != JSONValueType::STRING) {
      return "property value is not a string";
    }
    properties.emplace(key.GetString(), value.GetString());
  }
  target = std::move(properties);
  return "";
}

std::string ParseBlobMetadata(IcebergPuffinBlobMetadata& result,
                              const JSONNode& blob) {
  const auto* type = blob.Get("type");
  if (!type || type->type != JSONValueType::STRING) {
    return "Puffin blob metadata property 'type' is missing or not a string";
  }
  result.type = type->GetString();

  const auto* fields = blob.Get("fields");
  if (!fields || fields->type != JSONValueType::ARRAY) {
    return "Puffin blob metadata property 'fields' is missing or not an array";
  }
  for (const auto& field : fields->Elements()) {
    if (!field.IsInteger()) {
      return "Puffin blob metadata field-id is not an integer";
    }
    result.fields.emplace_back(field.GetInteger());
  }

  const auto parse_required_int = [&](std::string_view key,
                                      int64_t& target) -> std::string {
    const auto* value = blob.Get(key);
    if (!value || !value->IsInteger()) {
      return absl::StrCat("Puffin blob metadata property '", key, "' is ",
                          value ? "not an integer" : "missing");
    }
    target = value->GetInteger();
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

  if (const auto* compression = blob.Get("compression-codec")) {
    if (compression->type != JSONValueType::STRING) {
      return "Puffin blob metadata property 'compression-codec' is not a "
             "string";
    }
    result.compression_codec = compression->GetString();
  }

  if (const auto* properties = blob.Get("properties")) {
    error = ParseProperties(result.properties, *properties);
    if (!error.empty()) {
      return absl::StrCat("Puffin blob metadata ", error);
    }
  }
  return "";
}

using IcebergPuffinFileMetadataResult =
  std::variant<IcebergPuffinFileMetadata, std::string>;

IcebergPuffinFileMetadataResult ParseFileMetadata(const JSONNode& root) {
  IcebergPuffinFileMetadata result;
  const auto* blobs = root.Get("blobs");
  if (!blobs || blobs->type != JSONValueType::ARRAY) {
    return "Puffin file metadata property 'blobs' is missing or not an array";
  }
  result.blobs.reserve(blobs->size);
  for (const auto& blob : blobs->Elements()) {
    auto error = ParseBlobMetadata(result.blobs.emplace_back(), blob);
    if (!error.empty()) {
      return error;
    }
  }
  if (const auto* properties = root.Get("properties")) {
    auto error = ParseProperties(result.properties, *properties);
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
