////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/arrow/schema_metadata.hpp"

#include "iresearch/common/arrow/arrow_schema_util.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

ArrowSchemaMetadata::ArrowSchemaMetadata(const char* metadata) {
  auto pairs = ArrowMetadataRead(metadata);
  schema_metadata_map.reserve(pairs.size());
  for (auto& entry : pairs) {
    schema_metadata_map.insert_or_assign(std::move(entry.first),
                                         std::move(entry.second));
  }
  // We ignore errors of the metadata parsing if the extension is different from
  // arrow.opaque
  const bool ignore_errors =
    schema_metadata_map[ARROW_EXTENSION_NAME] !=
    ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL;
  extension_metadata_map = StringUtil::ParseJSONMap(
    schema_metadata_map[ARROW_METADATA_KEY], ignore_errors);
}

ArrowSchemaMetadata::ArrowSchemaMetadata() {}

void ArrowSchemaMetadata::AddOption(const std::string& key,
                                    const std::string& value) {
  schema_metadata_map[key] = value;
}

std::string ArrowSchemaMetadata::GetOption(const std::string& key) const {
  auto it = schema_metadata_map.find(key);
  if (it != schema_metadata_map.end()) {
    return it->second;
  } else {
    return "";
  }
}

ArrowSchemaMetadata ArrowSchemaMetadata::ArrowCanonicalType(
  const std::string& extension_name) {
  ArrowSchemaMetadata metadata;
  metadata.AddOption(ARROW_EXTENSION_NAME, extension_name);
  metadata.AddOption(ARROW_METADATA_KEY, "");
  return metadata;
}

ArrowSchemaMetadata ArrowSchemaMetadata::NonCanonicalType(
  const std::string& type_name, const std::string& vendor_name) {
  ArrowSchemaMetadata metadata;
  metadata.AddOption(ARROW_EXTENSION_NAME,
                     ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL);
  // We have to set the metadata key with type_name and vendor_name.
  metadata.extension_metadata_map["vendor_name"] = vendor_name;
  metadata.extension_metadata_map["type_name"] = type_name;
  metadata.AddOption(ARROW_METADATA_KEY,
                     StringUtil::ToJSONMap(metadata.extension_metadata_map));
  return metadata;
}

bool ArrowSchemaMetadata::HasExtension() const {
  auto arrow_extension = GetOption(ArrowSchemaMetadata::ARROW_EXTENSION_NAME);
  return !arrow_extension.empty();
}

static std::string GetMapValue(
  const irs::containers::FlatHashMap<std::string, std::string>& map,
  const std::string& key) {
  auto it = map.find(key);
  return it == map.end() ? std::string() : it->second;
}

ArrowExtensionMetadata ArrowSchemaMetadata::GetExtensionInfo(
  std::string format) {
  return {schema_metadata_map[ARROW_EXTENSION_NAME],
          GetMapValue(extension_metadata_map, "vendor_name"),
          GetMapValue(extension_metadata_map, "type_name"), std::move(format)};
}

std::unique_ptr<char[]> ArrowSchemaMetadata::SerializeMetadata() const {
  auto result = std::make_unique_for_overwrite<char[]>(
    ArrowMetadataSize(schema_metadata_map));
  ArrowMetadataWrite(schema_metadata_map, result.get());
  return result;
}

}  // namespace duckdb
