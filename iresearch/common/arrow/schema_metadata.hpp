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

#pragma once

#include "iresearch/common/arrow/arrow_type_extension.hpp"
#include "iresearch/common/arrow/arrow_wrapper.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class ArrowSchemaMetadata {
 public:
  //! Constructor used to read a metadata schema, used when importing an arrow
  //! object
  explicit ArrowSchemaMetadata(const char* metadata);
  //! Constructor used to create a metadata schema, used when exporting an arrow
  //! object
  ArrowSchemaMetadata();
  //! Adds an option to the metadata
  void AddOption(const std::string& key, const std::string& value);
  //! Gets an option from the metadata, returns an empty string if it does not
  //! exist.
  std::string GetOption(const std::string& key) const;
  //! Transforms metadata to a char*, used when creating an arrow object
  std::unique_ptr<char[]> SerializeMetadata() const;
  //! If the arrow extension is set
  bool HasExtension() const;

  ArrowExtensionMetadata GetExtensionInfo(std::string format);
  //! Get the extension name if set, otherwise returns empty
  std::string GetExtensionName() const;
  //! Key for encode of the extension type name
  static constexpr const char* ARROW_EXTENSION_NAME = "ARROW:extension:name";
  //! Key for encode of the metadata key
  static constexpr const char* ARROW_METADATA_KEY = "ARROW:extension:metadata";
  //! Creates the metadata based on an extension name
  static ArrowSchemaMetadata ArrowCanonicalType(
    const std::string& extension_name);
  //! Creates the metadata based on an extension name
  static ArrowSchemaMetadata NonCanonicalType(const std::string& type_name,
                                              const std::string& vendor_name);

 private:
  //! The unordered map that holds the metadata
  irs::containers::FlatHashMap<std::string, std::string> schema_metadata_map;
  //! The extension metadata, parsed into a flat key -> value map, currently
  //! only used for internal types in arrow.opaque
  irs::containers::FlatHashMap<std::string, std::string> extension_metadata_map;
};

}  // namespace duckdb
