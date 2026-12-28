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

#include <absl/synchronization/mutex.h>

#include <mutex>

#include "iresearch/common/arrow/arrow_wrapper.hpp"
#include "iresearch/function/table/arrow/arrow_duck_schema.hpp"

namespace duckdb {

class ArrowSchemaMetadata;
struct DuckDBArrowSchemaHolder;

struct RuntimeConfig;
struct ArrowExtensionMetadata {
 public:
  ArrowExtensionMetadata() {}

  ArrowExtensionMetadata(std::string extension_name, std::string vendor_name,
                         std::string type_name, std::string arrow_format);

  std::string GetExtensionName() const;

  std::string GetVendorName() const;

  std::string GetTypeName() const;

  std::string GetArrowFormat() const;

  void SetArrowFormat(std::string arrow_format);

  bool IsCanonical() const;

  bool operator==(const ArrowExtensionMetadata& other) const;
  template<typename H>
  friend H AbslHashValue(H state, const ArrowExtensionMetadata& metadata) {
    return H::combine(std::move(state), metadata.extension_name,
                      metadata.vendor_name, metadata.type_name);
  }

  //! Arrow Extension for non-canonical types.
  static constexpr const char* ARROW_EXTENSION_NON_CANONICAL = "arrow.opaque";

 private:
  //! The extension name (e.g., 'arrow.uuid', 'arrow.opaque',...)
  std::string extension_name{};
  //! If the extension name is 'arrow.opaque' a vendor and type must be defined.
  //! The vendor_name is the system that produced the type (e.g., DuckDB)
  std::string vendor_name{};
  //! The type_name is the name of the type produced by the vendor (e.g.,
  //! hugeint)
  std::string type_name{};
  //! The arrow format (e.g., z)
  std::string arrow_format{};
};

class ArrowTypeExtension;

typedef void (*populate_arrow_schema_t)(DuckDBArrowSchemaHolder& root_holder,
                                        ArrowSchema& child,
                                        const LogicalType& type,
                                        ClientContext& context,
                                        const ArrowTypeExtension& extension);

typedef std::unique_ptr<ArrowType> (*get_type_t)(
  ClientContext& context, const ArrowSchema& schema,
  const ArrowSchemaMetadata& schema_metadata);

class ArrowTypeExtension {
 public:
  ArrowTypeExtension() {};
  //! This type is not registered, so we just use whatever is the format and
  //! hope for the best
  explicit ArrowTypeExtension(ArrowExtensionMetadata& extension_metadata,
                              std::unique_ptr<ArrowType> type);
  //! We either have simple extensions where we only return one type
  ArrowTypeExtension(std::string extension_name, std::string arrow_format,
                     std::shared_ptr<ArrowTypeExtensionData> type);
  ArrowTypeExtension(std::string vendor_name, std::string type_name,
                     std::string arrow_format,
                     std::shared_ptr<ArrowTypeExtensionData> type);

  //! We have complex extensions, where we can return multiple types, hence we
  //! must have callback functions to do so
  ArrowTypeExtension(std::string extension_name,
                     populate_arrow_schema_t populate_arrow_schema,
                     get_type_t get_type,
                     std::shared_ptr<ArrowTypeExtensionData> type);
  ArrowTypeExtension(std::string vendor_name, std::string type_name,
                     populate_arrow_schema_t populate_arrow_schema,
                     get_type_t get_type,
                     std::shared_ptr<ArrowTypeExtensionData> type,
                     cast_arrow_duck_t arrow_to_duckdb,
                     cast_duck_arrow_t duckdb_to_arrow);

  ArrowExtensionMetadata GetInfo() const;

  std::unique_ptr<ArrowType> GetType(
    ClientContext& context, const ArrowSchema& schema,
    const ArrowSchemaMetadata& schema_metadata) const;

  std::shared_ptr<ArrowTypeExtensionData> GetTypeExtension() const;

  LogicalType GetLogicalType() const;

  static void PopulateArrowSchema(DuckDBArrowSchemaHolder& root_holder,
                                  ArrowSchema& child,
                                  const LogicalType& duckdb_type,
                                  ClientContext& context,
                                  const ArrowTypeExtension& extension);

  //! (Optional) Callback to a function that sets up the arrow schema production
  populate_arrow_schema_t populate_arrow_schema = nullptr;
  //! (Optional) Callback to a function that sets up the arrow schema production
  get_type_t get_type = nullptr;

 private:
  //! Extension Info from Arrow
  ArrowExtensionMetadata extension_metadata;
  //! Arrow Extension Type
  std::shared_ptr<ArrowTypeExtensionData> type_extension;
};

ArrowTypeExtension GetArrowExtension(ArrowExtensionMetadata info);
ArrowTypeExtension GetArrowExtension(const LogicalType& type);
bool HasArrowExtension(const LogicalType& type);
bool HasArrowExtension(ArrowExtensionMetadata info);

}  // namespace duckdb
