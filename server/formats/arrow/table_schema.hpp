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

#pragma once

#include <memory>
#include <span>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/formats/arrow/arrow.hpp"
#include "server/formats/arrow/geoarrow.hpp"
#include "server/formats/arrow/storage.hpp"
#include "server/formats/arrow/type_info.hpp"

namespace duckdb {

struct ArrowExtension;

class ArrowType {
 public:
  //! From a DuckDB type
  explicit ArrowType(LogicalType type_p,
                     std::unique_ptr<ArrowTypeInfo> type_info = nullptr)
    : type(std::move(type_p)), type_info(std::move(type_info)) {}
  explicit ArrowType(std::string error_message_p,
                     bool not_implemented_p = false)
    : type(LogicalTypeId::INVALID),
      not_implemented(not_implemented_p),
      type_info(nullptr),
      error_message(std::move(error_message_p)) {}

 public:
  LogicalType GetDuckType(bool use_dictionary = false) const;

  void SetDictionary(std::unique_ptr<ArrowType> dictionary);
  bool HasDictionary() const { return dictionary_type != nullptr; }
  const ArrowType& GetDictionary() const;

  bool RunEndEncoded() const { return run_end_encoded; }
  void SetRunEndEncoded();

  void SetType(LogicalType value) { type = std::move(value); }
  void SetShapes(LogicalType value, GeoArrowStorage stored) {
    type = std::move(value);
    shapes = std::make_unique<const GeoArrowStorage>(std::move(stored));
  }
  const GeoArrowStorage* GetShapes() const { return shapes.get(); }

  template<typename T>
  const T& GetTypeInfo() const {
    return downCast<T>(*type_info);
  }
  void ThrowIfInvalid() const;

  static std::unique_ptr<ArrowType> GetTypeFromFormat(std::string& format);
  static std::unique_ptr<ArrowType> GetTypeFromFormat(const ArrowSchema& schema,
                                                      std::string& format);

  static std::unique_ptr<ArrowType> GetTypeFromSchema(const ArrowSchema& schema,
                                                      const char* metadata);

  static std::unique_ptr<ArrowUnionInfo> CreateUnionInfo(
    std::string_view format, std::vector<std::shared_ptr<ArrowType>> children);
  static std::vector<int8_t> UnionTypeIds(std::string_view format);

  static std::unique_ptr<ArrowType> CreateListType(
    std::shared_ptr<ArrowType> child, std::string_view format);

  static std::unique_ptr<ArrowType> GetArrowLogicalType(
    const ArrowSchema& schema);

  ArrowStorage GetStorage() const { return storage; }
  ArrowArrayPhysicalType GetPhysicalType() const;

 private:
  //! Turns the type that the format stands for into the one of the extension
  void SetExtension(const ArrowExtension& extension, std::string_view format);

  LogicalType type;
  ArrowStorage storage = ArrowStorage::PLAIN;
  std::unique_ptr<const GeoArrowStorage> shapes;
  //! Hold the optional type if the array is a dictionary
  std::unique_ptr<ArrowType> dictionary_type;
  //! Is run-end-encoded
  bool run_end_encoded = false;
  //! In case of an error do we throw not implemented?
  bool not_implemented = false;
  std::unique_ptr<ArrowTypeInfo> type_info;
  //! Error message in case of an invalid type (i.e., from an unsupported
  //! extension)
  std::string error_message;
};

using arrow_column_map_t =
  irs::containers::FlatHashMap<idx_t, std::shared_ptr<ArrowType>>;

struct ArrowTableSchema {
 public:
  void AddColumn(idx_t index, std::shared_ptr<ArrowType> type,
                 const std::string& name);
  const arrow_column_map_t& GetColumns() const { return arrow_convert_data; }
  std::vector<LogicalType>& GetTypes() { return types; }
  std::vector<std::string>& GetNames() { return column_names; }

 private:
  arrow_column_map_t arrow_convert_data;
  std::vector<LogicalType> types;
  std::vector<std::string> column_names;
};

}  // namespace duckdb
