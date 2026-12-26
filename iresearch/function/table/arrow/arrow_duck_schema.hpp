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

#include <memory>
#include <span>

#include "iresearch/common/arrow/arrow.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/function/table/arrow/arrow_type_info.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

struct RuntimeConfig;

struct ArrowArrayScanState;

typedef void (*cast_arrow_duck_t)(ClientContext& context, Vector& source,
                                  Vector& result, idx_t count);

typedef void (*cast_duck_arrow_t)(ClientContext& context, const Vector& source,
                                  Vector& result, idx_t count);

class ArrowTypeExtensionData {
 public:
  explicit ArrowTypeExtensionData(const LogicalType& duckdb_type,
                                  const LogicalType& internal_type_p,
                                  cast_arrow_duck_t arrow_to_duckdb = nullptr,
                                  cast_duck_arrow_t duckdb_to_arrow = nullptr)
    : arrow_to_duckdb(arrow_to_duckdb),
      duckdb_to_arrow(duckdb_to_arrow),
      duckdb_type(duckdb_type),
      internal_type(internal_type_p) {}

  explicit ArrowTypeExtensionData(const LogicalType& duckdb_type)
    : duckdb_type(duckdb_type), internal_type(duckdb_type) {}

  //! (Optional) Callback to function that converts an Arrow Array to a DuckDB
  //! Vector
  cast_arrow_duck_t arrow_to_duckdb = nullptr;
  //! (Optional) Callback to function that converts a DuckDB Vector to an Arrow
  //! Array
  cast_duck_arrow_t duckdb_to_arrow = nullptr;

  LogicalType GetInternalType() const;

  //! This function returns possible extension types to given DuckDB types
  static irs::containers::NodeHashMap<
    idx_t, const std::shared_ptr<ArrowTypeExtensionData>>
  GetExtensionTypes(ClientContext& context,
                    std::span<const LogicalType> duckdb_types);
  LogicalType GetDuckDBType() const;

 private:
  //! Original DuckDB Type (e.g., UHUGEINT)
  LogicalType duckdb_type;
  //! Internal type is a type that refers to the produced duckdb vector when
  //! consuming the arrow format
  LogicalType internal_type;
};

class ArrowType {
 public:
  //! From a DuckDB type
  explicit ArrowType(LogicalType type_p,
                     std::unique_ptr<ArrowTypeInfo> type_info = nullptr)
    : type(std::move(type_p)), type_info(std::move(type_info)) {}
  explicit ArrowType(std::string error_message_p,
                     bool not_implemented_p = false)
    : type(LogicalTypeId::INVALID),
      type_info(nullptr),
      error_message(std::move(error_message_p)),
      not_implemented(not_implemented_p) {}

 public:
  LogicalType GetDuckType(bool use_dictionary = false) const;

  void SetDictionary(std::unique_ptr<ArrowType> dictionary);
  bool HasDictionary() const;
  const ArrowType& GetDictionary() const;

  bool RunEndEncoded() const;
  void SetRunEndEncoded();

  template<typename T>
  const T& GetTypeInfo() const {
    return downCast<T>(*type_info);
  }
  void ThrowIfInvalid() const;

  static std::unique_ptr<ArrowType> GetTypeFromFormat(std::string& format);
  static std::unique_ptr<ArrowType> GetTypeFromFormat(ClientContext& context,
                                                      ArrowSchema& schema,
                                                      std::string& format);

  static std::unique_ptr<ArrowType> GetTypeFromSchema(ClientContext& context,
                                                      ArrowSchema& schema);

  static std::unique_ptr<ArrowType> CreateListType(
    ClientContext& context, ArrowSchema& child, ArrowVariableSizeType size_type,
    bool view);

  static std::unique_ptr<ArrowType> GetArrowLogicalType(ClientContext& context,
                                                        ArrowSchema& schema);

  bool HasExtension() const;

  ArrowArrayPhysicalType GetPhysicalType() const;

  //! The Arrow Type Extension data, if any
  std::shared_ptr<ArrowTypeExtensionData> extension_data;

 protected:
  LogicalType type;
  //! Hold the optional type if the array is a dictionary
  std::unique_ptr<ArrowType> dictionary_type;
  //! Is run-end-encoded
  bool run_end_encoded = false;
  std::unique_ptr<ArrowTypeInfo> type_info;
  //! Error message in case of an invalid type (i.e., from an unsupported
  //! extension)
  std::string error_message;
  //! In case of an error do we throw not implemented?
  bool not_implemented = false;
};

using arrow_column_map_t =
  irs::containers::NodeHashMap<idx_t, std::shared_ptr<ArrowType>>;

struct ArrowTableSchema {
 public:
  void AddColumn(idx_t index, std::shared_ptr<ArrowType> type,
                 const std::string& name);
  const arrow_column_map_t& GetColumns() const;
  std::vector<LogicalType>& GetTypes();
  std::vector<std::string>& GetNames();

 private:
  arrow_column_map_t arrow_convert_data;
  std::vector<LogicalType> types;
  std::vector<std::string> column_names;
};

}  // namespace duckdb
