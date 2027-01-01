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

#include <absl/synchronization/mutex.h>

#include <bitset>
#include <vector>

#include "iresearch/types/type_util.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/type.hpp"
#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

struct UnifiedVectorFormat {
  UnifiedVectorFormat() {}
  // disable copy constructors
  UnifiedVectorFormat(const UnifiedVectorFormat& other) = delete;
  UnifiedVectorFormat& operator=(const UnifiedVectorFormat&) = delete;
  //! enable move constructors
  UnifiedVectorFormat(UnifiedVectorFormat&& other) noexcept;
  UnifiedVectorFormat& operator=(UnifiedVectorFormat&&) noexcept;

  const SelectionVector* sel{nullptr};
  const_data_ptr_t data{nullptr};
  ValidityMask validity;
  SelectionVector owned_sel;
  PhysicalType physical_type{PhysicalType::INVALID};

  template<typename T>
  void VerifyVectorType() const {
    if (!StorageTypeCompatible<T>(physical_type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Expected unified vector format of type ",
                magic_enum::enum_name(GetTypeId<T>()), ", but found type ",
                magic_enum::enum_name(physical_type)));
    }
  }

  template<typename T>
  static const T* GetDataUnsafe(const UnifiedVectorFormat& format) {
    return reinterpret_cast<const T*>(format.data);
  }
  template<typename T>
  static const T* GetData(const UnifiedVectorFormat& format) {
    return format.GetData<T>();
  }
  template<typename T>
  const T* GetData() const {
    VerifyVectorType<T>();
    return GetDataUnsafe<T>(*this);
  }

  idx_t SelectValid(const SelectionVector& rows, idx_t count,
                    SelectionVector& valid) const;
};

struct RecursiveUnifiedVectorFormat {
  UnifiedVectorFormat unified;
  std::vector<RecursiveUnifiedVectorFormat> children;
  LogicalType logical_type;
};

struct UnifiedVariantVector {
  //! The 'keys' list (dictionary)
  static const UnifiedVectorFormat& GetKeys(
    const RecursiveUnifiedVectorFormat& vec) {
    return vec.children[0].unified;
  }
  //! The 'keys' list entry
  static const UnifiedVectorFormat& GetKeysEntry(
    const RecursiveUnifiedVectorFormat& vec) {
    return vec.children[0].children[0].unified;
  }
  //! The 'children' list
  static const UnifiedVectorFormat& GetChildren(
    const RecursiveUnifiedVectorFormat& vec) {
    return vec.children[1].unified;
  }
  //! The 'keys_index' inside the 'children' list
  static const UnifiedVectorFormat& GetChildrenKeysIndex(
    const RecursiveUnifiedVectorFormat& vec) {
    return vec.children[1].children[0].children[0].unified;
  }
  //! The 'values_index' inside the 'children' list
  static const UnifiedVectorFormat& GetChildrenValuesIndex(
    const RecursiveUnifiedVectorFormat& vec) {
    return vec.children[1].children[0].children[1].unified;
  }
  //! The 'values' list
  static const UnifiedVectorFormat& GetValues(
    const RecursiveUnifiedVectorFormat& vec) {
    return vec.children[2].unified;
  }
  //! The 'type_id' inside the 'values' list
  static const UnifiedVectorFormat& GetValuesTypeId(
    const RecursiveUnifiedVectorFormat& vec);
  //! The 'byte_offset' inside the 'values' list
  static const UnifiedVectorFormat& GetValuesByteOffset(
    const RecursiveUnifiedVectorFormat& vec);
  //! The binary blob 'data' encoding the Variant for the row
  static const UnifiedVectorFormat& GetData(
    const RecursiveUnifiedVectorFormat& vec) {
    return vec.children[3].unified;
  }
};

struct ConsecutiveChildListInfo {
  ConsecutiveChildListInfo() : child_list_info(list_entry_t(0, 0)) {}
  bool is_constant{true};
  bool needs_slicing{false};
  list_entry_t child_list_info;
};

}  // namespace duckdb
