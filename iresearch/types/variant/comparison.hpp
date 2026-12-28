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

#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/sort/ordered_bytes.hpp"

namespace duckdb {

class VariantNode;

//! The sort-key rank of a variant value - determines the cross-type ordering
//! (type-first). Ranks start at 1 so that every rank is strictly greater than
//! the LIST/STRING delimiter (0); this guarantees a shorter list/object sorts
//! before a longer one (the delimiter is smaller than any following element's
//! rank byte) and that an element can never be confused with an end-of-list
//! marker.
enum class VariantComparisonType : uint8_t {
  BOOLEAN = 1,
  NUMBER,
  VARCHAR,
  BLOB,
  UUID,
  TIMESTAMP,     // DATE and all non-tz TIMESTAMP precisions, compared as
                 // nanoseconds since the epoch
  TIMESTAMP_TZ,  // TIMESTAMP WITH TIME ZONE (all precisions), compared as
                 // nanoseconds since the epoch (UTC)
  TIME,     // TIME (all precisions), compared as nanoseconds since midnight
  TIME_TZ,  // TIME WITH TIME ZONE
  INTERVAL,
  GEOMETRY,
  GEOGRAPHY,
  BITSTRING,
  ARRAY,
  OBJECT,
  //! VARIANT_NULL ranks last so a nested NULL element orders after all non-null
  //! values, matching the native "NULLS LAST" ordering of nested NULLs under
  //! ASC. For DESC the ORDER BY operator reverses the (always-ascending)
  //! comparator key, which then places nested NULLs first - exactly as native
  //! nested ordering does (where the null position within nested types follows
  //! ASC/DESC).
  NULL_VALUE,
};

VariantComparisonType GetVariantComparisonType(VariantLogicalType type);
template<typename T>
void VariantAppendFixedKey(T value, std::string& key) {
  data_t bytes[sizeof(T)];
  Radix::EncodeData<T>(bytes, value);
  key.append(const_char_ptr_cast(bytes), sizeof(T));
}
void VariantAppendNumberKey(VariantLogicalType type_id, const VariantNode& node,
                            std::string& key);
bool VariantNumbersEqual(VariantLogicalType left_type, const VariantNode& left,
                         VariantLogicalType right_type,
                         const VariantNode& right);
//! Compute the nanoseconds since the epoch for any TIMESTAMP rank value
hugeint_t VariantGetTimestampValue(VariantLogicalType type_id,
                                   const VariantNode& node);
//! Compute the nanoseconds since the epoch (UTC) for any TIMESTAMP_TZ rank
//! value
hugeint_t VariantGetTimestampTZValue(VariantLogicalType type_id,
                                     const VariantNode& node);
//! Compute the nanoseconds since midnight for any TIME rank value
int64_t VariantGetTimeValue(VariantLogicalType type_id,
                            const VariantNode& node);

}  // namespace duckdb
