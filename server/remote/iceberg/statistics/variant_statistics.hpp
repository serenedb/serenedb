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

#include <optional>
#include <set>
#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"

namespace duckdb {

class ClientContext;

//! Accumulates statistics for the shredded sub-fields of a single VARIANT
//! column.
//!
//! Finalize() builds two Iceberg "variant bounds", upper and lower, keyed with
//! normalized JSON paths (e.g.
//! "$['person']['age']") and whose values are the typed primitive bounds.
class IcebergVariantBounds {
 public:
  //! Ingest one stats entry whose path descends into the variant.
  //! full_path is the parsed (unquoted) column path, e.g.
  //! {"v","typed_value","age","typed_value"}. variant_field_start is the index
  //! of the first path element inside the variant (the name_offset returned by
  //! IcebergTableSchema::GetFromPath). col_stats is the list of (name, value)
  //! stat structs.
  void AddStatsEntry(std::span<const std::string> full_path,
                     idx_t variant_field_start,
                     std::span<const Value> col_stats);

  //! True if a shredding type and at least one shredded field bound were
  //! collected.
  bool HasBounds() const { return variant_type_str && !fields.empty(); }

  //! Build the serialized parquet-variant bounds blobs (metadata + value
  //! concatenated) for the lower and upper bounds.
  bool Finalize(ClientContext& context, std::optional<std::string>& lower_blob,
                std::optional<std::string>& upper_blob);

 private:
  struct FieldBound {
    std::vector<std::string> field_names;  // empty == variant root ("$")
    std::optional<std::string> min_value;
    std::optional<std::string> max_value;
  };

  std::optional<std::string> variant_type_str;
  std::vector<FieldBound> fields;
  //! Typed containers with no nulls cover every present parent, even when an
  //! object has excess fields in value.
  std::set<std::vector<std::string>> non_null_containers;
  // path of partially shredded variant values.
  // we do not record stats for partially shredded values since the types may be
  // different
  std::vector<std::vector<std::string>> partial_paths;
};

//! Decodes the parquet-variant bounds blobs produced by IcebergVariantBounds
//! back into a VARIANT Value,
//!
//! The blob is a variant bound according to
//! https://iceberg.apache.org/spec/#bounds-for-variant
struct IcebergVariantBoundsReader {
  //! Decode a bounds blob into a VARIANT Value by using
  //! variant_bytes_to_variant Returns false (leaving result untouched) if the
  //! blob can't be decoded (e.g. the parquet extension isn't loaded, or the
  //! bytes are malformed).
  static bool Deserialize(ClientContext& context, const string_t& blob,
                          Value& result);

  //! Re-key a decoded bounds VARIANT (whose object keys are JSON paths like
  //! "$['age']") to the plain field names used at the call site ("age",
  //! "person.age"), returning a VARIANT Value with the renamed keys below path.
  static bool RekeyBoundsVariant(const Value& bounds_variant,
                                 const std::vector<std::string>& path,
                                 Value& result);
};

}  // namespace duckdb
