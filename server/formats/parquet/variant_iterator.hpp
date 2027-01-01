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
#include <optional>

#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/formats/parquet/variant_decoder.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

//! A "group" in the Parquet shredded VARIANT layout: STRUCT(value BLOB,
//! [typed_value <T>]). The recursive view builds the (type-specific)
//! VectorIterators of the group tree once, so each layer can be navigated by
//! index during the (per-row) single-pass conversion.
enum class ParquetGroupKind : uint8_t {
  LEAF,
  OBJECT,
  ARRAY,
};

struct ShreddedGroupView {
  //! 'value' (the binary-encoded fallback / overlay)
  std::unique_ptr<VectorIterator<string_t>> value;

  //! Whether the group has a 'typed_value' (a shredded representation)
  bool has_typed_value = false;
  ParquetGroupKind kind = ParquetGroupKind::LEAF;
  LogicalType typed_type;
  //! The raw 'typed_value' Vector (LEAF primitive / OBJECT struct / ARRAY list)
  //! - used to Reference it directly into a shredded output (see
  //! ParquetVariantConversion::ConvertToShredded)
  optional_ptr<Vector> typed_value_vec;

  //! LEAF: the typed primitive values (type-erased; read typed via GetData<T>
  //! where T is known)
  UnifiedVectorFormat leaf_format;

  //! ARRAY: the list entries + the element (group) sub-view
  std::unique_ptr<VectorIterator<list_entry_t>> list;
  std::unique_ptr<ShreddedGroupView> element;

  //! OBJECT: the struct's validity + the field names + their (group) sub-views
  std::unique_ptr<VectorValidityIterator> typed_validity;
  std::vector<std::string> field_names;
  std::vector<std::unique_ptr<ShreddedGroupView>> fields;

  //! Build the view recursively from a group Vector
  void Build(Vector& group);
};

class ParquetVariantIterator;
class ParquetObjectIterator;
class ParquetArrayIterator;

//! A DECIMAL of a Parquet VARIANT. Its value is stored in the size of the
//! Parquet type, which can be smaller than the one the width implies
struct ParquetVariantDecimal {
  template<typename T>
  T GetValue() const {
    return static_cast<T>(value);
  }

  uint32_t width;
  uint32_t scale;
  hugeint_t value;
};

//! A lightweight cursor pointing at a single logical Parquet VARIANT value. A
//! value is either SHREDDED (a position in a typed vector tree) or BINARY (a
//! Spark variant-encoded value at a byte offset in a 'value' blob).
class ParquetVariantNode {
 public:
  using Object = ParquetObjectIterator;
  using Array = ParquetArrayIterator;

  enum class Kind : uint8_t {
    NULL_VALUE,
    MISSING,
    SHREDDED,
    BINARY,
  };

 public:
  ParquetVariantNode() : kind(Kind::NULL_VALUE) {}

 public:
  static ParquetVariantNode MakeNull() {
    return ParquetVariantNode(Kind::NULL_VALUE);
  }
  static ParquetVariantNode MakeMissing() {
    return ParquetVariantNode(Kind::MISSING);
  }
  //! A position in the shredded (typed) tree
  static ParquetVariantNode MakeShredded(const ShreddedGroupView& view,
                                         idx_t index) {
    ParquetVariantNode result(Kind::SHREDDED);
    result.view = &view;
    result.index = index;
    return result;
  }
  //! A Spark variant-encoded value starting at 'data' (its header byte); 'end'
  //! is one past the end of the 'value' blob the value lives in (for
  //! bounds-checking the binary reads).
  static ParquetVariantNode MakeBinary(const ParquetVariantIterator& state,
                                       const_data_ptr_t data,
                                       const_data_ptr_t end) {
    ParquetVariantNode result(Kind::BINARY);
    result.state = &state;
    result.binary = data;
    result.binary_end = end;
    return result;
  }

 public:
  bool IsNull() const { return kind == Kind::NULL_VALUE; }
  bool IsMissing() const { return kind == Kind::MISSING; }

  VariantLogicalType GetTypeId() const;
  //! Returns the fixed-width primitive payload (loaded / re-encoded as T)
  template<typename T>
  T GetData() const;
  string_t GetString() const;
  ParquetVariantDecimal GetDecimal() const;

  //! The iterator a binary value comes from
  const ParquetVariantIterator& State() const { return *state; }
  //! The fields of a binary OBJECT or the elements of a binary ARRAY
  VariantChildren Children() const {
    D_ASSERT(kind == Kind::BINARY);
    return VariantChildren(binary, binary_end);
  }

 private:
  explicit ParquetVariantNode(Kind kind) : kind(kind) {}

 private:
  Kind kind;
  optional_ptr<const ParquetVariantIterator> state;
  //! SHREDDED: the shredded position
  optional_ptr<const ShreddedGroupView> view;
  idx_t index = 0;
  //! BINARY: the value's start (header byte)
  const_data_ptr_t binary = nullptr;
  //! One past the end of the 'value' blob 'binary' points into (for
  //! bounds-checking the binary reads)
  const_data_ptr_t binary_end = nullptr;
};

//! The (key, value) children of a binary OBJECT by their position
class ParquetObjectIterator {
 public:
  explicit ParquetObjectIterator(const ParquetVariantNode& object)
    : children(object.Children()), state(object.State()) {}

 public:
  idx_t size() const { return children.Count(); }
  static constexpr bool IsMissing(idx_t) { return false; }
  string_t Key(idx_t position) const;
  ParquetVariantNode Value(idx_t position) const {
    return ParquetVariantNode::MakeBinary(state, children.Child(position),
                                          children.End());
  }

 private:
  VariantChildren children;
  std::reference_wrapper<const ParquetVariantIterator> state;
};

//! Iterates the element values of a binary ARRAY. Random-access.
class ParquetArrayIterator {
 public:
  explicit ParquetArrayIterator(const ParquetVariantNode& array)
    : children(array.Children()), state(array.State()) {}

 public:
  idx_t size() const { return children.Count(); }
  ParquetVariantNode operator[](idx_t i) const {
    return ParquetVariantNode::MakeBinary(state, children.Child(i),
                                          children.End());
  }

 private:
  VariantChildren children;
  std::reference_wrapper<const ParquetVariantIterator> state;
};

//! Iterates a shredded Parquet VARIANT column (metadata + group), handing out
//! ParquetVariantNode cursors per row. Binary (Spark-encoded) values are read
//! directly from the 'value' blobs; fixed-width payloads are fetched by value
//! (no materialization).
class ParquetVariantIterator {
 public:
  ParquetVariantIterator(Vector& metadata, Vector& group);
  //! Binary-only: each row is a full Spark variant-encoded value (the metadata
  //! blob immediately followed by the value blob). There is no shredded group -
  //! the value is read right after the metadata.
  explicit ParquetVariantIterator(Vector& metadata_vec)
    : metadata(metadata_vec) {}

 public:
  //! Reset the per-row state (lazily-decoded metadata) for a new row
  void BeginRow(idx_t row);
  //! Resolve the root value of 'row' (a missing root is promoted to a SQL NULL)
  ParquetVariantNode Root(idx_t row) const;
  //! Resolve the root of a binary-only row: the value blob starts right after
  //! the metadata
  ParquetVariantNode BinaryRoot() const;
  //! Resolve the value of the group 'view' at logical position 'index'
  ParquetVariantNode ResolveGroup(const ShreddedGroupView& view,
                                  idx_t index) const;

  //! The (lazily-decoded) Variant metadata of the current row
  const VariantMetadata& GetMetadata() const;

  //! The recursive view of the Parquet group tree (used by the
  //! shredded-conversion path)
  const ShreddedGroupView& GetRootView() const { return root_view; }

 private:
  ShreddedGroupView root_view;

  VectorIterator<string_t> metadata;

  idx_t current_row = 0;
  mutable std::optional<VariantMetadata> current_metadata;
  mutable bool metadata_is_current = false;
};

//! Convert a Parquet VARIANT (metadata + group) into DuckDB's SHREDDED VARIANT
//! format: the Parquet typed_value columns are referenced directly where they
//! map exactly, and leftover/binary 'value' data (including the entire value
//! when there is no 'typed_value' at all) goes into the unshredded component.
class ParquetVariantConversion {
 public:
  //! Convert binary Variant values (each row being the metadata blob followed
  //! by the value blob) into the canonical VARIANT 'result' in a single pass
  static void ConvertBinary(Vector& metadata_and_value, Vector& result,
                            idx_t count);

  //! Convert VARIANT values into the Parquet Variant layout declared by
  //! 'result's type -- struct<metadata BLOB, value BLOB[, typed_value ...]>.
  //! This is 'variant_to_parquet_variant's conversion, and also the storage of
  //! the arrow.parquet.variant canonical extension type.
  static void ToParquetVariant(const Vector& variant, idx_t count,
                               Vector& result);
};

}  // namespace duckdb
