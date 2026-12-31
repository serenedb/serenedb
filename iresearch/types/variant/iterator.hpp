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

#include <absl/algorithm/container.h>
#include <absl/base/attributes.h>

#include <vector>

#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace duckdb {

class Vector;

//! The order in which the children of an OBJECT are iterated
enum class VariantIterationOrder {
  //! The order in which the children are physically stored (no sorting)
  INTERNAL,
  //! Sorted by object key
  LEXICOGRAPHIC,
};

//===--------------------------------------------------------------------===//
// VariantIterator
//===--------------------------------------------------------------------===//
// VariantIterator iterates over the logical values of a VARIANT vector
// *without* unshredding it, handing out a VariantNode cursor per row (each
// cursor points at a single logical value/node).
//
// A VARIANT vector is either stored in its canonical "unshredded" layout:
//     STRUCT(
//         keys VARCHAR[],
//         children STRUCT(key_id UINTEGER, value_id UINTEGER)[],
//         values STRUCT(type_id UTINYINT, byte_offset UINTEGER)[],
//         data BLOB
//     )
// or as a SHREDDED_VECTOR which combines a typed ("shredded") representation
// with the leftover "unshredded" component for everything that did not fit the
// shredded schema.
//
// For a shredded vector the iterator descends into the typed shredded tree
// directly and only falls back to the unshredded component for the leftover
// values, merging the two on the fly.

class VariantNode;

//! Shared state required to iterate a single VARIANT vector. Owns the vector
//! iterators / flattened vectors that the individual VariantNode cursors point
//! into - so it must outlive any cursor.
class VariantIterator {
 public:
  explicit VariantIterator(const Vector& variant);
  //! Build directly from the separate unshredded + shredded components (the
  //! STRUCT(unshredded, shredded) intermediate produced during unshredding,
  //! which is not itself a SHREDDED_VECTOR)
  VariantIterator(const Vector& unshredded, const Vector& shredded);
  VariantIterator(const VariantIterator&) = delete;
  VariantIterator& operator=(const VariantIterator&) = delete;

 public:
  //! Whether the row is a (SQL) NULL variant
  bool RowIsValid(idx_t row) const;
  //! Returns a cursor pointing at the root value of the given row
  VariantNode Root(idx_t row) const;

 private:
  VariantNode ShreddedRoot(idx_t row) const;

  //! The "core": the unshredded component
  RecursiveUnifiedVectorFormat unshredded_format;
  UnifiedVariantVectorData unshredded;

  //! Whether the variant vector is shredded
  bool is_shredded = false;
  //! The shredded component - the (recursive) view of the root of the shredded
  //! tree
  RecursiveUnifiedVectorFormat shredded_format;
};

class VariantArrayIterator;
class VariantObjectIterator;

//! A lightweight cursor pointing at a single logical VARIANT value.
class VariantNode {
 public:
  enum class Kind : uint8_t {
    NULL_VALUE,  //! a (SQL/variant) NULL value
    MISSING,     //! an absent value (e.g. a missing object field)
    UNSHREDDED,  //! a value living in the unshredded component
    SHREDDED,    //! a value living in the shredded (typed) component
  };

 public:
  VariantNode() = default;
  explicit VariantNode(PlainVariantNode value)
    : unshredded(value), kind(Kind::UNSHREDDED) {}

 public:
  bool IsNull() const { return kind == Kind::NULL_VALUE; }
  bool IsMissing() const { return kind == Kind::MISSING; }
  const PlainVariantNode* GetUnshredded() const {
    return kind == Kind::UNSHREDDED ? &unshredded : nullptr;
  }

  //! The logical type of the value the cursor points at
  VariantLogicalType GetTypeId() const {
    switch (kind) {
      case Kind::NULL_VALUE:
        return VariantLogicalType::VARIANT_NULL;
      case Kind::UNSHREDDED:
        return unshredded.GetTypeId();
      default:
        return GetShreddedTypeId();
    }
  }

  //! Returns the fixed-width primitive payload loaded as T (e.g.
  //! GetData<int32_t>()). For a DECIMAL the payload follows the (width, scale)
  //! prefix, so T must match the physical type implied by the width.
  template<typename T>
  T GetData() const {
    if (GetTypeId() == VariantLogicalType::DECIMAL) {
      return Load<T>(GetDecimal().value_ptr);
    }
    return Load<T>(GetDataPointer());
  }
  //! Returns the (variable-length) string payload of a
  //! VARCHAR/BLOB/BIGNUM/GEOMETRY/BITSTRING value
  string_t GetString() const {
    return kind == Kind::UNSHREDDED ? unshredded.GetString()
                                    : GetShreddedString();
  }
  //! Returns the (width, scale) of a DECIMAL value
  VariantDecimalProperties GetDecimalProperties() const {
    auto decimal = GetDecimal();
    return VariantDecimalProperties(decimal.width, decimal.scale);
  }

  //! Returns a pointer to the raw payload of a fixed-width primitive value
  const_data_ptr_t GetDataPointer() const {
    return kind == Kind::UNSHREDDED ? unshredded.GetDataPointer()
                                    : GetShreddedDataPointer();
  }
  //! The size of the data BLOB of the row an unshredded value lives in, 0 for
  //! any other value
  idx_t BlobSize() const {
    return kind == Kind::UNSHREDDED ? unshredded.BlobSize() : 0;
  }
  //! Returns the decimal payload of a DECIMAL value
  VariantDecimalData GetDecimal() const {
    return kind == Kind::UNSHREDDED ? unshredded.GetDecimal()
                                    : GetShreddedDecimal();
  }

  //! Iterates the (key, value) children of an OBJECT value (merging shredded +
  //! unshredded) in the requested order. LEXICOGRAPHIC sorts by key (currently
  //! materialized + sorted up-front).
  VariantObjectIterator GetObjectChildren(
    VariantIterationOrder order = VariantIterationOrder::INTERNAL) const;
  //! Lazily iterates the element values of an ARRAY value
  VariantArrayIterator GetArrayChildren() const;
  VariantNode GetField(const string_t& key) const;

 private:
  VariantNode(PlainVariantNode unshredded,
              const RecursiveUnifiedVectorFormat& content, idx_t index,
              bool has_leftover)
    : unshredded(unshredded),
      shredded_format(&content),
      shredded_index(index),
      kind(Kind::SHREDDED),
      has_leftover(has_leftover) {}

  static VariantNode Missing() {
    VariantNode result;
    result.kind = Kind::MISSING;
    return result;
  }

  //! Resolve the shredded node (a "STRUCT(typed_value, [untyped_value_index])"
  //! wrapper, or a flattened primitive) at the given index into a concrete
  //! cursor. 'unshredded' is any value of the row in the unshredded component
  static VariantNode ResolveShredded(PlainVariantNode unshredded,
                                     const RecursiveUnifiedVectorFormat& node,
                                     idx_t index);

  VariantLogicalType GetShreddedTypeId() const;
  const_data_ptr_t GetShreddedDataPointer() const;
  string_t GetShreddedString() const;
  VariantDecimalData GetShreddedDecimal() const;

 private:
  //! UNSHREDDED: the value in the unshredded component
  //! SHREDDED: the leftover fields of an OBJECT there if 'has_leftover' is set,
  //! any value of the same row otherwise
  PlainVariantNode unshredded;

  //! SHREDDED: the current layer in the shredded format tree (the resolved
  //! 'typed_value', i.e. the object struct, the array list, or the primitive)
  const RecursiveUnifiedVectorFormat* shredded_format = nullptr;
  //! SHREDDED: the (logical) index into shredded_format
  idx_t shredded_index = 0;
  Kind kind{Kind::NULL_VALUE};
  bool has_leftover = false;

  friend class VariantIterator;
  friend class VariantArrayIterator;
  friend class VariantObjectIterator;
};

inline VariantNode VariantIterator::Root(idx_t row) const {
  if (is_shredded) {
    return ShreddedRoot(row);
  }
  //! The unshredded root value lives at values[0]
  return unshredded.RowIsValid(row)
           ? VariantNode(PlainVariantNode(unshredded, row, 0))
           : VariantNode();
}

inline bool VariantIterator::RowIsValid(idx_t row) const {
  //! A VARIANT is never NULL at the root via a VARIANT_NULL value (that is
  //! reserved for nested values) - a root that resolves to NULL is a genuine
  //! SQL NULL. This matches the semantics of unshredding, where a shredded
  //! value whose typed leaf is NULL (with no unshredded leftover) becomes a SQL
  //! NULL.
  return !Root(row).IsNull();
}

//! Lazily iterates the element values of an ARRAY VariantNode. Random-access:
//! no child cursor is materialized until it is dereferenced.
class VariantArrayIterator {
 public:
  explicit VariantArrayIterator(PlainVariantNode array) : unshredded(array) {
    const auto nested = array.GetNestedData();
    base = nested.children_idx;
    length = nested.child_count;
  }
  VariantArrayIterator(PlainVariantNode unshredded,
                       const RecursiveUnifiedVectorFormat& array, idx_t index);

 public:
  idx_t size() const { return length; }
  VariantNode operator[](idx_t i) const {
    return element_node
             ? VariantNode::ResolveShredded(unshredded, *element_node, base + i)
             : VariantNode(unshredded.GetChild(base + i));
  }

  class Iterator {
   public:
    Iterator(const VariantArrayIterator& parent, idx_t pos)
      : parent(parent), pos(pos) {}
    VariantNode operator*() const { return parent[pos]; }
    Iterator& operator++() {  // NOLINT: match stl API
      ++pos;
      return *this;
    }
    bool operator==(const Iterator& other) const { return pos == other.pos; }

   private:
    const VariantArrayIterator& parent;
    idx_t pos;
  };
  Iterator begin() const {  // NOLINT: match stl API
    return Iterator(*this, 0);
  }
  Iterator end() const {  // NOLINT: match stl API
    return Iterator(*this, length);
  }

 private:
  //! UNSHREDDED: the array itself; SHREDDED: any value of its row
  PlainVariantNode unshredded;
  idx_t length;
  //! UNSHREDDED: the 'children' base index; SHREDDED: the list offset of the
  //! array's elements
  idx_t base;
  //! SHREDDED: the element layer of the array
  const RecursiveUnifiedVectorFormat* element_node = nullptr;
};

inline VariantArrayIterator VariantNode::GetArrayChildren() const {
  return kind == Kind::SHREDDED
           ? VariantArrayIterator(unshredded, *shredded_format, shredded_index)
           : VariantArrayIterator(unshredded);
}

//! A single (key, value) entry of an OBJECT
template<typename NODE>
struct VariantObjectEntry {
  string_t key;
  NODE value;
};

template<typename NODE>
void SortVariantEntries(std::vector<VariantObjectEntry<NODE>>& entries) {
  const auto by_key = [](const auto& a, const auto& b) {
    return a.key < b.key;
  };
  if (!absl::c_is_sorted(entries, by_key)) {
    absl::c_sort(entries, by_key);
  }
}

//! Iterates the (key, value) children of an OBJECT VariantNode, merging the
//! shredded (typed) fields with the leftover unshredded fields. There are two
//! backing modes:
//!   - INTERNAL order: lazy forward iteration over the raw entries (skipping
//!   missing fields)
//!   - LEXICOGRAPHIC order: iterates the materialized + sorted
//!   'ordered_entries'
class VariantObjectIterator {
 public:
  VariantObjectIterator(const VariantNode& object, VariantIterationOrder order);

 public:
  //! Forward iterator over the object entries. All modes are position-based, so
  //! the only difference is how an entry at a position is produced (see Load).
  class Iterator {
   public:
    Iterator(const VariantObjectIterator& parent, idx_t pos)
      : parent(parent), pos(pos) {
      Load();
    }
    const VariantObjectEntry<VariantNode>& operator*() const { return current; }
    const VariantObjectEntry<VariantNode>* operator->() const {
      return &current;
    }
    Iterator& operator++() {  // NOLINT: match stl API
      ++pos;
      Load();
      return *this;
    }
    bool operator==(const Iterator& other) const { return pos == other.pos; }

   private:
    //! Loads the entry at the current position, skipping missing fields
    void Load();

   private:
    const VariantObjectIterator& parent;
    idx_t pos;
    VariantObjectEntry<VariantNode> current;
  };
  Iterator begin() const {  // NOLINT: match stl API
    return Iterator(*this, 0);
  }
  Iterator end() const {  // NOLINT: match stl API
    return Iterator(*this, EndPos());
  }

  const std::vector<VariantObjectEntry<VariantNode>>& OrderedEntries() const& {
    D_ASSERT(order == VariantIterationOrder::LEXICOGRAPHIC);
    return ordered_entries;
  }
  std::vector<VariantObjectEntry<VariantNode>> OrderedEntries() && {
    D_ASSERT(order == VariantIterationOrder::LEXICOGRAPHIC);
    return std::move(ordered_entries);
  }

 private:
  //! Materializes the entry at the given raw position (before missing-field
  //! skipping)
  VariantObjectEntry<VariantNode> RawEntry(idx_t raw_pos) const;
  //! The end position in the iteration space
  idx_t EndPos() const {
    return order == VariantIterationOrder::LEXICOGRAPHIC
             ? ordered_entries.size()
             : raw_count;
  }

 private:
  //! UNSHREDDED: the object itself; SHREDDED: its leftover (overlay) object, if
  //! it has one
  PlainVariantNode unshredded;
  VariantIterationOrder order;
  //! Total number of raw entries (typed fields + leftover fields), before
  //! missing-field skipping
  idx_t raw_count;

  //! The 'children' base index of the unshredded object
  idx_t base = 0;

  //! SHREDDED: the object's typed struct layer + its index, and the number of
  //! typed fields
  const RecursiveUnifiedVectorFormat* content;
  idx_t shredded_index;
  idx_t typed_field_count;

  //! LEXICOGRAPHIC: the entries materialized and sorted by key up-front
  std::vector<VariantObjectEntry<VariantNode>> ordered_entries;

  friend class Iterator;
};

//! Specialization of VectorIterator for VectorVariantType.
//! Iterates over a VARIANT vector, handing out a VariantNode cursor per row via
//! operator[]. The cursors point back into the owned VariantIterator, so this
//! iterator must outlive them.
template<>
class VectorIterator<VectorVariantType> {
 public:
  explicit VectorIterator(const Vector& vector)
    : state(vector), count(vector.size()) {}

 public:
  //! Returns a cursor pointing at the root VARIANT value of the given row
  VariantNode operator[](idx_t row) const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return state.Root(row);
  }
  //! Whether the row is a valid (non-NULL) variant
  bool RowIsValid(idx_t row) const { return state.RowIsValid(row); }
  idx_t size() const { return count; }

  class Iterator {
   public:
    Iterator(const VectorIterator& parent, idx_t index)
      : parent(parent), index(index) {}
    VariantNode operator*() const { return parent[index]; }
    Iterator& operator++() {  // NOLINT: match stl API
      ++index;
      return *this;
    }
    bool operator==(const Iterator& other) const {
      return index == other.index;
    }

   private:
    const VectorIterator& parent;
    idx_t index;
  };
  Iterator begin() const {  // NOLINT: match stl API
    return Iterator(*this, 0);
  }
  Iterator end() const {  // NOLINT: match stl API
    return Iterator(*this, count);
  }

 private:
  VariantIterator state;
  idx_t count;
};

}  // namespace duckdb
