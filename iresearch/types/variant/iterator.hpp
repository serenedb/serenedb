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

#include <span>
#include <utility>
#include <vector>

#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace duckdb {

class Vector;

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

//! A value in the shredded (typed) component: a position in a layer of its tree
class ShreddedVariantNode {
 public:
  ShreddedVariantNode() = default;
  ShreddedVariantNode(const RecursiveUnifiedVectorFormat& layer, idx_t index)
    : layer(&layer), index(index) {}

 public:
  const RecursiveUnifiedVectorFormat& Layer() const { return *layer; }
  //! The (logical) index into the layer
  idx_t Index() const { return index; }

  VariantLogicalType GetTypeId(this ShreddedVariantNode self);
  const_data_ptr_t GetDataPointer(this ShreddedVariantNode self);
  string_t GetString(this ShreddedVariantNode self);
  VariantDecimalData GetDecimal(this ShreddedVariantNode self);

 private:
  const RecursiveUnifiedVectorFormat* layer = nullptr;
  idx_t index = 0;
};

//! A lightweight cursor pointing at a single logical VARIANT value.
class VariantNode {
 public:
  using Object = VariantObjectIterator;
  using Array = VariantArrayIterator;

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
      case Kind::SHREDDED:
        return shredded.GetTypeId();
      default:
        ThrowMissing();
    }
  }

  //! Returns the fixed-width primitive payload loaded as T (e.g.
  //! GetData<int32_t>())
  template<typename T>
  T GetData() const {
    return Load<T>(GetDataPointer());
  }
  //! Returns the (variable-length) string payload of a
  //! VARCHAR/BLOB/BIGNUM/GEOMETRY/BITSTRING value
  string_t GetString() const {
    return kind == Kind::UNSHREDDED ? unshredded.GetString()
                                    : Shredded().GetString();
  }

  //! Returns a pointer to the raw payload of a fixed-width primitive value
  const_data_ptr_t GetDataPointer() const {
    return kind == Kind::UNSHREDDED ? unshredded.GetDataPointer()
                                    : Shredded().GetDataPointer();
  }
  //! The size of the data BLOB of the row an unshredded value lives in, 0 for
  //! any other value
  idx_t BlobSize() const {
    return kind == Kind::UNSHREDDED ? unshredded.BlobSize() : 0;
  }
  //! Returns the decimal payload of a DECIMAL value
  VariantDecimalData GetDecimal() const {
    return kind == Kind::UNSHREDDED ? unshredded.GetDecimal()
                                    : Shredded().GetDecimal();
  }

  //! The (key, value) children of an OBJECT value (merging shredded +
  //! unshredded) in the order they are stored in
  IRS_FORCE_INLINE VariantObjectIterator GetObjectChildren() const;
  //! Lazily iterates the element values of an ARRAY value
  IRS_FORCE_INLINE VariantArrayIterator GetArrayChildren() const;
  //! The value of a field of an OBJECT. It is missing if this is no OBJECT
  VariantNode GetField(const string_t& key) const;

 private:
  VariantNode(PlainVariantNode unshredded, ShreddedVariantNode shredded,
              bool has_leftover)
    : unshredded(unshredded),
      shredded(shredded),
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
  static bool IsMissing(const RecursiveUnifiedVectorFormat& node, idx_t index);
  [[noreturn]] static void ThrowMissing();

  ShreddedVariantNode Shredded() const {
    D_ASSERT(kind == Kind::SHREDDED);
    return shredded;
  }

 private:
  //! UNSHREDDED: the value in the unshredded component
  //! SHREDDED: the leftover fields of an OBJECT there if 'has_leftover' is set,
  //! any value of the same row otherwise
  PlainVariantNode unshredded;

  //! SHREDDED: the position in the current layer of the shredded format tree
  //! (the resolved 'typed_value', i.e. the object struct, the array list, or
  //! the primitive)
  ShreddedVariantNode shredded;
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
  VariantArrayIterator() = default;
  IRS_FORCE_INLINE explicit VariantArrayIterator(const VariantNode& array)
    : unshredded(array.unshredded) {
    if (array.kind == VariantNode::Kind::SHREDDED) {
      //! The array's elements live at flat positions (offset + i) in the list's
      //! child layer
      const auto& layer = array.shredded.Layer();
      const auto& list = layer.unified;
      const auto& entry =
        list
          .GetData<list_entry_t>()[list.sel->get_index(array.shredded.Index())];
      base = entry.offset;
      length = entry.length;
      element_node = &layer.children[0];
    } else {
      const auto nested = unshredded.GetNestedData();
      base = nested.children_idx;
      length = nested.child_count;
    }
  }

 public:
  idx_t size() const { return length; }
  VariantFixedValues GetFixedValues() const;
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
  return VariantArrayIterator(*this);
}

//! The children of an OBJECT VariantNode by their position: the shredded
//! (typed) fields, then the leftover unshredded fields. Iterating over them
//! skips the fields that are missing.
class VariantObjectIterator {
 public:
  VariantObjectIterator() = default;
  IRS_FORCE_INLINE explicit VariantObjectIterator(const VariantNode& object)
    : unshredded_fields(
        object.unshredded,
        object.kind == VariantNode::Kind::SHREDDED && !object.has_leftover
          ? VariantNestedData{}
          : object.unshredded.GetNestedData()),
      shredded(object.shredded) {
    if (object.kind == VariantNode::Kind::SHREDDED) {
      typed_fields = StructType::GetChildTypes(shredded.Layer().logical_type);
    }
  }

 public:
  idx_t size() const { return typed_fields.size() + unshredded_fields.size(); }
  //! Only a shredded typed field can be missing, i.e. absent for this row
  bool IsMissing(idx_t position) const {
    return position < typed_fields.size() &&
           VariantNode::IsMissing(shredded.Layer().children[position],
                                  shredded.Index());
  }
  string_t Key(idx_t position) const {
    return position < typed_fields.size()
             ? TypedKey(position)
             : unshredded_fields.Key(position - typed_fields.size());
  }
  VariantNode Value(idx_t position) const {
    return position < typed_fields.size()
             ? VariantNode::ResolveShredded(unshredded_fields.Object(),
                                            shredded.Layer().children[position],
                                            shredded.Index())
             : VariantNode(
                 unshredded_fields.Value(position - typed_fields.size()));
  }

  //! A single (key, value) entry of the object
  struct Entry {
    string_t key;
    VariantNode value;
  };

  class Iterator {
   public:
    Iterator(const VariantObjectIterator& parent, idx_t pos)
      : parent(parent), pos(pos) {
      SkipMissing();
    }
    Entry operator*() const { return {parent.Key(pos), parent.Value(pos)}; }
    Iterator& operator++() {  // NOLINT: match stl API
      ++pos;
      SkipMissing();
      return *this;
    }
    bool operator==(const Iterator& other) const { return pos == other.pos; }

   private:
    void SkipMissing() {
      while (pos < parent.size() && parent.IsMissing(pos)) {
        ++pos;
      }
    }

   private:
    const VariantObjectIterator& parent;
    idx_t pos;
  };
  Iterator begin() const {  // NOLINT: match stl API
    return Iterator(*this, 0);
  }
  Iterator end() const {  // NOLINT: match stl API
    return Iterator(*this, size());
  }

 private:
  string_t TypedKey(idx_t position) const;

 private:
  //! UNSHREDDED: all fields; SHREDDED: the leftover (overlay) ones
  PlainVariantObject unshredded_fields;
  //! SHREDDED: the object in its typed struct layer, and the typed fields
  ShreddedVariantNode shredded;
  std::span<const std::pair<Identifier, LogicalType>> typed_fields;
};

inline VariantObjectIterator VariantNode::GetObjectChildren() const {
  return VariantObjectIterator(*this);
}

struct VariantObjectKey {
  string_t key;
  idx_t position;

  bool operator<(const VariantObjectKey& other) const {
    const auto order =
      string_t::StringComparisonOperators::Compare(key, other.key);
    return order != 0 ? order < 0 : position < other.position;
  }
};

//! Sorts the keys of the objects a walk has open, one at every depth
class VariantKeySorter {
 public:
  //! The fields of the object that aren't missing, in the order of their keys,
  //! the last one of a key that repeats. They live until the next object at the
  //! same depth
  template<typename OBJECT>
  std::span<const VariantObjectKey> Sort(const OBJECT& object, idx_t depth) {
    if (buffers.size() <= depth) {
      buffers.resize(depth + 1);
    }
    auto& buffer = buffers[depth];
    auto count = object.size();
    if (buffer.size() != count) {
      buffer.clear();
      buffer.resize(count);
      for (idx_t position = 0; position < count; position++) {
        buffer[position].position = position;
      }
    }
    auto* const keys = buffer.data();
    for (idx_t i = 0; i < count;) {
      const auto position = keys[i].position;
      if (object.IsMissing(position)) {
        count--;
        keys[i].position = keys[count].position;
        keys[count].position = position;
      } else {
        keys[i++].key = object.Key(position);
      }
    }
    const std::span found(keys, count);
    const auto not_in_order = [](const VariantObjectKey& a,
                                 const VariantObjectKey& b) {
      return !(a.key < b.key);
    };
    if (absl::c_adjacent_find(found, not_in_order) == found.end()) {
      return found;
    }
    irs::ordering::UnstableSort(found);
    idx_t distinct = 0;
    for (idx_t i = 0; i < count; i++) {
      if (i + 1 == count || keys[i].key != keys[i + 1].key) {
        std::swap(keys[distinct++], keys[i]);
      }
    }
    return found.first(distinct);
  }

 private:
  irs::TrackedVector<irs::ScratchVector<VariantObjectKey>> buffers;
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
