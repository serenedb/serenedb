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

#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

enum class UnionInvalidReason : uint8_t {
  VALID,
  TAG_OUT_OF_RANGE,
  NO_MEMBERS,
  VALIDITY_OVERLAP,
  TAG_MISMATCH,
  NULL_TAG,
};

struct UnionVector {
  // Unions are stored as structs, but the first child is always the "tag"
  // vector, specifying the currently selected member for that row.
  // The remaining children are the members of the union.
  // INVARIANTS:
  // 1.  Only one member vector (the one "selected" by the tag) can be
  //   non-NULL in each row.
  //
  // 2.  The validity of the tag vector always matches the validity of the
  //   union vector itself.
  //
  //  3.  A valid union cannot have a NULL tag, but the selected member can
  //    be NULL. therefore, there is a difference between a union that "is"
  //    NULL and a union that "holds" a NULL. The latter still has a valid
  //    tag.
  //
  // 4.  For each tag in the tag vector, 0 <= tag < |members|

  static const Vector& GetTags(const Vector& v);
  static Vector& GetTags(Vector& v);

  //! Get the member vector of a union vector by index
  static const Vector& GetMember(const Vector& vector, idx_t member_index);
  static Vector& GetMember(Vector& vector, idx_t member_index);

  //! Set every entry in the UnionVector to a specific member.
  //! This is useful to set the entire vector to a single member, e.g. when
  //! "creating" a union to return in a function, when you only have one
  //! alternative to return. if 'keep_tags_for_null' is false, the tags will be
  //! set to NULL where the member is NULL. (the validity of the tag vector will
  //! match the selected member vector) otherwise, they are all set to the
  //! 'tag'. This will also handle invalidation of the non-selected members
  static void SetToMember(Vector& vector, union_tag_t tag,
                          Vector& member_vector, idx_t count,
                          bool keep_tags_for_null);

  static UnionInvalidReason CheckUnionValidity(
    Vector& vector, idx_t count,
    const SelectionVector& sel = *FlatVector::IncrementalSelectionVector());
};

}  // namespace duckdb
