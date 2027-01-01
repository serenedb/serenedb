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

#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class VectorListBuffer : public StandardVectorBuffer {
 public:
  explicit VectorListBuffer(Allocator& allocator, capacity_t capacity,
                            std::unique_ptr<Vector> vector);
  explicit VectorListBuffer(
    Allocator& allocator, capacity_t capacity, const LogicalType& list_type,
    capacity_t child_capacity = capacity_t(STANDARD_VECTOR_SIZE));
  explicit VectorListBuffer(
    capacity_t capacity, const LogicalType& list_type,
    capacity_t child_capacity = capacity_t(STANDARD_VECTOR_SIZE));
  explicit VectorListBuffer(data_ptr_t data, count_t count,
                            const Vector& vector);
  explicit VectorListBuffer(AllocatedData allocated_data, count_t count,
                            const Vector& vector);

 public:
  Vector& GetChild() { return *child; }
  const Vector& GetChild() const { return *child; }
  std::unique_ptr<Vector>& GetChildMutable() { return child; }
  void Reserve(idx_t to_reserve) { child->Reserve(to_reserve); }

  void AppendToChild(const Vector& to_append, idx_t to_append_size) {
    child->Append(to_append, to_append_size, VectorAppendMode::ALLOW_RESIZE);
  }
  void AppendToChild(const Vector& to_append, const SelectionVector& sel,
                     idx_t to_append_size);

  void PushBack(const Value& insert) {
    child->Append(insert, VectorAppendMode::ALLOW_RESIZE);
  }

  idx_t GetChildSize() const { return child->size(); }

  idx_t GetChildCapacity() const { return FlatVector::GetCapacity(*child); }
  void SetChildSize(idx_t new_size) { FlatVector::SetSize(*child, new_size); }

 public:
  idx_t GetDataSize(const LogicalType& type, idx_t count) const override;
  idx_t GetAllocationSize() const override;
  std::shared_ptr<VectorBuffer> Flatten(const LogicalType& type) const override;
  Value GetValue(const LogicalType& type, idx_t index) const override;

 protected:
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              idx_t offset, idx_t end) override;
  std::shared_ptr<VectorBuffer> ConstantSliceInternal(const LogicalType& type,
                                                      count_t count) override;
  std::shared_ptr<VectorBuffer> CreateBuffer(AllocatedData&& new_data,
                                             count_t count) const override;
  void CopyInternal(const Vector& source, const SelectionVector& source_sel,
                    idx_t source_offset, idx_t target_offset,
                    idx_t copy_count) override;
  void SetValueInternal(const LogicalType& type, idx_t index,
                        const Value& val) override;
  std::shared_ptr<VectorBuffer> FlattenSliceInternal(
    const LogicalType& type, const SelectionVector& sel,
    idx_t count) const override;
  void VerifyInternal(const LogicalType& type, const SelectionVector& sel,
                      idx_t count) const override;

 private:
  //! child vectors used for nested data
  std::unique_ptr<Vector> child;
};

struct ListVector {
  //! Gets a reference to the underlying child-vector of a list
  static const Vector& GetChild(const Vector& vector);
  //! Gets a mutable reference to the underlying child-vector of a list
  static Vector& GetChildMutable(Vector& vector);
  //! Gets the total size of the underlying child-vector of a list
  static idx_t GetListSize(const Vector& vector);
  //! Sets the total size of the underlying child-vector of a list
  static void SetListSize(Vector& vec, idx_t size);
  //! Gets the total capacity of the underlying child-vector of a list
  static idx_t GetListCapacity(const Vector& vector);
  //! Sets the total capacity of the underlying child-vector of a list
  static void Reserve(Vector& vec, idx_t required_capacity);
  static void Append(Vector& target, const Vector& source, idx_t source_size);
  static void Append(Vector& target, const Vector& source,
                     const SelectionVector& sel, idx_t source_size);
  static list_entry_t Extend(Vector& vector, idx_t count);
  static idx_t AppendList(Vector& vector, idx_t row, idx_t count);
  //! Returns information to only copy a section of a list child vector
  static ConsecutiveChildListInfo GetConsecutiveChildListInfo(
    const Vector& list, idx_t offset, idx_t count);
  //! Slice and flatten a child vector to only contain a consecutive subsection
  //! of the child entries
  static void GetConsecutiveChildSelVector(const Vector& list,
                                           SelectionVector& sel, idx_t offset,
                                           idx_t count);
  //! Returns the total number of entries in the list
  static idx_t GetTotalEntryCount(const Vector& list);
  static std::optional<Vector> SelectUsedElements(const Vector& vector,
                                                  idx_t begin, idx_t end);
  static void DropUnusedElements(Vector& vector, idx_t count) {
    if (const auto selected = SelectUsedElements(vector, 0, count)) {
      vector.Reference(*selected);
    }
  }

 private:
  template<typename T>
  static T& GetEntryInternal(T& vector);
};

}  // namespace duckdb
