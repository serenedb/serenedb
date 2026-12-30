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

#include <span>

#include "iresearch/vector/buffer.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace duckdb {

class VectorCache;
class DictionaryEntry;
struct SelCache;
enum class VectorConstructorAction;

template<typename T>
class VectorIterator;
template<typename T>
class VectorValidValueIterator;
class VectorValidityIterator;

enum class VectorDataInitialization {
  UNINITIALIZED,
  ZERO_INITIALIZE,
};

//! Vector of values of a specified PhysicalType.
class Vector {
 public:
  //! Create a vector that slices another vector
  explicit Vector(const Vector& other, const SelectionVector& sel, idx_t count);
  //! Create a vector that slices another vector between a pair of offsets
  explicit Vector(const Vector& other, idx_t offset, idx_t end);
  //! Create a vector of size one holding the passed on value
  explicit Vector(const Value& value, count_t count);
  //! Create a vector of size capacity (non-standard)
  explicit Vector(LogicalType type, idx_t capacity = STANDARD_VECTOR_SIZE,
                  VectorDataInitialization initialize =
                    VectorDataInitialization::UNINITIALIZED);
  //! Instantiate a vector from a vector cache
  explicit Vector(const VectorCache& cache);
  //! Create a non-owning vector that references the specified data
  Vector(LogicalType type, data_ptr_t dataptr, idx_t count);
  //! Create a vector with an explicitly created vector buffer
  Vector(LogicalType type_p, std::shared_ptr<VectorBuffer> buffer_p)
    : type(std::move(type_p)), buffer(std::move(buffer_p)) {}
  // Copying of vectors is not
  Vector(const Vector& other) = delete;
  // but moving of vectors is allowed
  Vector(Vector&& other) noexcept = default;

 public:
  idx_t size() const {  // NOLINT
    return buffer ? buffer->Size() : 0;
  }

  //! Create a new vector that references the other vector
  static Vector Ref(const Vector& other);

  //! Create a vector that references the specified value.
  void Reference(const Value& value, count_t count);
  //! Causes this vector to reference the data held by the other vector.
  //! The type of the "other" vector should match the type of this vector
  void Reference(const Vector& other);
  //! Reinterpret the data of the other vector as the type of this vector
  //! Note that this takes the data of the other vector as-is and places it in
  //! this vector Without changing the type of this vector
  void Reinterpret(const Vector& other);

  //! Resets a vector from a vector cache.
  //! This turns the vector back into an empty FlatVector with
  //! STANDARD_VECTOR_SIZE entries. The VectorCache is used so this can be done
  //! without requiring any allocations.
  void ResetFromCache(const VectorCache& cache);

  //! Creates a reference to a slice of the other vector
  void Slice(const Vector& other, idx_t offset, idx_t end);
  //! Creates a reference to a slice of the other vector
  void Slice(const Vector& other, const SelectionVector& sel, idx_t count);
  //! Turns the vector into a dictionary vector with the specified dictionary
  void Slice(const SelectionVector& sel, idx_t count);
  //! Slice the vector, keeping the result around in a cache or potentially
  //! using the cache instead of slicing
  void Slice(const SelectionVector& sel, idx_t count, SelCache& cache);
  //! Turn this vector into a dictionary vector
  void Dictionary(idx_t dictionary_size, const SelectionVector& sel,
                  idx_t count);
  //! Creates a reference to a dictionary of the other vector
  void Dictionary(const Vector& dict, idx_t dictionary_size,
                  const SelectionVector& sel, idx_t count);
  //! Creates a dictionary on the reusable dict
  void Dictionary(std::shared_ptr<DictionaryEntry> reusable_dict,
                  const SelectionVector& sel, idx_t sel_count);

  //! Creates the data of this vector with the specified type. Any data that
  //! is currently in the vector is destroyed.
  void Initialize(VectorDataInitialization data_initialize =
                    VectorDataInitialization::UNINITIALIZED,
                  idx_t capacity = STANDARD_VECTOR_SIZE);

  std::string ToString() const;

  //! Flatten the vector, removing any compression and turning it into a
  //! FLAT_VECTOR While Flatten mutates the buffers / vector type, it does not
  //! change the *logical* representation of a vector As such, it can be used on
  //! constant vectors.
  void Flatten() const;
  void Flatten(const SelectionVector& sel, idx_t count) const;

  //! Creates a UnifiedVectorFormat of a vector
  //! The UnifiedVectorFormat allows efficient reading of vectors regardless of
  //! their vector type It contains (1) a data pointer, (2) a validity mask, and
  //! (3) a selection vector Access to the individual vector elements can be
  //! performed through data_pointer[sel_idx[i]]/validity[sel_idx[i]] The most
  //! common vector types (flat, constant & dictionary) can be converted to the
  //! canonical format "for free" ToUnifiedFormat was originally called Orrify,
  //! as a tribute to Orri Erling who came up with it
  void ToUnifiedFormat(UnifiedVectorFormat& data) const;
  //! Only the validity and the selection of the format may be read
  void ValidityToUnifiedFormat(UnifiedVectorFormat& data) const;

  //! Recursively calls UnifiedVectorFormat on a vector and its child vectors
  //! (for nested types)
  static void RecursiveToUnifiedFormat(const Vector& input,
                                       RecursiveUnifiedVectorFormat& data);

  //! Turn the vector into a sequence vector
  void Sequence(int64_t start, int64_t increment, idx_t count);

  //! Turn the vector into a shredded variant vector
  void Shred(Vector& shredded_data, idx_t capacity);

  //! Verify that the Vector is in a consistent, not corrupt state. DEBUG
  //! FUNCTION ONLY!
  void Verify() const;
  void Verify(const SelectionVector& sel, idx_t count) const;

  //! Returns the [index] element of the Vector as a Value.
  Value GetValue(idx_t index) const { return GetValue(*this, index); }
  //! Sets the [index] element of the Vector to the specified Value.
  void SetValue(idx_t index, const Value& val);

  void AddAuxiliaryData(std::unique_ptr<AuxiliaryDataHolder> data) {
    buffer->AddAuxiliaryData(std::move(data));
  }
  void AddHeapReference(const Vector& other);

  void Append(const Value& value, VectorAppendMode append_mode =
                                    VectorAppendMode::ERROR_ON_NO_SPACE) {
    buffer->AppendValue(GetType(), value, append_mode);
  }
  void Append(
    const Vector& source, idx_t count,
    VectorAppendMode append_mode = VectorAppendMode::ERROR_ON_NO_SPACE);
  void Append(
    const Vector& source, const SelectionVector& sel, idx_t count,
    VectorAppendMode append_mode = VectorAppendMode::ERROR_ON_NO_SPACE) {
    buffer->Append(source, sel, count, append_mode);
  }
  void Copy(const Vector& source, const SelectionVector& source_sel,
            idx_t source_offset, idx_t target_offset, idx_t copy_count);

  //! Reserve space for at least "to_reserve" elements
  void Reserve(idx_t to_reserve);

  void Serialize(Serializer& serializer, bool compressed_serialization = true);
  static void SerializeParts(Serializer& serializer, const LogicalType& type,
                             std::span<const Vector* const> parts);
  void Deserialize(Deserializer& deserializer, idx_t count);

  //! Returns the uncompressed size of the data stored within this vector
  idx_t GetDataSize() const;
  idx_t GetDataSize(idx_t count) const;
  //! Returns the data allocated by the vector buffers
  idx_t GetAllocationSize() const;

  // Getters
  inline VectorType GetVectorType() const {
    auto& buffer_ref = GetBufferRef();
    if (!buffer_ref) {
      return VectorType::FLAT_VECTOR;
    }
    return buffer_ref->GetVectorType();
  }
  const LogicalType& GetType() const { return type; }
  VectorBuffer& BufferMutable() { return *buffer; }
  const VectorBuffer& Buffer() const { return *buffer; }
  const std::shared_ptr<VectorBuffer>& GetBufferRef() const { return buffer; }
  void SetBuffer(std::shared_ptr<VectorBuffer> buffer_p) {
    buffer = std::move(buffer_p);
  }

  // Setters
  void SetVectorType(VectorType vector_type);
  void FlattenAndSetConstant();

  // Transform vector to an equivalent dictionary vector
  static void DebugTransformToDictionary(Vector& vector);
  // Transform vector to an equivalent nested vector
  static void DebugShuffleNestedVector(Vector& vector);

  template<typename T>
  VectorIterator<T> Values() const;

  template<typename T>
  VectorValidValueIterator<T> ValidValues() const;

  VectorValidityIterator Validity() const;

  //! This allows a vector to reference another vector while const
  //! This is only used internally in `Flatten` - since referencing
  // an arbitrary other vector could change the logical data contained in the
  // vector (and not be const)
  void ConstReference(const Vector& other) const;

 private:
  //! Returns the [index] element of the Vector as a Value.
  static Value GetValue(const Vector& v, idx_t index);
  //! Returns the [index] element of the Vector as a Value.
  static Value GetValueInternal(const Vector& v, idx_t index);

  //! Create a vector that references the other vector
  Vector(const Vector& other, VectorConstructorAction action);

 protected:
  //! The type of the elements stored in the vector (e.g. integer, float)
  LogicalType type;
  //! The main buffer holding the data of the vector
  mutable std::shared_ptr<VectorBuffer> buffer;
};

}  // namespace duckdb

#include "iresearch/vector/iterator.hpp"
