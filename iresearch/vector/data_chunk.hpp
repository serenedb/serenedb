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

#include <ranges>
#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class Allocator;
class ClientContext;
class VectorCache;
class Serializer;
class Deserializer;
enum class DebugVerificationMode : uint8_t;

//!  A Data Chunk represents a set of vectors.
/*!
    The data chunk class is the intermediate representation used by the
   execution engine of DuckDB. It effectively represents a subset of a relation.
   It holds a set of vectors that all have the same length.

    DataChunk is initialized using the DataChunk::Initialize function by
   providing it with a vector of TypeIds for the Vector members. By default,
   this function will also allocate a chunk of memory in the DataChunk for the
   vectors and all the vectors will be referencing vectors to the data owned by
   the chunk. The reason for this behavior is that the underlying vectors can
   become referencing vectors to other chunks as well (i.e. in the case an
   operator does not alter the data, such as a Filter operator which only adds a
   selection vector).

    In addition to holding the data of the vectors, the DataChunk also owns the
   selection vector that underlying vectors can point to.
*/
class DataChunk {
 public:
  //! Creates an empty DataChunk
  DataChunk();
  ~DataChunk();

  //! The vectors owned by the DataChunk.
  std::vector<Vector> data;

 public:
  inline idx_t size() const {
    if (count.IsValid()) {
      return count.GetIndex();
    }
    if (!data.empty() && data[0].GetBufferRef()) {
      return data[0].size();
    }
    return DeriveSize();
  }
  idx_t ColumnCount() const { return data.size(); }
  //! The number of rows the vectors of this chunk were initialized to hold
  idx_t GetCapacity() const;
  //! Verify all child vectors have the expected cardinality
  void CheckCardinality(idx_t count_p);
  //! Sets the cardinality of all child vectors of this chunk
  void SetChildCardinality(idx_t count_p);
  //! Sets only the logical cardinality; child vector sizes must be synchronized
  //! separately.
  void SetCardinalityUnsafe(idx_t count_p) { this->count = count_p; }

  Value GetValue(idx_t col_idx, idx_t index) const;

  //! Returns the uncompressed size of the data elements stored in this data
  //! chunk
  idx_t GetDataSize() const;
  //! Returns the size of the allocated data by this data chunk
  idx_t GetAllocationSize() const;

  //! Returns true if all vectors in the DataChunk are constant
  bool AllConstant() const;

  //! Set the DataChunk to reference another data chunk
  void Reference(DataChunk& chunk);
  //! Set the DataChunk to own the data of data chunk, destroying the other
  //! chunk in the process
  void Move(DataChunk& chunk);

  //! Initializes a DataChunk with the given types and without any vector data
  //! allocation.
  void InitializeEmpty(std::span<const LogicalType> types);
  void InitializeEmpty(const DataChunk& source);

  //! Initializes a DataChunk with the given types. Then, if the corresponding
  //! boolean in the initialize-vector is true, it initializes the vector for
  //! that data type.
  void Initialize(ClientContext& context, std::span<const LogicalType> types,
                  idx_t capacity_p = STANDARD_VECTOR_SIZE) {
    Initialize(Allocator::Get(context), types, capacity_p);
  }
  void Initialize(Allocator& allocator, std::span<const LogicalType> types,
                  idx_t capacity = STANDARD_VECTOR_SIZE);
  void Initialize(ClientContext& context, std::span<const LogicalType> types,
                  const std::vector<bool>& initialize,
                  idx_t capacity_p = STANDARD_VECTOR_SIZE) {
    Initialize(Allocator::Get(context), types, initialize, capacity_p);
  }
  void Initialize(Allocator& allocator, std::span<const LogicalType> types,
                  const std::vector<bool>& initialize,
                  idx_t capacity = STANDARD_VECTOR_SIZE);
  void InitializeProjected(Allocator& allocator,
                           std::span<const LogicalType> types,
                           std::span<const column_t> columns);

  //! Append the other DataChunk to this one. The column count and types of
  //! the two DataChunks have to match exactly. Throws an exception if there
  //! is not enough space in the chunk and resize is not allowed.
  void Append(const DataChunk& other, VectorAppendMode append_mode =
                                        VectorAppendMode::ERROR_ON_NO_SPACE);
  void Append(
    const DataChunk& other, const SelectionVector& sel, idx_t sel_count,
    VectorAppendMode append_mode = VectorAppendMode::ERROR_ON_NO_SPACE);

  //! Destroy all data and columns owned by this DataChunk
  void Destroy();

  //! Copies the data from this chunk to another chunk.
  void Copy(DataChunk& other, idx_t offset = 0) const;
  void Copy(DataChunk& other, const SelectionVector& sel,
            const idx_t source_count, const idx_t offset = 0) const;

  //! Splits the DataChunk in two
  void Split(DataChunk& other, idx_t split_idx);

  //! Fuses a DataChunk onto the right of this one, and destroys the other.
  //! Inverse of Split.
  void Fuse(DataChunk& other);

  //! Makes this DataChunk reference the specified columns in the other
  //! DataChunk
  void ReferenceColumns(const DataChunk& other,
                        std::span<const column_t> column_ids);

  //! Turn all the vectors from the chunk into flat vectors
  void Flatten();

  std::unique_ptr<UnifiedVectorFormat[]> ToUnifiedFormat();

  void Slice(const SelectionVector& sel_vector, idx_t count);

  //! Slice all Vectors from other.data[i] to data[i + 'col_offset']
  //! Turning all Vectors into Dictionary Vectors, using 'sel'
  void Slice(const DataChunk& other, const SelectionVector& sel, idx_t count,
             idx_t col_offset = 0);
  //! Slice all vectors from other.data from "offset..end"
  void Slice(const DataChunk& other, idx_t offset, idx_t end);

  //! Slice a DataChunk from "offset" to "offset + count"
  void Slice(idx_t offset, idx_t count);

  //! Resets the DataChunk to its state right after the DataChunk::Initialize
  //! function was called. This sets the count to 0, the capacity to
  //! initial_capacity and resets each member Vector to point back to the data
  //! owned by this DataChunk.
  void Reset();
  void ResetColumn(idx_t column_idx);

  void Serialize(Serializer& serializer,
                 bool compressed_serialization = true) const;
  void Deserialize(Deserializer& source);

  //! Hashes the DataChunk to the target vector
  void Hash(Vector& result);

  //! Returns a list of types of the vectors of this data chunk
  std::vector<LogicalType> GetTypes() const;
  auto GetTypesView() const {
    return data | std::views::transform(&Vector::GetType);
  }

  //! Converts this DataChunk to a printable string representation
  std::string ToString() const;

  DataChunk(const DataChunk&) = delete;

  //! Verify that the DataChunk is in a consistent, not corrupt state. DEBUG
  //! FUNCTION ONLY!
  void Verify();

 private:
  optional_idx count;

 private:
  //! Vector caches, used to store data when ::Initialize is called
  std::vector<VectorCache> vector_caches;

 private:
  void VerifyInternal(DebugVerificationMode mode);
  //! Derives the cardinality from the child vectors when no explicit count is
  //! set. Kept out-of-line so that ::size() inlines down to a load and a
  //! branch.
  idx_t DeriveSize() const;
};

}  // namespace duckdb
