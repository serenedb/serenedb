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

#include <atomic>
#include <string>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class TextHashes final : public ObjectCacheEntry {
 public:
  explicit TextHashes(idx_t size);
  explicit TextHashes(const Vector& texts);

  idx_t GetEstimatedCacheMemory() const final {
    return hashes.size() * sizeof(hash_t);
  }
  const Vector& GetAll(const Vector& texts);
  const Vector& Get(const Vector& texts, const SelectionVector& entries,
                    const SelectionVector* rows, idx_t count);

 private:
  CacheRank Rank() const final { return CacheRank::DerivedData; }

  Vector hashes;
  std::atomic<bool> complete{false};
};

struct CachedTexts {
  GlobalObjectCache::Handle cache;
  std::string key;
  idx_t cached_size = 0;
  idx_t row_count = 0;
  idx_t mean_length = 0;
  mutable idx_t holders = 0;

  idx_t VectorCount() const {
    return (row_count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  }
};

//! The DictionaryEntry holds a child Vector for dictionary-encoded vectors
class DictionaryEntry {
 public:
  explicit DictionaryEntry(Vector vector) : data(std::move(vector)) {}

  void SetOrdered();

 public:
  Vector data;
  //! Optional id to uniquely identify re-occurring dictionaries
  std::string id;
  //! True iff the producer wraps this same entry in every output chunk for its
  //! lifetime (stable id, no flat fall-through), making it a global dictionary.
  //! Set only via CreateReusableGlobalDictionary.
  bool global_dictionary = false;
  //! For caching the hashes of a child buffer (mutable: cache is logically
  //! const)
  mutable absl::Mutex cached_hashes_lock;
  mutable std::shared_ptr<TextHashes> cached_hashes;
  mutable bool looked_for_hashes = false;
  std::weak_ptr<const CachedTexts> cached_texts;
  uint64_t ordered_id = 0;
};

//! The DictionaryBuffer holds a selection vector and a reference to a
//! DictionaryEntry
class DictionaryBuffer : public VectorBuffer {
 public:
  explicit DictionaryBuffer(const SelectionVector& sel, idx_t sel_count,
                            std::shared_ptr<DictionaryEntry> entry_p);
  explicit DictionaryBuffer(std::shared_ptr<SelectionData> data,
                            idx_t sel_count,
                            std::shared_ptr<DictionaryEntry> entry_p);

 public:
  idx_t Capacity() const override { return Size(); }
  const SelectionVector& GetSelVector() const { return sel_vector; }
  SelectionVector& GetSelVector() { return sel_vector; }
  void SetSelVector(const SelectionVector& vector) {
    this->sel_vector.Initialize(vector);
  }
  optional_idx GetDictionarySize() const {
    if (entry->data.size() == 0) {
      // FIXME: we should be directly returning entry->data.size(), this should
      // not be an optional_idx
      return optional_idx();
    }
    return entry->data.size();
  }
  void SetDictionaryId(std::string id) { entry->id = std::move(id); }
  const std::string& GetDictionaryId() const { return entry->id; }

  DictionaryEntry& GetEntry() { return *entry; }
  const DictionaryEntry& GetEntry() const { return *entry; }
  std::shared_ptr<DictionaryEntry> GetEntryPtr() { return entry; }
  void SetEntry(std::shared_ptr<DictionaryEntry> entry_p) {
    entry = std::move(entry_p);
  }

 public:
  idx_t GetDataSize(const LogicalType& type, idx_t count) const override;
  idx_t GetAllocationSize() const override;
  void ToUnifiedFormat(UnifiedVectorFormat& format) const override;
  std::shared_ptr<VectorBuffer> Flatten(const LogicalType& type) const override;
  Value GetValue(const LogicalType& type, idx_t index) const override;
  std::shared_ptr<VectorBuffer> SliceWithCache(SelCache& cache,
                                               const LogicalType& type,
                                               const SelectionVector& sel,
                                               idx_t count) override;
  bool TrySerialize(Serializer& serializer, const LogicalType& type,
                    bool compressed_serialization) const override;
  static std::shared_ptr<VectorBuffer> Deserialize(Deserializer& deserializer,
                                                   const LogicalType& type,
                                                   idx_t count);

 protected:
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              idx_t offset, idx_t end) override;
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              const SelectionVector& sel,
                                              idx_t count) override;
  std::shared_ptr<VectorBuffer> FlattenSliceInternal(
    const LogicalType& type, const SelectionVector& sel,
    idx_t count) const override;
  void VerifyInternal(const LogicalType& type, const SelectionVector& sel,
                      idx_t count) const override;

 private:
  SelectionVector sel_vector;
  std::shared_ptr<DictionaryEntry> entry;
};

class SelectionDataHolder : public AuxiliaryDataHolder {
 public:
  explicit SelectionDataHolder(std::shared_ptr<SelectionData> selection_data_p)
    : selection_data(std::move(selection_data_p)) {}

 private:
  std::shared_ptr<SelectionData> selection_data;
};

struct DictionaryVector {
  static void VerifyDictionary(const Vector& vector) {
#ifdef DUCKDB_DEBUG_NO_SAFETY
    D_ASSERT(vector.GetVectorType() == VectorType::DICTIONARY_VECTOR);
#else
    if (vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      throw InternalException(
        "Operation requires a dictionary vector but a non-dictionary vector "
        "was encountered");
    }
#endif
  }
  static inline const SelectionVector& SelVector(const Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.Buffer()).GetSelVector();
  }
  static inline SelectionVector& SelVector(Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.BufferMutable()).GetSelVector();
  }
  static inline const Vector& Child(const Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.Buffer()).GetEntry().data;
  }
  static inline Vector& Child(Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.BufferMutable()).GetEntry().data;
  }
  static inline optional_idx DictionarySize(const Vector& vector) {
    VerifyDictionary(vector);
    const auto& dict_buffer = downCast<DictionaryBuffer>(vector.Buffer());
    return dict_buffer.GetDictionarySize();
  }
  static inline const std::string& DictionaryId(const Vector& vector) {
    VerifyDictionary(vector);
    const auto& dict_buffer = downCast<DictionaryBuffer>(vector.Buffer());
    return dict_buffer.GetDictionaryId();
  }
  static uint64_t OrderedId(const Vector& vector) {
    return vector.GetVectorType() == VectorType::DICTIONARY_VECTOR
             ? downCast<DictionaryBuffer>(vector.Buffer()).GetEntry().ordered_id
             : 0;
  }
  static inline bool CanCacheHashes(const LogicalType& type) {
    return type.InternalType() == PhysicalType::VARCHAR;
  }
  static inline bool CanCacheHashes(const Vector& vector) {
    return DictionarySize(vector).IsValid() && !DictionaryId(vector).empty() &&
           CanCacheHashes(vector.GetType());
  }
  static std::shared_ptr<DictionaryEntry> CreateReusableDictionary(
    const LogicalType& type, const idx_t& size);
  //! Mint a reusable dictionary entry whose lifetime spans the entire producing
  //! operator instance
  static std::shared_ptr<DictionaryEntry> CreateReusableGlobalDictionary(
    const LogicalType& type, const idx_t& size);
  //! True iff vector is a DICTIONARY_VECTOR whose entry is a global dictionary
  static inline bool IsGlobalDictionary(const Vector& vector) {
    if (vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      return false;
    }
    return downCast<DictionaryBuffer>(vector.Buffer())
      .GetEntry()
      .global_dictionary;
  }
  static const Vector& GetCachedHashes(const Vector& input,
                                       const SelectionVector* rows,
                                       idx_t count);
  static bool HasCachedHashes(const Vector& input);
  static void KeepHashes(const Vector& input);
};

}  // namespace duckdb
