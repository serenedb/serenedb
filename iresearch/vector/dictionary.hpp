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
#include <memory>
#include <mutex>
#include <string>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class TextHashes final {
 public:
  TextHashes(const idx_t text_count, const idx_t vector_count)
    : text_count(text_count), vector_count(vector_count) {}

  Vector& Get(const Vector& texts, bool all);
  bool AreComplete() const { return complete.load(std::memory_order_acquire); }
  bool AreKept() const { return kept.load(std::memory_order_relaxed); }
  void Keep() { kept.store(true, std::memory_order_relaxed); }

  const idx_t text_count;
  const idx_t vector_count;

 private:
  std::atomic<bool> kept{false};
  std::atomic<bool> complete{false};
  std::once_flag made;
  std::unique_ptr<Vector> hashes;
};

class CachedTexts : public ObjectCacheEntry {
 public:
  void KeepHashes();

  GlobalObjectCache::Handle cache;
  object_cache::Key key;
  std::shared_ptr<TextHashes> hashes;
  idx_t size_with_hashes = 0;
  idx_t row_count = 0;
  idx_t mean_length = 0;
  std::atomic<idx_t> holders{0};

 private:
  std::atomic<bool> keeps_hashes{false};
};

//! The DictionaryEntry holds a child Vector for dictionary-encoded vectors
class DictionaryEntry {
 public:
  explicit DictionaryEntry(Vector vector) : data(std::move(vector)) {}

 public:
  Vector data;
  //! Optional id to uniquely identify re-occurring dictionaries
  std::string id;
  //! True iff the producer wraps this same entry in every output chunk for its
  //! lifetime (stable id, no flat fall-through), making it a global dictionary.
  //! Set only via CreateReusableGlobalDictionary.
  bool global_dictionary = false;
  bool sorted = false;
  //! For caching the hashes of a child buffer (mutable: cache is logically
  //! const)
  mutable absl::Mutex cached_hashes_lock;
  mutable std::unique_ptr<Vector> cached_hashes;
  std::weak_ptr<CachedTexts> cached_texts;
  std::shared_ptr<TextHashes> text_hashes;
};

//! The DictionaryBuffer holds a selection vector and a reference to a
//! DictionaryEntry
class DictionaryBuffer : public VectorBuffer {
 public:
  explicit DictionaryBuffer(const SelectionVector& sel, idx_t sel_count_p,
                            std::shared_ptr<DictionaryEntry> entry_p)
    : VectorBuffer(VectorType::DICTIONARY_VECTOR,
                   VectorBufferType::DICTIONARY_BUFFER, count_t(sel_count_p)),
      sel_vector(sel),
      entry(std::move(entry_p)) {}
  explicit DictionaryBuffer(std::shared_ptr<SelectionData> data,
                            idx_t sel_count_p,
                            std::shared_ptr<DictionaryEntry> entry_p)
    : VectorBuffer(VectorType::DICTIONARY_VECTOR,
                   VectorBufferType::DICTIONARY_BUFFER, count_t(sel_count_p)),
      sel_vector(std::move(data)),
      entry(std::move(entry_p)) {}

 public:
  idx_t Capacity() const override { return Size(); }
  const SelectionVector& GetSelVector() const { return sel_vector; }
  SelectionVector& GetSelVector() { return sel_vector; }
  optional_idx GetDictionarySize() const {
    if (entry->data.size() == 0) {
      // FIXME: we should be directly returning entry->data.size(), this should
      // not be an optional_idx
      return optional_idx();
    }
    return entry->data.size();
  }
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
    if (vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Operation requires a dictionary vector but a "
                              "non-dictionary vector was encountered"));
    }
  }
  static const SelectionVector& SelVector(const Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.Buffer()).GetSelVector();
  }
  static SelectionVector& SelVector(Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.BufferMutable()).GetSelVector();
  }
  static const Vector& Child(const Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.Buffer()).GetEntry().data;
  }
  static Vector& Child(Vector& vector) {
    VerifyDictionary(vector);
    return downCast<DictionaryBuffer>(vector.BufferMutable()).GetEntry().data;
  }
  static optional_idx DictionarySize(const Vector& vector) {
    VerifyDictionary(vector);
    const auto& dict_buffer = downCast<DictionaryBuffer>(vector.Buffer());
    return dict_buffer.GetDictionarySize();
  }
  static const std::string& DictionaryId(const Vector& vector) {
    VerifyDictionary(vector);
    const auto& dict_buffer = downCast<DictionaryBuffer>(vector.Buffer());
    return dict_buffer.GetDictionaryId();
  }
  static bool CanCacheHashes(const LogicalType& type) {
    return type.InternalType() == PhysicalType::VARCHAR;
  }
  static bool CanCacheHashes(const Vector& vector) {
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
  static bool IsSorted(const Vector& vector) {
    return vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
           downCast<DictionaryBuffer>(vector.Buffer()).GetEntry().sorted;
  }
  static const Vector& GetCachedHashes(const Vector& input);
  static optional_ptr<TextHashes> GetTextHashes(const Vector& input) {
    if (input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
      return nullptr;
    }
    return downCast<DictionaryBuffer>(input.Buffer())
      .GetEntry()
      .text_hashes.get();
  }
  static optional_ptr<TextHashes> KeptHashes(const Vector& input) {
    const auto hashes = GetTextHashes(input);
    return hashes && hashes->AreKept() ? hashes : nullptr;
  }
  static bool MissesHashes(const Vector& input) {
    const auto hashes = GetTextHashes(input);
    return hashes && !hashes->AreKept();
  }
  static void KeepHashes(const Vector& input);
};

}  // namespace duckdb
