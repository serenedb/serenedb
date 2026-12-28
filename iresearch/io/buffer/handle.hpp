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

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/file_buffer.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class BlockHandle;
class FileBuffer;

//! A pin of a block. A pin keeps the block's memory alive; it keeps the block
//! handle alive only when it owns it.
class BufferHandle {
 public:
  BufferHandle() = default;
  //! A pin that owns a reference to [handle]
  explicit BufferHandle(std::shared_ptr<BlockHandle> handle,
                        optional_ptr<FileBuffer> node);
  //! A pin of [memory], whose owner the caller holds
  [[gnu::always_inline]] BufferHandle(BlockMemory& memory_p,
                                      optional_ptr<FileBuffer> node_p)
    : memory(&memory_p), node(node_p) {}
  [[gnu::always_inline]] ~BufferHandle() {
    if (IsValid() && (handle || !memory || !memory->TryUnpinFast())) {
      Destroy();
    }
  }
  // disable copy constructors
  BufferHandle(const BufferHandle& other) = delete;
  BufferHandle& operator=(const BufferHandle&) = delete;
  //! enable move constructors
  [[gnu::always_inline]] BufferHandle(BufferHandle&& other) noexcept {
    std::swap(memory, other.memory);
    std::swap(node, other.node);
    std::swap(handle, other.handle);
  }
  [[gnu::always_inline]] BufferHandle& operator=(
    BufferHandle&& other) noexcept {
    std::swap(memory, other.memory);
    std::swap(node, other.node);
    std::swap(handle, other.handle);
    return *this;
  }

 public:
  //! Returns whether or not the BufferHandle is valid.
  bool IsValid() const { return node != nullptr; }
  //! Returns a pointer to the buffer data. Handle must be valid.
  inline const_data_ptr_t Ptr() const {
    D_ASSERT(IsValid());
    return node->GetData();
  }
  //! Returns a pointer to the buffer data. Handle must be valid.
  inline const_data_ptr_t Ptr() {
    D_ASSERT(IsValid());
    return node->GetData();
  }
  inline data_ptr_t GetDataMutable() {
    D_ASSERT(IsValid());
    return node->GetDataMutable();
  }
  //! Gets the underlying file buffer. Handle must be valid.
  FileBuffer& GetFileBuffer();
  BlockMemory& GetMemory() {
    D_ASSERT(memory);
    return *memory;
  }
  //! Destroys the buffer handle
  void Destroy();
  //! Another pin of the pinned block, which does not own the block handle.
  //! Handle must be valid.
  BufferHandle Share() {
    D_ASSERT(IsValid() &&
             memory->GetBufferType() != FileBufferType::TINY_BUFFER);
    memory->IncrementReaders();
    return BufferHandle(*memory, node);
  }

  //! The pinned block, empty once its last other owner is gone
  std::shared_ptr<BlockHandle> GetBlockHandle() const;

 private:
  //! The pinned memory
  optional_ptr<BlockMemory> memory;
  //! The block handle, when the pin owns it
  std::shared_ptr<BlockHandle> handle;
  //! The managed buffer node
  optional_ptr<FileBuffer> node;
};

}  // namespace duckdb
