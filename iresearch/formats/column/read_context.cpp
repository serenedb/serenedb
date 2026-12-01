////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/formats/column/read_context.hpp"

#include <absl/base/internal/endian.h>

#include <cstring>
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/storage/block.hpp>
#include <duckdb/storage/buffer/block_handle.hpp>
#include <duckdb/storage/external_file_cache/external_file_cache.hpp>
#include <duckdb/storage/storage_info.hpp>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs {
namespace {

class ColMapping final : public duckdb::MemoryMappedFile {
 public:
  ColMapping(const byte_type* data, uint64_t size)
    : MemoryMappedFile{/*path=*/{}, duckdb::FileOpenFlags::FILE_FLAGS_READ,
                       const_cast<duckdb::data_ptr_t>(data),
                       static_cast<duckdb::idx_t>(size)} {}

  void Sync() final {}
  bool Trim(duckdb::idx_t /*offset*/, duckdb::idx_t /*length*/) final {
    return false;
  }
  void Close() final {}
};

class PinnedColBlock final : public duckdb::Block {
 public:
  PinnedColBlock(duckdb::BlockAllocator& allocator, duckdb::block_id_t id,
                 duckdb::MemoryMappedFile& bytes, uint64_t size,
                 duckdb::FilePin pin)
    : Block{allocator, id, bytes, 0, size, /*block_header_size=*/0},
      _pin{std::move(pin)} {}

 private:
  duckdb::FilePin _pin;
};

uint64_t SectorAligned(uint64_t size) noexcept {
  return duckdb::AlignValue<duckdb::idx_t, duckdb::Storage::SECTOR_SIZE>(size);
}

}  // namespace

bool StreamsFrames(const duckdb::LogicalType& type) {
  return !duckdb::TypeVisitor::Contains(type, [](const duckdb::LogicalType& t) {
    return t.InternalType() == duckdb::PhysicalType::LIST ||
           t.id() == duckdb::LogicalTypeId::VARIANT;
  });
}

ReadContext::ReadContext(duckdb::DatabaseInstance& db)
  : BlockManager{db, DEFAULT_BLOCK_ALLOC_SIZE, /*block_header_size=*/0},
    _cache{&db.GetObjectCache()} {}

ReadContext::ReadContext(const SegmentColumns& reader, bool random_access)
  : ReadContext{reader.Database()} {
  ResetFile(reader.File());
  _random_access = random_access;
}

ReadContext::ReadContext(duckdb::DatabaseInstance& db,
                         const duckdb::InputFile* file)
  : ReadContext{db} {
  ResetFile(file);
}

ReadContext::~ReadContext() = default;

void ReadContext::Reset(const SegmentColumns& reader) {
  SDB_ASSERT(_db == &reader.Database(),
             "ReadContext::Reset: Database mismatch");
  ResetFile(reader.File());
}

void ReadContext::ResetFile(const duckdb::InputFile* file) {
  _in = file ? duckdb::InputFileReader{*file} : duckdb::InputFileReader{};
  _mapping = file ? file->Mapping().get() : nullptr;
  _sizes.clear();
}

duckdb::string_t ReadContext::ReadString(duckdb::Vector& result,
                                         duckdb::block_id_t block,
                                         int32_t offset) {
  SDB_ASSERT(offset == 0);
  const auto pos = static_cast<uint64_t>(block);
  const uint64_t file_size = File()->GetSize();
  if (file_size < sizeof(uint32_t) || pos > file_size - sizeof(uint32_t)) {
    codecs::ThrowCorrupted("uncompressed string",
                           "overflow string is outside the file");
  }
  const auto checked = [&](uint32_t len) {
    if (len > file_size - pos - sizeof(uint32_t)) {
      codecs::ThrowCorrupted("uncompressed string",
                             "overflow string runs past the end of the file");
    }
    return len;
  };
  if (_mapping) {
    const auto len = checked(
      absl::little_endian::Load32(_mapping->GetData(pos, sizeof(uint32_t))));
    return duckdb::string_t{reinterpret_cast<const char*>(
                              _mapping->GetData(pos + sizeof(uint32_t), len)),
                            len};
  }
  _in.Seek(pos);
  const auto len = checked(_in.Read<uint32_t>());
  auto out = duckdb::StringVector::EmptyString(result, len);
  _in.ReadData(reinterpret_cast<byte_type*>(out.GetDataWriteable()), len);
  out.Finalize();
  return out;
}

duckdb::const_data_ptr_t ReadContext::TryReadStable(duckdb::idx_t position,
                                                    duckdb::idx_t size) {
  return _mapping ? _mapping->GetData(position, size) : nullptr;
}

void ReadContext::Read(duckdb::idx_t position, duckdb::data_ptr_t target,
                       duckdb::idx_t size) {
  _in.Seek(position);
  _in.ReadData(target, size);
}

duckdb::shared_ptr<duckdb::BlockHandle> ReadContext::RegisterColBlock(
  uint64_t offset, uint64_t size) {
  const auto range = _sizes.try_emplace(offset, size).first;
  SDB_ASSERT(range->second == size);
  return RegisterBlock(static_cast<duckdb::block_id_t>(offset),
                       /*block_alloc_size=*/0);
}

bool ReadContext::Maps(uint64_t offset, uint64_t size) const noexcept {
  return _mapping && offset % 8 == 0 &&
         offset + SectorAligned(size) <= _mapping->Size();
}

bool ReadContext::Wraps(uint64_t offset, uint64_t size) const noexcept {
  const auto* const file = File();
  if (!file || file->IsMapped() || offset % 8 != 0) {
    return false;
  }
  const auto block = file->BlockSize();
  return offset % block + SectorAligned(size) <= block;
}

duckdb::unique_ptr<duckdb::Block> ReadContext::CreateBlock(
  duckdb::block_id_t block_id, duckdb::FileBuffer* source_buffer) {
  const auto range = _sizes.find(static_cast<uint64_t>(block_id));
  if (range == _sizes.end()) {
    return BlockManager::CreateBlock(block_id, source_buffer);
  }
  const auto [offset, size] = *range;
  if (Maps(offset, size)) {
    return duckdb::make_uniq<duckdb::Block>(*_allocator, block_id, *_mapping,
                                            offset, size,
                                            /*block_header_size=*/0);
  }
  duckdb::FilePin pinned;
  if (Wraps(offset, size)) {
    pinned = File()->Pin(offset, size);
  } else if (_mapping) {
    pinned = duckdb::ExternalFileCache::AllocateUncached(*_db, size);
    std::memcpy(pinned.GetDataMutable(), File()->Data() + offset, size);
  } else {
    pinned = File()->PinCopy(offset, size);
  }
  ColMapping bytes{pinned.Ptr(), SectorAligned(size)};
  return duckdb::make_uniq<PinnedColBlock>(*_allocator, block_id, bytes, size,
                                           std::move(pinned));
}

void ReadContext::Read(duckdb::QueryContext /*context*/, duckdb::Block& block) {
  SDB_ASSERT(!block.OwnsInternalBuffer());
}

void ReadContext::ReadBlocks(duckdb::QueryContext /*context*/,
                             duckdb::FileBuffer& /*buffer*/,
                             duckdb::block_id_t /*start_block*/,
                             duckdb::idx_t /*block_count*/) {
  THROW_SQL_ERROR(
    ERR_MSG("ReadContext::ReadBlocks: contiguous multi-block "
            "reads are not supported"));
}

duckdb::block_id_t ReadContext::GetFreeBlockId() {
  THROW_SQL_ERROR(ERR_MSG("ReadContext::GetFreeBlockId on read-only context"));
}
duckdb::block_id_t ReadContext::PeekFreeBlockId() {
  THROW_SQL_ERROR(ERR_MSG("ReadContext::PeekFreeBlockId on read-only context"));
}
void ReadContext::Write(duckdb::FileBuffer& block,
                        duckdb::block_id_t block_id) {
  Write(duckdb::QueryContext{}, block, block_id);
}
void ReadContext::Write(duckdb::QueryContext /*context*/,
                        duckdb::FileBuffer& /*block*/,
                        duckdb::block_id_t /*block_id*/) {
  THROW_SQL_ERROR(ERR_MSG("ReadContext::Write on read-only context"));
}
bool ReadContext::IsRootBlock(duckdb::MetaBlockPointer /*root*/) {
  THROW_SQL_ERROR(ERR_MSG("ReadContext::IsRootBlock on read-only context"));
}
duckdb::idx_t ReadContext::GetMetaBlock() {
  THROW_SQL_ERROR(ERR_MSG("ReadContext::GetMetaBlock on read-only context"));
}
void ReadContext::WriteHeader(duckdb::QueryContext /*context*/,
                              duckdb::DatabaseHeader /*header*/) {
  THROW_SQL_ERROR(ERR_MSG("ReadContext::WriteHeader on read-only context"));
}
duckdb::idx_t ReadContext::TotalBlocks() { return 0; }

std::shared_ptr<ReadContext> MergeReadContext(const SegmentColumns& reader,
                                              duckdb::ObjectCache* cache,
                                              bool streams) {
  auto ctx = std::make_shared<ReadContext>(reader);
  ctx->SetMergeRead(true);
  if (cache) {
    ctx->SetCache(cache);
  }
  ctx->SetStreams(streams);
  return ctx;
}

}  // namespace irs
