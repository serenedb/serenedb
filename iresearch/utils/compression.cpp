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

#include "iresearch/utils/compression.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/formats/block_codecs.hpp>
#include <magic_enum/magic_enum.hpp>
#include <string_view>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_rows.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::compression {
namespace {

struct Field {
  duckdb::field_id_t id = 0;
  const char* tag = nullptr;
};

constexpr Field kFramesCodec{.id = 0, .tag = "codec"};
constexpr Field kFramesRawBytes{.id = 1, .tag = "raw_bytes"};
constexpr Field kFramesFrameBytes{.id = 2, .tag = "frame_bytes"};
constexpr Field kFramesSizes{.id = 3, .tag = "sizes"};
constexpr Field kFramesRawSizes{.id = 4, .tag = "raw_sizes"};

constexpr Field kPackedFrames{.id = 0, .tag = "frames"};
constexpr Field kPackedBytes{.id = 1, .tag = "bytes"};

[[noreturn]] void Corrupted(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG("compressed data: ", what));
}

constexpr size_t kStripHeaderBytes = sizeof(uint32_t) + sizeof(uint8_t);
constexpr uint32_t kStripBlock = static_cast<uint32_t>(
  duckdb::BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE);

uint64_t StripBlockBytes(uint64_t values, uint32_t width) noexcept {
  return (values + kStripBlock - 1) / kStripBlock * width * sizeof(uint32_t);
}

class StripWriter {
 public:
  StripWriter(byte_type* at, uint32_t width) noexcept
    : _at{at}, _width{width} {}

  void Append(const byte_type* values, uint32_t count) noexcept {
    while (count != 0) {
      const auto take = std::min(count, kStripBlock - _size);
      std::memcpy(_values.data() + _size, values, take * sizeof(uint32_t));
      values += take * sizeof(uint32_t);
      count -= take;
      _size += take;
      if (_size == kStripBlock) {
        Flush();
      }
    }
  }

  byte_type* Finish() noexcept {
    if (_size != 0) {
      std::fill(_values.begin() + _size, _values.end(), 0);
      Flush();
    }
    return _at;
  }

 private:
  void Flush() noexcept {
    std::array<uint32_t, kStripBlock> words{};
    duckdb::BitpackingPrimitives::PackBlock<uint32_t>(
      reinterpret_cast<duckdb::data_ptr_t>(words.data()), _values.data(),
      static_cast<duckdb::bitpacking_width_t>(_width));
    const auto bytes = size_t{_width} * sizeof(uint32_t);
    std::memcpy(_at, words.data(), bytes);
    _at += bytes;
    _size = 0;
  }

  byte_type* _at;
  uint32_t _width;
  uint32_t _size = 0;
  std::array<uint32_t, kStripBlock> _values{};
};

class StripReader {
 public:
  StripReader(bytes_view in, uint32_t width) noexcept
    : _in{in}, _width{width} {}

  bool Copy(byte_type* out, uint32_t count) noexcept {
    while (count != 0) {
      if (_used == kStripBlock && !Refill()) {
        return false;
      }
      const auto take = std::min(count, kStripBlock - _used);
      std::memcpy(out, _values.data() + _used, take * sizeof(uint32_t));
      out += take * sizeof(uint32_t);
      count -= take;
      _used += take;
    }
    return true;
  }

  bool AtEnd() const noexcept { return _at == _in.size(); }

 private:
  bool Refill() noexcept {
    const auto bytes = size_t{_width} * sizeof(uint32_t);
    if (_in.size() - _at < bytes) {
      return false;
    }
    std::array<uint32_t, kStripBlock> words{};
    std::memcpy(words.data(), _in.data() + _at, bytes);
    _at += bytes;
    duckdb::BitpackingPrimitives::UnPackBlock<uint32_t>(
      reinterpret_cast<duckdb::data_ptr_t>(_values.data()),
      reinterpret_cast<duckdb::const_data_ptr_t>(words.data()),
      static_cast<duckdb::bitpacking_width_t>(_width));
    _used = 0;
    return true;
  }

  bytes_view _in;
  uint32_t _width;
  size_t _at = 0;
  uint32_t _used = kStripBlock;
  std::array<uint32_t, kStripBlock> _values{};
};

uint32_t LoadId(const byte_type* at) noexcept {
  uint32_t value = 0;
  std::memcpy(&value, at, sizeof(value));
  return value;
}

size_t EncodeStrip(uint32_t slots, bytes_view in, byte_type* out,
                   size_t capacity) noexcept {
  const auto list_bytes = uint64_t{slots} * sizeof(uint32_t);
  if (slots == 0 || in.size() % list_bytes != 0) {
    return 0;
  }
  const auto lists = in.size() / list_bytes;
  const auto count_width = static_cast<uint32_t>(std::bit_width(slots));
  const auto counts_bytes = StripBlockBytes(lists, count_width);
  if (kStripHeaderBytes + counts_bytes > capacity) {
    return 0;
  }
  const auto* ids = in.data();
  StripWriter counts{out + kStripHeaderBytes, count_width};
  uint32_t max_id = 0;
  uint64_t kept = 0;
  for (size_t list = 0; list != lists; ++list) {
    const auto* slot = ids + list * list_bytes;
    uint32_t count = 0;
    for (; count != slots; ++count) {
      const auto id = LoadId(slot + uint64_t{count} * sizeof(uint32_t));
      if (id == kStripPadding) {
        break;
      }
      max_id = std::max(max_id, id);
    }
    for (auto rest = count; rest != slots; ++rest) {
      if (LoadId(slot + uint64_t{rest} * sizeof(uint32_t)) != kStripPadding) {
        return 0;
      }
    }
    counts.Append(reinterpret_cast<const byte_type*>(&count), 1);
    kept += count;
  }
  counts.Finish();
  const auto width =
    std::max<uint32_t>(1, static_cast<uint32_t>(std::bit_width(max_id)));
  const auto size =
    kStripHeaderBytes + counts_bytes + StripBlockBytes(kept, width);
  if (size > capacity) {
    return 0;
  }
  absl::little_endian::Store32(out, slots);
  out[sizeof(slots)] = static_cast<byte_type>(width);
  StripReader written{{out + kStripHeaderBytes, counts_bytes}, count_width};
  StripWriter writer{out + kStripHeaderBytes + counts_bytes, width};
  for (size_t list = 0; list != lists; ++list) {
    uint32_t count = 0;
    written.Copy(reinterpret_cast<byte_type*>(&count), 1);
    writer.Append(ids + list * list_bytes, count);
  }
  [[maybe_unused]] const auto* end = writer.Finish();
  SDB_ASSERT(static_cast<size_t>(end - out) == size);
  return size;
}

bool DecodeStrip(bytes_view in, std::span<byte_type> out) noexcept {
  if (in.size() < kStripHeaderBytes) {
    return false;
  }
  const auto slots = absl::little_endian::Load32(in.data());
  const uint32_t width = in[sizeof(slots)];
  const auto list_bytes = uint64_t{slots} * sizeof(uint32_t);
  if (slots == 0 || width == 0 || width > 32 || out.size() % list_bytes != 0) {
    return false;
  }
  const auto lists = out.size() / list_bytes;
  const auto count_width = static_cast<uint32_t>(std::bit_width(slots));
  const auto counts_bytes = StripBlockBytes(lists, count_width);
  if (in.size() - kStripHeaderBytes < counts_bytes) {
    return false;
  }
  StripReader counts{in.substr(kStripHeaderBytes, counts_bytes), count_width};
  StripReader ids{in.substr(kStripHeaderBytes + counts_bytes), width};
  constexpr uint32_t kPadding = kStripPadding;
  auto* at = out.data();
  for (size_t list = 0; list != lists; ++list) {
    uint32_t count = 0;
    [[maybe_unused]] const bool counted =
      counts.Copy(reinterpret_cast<byte_type*>(&count), 1);
    SDB_ASSERT(counted);
    if (count > slots || !ids.Copy(at, count)) {
      return false;
    }
    for (auto slot = count; slot != slots; ++slot) {
      std::memcpy(at + uint64_t{slot} * sizeof(uint32_t), &kPadding,
                  sizeof(kPadding));
    }
    at += list_bytes;
  }
  return ids.AtEnd();
}

duckdb::BlockCodec ToBlockCodec(Codec codec) noexcept {
  return codec == Codec::Zstd ? duckdb::BlockCodec::ZSTD
                              : duckdb::BlockCodec::LZ4;
}

size_t Encode(Method method, bytes_view in, byte_type* out,
              duckdb::BlockCompressorPool& compressors) {
  if (method.codec != Codec::Strip) {
    return compressors.Take()->CompressOrStore(in.data(), in.size(), out,
                                               in.size());
  }
  const auto size =
    EncodeStrip(static_cast<uint32_t>(method.level), in, out, in.size() - 1);
  if (size == 0) {
    std::memcpy(out, in.data(), in.size());
    return in.size();
  }
  return size;
}

void Decode(Codec codec, bytes_view in, std::span<byte_type> out,
            duckdb::BlockDecompressorPool& decompressors) {
  if (in.size() == out.size()) {
    std::memcpy(out.data(), in.data(), in.size());
    return;
  }
  bool decoded = false;
  if (codec == Codec::Strip) {
    decoded = DecodeStrip(in, out);
  } else {
    std::string error;
    decoded = decompressors.Take()->TryDecompress(
      ToBlockCodec(codec), in.data(), in.size(), out.data(), out.size(), error);
  }
  if (!decoded) {
    Corrupted("a frame does not decode to its size");
  }
}

uint32_t FrameRawBytes(const Frames& frames, size_t frame) noexcept {
  if (!frames.raw_sizes.empty()) {
    return frames.raw_sizes[frame];
  }
  const auto begin = uint64_t{frame} * frames.frame_bytes;
  SDB_ASSERT(begin < frames.raw_bytes);
  return static_cast<uint32_t>(
    std::min<uint64_t>(frames.frame_bytes, frames.raw_bytes - begin));
}

}  // namespace

void WriteFrames(duckdb::BinarySerializer& serializer, const Frames& frames) {
  serializer.WriteProperty<uint8_t>(kFramesCodec.id, kFramesCodec.tag,
                                    static_cast<uint8_t>(frames.codec));
  serializer.WriteProperty<uint64_t>(kFramesRawBytes.id, kFramesRawBytes.tag,
                                     frames.raw_bytes);
  serializer.WriteProperty<uint32_t>(kFramesFrameBytes.id,
                                     kFramesFrameBytes.tag, frames.frame_bytes);
  serializer.WriteList(
    kFramesSizes.id, kFramesSizes.tag, frames.sizes.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t frame) {
      list.WriteElement<uint32_t>(frames.sizes[frame]);
    });
  serializer.WriteOptionalList(
    kFramesRawSizes.id, kFramesRawSizes.tag, frames.raw_sizes.size(),
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t frame) {
      list.WriteElement<uint32_t>(frames.raw_sizes[frame]);
    });
}

Frames ReadFrames(duckdb::BinaryDeserializer& deserializer,
                  ArenaAllocator& sizes) {
  Frames frames;
  const auto codec = magic_enum::enum_cast<Codec>(
    deserializer.ReadProperty<uint8_t>(kFramesCodec.id, kFramesCodec.tag));
  if (!codec) {
    Corrupted("an unknown codec");
  }
  frames.codec = *codec;
  frames.raw_bytes = deserializer.ReadProperty<uint64_t>(kFramesRawBytes.id,
                                                         kFramesRawBytes.tag);
  frames.frame_bytes = deserializer.ReadProperty<uint32_t>(
    kFramesFrameBytes.id, kFramesFrameBytes.tag);
  if (frames.frame_bytes == 0 || frames.frame_bytes > kMaxFrameBytes) {
    Corrupted("a frame size out of range");
  }
  ArenaAppender<uint32_t> read{sizes};
  deserializer.ReadList(
    kFramesSizes.id, kFramesSizes.tag,
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      read.push_back(list.ReadElement<uint32_t>());
    });
  frames.sizes = read.Finish();
  deserializer.ReadOptionalList(
    kFramesRawSizes.id, kFramesRawSizes.tag,
    [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      read.push_back(list.ReadElement<uint32_t>());
    });
  frames.raw_sizes = read.Finish();
  if (frames.raw_sizes.empty()) {
    if (frames.sizes.size() !=
        FrameCount(frames.raw_bytes, frames.frame_bytes)) {
      Corrupted("a frame count that does not match its size");
    }
  } else {
    if (frames.raw_sizes.size() != frames.sizes.size()) {
      Corrupted("a frame count that does not match its size");
    }
    uint64_t raw_bytes = 0;
    for (const auto raw_size : frames.raw_sizes) {
      if (raw_size == 0 || raw_size > frames.frame_bytes) {
        Corrupted("a frame size out of range");
      }
      raw_bytes += raw_size;
    }
    if (raw_bytes != frames.raw_bytes) {
      Corrupted("frame sizes that do not add up to its size");
    }
  }
  for (size_t frame = 0; frame != frames.sizes.size(); ++frame) {
    const auto stored = frames.sizes[frame];
    if (stored == 0 || stored > FrameRawBytes(frames, frame)) {
      Corrupted("a frame larger than its raw bytes");
    }
  }
  return frames;
}

namespace {

struct FrameRaw {
  bytes_view raw;
  uint64_t offset = 0;
};

using FrameRaws = absl::InlinedVector<FrameRaw, 1, TrackedAllocator<FrameRaw>>;

struct Plan {
  std::span<uint32_t> sizes;
  std::span<const FrameRaw> raws;
  byte_type* slots = nullptr;
};

void CollectFrames(uint32_t frame_bytes, FrameSource for_each_frame,
                   containers::FlatRows<FrameRaw>& raws) {
  SDB_ASSERT(frame_bytes != 0 && frame_bytes <= kMaxFrameBytes);
  uint64_t raw_bytes = 0;
  for_each_frame([&](bytes_view raw) {
    SDB_ASSERT(!raw.empty() && raw.size() <= frame_bytes);
    raws.Push({.raw = raw, .offset = raw_bytes});
    raw_bytes += raw.size();
  });
  raws.CloseRow();
}

FrameRaws SplitFrames(bytes_view raw, uint32_t frame_bytes,
                      TrackedAllocator<> alloc) {
  SDB_ASSERT(frame_bytes != 0 && frame_bytes <= kMaxFrameBytes);
  FrameRaws raws{FrameRaws::allocator_type{alloc}};
  raws.reserve(FrameCount(raw.size(), frame_bytes));
  for (size_t at = 0; at < raw.size(); at += frame_bytes) {
    raws.push_back({.raw = raw.substr(at, frame_bytes), .offset = at});
  }
  return raws;
}

uint64_t RawBytes(std::span<const FrameRaw> raws) noexcept {
  return raws.empty() ? 0 : raws.back().offset + raws.back().raw.size();
}

size_t SizeCount(uint32_t frame_bytes, std::span<const FrameRaw> raws) {
  const bool full =
    raws.empty() ||
    absl::c_all_of(raws.first(raws.size() - 1), [&](const FrameRaw& frame) {
      return frame.raw.size() == frame_bytes;
    });
  return full ? raws.size() : 2 * raws.size();
}

Frames PlanFrames(Method method, uint32_t frame_bytes,
                  std::span<const FrameRaw> raws, std::span<uint32_t> storage) {
  SDB_ASSERT(storage.size() == SizeCount(frame_bytes, raws));
  Frames frames{
    .codec = method.codec,
    .raw_bytes = RawBytes(raws),
    .frame_bytes = frame_bytes,
    .sizes = storage.first(raws.size()),
  };
  if (storage.size() != raws.size()) {
    const auto raw_sizes = storage.subspan(raws.size());
    for (size_t frame = 0; frame != raws.size(); ++frame) {
      raw_sizes[frame] = static_cast<uint32_t>(raws[frame].raw.size());
    }
    frames.raw_sizes = raw_sizes;
  }
  return frames;
}

size_t SizesOffset(size_t bytes) noexcept {
  return (bytes + alignof(uint32_t) - 1) / alignof(uint32_t) *
         alignof(uint32_t);
}

std::span<uint32_t> SizeSlots(Compressed& packed, size_t bytes,
                              size_t sizes) noexcept {
  return {reinterpret_cast<uint32_t*>(packed.slots.get() + SizesOffset(bytes)),
          sizes};
}

Plan PlanCompressed(Method method, uint32_t frame_bytes,
                    std::span<const FrameRaw> raws, Compressed& packed,
                    size_t sizes) {
  const auto bytes = RawBytes(raws);
  const auto storage = SizeSlots(packed, bytes, sizes);
  packed.frames = PlanFrames(method, frame_bytes, raws, storage);
  return {.sizes = storage.first(raws.size()),
          .raws = raws,
          .slots = packed.slots.get()};
}

struct FrameRef {
  size_t plan = 0;
  size_t frame = 0;
};

void EncodePlans(Method method, std::span<const Plan> plans,
                 TrackedAllocator<> alloc, Parallel parallel) {
  duckdb::BlockCompressorPool compressors{ToBlockCodec(method.codec),
                                          method.level};
  const auto encode_frame = [&](const Plan& plan, size_t frame) {
    const auto& [raw, offset] = plan.raws[frame];
    plan.sizes[frame] = static_cast<uint32_t>(
      Encode(method, raw, plan.slots + offset, compressors));
  };
  if (plans.size() == 1) {
    auto& plan = plans.front();
    parallel(plan.raws.size(),
             [&](size_t frame) { encode_frame(plan, frame); });
    return;
  }
  size_t frames = 0;
  for (const auto& plan : plans) {
    frames += plan.raws.size();
  }
  TrackedVector<FrameRef> refs{TrackedAllocator<FrameRef>{alloc}};
  refs.reserve(frames);
  for (size_t p = 0; p != plans.size(); ++p) {
    for (size_t frame = 0; frame != plans[p].raws.size(); ++frame) {
      refs.push_back({.plan = p, .frame = frame});
    }
  }
  parallel(refs.size(),
           [&](size_t i) { encode_frame(plans[refs[i].plan], refs[i].frame); });
}

class CountingStream final : public duckdb::WriteStream {
 public:
  uint64_t Bytes() const noexcept { return _bytes; }

 protected:
  void Overflow(duckdb::const_data_ptr_t, duckdb::idx_t size) final {
    _bytes += size;
  }

 private:
  uint64_t _bytes = 0;
};

uint64_t ReadStoredSize(duckdb::BinaryDeserializer& object, Frames& frames,
                        ArenaAllocator& sizes) {
  object.ReadObject(
    kPackedFrames.id, kPackedFrames.tag,
    [&](duckdb::BinaryDeserializer& in) { frames = ReadFrames(in, sizes); });
  object.OnPropertyBegin(kPackedBytes.id, kPackedBytes.tag);
  const auto size = object.ReadUnsignedInt64();
  if (size != StoredBytes(frames)) {
    Corrupted("its bytes do not match its frames");
  }
  return size;
}

}  // namespace

size_t FrameCount(uint64_t raw_bytes, uint32_t frame_bytes) noexcept {
  return static_cast<size_t>(raw_bytes / frame_bytes +
                             (raw_bytes % frame_bytes != 0));
}

uint64_t StoredBytes(const Frames& frames) noexcept {
  return absl::c_accumulate(frames.sizes, uint64_t{0});
}

Compressed::Compressed(TrackedAllocator<> account, size_t bytes, size_t sizes)
  : budget{account},
    slots{MakeTrackedUniqueForOverwrite<byte_type[]>(
      TrackedAllocator<>{budget},
      SizesOffset(bytes) + sizes * sizeof(uint32_t))} {}

Compressed::Compressed(Compressed&& other) noexcept
  : frames{std::move(other.frames)},
    budget{std::move(other.budget)},
    slots{nullptr,
          TrackedArrayDelete{.budget = &budget,
                             .count = other.slots.get_deleter().count}} {
  slots.reset(other.slots.release());
}

Compressed& Compressed::operator=(Compressed&& other) noexcept {
  if (this != &other) {
    slots.reset();
    frames = std::move(other.frames);
    budget = std::move(other.budget);
    slots.get_deleter() = TrackedArrayDelete{
      .budget = &budget, .count = other.slots.get_deleter().count};
    slots.reset(other.slots.release());
  }
  return *this;
}

Compressed Compress(Method method, bytes_view raw, TrackedAllocator<> alloc,
                    uint32_t frame_bytes, Parallel parallel) {
  const auto raws = SplitFrames(raw, frame_bytes, alloc);
  const auto sizes = SizeCount(frame_bytes, raws);
  Compressed out{alloc, raw.size(), sizes};
  const auto plan = PlanCompressed(method, frame_bytes, raws, out, sizes);
  EncodePlans(method, {&plan, 1}, alloc, parallel);
  return out;
}

CompressedBlobs Compress(
  Method method, uint32_t frame_bytes, size_t blobs,
  absl::FunctionRef<void(size_t blob, FrameVisitor visit)> frames,
  TrackedAllocator<> alloc, Parallel parallel) {
  containers::FlatRows<FrameRaw> raws{alloc};
  for (size_t i = 0; i != blobs; ++i) {
    CollectFrames(
      frame_bytes, [&](FrameVisitor visit) { frames(i, visit); }, raws);
  }
  CompressedBlobs out{alloc};
  out.reserve(blobs);
  TrackedVector<Plan> plans{TrackedAllocator<Plan>{alloc}};
  plans.reserve(blobs);
  for (size_t i = 0; i != blobs; ++i) {
    const std::span<const FrameRaw> blob_raws = raws[i];
    const auto sizes = SizeCount(frame_bytes, blob_raws);
    auto& blob = out.emplace_back(alloc, RawBytes(blob_raws), sizes);
    plans.push_back(
      PlanCompressed(method, frame_bytes, blob_raws, blob, sizes));
  }
  EncodePlans(method, plans, alloc, parallel);
  return out;
}

Frames Compress(Method method, bytes_view raw, uint32_t frame_bytes,
                std::span<byte_type> slots, std::span<uint32_t> sizes,
                TrackedAllocator<> alloc, Parallel parallel) {
  const auto raws = SplitFrames(raw, frame_bytes, alloc);
  SDB_ASSERT(raw.size() <= slots.size() && sizes.size() == raws.size());
  const auto frames = PlanFrames(method, frame_bytes, raws, sizes);
  const Plan plan{.sizes = sizes, .raws = raws, .slots = slots.data()};
  EncodePlans(method, {&plan, 1}, alloc, parallel);
  return frames;
}

void ForEachStored(const Frames& frames, const byte_type* slots,
                   absl::FunctionRef<void(bytes_view)> visit) {
  uint64_t raw = 0;
  for (size_t frame = 0; frame != frames.sizes.size(); ++frame) {
    visit({slots + raw, frames.sizes[frame]});
    raw += FrameRawBytes(frames, frame);
  }
}

FrameStartList FrameStarts(const Frames& frames, TrackedAllocator<> alloc) {
  FrameStartList starts(frames.sizes.size() + 1,
                        TrackedAllocator<FrameStart>{alloc});
  for (size_t frame = 0; frame != frames.sizes.size(); ++frame) {
    starts[frame + 1] = {
      .stored = starts[frame].stored + frames.sizes[frame],
      .raw = starts[frame].raw + FrameRawBytes(frames, frame),
    };
  }
  return starts;
}

void Decompress(const Frames& frames, size_t first, size_t last,
                bytes_view stored, std::span<byte_type> raw,
                TrackedAllocator<> alloc, Parallel parallel) {
  SDB_ASSERT(first <= last && last <= frames.sizes.size());
  FrameStartList starts(last - first + 1, TrackedAllocator<FrameStart>{alloc});
  for (size_t frame = first; frame != last; ++frame) {
    const auto& start = starts[frame - first];
    starts[frame - first + 1] = {
      .stored = start.stored + frames.sizes[frame],
      .raw = start.raw + FrameRawBytes(frames, frame),
    };
  }
  if (stored.size() != starts.back().stored ||
      raw.size() != starts.back().raw) {
    Corrupted("its sizes do not match its frames");
  }
  duckdb::BlockDecompressorPool decompressors;
  parallel(last - first, [&](size_t i) {
    const auto frame = first + i;
    Decode(frames.codec, stored.substr(starts[i].stored, frames.sizes[frame]),
           raw.subspan(starts[i].raw, FrameRawBytes(frames, frame)),
           decompressors);
  });
}

void Decompress(const Frames& frames, bytes_view stored,
                std::span<byte_type> raw, TrackedAllocator<> alloc,
                Parallel parallel) {
  if (raw.size() != frames.raw_bytes) {
    Corrupted("its sizes do not match its frames");
  }
  Decompress(frames, 0, frames.sizes.size(), stored, raw, alloc, parallel);
}

void WritePacked(duckdb::BinarySerializer& object, const Compressed& packed) {
  SDB_ASSERT(
    FrameStarts(packed.frames, TrackedAllocator<>{packed.budget.Parent()})
      .back()
      .raw == packed.frames.raw_bytes);
  object.WriteObject(kPackedFrames.id, kPackedFrames.tag,
                     [&](duckdb::BinarySerializer& frames) {
                       WriteFrames(frames, packed.frames);
                     });
  object.WritePropertyInParts(
    kPackedBytes.id, kPackedBytes.tag, StoredBytes(packed.frames),
    [&](auto put, auto) {
      ForEachStored(packed.frames, packed.slots.get(),
                    [&](bytes_view frame) { put(frame.data(), frame.size()); });
    });
}

uint64_t PackedBytes(const Compressed& packed) {
  CountingStream counter;
  duckdb::BinarySerializer serializer{counter};
  serializer.Begin();
  WritePacked(serializer, packed);
  serializer.End();
  return counter.Bytes();
}

bool Pays(const Compressed& packed) {
  return PackedBytes(packed) < packed.frames.raw_bytes;
}

void KeepPlain(Compressed& packed, FrameSource frames) {
  auto* slot = packed.slots.get();
  size_t frame = 0;
  frames([&](bytes_view in) {
    SDB_ASSERT(frame < packed.frames.sizes.size());
    if (packed.frames.sizes[frame] != in.size()) {
      std::memcpy(slot, in.data(), in.size());
    }
    slot += in.size();
    ++frame;
  });
  SDB_ASSERT(frame == packed.frames.sizes.size());
  SDB_ASSERT(slot == packed.slots.get() + packed.frames.raw_bytes);
  packed.frames.sizes = {};
  packed.frames.raw_sizes = {};
}

bool IsPlain(const Compressed& packed) noexcept {
  return packed.frames.sizes.empty();
}

Packed ReadPacked(duckdb::BinaryDeserializer& object,
                  duckdb::MemoryStream& stream, ArenaAllocator& sizes) {
  Packed packed;
  const auto size = ReadStoredSize(object, packed.frames, sizes);
  const auto at = stream.GetPosition();
  if (size > stream.GetCapacity() - at) {
    Corrupted("its bytes do not match its frames");
  }
  packed.stored = {stream.GetData() + at, size};
  stream.SetPosition(at + size);
  object.OnPropertyEnd();
  return packed;
}

Packed ReadPacked(duckdb::BinaryDeserializer& object,
                  duckdb::InputFileReader& stream, ArenaAllocator& sizes) {
  Packed packed;
  const auto size = ReadStoredSize(object, packed.frames, sizes);
  const auto* at = stream.Peek(size);
  if (!at) {
    Corrupted("its bytes do not match its frames");
  }
  packed.stored = {at, size};
  stream.Consume(size);
  object.OnPropertyEnd();
  return packed;
}

}  // namespace irs::compression
