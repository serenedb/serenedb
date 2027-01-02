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

#include "iresearch/utils/encoding/texts.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/distinct_rows.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/formats/column/codecs/text_values.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/immutable_payloads.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/block_bounds.hpp"
#include "iresearch/utils/encoding/kept_entries.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/plain_search.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/stream_copy.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::codecs {
namespace {

using duckdb::idx_t;
using duckdb::ScanVectorType;
using duckdb::string_t;
using encoding::kBlockRows;
using encoding::kPageTexts;

inline constexpr uint32_t kNullEntry = 0;
inline constexpr uint32_t kFirstEntry = 1;
inline constexpr uint64_t kMostHeld = uint64_t{1} << 26;
inline constexpr uint64_t kMostCached = uint64_t{1} << 20;
inline constexpr size_t kPerHeld = 8;
inline constexpr size_t kScattered = 1024;
inline constexpr size_t kAloneBytes = 2048;

class DecodedTexts final : public duckdb::ObjectCacheEntry {
 public:
  DecodedTexts(std::shared_ptr<duckdb::DictionaryEntry> dictionary,
               const char* texts, idx_t bytes) noexcept
    : _dictionary{std::move(dictionary)}, _texts{texts}, _bytes{bytes} {}

  idx_t GetEstimatedCacheMemory() const final { return _bytes; }

  const std::shared_ptr<duckdb::DictionaryEntry>& Dictionary() const noexcept {
    return _dictionary;
  }

  const char* Texts() const noexcept { return _texts; }

 private:
  std::shared_ptr<duckdb::DictionaryEntry> _dictionary;
  const char* _texts;
  idx_t _bytes;
};

template<typename T>
class KeptForTexts final : public duckdb::ObjectCacheEntry {
 public:
  explicit KeptForTexts(std::shared_ptr<const T> kept) noexcept
    : _kept{std::move(kept)} {}

  idx_t GetEstimatedCacheMemory() const final { return _kept->MemoryUsage(); }

  const std::shared_ptr<const T>& Get() const noexcept { return _kept; }

 private:
  std::shared_ptr<const T> _kept;
};

std::string KeyOf(const ReadContext::CacheSlot& slot) {
  return absl::StrCat(slot.cache_id, ":", slot.file_offset);
}

struct OpenedPool final : SegmentScanState {
  std::shared_ptr<const encoding::NeedleMarks> MarksFor(std::string_view needle,
                                                        bool prefix) const {
    for (const auto& known : needles) {
      if (known->IsFor(needle, prefix)) {
        return known;
      }
    }
    return needles.emplace_back(
      std::make_shared<encoding::NeedleMarks>(needle, prefix, view));
  }

  duckdb::BufferHandle bytes;
  encoding::PoolView view;
  mutable std::vector<std::shared_ptr<const encoding::NeedleMarks>> needles;
};

std::shared_ptr<const OpenedPool> PoolOf(const ColumnSegment& segment) {
  auto* const kept = segment.shared_state;
  if (kept && kept->opened && kept->cache_id == segment.cache_slot.cache_id &&
      kept->offset == segment.shared_offset &&
      kept->size == segment.shared_size) {
    return std::static_pointer_cast<const OpenedPool>(kept->opened);
  }
  auto pool = std::make_shared<OpenedPool>();
  if (segment.shared_size != 0) {
    auto block = segment.ctx.RegisterColBlock(
      segment.shared_offset, segment.shared_size, encoding::kReadSlack);
    pool->bytes = Runtime::Get().Buffers().Pin(block);
    encoding::PartCursor in{{pool->bytes.Ptr(), segment.shared_size}};
    pool->view.Open(in);
    in.CheckEnd();
  }
  if (kept) {
    kept->cache_id = segment.cache_slot.cache_id;
    kept->offset = segment.shared_offset;
    kept->size = segment.shared_size;
    kept->opened = pool;
  }
  return pool;
}

template<ColumnOutput O>
inline constexpr bool kTexts =
  O == ColumnOutput::Values || O == ColumnOutput::Substring;

template<ColumnOutput O>
inline constexpr bool kMeasured =
  O == ColumnOutput::ByteLength || O == ColumnOutput::NonZeroLength;

class TextPart final : private encoding::PieceTables {
 public:
  explicit TextPart(const ColumnSegment& segment, bool lists = false)
    : _type{segment.type},
      _slot{segment.cache_slot},
      _bytes{segment.PinPart()},
      _rows{segment.count},
      _rest{lists ? CursorAtList(segment, _bytes) : _bytes.Cursor()},
      _has_nulls{segment.stats.CanHaveNull()} {
    if (lists) {
      _dictionary = true;
      _texts.OpenSizes(_rest, segment.list.size);
      return;
    }
    const auto head = PartHead::Take(_rest);
    _dictionary = head.dictionary;
    if (_dictionary) {
      const size_t entries = _rest.ReadVarint();
      encoding::CheckPart(entries <= _rows);
      _codes.emplace(
        encoding::OpenNumbers<uint32_t>(_rest, _rows, kFirstEntry));
      _nulls.Open(head.nulls, &**_codes, _rest, _rows);
      if (head.bounds) {
        _bounds.emplace().Open(_rest, _rows);
      }
      _rest.Align();
      _texts.OpenSizes(_rest, entries);
    } else {
      _nulls.Open(head.nulls, nullptr, _rest, _rows);
      _texts.OpenSizes(_rest, _rows - _nulls.Size());
    }
  }

  void OpenTexts(std::shared_ptr<const OpenedPool> pool) {
    _pool = std::move(pool);
    _texts.OpenTexts(_rest, _pool->view, this);
    _rest.CheckEnd();
    if (Touched(_slot)) {
      Use(duckdb::GlobalObjectCache::Get().Get<DecodedTexts>(_slot.cache,
                                                             KeyOf(_slot)));
    }
  }

  const DecodedTexts* Decoded() const noexcept { return _decoded.get(); }

  const duckdb::Vector* Held() const noexcept {
    return _decoded && _decoded->Texts() ? &_decoded->Dictionary()->data
                                         : nullptr;
  }

  bool Fits() const noexcept { return RawBytes() <= kMostHeld; }

  void DecodeWhole();

  void Keep(std::shared_ptr<duckdb::DictionaryEntry> dictionary,
            const char* texts) {
    Use(std::make_shared<DecodedTexts>(std::move(dictionary), texts,
                                       DecodedBytes()));
    if (MayKeep()) {
      duckdb::GlobalObjectCache::Get().Put(_slot.cache, KeyOf(_slot), _decoded);
    }
  }

  void Hold() {
    if (_pool && !_decoded && Fits() && MayKeep()) {
      DecodeWhole();
    }
  }

  bool Dictionary() const noexcept { return _dictionary; }

  uint64_t Rows() const noexcept { return _rows; }

  size_t Entries() const noexcept { return _texts.Size(); }

  uint64_t RawBytes() const noexcept { return _texts.Bytes(); }

  encoding::Texts& Texts() noexcept { return _texts; }

  std::optional<encoding::PieceSearch> SearchFor(std::string_view needle,
                                                 bool prefix) {
    return _texts.SearchFor(_pool->MarksFor(needle, prefix));
  }

  encoding::NumberCursor<uint32_t>& Codes() noexcept { return *_codes; }

  bool CodeBounds(uint64_t block, encoding::ValueRange<uint32_t>& range) {
    if (_bounds) {
      range = _bounds->At(block, kFirstEntry);
      return true;
    }
    return (*_codes)->Bounds(block, range);
  }

  bool HasNulls() const noexcept { return _has_nulls; }

  RowNulls& Nulls() noexcept { return _nulls; }

  uint64_t TextOf(uint64_t row) const noexcept {
    return row - _nulls.Before(row);
  }

  void Describe(std::string& out) {
    out += _nulls.Apart() ? "nulls+" : "";
    if (_dictionary) {
      absl::StrAppend(&out, "dict", Entries(), "(");
    }
    _texts.Describe(out);
    if (_dictionary) {
      out += _bounds ? ", bounds+" : ", ";
      (*_codes)->Describe(out);
      out += ")";
    }
  }

 private:
  idx_t DecodedBytes() const noexcept {
    return RawBytes() + (_dictionary
                           ? (Entries() + kFirstEntry) *
                               (sizeof(string_t) + sizeof(duckdb::hash_t))
                           : 0);
  }

  bool MayKeep() {
    if (!_read_before) {
      _read_before = SecondTouch(_slot);
    }
    return *_read_before && duckdb::GlobalObjectCache::Get().CanAdmit(
                              _slot.cache, DecodedBytes());
  }

  void Use(std::shared_ptr<DecodedTexts> decoded) noexcept {
    _decoded = std::move(decoded);
    _texts.UseDecoded(_decoded ? _decoded->Texts() : nullptr);
  }

  std::shared_ptr<const encoding::PieceTable> FindTable() final {
    return FindKept<encoding::PieceTable>(KeyOf(_slot));
  }

  std::shared_ptr<const encoding::PieceRows> FindRows() final {
    return FindKept<encoding::PieceRows>(KeyOfRows());
  }

  void Keep(const std::shared_ptr<const encoding::PieceTable>& table) final {
    KeepFor(KeyOf(_slot), table);
  }

  void Keep(const std::shared_ptr<const encoding::PieceRows>& rows) final {
    KeepFor(KeyOfRows(), rows);
  }

  std::string KeyOfRows() const { return absl::StrCat(KeyOf(_slot), ":rows"); }

  template<typename T>
  std::shared_ptr<const T> FindKept(const std::string& key) const {
    const auto kept =
      duckdb::GlobalObjectCache::Get().Get<KeptForTexts<T>>(_slot.cache, key);
    return kept ? kept->Get() : nullptr;
  }

  template<typename T>
  void KeepFor(std::string key, const std::shared_ptr<const T>& made) const {
    auto& cache = duckdb::GlobalObjectCache::Get();
    auto kept = std::make_shared<KeptForTexts<T>>(made);
    if (cache.CanAdmit(_slot.cache, kept->GetEstimatedCacheMemory(),
                       /*scan=*/true)) {
      cache.Put(_slot.cache, std::move(key), std::move(kept));
    }
  }

  duckdb::LogicalType _type;
  ReadContext::CacheSlot _slot;
  std::optional<bool> _read_before;
  std::shared_ptr<DecodedTexts> _decoded;
  PinnedPart _bytes;
  std::shared_ptr<const OpenedPool> _pool;
  uint64_t _rows;
  encoding::PartCursor _rest;
  encoding::Texts _texts;
  std::optional<encoding::NumberCursor<uint32_t>> _codes;
  RowNulls _nulls;
  std::optional<encoding::BlockBounds> _bounds;
  bool _has_nulls;
  bool _dictionary = false;
};

struct HeapHold {
  std::weak_ptr<duckdb::AuxiliaryDataSet> target;
  const duckdb::AuxiliaryDataSet* target_set = nullptr;
  const duckdb::AuxiliaryDataSet* source_set = nullptr;

  void Refer(const duckdb::Vector& source, duckdb::Vector& result) {
    const auto& heap = source.GetBufferRef()->GetAuxiliaryData();
    if (const auto& held = result.GetBufferRef()->GetAuxiliaryData();
        heap.get() == source_set && held && held.get() == target_set &&
        !target.expired()) {
      return;
    }
    duckdb::StringVector::AddAuxiliaryData(
      result, duckdb::ImmutableStrings::Reference(heap));
    const auto& held = result.GetBufferRef()->GetAuxiliaryData();
    target = held;
    target_set = held.get();
    source_set = heap.get();
  }
};

template<ColumnOutput O>
class PageDecoder {
 public:
  using Value = OutputValue<O>;
  using Page = std::array<Value, kPageTexts>;

  explicit PageDecoder(const ScanColumn& column) noexcept
    : _args{column.Args()},
      _wanted{O == ColumnOutput::Substring ? column.TextBytes()
                                           : encoding::Texts::kWhole},
      _most{size_t{_args.take} * (_args.ascii ? 1 : 4)} {}

  OutputArgs Args() const noexcept { return _args; }

  size_t PagesRead() const noexcept { return _pages_read; }

  size_t Decode(TextPart& part, size_t page, duckdb::Vector& heap, Value* out) {
    auto& texts = part.Texts();
    const size_t count = texts.TextsIn(page);
    if constexpr (kMeasured<O>) {
      const auto* const sizes = texts.Sizes(page);
      for (size_t i = 0; i != count; ++i) {
        out[i] = O == ColumnOutput::ByteLength ? int64_t{sizes[i]}
                                               : int64_t{sizes[i] != 0};
      }
      return 0;
    } else {
      if constexpr (O == ColumnOutput::CharLength) {
        if (texts.IsAscii(page)) {
          std::copy_n(texts.Sizes(page), count, out);
          return 0;
        }
      }
      const auto* const held = kTexts<O> ? part.Held() : nullptr;
      if (held) {
        _hold.Refer(*held, heap);
      }
      const size_t bytes = texts.BytesIn(page);
      if constexpr (O == ColumnOutput::Values) {
        if (!held) {
          auto* const at = HeapRoom(heap, bytes);
          ReadPage(texts, page, at);
          TextsAt(at, _ends.data(), count, at, out);
          return bytes;
        }
      }
      const char* at = texts.Stored(page, _ends.data());
      if (!at) {
        auto* const to = RoomFor(_scratch, bytes + kTextRoom);
        ReadPage(texts, page, to);
        at = to;
      }
      if constexpr (O == ColumnOutput::Values) {
        TextsAt(at, _ends.data(), count, at, out);
      } else if constexpr (O == ColumnOutput::Substring) {
        if (!held && _most > string_t::INLINE_LENGTH) {
          return CopySlices(
            at, count, HeapRoom(heap, std::min(bytes, count * _most)), out);
        }
        for (size_t i = 0; i != count; ++i) {
          const auto slice = Slice(at, i);
          out[i] = TextAt(slice.data(), static_cast<uint32_t>(slice.size()),
                          slice.data());
        }
      } else {
        for (size_t i = 0; i != count; ++i) {
          out[i] = OutputOf<O>(TextOf(at, i), _args);
        }
      }
      return 0;
    }
  }

  bool Look(encoding::Texts& texts, size_t page, string_t* out) {
    const char* const at = texts.Stored(page, _ends.data());
    if (at) {
      TextsAt(at, _ends.data(), texts.TextsIn(page), at, out);
    }
    return at != nullptr;
  }

  size_t DecodeTo(encoding::Texts& texts, size_t page, char* to, bool stream,
                  string_t* out) {
    const size_t bytes = texts.BytesIn(page);
    auto* const at = stream ? RoomFor(_scratch, bytes + kTextRoom) : to;
    ReadPage(texts, page, at);
    TextsAt(at, _ends.data(), texts.TextsIn(page), to, out);
    if (stream) {
      StreamCopy(to, at, bytes);
    }
    return bytes;
  }

 private:
  void ReadPage(encoding::Texts& texts, size_t page, char* to) {
    texts.Read(page, to, _ends.data(), _wanted);
    ++_pages_read;
  }

  std::string_view TextOf(const char* texts, size_t text) const noexcept {
    return {texts + _ends[text], _ends[text + 1] - _ends[text]};
  }

  std::string_view Slice(const char* texts, size_t text) const noexcept {
    return SliceOf(TextOf(texts, text), _args);
  }

  size_t CopySlices(const char* texts, size_t count, char* to,
                    string_t* out) const noexcept
    requires(O == ColumnOutput::Substring)
  {
    constexpr size_t kStep = 32;
    const auto* const home = to;
    for (size_t i = 0; i != count; ++i) {
      const auto slice = Slice(texts, i);
      for (size_t at = 0; at < slice.size(); at += kStep) {
        __builtin_memcpy_inline(to + at, slice.data() + at, kStep);
      }
      out[i] = TextAt(to, static_cast<uint32_t>(slice.size()), to);
      to += slice.size();
    }
    return static_cast<size_t>(to - home);
  }

  static char* HeapRoom(duckdb::Vector& heap, size_t bytes) {
    return duckdb::char_ptr_cast(
      duckdb::StringVector::GetStringAllocator(heap).Allocate(bytes +
                                                              kTextRoom));
  }

  OutputArgs _args;
  size_t _wanted;
  size_t _most;
  size_t _pages_read = 0;
  HeapHold _hold;
  ScratchVector<char> _scratch;
  std::array<uint32_t, kPageTexts + 1> _ends;
};

void TextPart::DecodeWhole() {
  auto dictionary = duckdb::DictionaryVector::CreateReusableDictionary(
    _type, _dictionary ? Entries() + kFirstEntry : 1);
  auto& data = dictionary->data;
  duckdb::StringVector::AddAuxiliaryData(data,
                                         std::make_unique<ImmutablePayloads>());
  auto* const texts = duckdb::char_ptr_cast(
    duckdb::StringVector::GetStringAllocator(data).Allocate(RawBytes() +
                                                            kTextRoom));
  if (_dictionary) {
    dictionary->sorted = true;
    auto* const values = duckdb::FlatVector::GetDataMutable<string_t>(data);
    PageDecoder<ColumnOutput::Values> decoder{ScanColumn{}};
    auto* to = texts;
    for (size_t page = 0; page != _texts.Pages(); ++page) {
      to += decoder.DecodeTo(_texts, page, to, RawBytes() > kMostCached,
                             values + kFirstEntry + page * kPageTexts);
    }
    const bool nulls = _has_nulls || Entries() == 0;
    values[kNullEntry] = nulls ? string_t{} : values[kFirstEntry];
    if (nulls) {
      duckdb::FlatVector::ValidityMutable(data).SetInvalid(kNullEntry);
    }
  } else {
    std::array<uint32_t, kPageTexts + 1> ends;
    auto* to = texts;
    for (size_t page = 0; page != _texts.Pages(); ++page) {
      _texts.Read(page, to, ends.data());
      to += _texts.BytesIn(page);
    }
  }
  Keep(std::move(dictionary), texts);
}

template<ColumnOutput O>
class Entries {
 public:
  using Value = OutputValue<O>;

  Entries(TextPart& part, const ColumnSegment& segment)
    : _part{part},
      _type{segment.column.Type(segment.type)},
      _decoder{segment.column},
      _left{part.Texts().Pages()} {}

  size_t Size() const noexcept { return _part.Entries() + kFirstEntry; }

  bool Ready() const noexcept { return _values && _left == 0; }

  bool Fits() const noexcept { return !kTexts<O> || _part.Fits(); }

  const std::shared_ptr<duckdb::DictionaryEntry>& Whole() {
    if constexpr (kDecoded) {
      if (!_values && !_part.Decoded()) {
        _part.DecodeWhole();
      }
    }
    Allocate();
    for (size_t page = 0; _left != 0; ++page) {
      if (_decoder.PagesRead() * kPerHeld > page) {
        _part.Hold();
      }
      Need(page);
    }
    return _dictionary;
  }

  const Value* Values() const noexcept { return _values; }

  void NeedEntry(size_t entry) {
    if (_left != 0 && entry != kNullEntry) {
      Need((entry - kFirstEntry) / kPageTexts);
    }
  }

  void Trim() {
    if (!Fits() && _held > kMostHeld) {
      _dictionary.reset();
      _values = nullptr;
      _held = 0;
      _left = _part.Texts().Pages();
    }
  }

  bool ReadsAlone(size_t entry) {
    if (_values == nullptr && Adopt()) {
      return false;
    }
    if (_left == 0) {
      return false;
    }
    const size_t page = (entry - kFirstEntry) / kPageTexts;
    if (_values && IsReady(page)) {
      return false;
    }
    auto& texts = _part.Texts();
    if (!kMeasured<O> && texts.PlainAt(page)) {
      return true;
    }
    _alone.resize(texts.Pages());
    if (_alone[page] * kAloneBytes < texts.BytesIn(page)) {
      ++_alone[page];
      return true;
    }
    Allocate();
    return false;
  }

  void Allocate() {
    if (_values || Adopt()) {
      return;
    }
    _dictionary =
      duckdb::DictionaryVector::CreateReusableDictionary(_type, Size());
    _dictionary->sorted = O == ColumnOutput::Values;
    auto& data = _dictionary->data;
    if constexpr (kTexts<O>) {
      duckdb::StringVector::AddAuxiliaryData(
        data, std::make_unique<ImmutablePayloads>());
    }
    _values = duckdb::FlatVector::GetDataMutable<Value>(data);
    _values[kNullEntry] = Value{};
    _ready.assign(_left / 64 + 1, 0);
    if (_part.HasNulls() || _left == 0) {
      duckdb::FlatVector::ValidityMutable(data).SetInvalid(kNullEntry);
    }
  }

  void Refer(duckdb::Vector& result) {
    if constexpr (kTexts<O>) {
      _hold.Refer(_dictionary->data, result);
    }
  }

 private:
  static constexpr bool kDecoded = O == ColumnOutput::Values;

  bool Adopt() {
    if constexpr (kDecoded) {
      if (const auto* const decoded = _part.Decoded()) {
        _dictionary = decoded->Dictionary();
        _values = duckdb::FlatVector::GetDataMutable<Value>(_dictionary->data);
        _left = 0;
        return true;
      }
    }
    return false;
  }

  void Finish() {
    if (!_part.HasNulls()) {
      _values[kNullEntry] = _values[kFirstEntry];
    }
    if constexpr (kDecoded) {
      if (Fits() && !_part.Decoded()) {
        _part.Keep(_dictionary, nullptr);
      }
    }
  }

  bool IsReady(size_t page) const noexcept {
    return (_ready[page / 64] >> page % 64 & 1) != 0;
  }

  void Need(size_t page) {
    if (!IsReady(page)) [[unlikely]] {
      _held += _decoder.Decode(_part, page, _dictionary->data,
                               _values + kFirstEntry + page * kPageTexts);
      _ready[page / 64] |= uint64_t{1} << page % 64;
      if (--_left == 0) {
        Finish();
      }
    }
  }

  TextPart& _part;
  duckdb::LogicalType _type;
  PageDecoder<O> _decoder;
  std::shared_ptr<duckdb::DictionaryEntry> _dictionary;
  Value* _values = nullptr;
  std::vector<uint64_t> _ready;
  std::vector<uint8_t> _alone;
  size_t _left;
  size_t _held = 0;
  HeapHold _hold;
};

class EntryLookup final : public duckdb::TextLookup {
 public:
  explicit EntryLookup(TextPart& part) noexcept : _texts{part.Texts()} {
    lookup_size = static_cast<uint32_t>(part.Entries() + kFirstEntry);
    sorted = true;
  }

  EntryRange Equal(std::string_view key) final {
    bool found = false;
    const uint32_t entry = Bound([&](std::string_view text) {
      const auto order = text.compare(key);
      found = found || order == 0;
      return order < 0;
    });
    return {entry, entry + (found ? 1 : 0)};
  }

  uint32_t Lower(std::string_view key) final {
    return Bound([&](std::string_view text) { return text < key; });
  }

  uint32_t Upper(std::string_view key) final {
    return Bound([&](std::string_view text) { return text <= key; });
  }

 private:
  template<typename Before>
  uint32_t Bound(Before&& before) {
    const size_t pages = PartitionIndex(0, _texts.Pages(), [&](size_t page) {
      return before(_texts.ReadOne(page * kPageTexts));
    });
    if (pages == 0) {
      return kFirstEntry;
    }
    const size_t page = pages - 1;
    if (page != _page) {
      _bytes.resize(_texts.BytesIn(page) + kTextRoom);
      _texts.Read(page, _bytes.data(), _ends.data());
      _page = page;
    }
    const size_t in_page =
      PartitionIndex(0, _texts.TextsIn(page), [&](size_t i) {
        return before(
          std::string_view{_bytes.data() + _ends[i], _ends[i + 1] - _ends[i]});
      });
    return static_cast<uint32_t>(page * kPageTexts + in_page + kFirstEntry);
  }

  encoding::Texts& _texts;
  size_t _page = ~size_t{0};
  ScratchVector<char> _bytes;
  std::array<uint32_t, kPageTexts + 1> _ends;
};

using PageMask = encoding::PageSearch::Mask;

constexpr PageMask FirstTexts(size_t count) noexcept {
  return {LowBits(std::min<size_t>(count, 64)),
          LowBits(count - std::min<size_t>(count, 64))};
}

class RowsByEntry {
 public:
  bool Moved() const noexcept { return !_rows.empty(); }

  void Count(TextPart& part) {
    _rows.assign(part.Entries() + kFirstEntry, 0);
    ForEachPiece(0, part.Rows(), [&](const Piece& piece) {
      const auto* const codes = part.Codes().Block(piece.block);
      const auto* const valid = part.Nulls().Valid(piece.block);
      if (!valid) {
        for (idx_t i = 0; i < piece.rows; ++i) {
          ++_rows[codes[i]];
        }
        return;
      }
      idx_t some = 0;
      ForEachValid(valid, piece, [&](idx_t i) IRS_FORCE_INLINE {
        ++_rows[codes[i]];
        ++some;
      });
      _rows[kNullEntry] += static_cast<uint32_t>(piece.rows - some);
    });
  }

  static constexpr size_t kRoom = 16;

  void Codes(uint64_t first, idx_t count, uint32_t* out) noexcept {
    using Lanes = simd::Vec<uint32_t, kRoom>;
    SDB_ASSERT(first >= _begin);
    while (_begin + _rows[_entry] <= first) {
      _begin += _rows[_entry++];
    }
    uint64_t left = _begin + _rows[_entry] - first;
    auto entry = _entry;
    for (idx_t done = 0;;) {
      const auto rows = std::min<uint64_t>(left, count - done);
      const Lanes lanes = Lanes{} + entry;
      for (uint64_t i = 0; i < rows; i += kRoom) {
        simd::Store(out + done + i, lanes);
      }
      done += rows;
      if (done == count) {
        return;
      }
      left = _rows[++entry];
    }
  }

 private:
  std::vector<uint32_t> _rows;
  uint64_t _begin = 0;
  uint32_t _entry = 0;
};

void ClearNulls(const uint64_t* valid, const Piece& piece,
                uint32_t* codes) noexcept {
  static_assert(kNullEntry == 0);
  using Lanes = simd::U32x8;
  constexpr size_t kLanes = simd::kLanes<Lanes>;
  constexpr Lanes kBits{1, 2, 4, 8, 16, 32, 64, 128};
  const auto* const bytes = reinterpret_cast<const byte_type*>(valid);
  idx_t i = 0;
  if (piece.at % kLanes == 0) {
    for (; i + kLanes <= piece.rows; i += kLanes) {
      const Lanes byte = Lanes{} + bytes[(piece.at + i) / kLanes];
      const auto there = std::bit_cast<Lanes>((byte & kBits) != 0);
      simd::Store(codes + i, simd::Load<Lanes>(codes + i) & there);
    }
  }
  for (; i < piece.rows; ++i) {
    const auto at = piece.at + i;
    codes[i] = (valid[at / 64] >> at % 64 & 1) != 0 ? codes[i] : kNullEntry;
  }
}

template<ColumnOutput O>
class TextScan final : public SegmentScanState {
 public:
  using Value = OutputValue<O>;

  explicit TextScan(const ColumnSegment& segment, bool lists = false)
    : _type{segment.column.Type(segment.type)},
      _part{segment, lists},
      _entries{_part, segment},
      _decoder{segment.column} {
    if constexpr (!kMeasured<O>) {
      _part.OpenTexts(PoolOf(segment));
    }
  }

  void OrderByEntry() {
    if (_part.Dictionary() && !_by_entry.Moved() &&
        _part.Entries() >= kScattered) {
      _by_entry.Count(_part);
    }
  }

  DistinctScan List(const ColumnSegment& segment, idx_t most,
                    duckdb::TableFilterState* filter_state,
                    duckdb::Vector& result) {
    const size_t size = _entries.Size();
    if (!_listed) {
      if (filter_state) {
        const bool judged =
          Judge(*filter_state->executor, segment.count, /*can_throw=*/false);
        SDB_ASSERT(judged);
      } else {
        _kept.SetRange(0, size, size);
      }
      _listed = _part.HasNulls() ? kNullEntry : kFirstEntry;
    }
    std::array<uint32_t, STANDARD_VECTOR_SIZE> entries;
    const auto count = _kept.List(*_listed, most, entries.data());
    if (count != 0) {
      GiveEntries(segment.column, {entries.data(), count}, result);
    }
    return {
      .values = count,
      .rows = *_listed == size ? segment.count : 0,
      .filtered = true,
    };
  }

  uint64_t MarkChanges(uint64_t first, uint32_t rows, uint64_t* changes) {
    return _runs.Mark(*_part.Codes(), first, rows, changes);
  }

  uint64_t RepeatRuns(const uint64_t* changes, idx_t count,
                      duckdb::Vector& result, idx_t offset) {
    std::array<uint32_t, STANDARD_VECTOR_SIZE> entries;
    const auto run_end =
      _runs.Repeat(changes, static_cast<uint32_t>(count), entries.data());
    _entries.Trim();
    _entries.Allocate();
    const auto* const values = _entries.Values();
    auto* const out =
      duckdb::FlatVector::GetDataMutable<Value>(result) + offset;
    for (idx_t i = 0; i != count; ++i) {
      _entries.NeedEntry(entries[i]);
      out[i] = values[entries[i]];
    }
    _entries.Refer(result);
    return run_end;
  }

  bool Count(uint64_t first, uint64_t rows, duckdb::FilterExecutor& executor,
             uint64_t candidates, uint64_t& passing) {
    const auto passes = Ask(executor, candidates);
    if (passes == Passes::Blocks) {
      ForEachPiece(first, rows, [&](const Piece& piece) {
        passing += CountIn(MaskOf(executor, piece.block, candidates), piece);
      });
    } else if (passes == Passes::Every) {
      passing += rows;
    }
    return passes != Passes::Unknown;
  }

  uint64_t NextLive(uint64_t at, duckdb::FilterExecutor& executor) {
    const uint64_t rows = _part.Rows();
    const uint64_t candidates = rows - at;
    switch (Ask(executor, candidates)) {
      case Passes::Unknown:
      case Passes::Every:
        return at;
      case Passes::None:
        return rows;
      case Passes::Blocks:
        break;
    }
    while (at < rows) {
      const Piece left{
        .block = at / kBlockRows,
        .at = at % kBlockRows,
        .rows = std::min<uint64_t>(kBlockRows - at % kBlockRows, rows - at)};
      if (CountIn(MaskOf(executor, left.block, candidates), left) != 0) {
        break;
      }
      at += left.rows;
    }
    return at;
  }

  void Scan(uint64_t first, idx_t count, duckdb::Vector& result, idx_t offset,
            ScanVectorType scan_type) {
    if (!_part.Dictionary()) {
      ScanRows(first, count, result, offset);
      return;
    }
    if (scan_type == ScanVectorType::SCAN_ENTIRE_VECTOR &&
        count == STANDARD_VECTOR_SIZE && _entries.Fits()) {
      result.Dictionary(_entries.Whole(), Codes(first, count), count);
      return;
    }
    ScanEntries(first, count, result, offset);
  }

  void Select(uint64_t first, idx_t count, duckdb::Vector& result, idx_t offset,
              const duckdb::SelectionVector& sel, idx_t sel_count,
              ScanVectorType scan_type, uint64_t expected) {
    if (_part.Dictionary() && scan_type == ScanVectorType::SCAN_ENTIRE_VECTOR &&
        ServesWhole(expected)) {
      const auto& codes = Codes(first, count);
      _codes->SliceInPlace(sel, sel_count);
      _window = {};
      result.Dictionary(_entries.Whole(), codes, sel_count);
      return;
    }
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    WriteSome(first, count, sel, sel_count, expected, result,
              [&](idx_t i, bool valid) IRS_FORCE_INLINE {
                if (!valid) {
                  validity.SetInvalid(offset + i);
                }
                return offset + i;
              });
  }

  void Filter(uint64_t first, idx_t count, duckdb::Vector& result,
              duckdb::SelectionVector& sel, idx_t& sel_count,
              duckdb::TableFilterState& state, bool filter_only,
              uint64_t candidates, uint64_t expected) {
    if (!_part.Dictionary() && !state.can_throw &&
        sel_count * kPerSearched >= count && HasNeedle(*state.executor)) {
      RowKeeper keeper{count, sel, sel_count};
      ForEachPiece(first, count, [&](const Piece& piece) {
        if (keeper.Wants(piece)) {
          keeper.Keep(piece, NeedleVerdicts(*state.executor, piece.block));
        }
      });
      keeper.Finish();
      if (filter_only || sel_count == 0) {
        return;
      }
      if (sel_count == count) {
        Scan(first, count, result, 0, ScanVectorType::SCAN_FLAT_VECTOR);
      } else {
        WriteKept(first, count, sel, sel_count, expected, result);
      }
      return;
    }
    if (!_part.Dictionary()) {
      if (sel_count * 2 < count) {
        WriteKept(first, count, sel, sel_count, expected, result);
      } else {
        Scan(first, count, result, 0, ScanVectorType::SCAN_FLAT_VECTOR);
      }
      FilterRows(sel, result, state, count, sel_count);
      return;
    }
    if (Judge(*state.executor, candidates, state.can_throw)) {
      KeepRows(first, count, sel, sel_count, candidates, filter_only);
    } else {
      KeepSomeRows(*state.executor, first, count, sel, sel_count, candidates);
    }
    if (filter_only || sel_count == 0) {
      return;
    }
    if (ServesWhole(expected)) {
      result.Dictionary(_entries.Whole(), CodesOf(first, count, sel, sel_count),
                        count);
      return;
    }
    result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
    if (sel_count == count) {
      ScanEntries(first, count, result, 0);
    } else {
      WriteKept(first, count, sel, sel_count, expected, result);
    }
  }

  void ScanNulls(uint64_t first, idx_t count, duckdb::Vector& result) {
    SDB_ASSERT(!_by_entry.Moved());
    _part.Nulls().ReadValidity(first, count, result, 0);
  }

  void Fetch(const idx_t* rows, idx_t count, duckdb::Vector& result,
             const duckdb::SelectionVector& result_sel, idx_t offset) {
    auto* const out = duckdb::FlatVector::GetDataMutable<Value>(result);
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    const auto to_of = [&](idx_t i) {
      return offset + result_sel.get_index(i);
    };
    if (!_part.Dictionary()) {
      for (idx_t i = 0; i < count; ++i) {
        if (_part.Nulls().IsNull(rows[i])) {
          validity.SetInvalid(to_of(i));
        } else {
          out[to_of(i)] = One(_part.TextOf(rows[i]), result);
        }
      }
      return;
    }
    SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
    std::array<uint32_t, STANDARD_VECTOR_SIZE> entries;
    EntriesAt<RowOrder::Any>(
      count, [rows](idx_t i) { return uint64_t{rows[i]}; }, entries.data());
    WriteEntries({entries.data(), count}, AreScattered(count), result,
                 [&](idx_t i, bool valid) IRS_FORCE_INLINE {
                   if (!valid) {
                     validity.SetInvalid(to_of(i));
                   }
                   return to_of(i);
                 });
  }

 private:
  static constexpr idx_t kFewOfPage = 4;
  static constexpr uint64_t kPerSearched = 64;

  bool AreScattered(uint64_t rows) noexcept {
    return !_entries.Ready() && rows < kFewOfPage * _part.Texts().Pages();
  }

  void GiveEntries(const ScanColumn& column, std::span<const uint32_t> entries,
                   duckdb::Vector& result) {
    const bool scattered = AreScattered(_kept.Count());
    if (scattered || !_kept.IsRange() || !_entries.Fits()) {
      _entries.Trim();
      auto& validity = duckdb::FlatVector::ValidityMutable(result);
      WriteEntries(entries, scattered, result, [&](idx_t i, bool valid) {
        if (!valid) {
          validity.SetInvalid(i);
        }
        return i;
      });
      return;
    }
    const auto& whole = _entries.Whole();
    const idx_t first = entries.front();
    if (column.ReadsEntries() && whole->sorted) {
      result.Dictionary(whole, duckdb::SelectionVector(first, entries.size()),
                        entries.size());
    } else {
      result.Slice(whole->data, first, first + entries.size());
    }
  }

  template<typename PlaceOf>
  void WriteEntries(std::span<const uint32_t> entries, bool scattered,
                    duckdb::Vector& result, PlaceOf&& place_of) {
    auto* const out = duckdb::FlatVector::GetDataMutable<Value>(result);
    bool shares = !scattered;
    if (!scattered) {
      _entries.Allocate();
    }
    for (idx_t i = 0; i != entries.size(); ++i) {
      const auto entry = entries[i];
      const auto to = place_of(i, entry != kNullEntry);
      if (entry == kNullEntry) {
        continue;
      }
      if (scattered && _entries.ReadsAlone(entry)) {
        Lone(entry - kFirstEntry, to, result, out);
        continue;
      }
      _entries.NeedEntry(entry);
      out[to] = _entries.Values()[entry];
      shares = true;
    }
    ReadLone(result, out);
    if (shares) {
      _entries.Refer(result);
    }
  }

  Value One(size_t text, duckdb::Vector& result) {
    if constexpr (kMeasured<O>) {
      const auto size =
        _part.Texts().Sizes(text / kPageTexts)[text % kPageTexts];
      return O == ColumnOutput::ByteLength ? int64_t{size} : int64_t{size != 0};
    } else {
      return ValueOf(_part.Texts().ReadOne(text), result);
    }
  }

  Value ValueOf(std::string_view text, duckdb::Vector& result) const {
    if constexpr (O == ColumnOutput::Values) {
      return duckdb::StringVector::AddStringOrBlob(result, text);
    } else if constexpr (O == ColumnOutput::Substring) {
      return duckdb::StringVector::AddStringOrBlob(
        result, SliceOf(text, _decoder.Args()));
    } else {
      return OutputOf<O>(text, _decoder.Args());
    }
  }

  void Lone(uint32_t text, idx_t to, duckdb::Vector& result, Value* out) {
    if constexpr (kMeasured<O>) {
      out[to] = One(text, result);
    } else {
      _lone.push_back({.text = text, .to = static_cast<uint32_t>(to)});
    }
  }

  void ReadLone(duckdb::Vector& result, Value* out) {
    if constexpr (!kMeasured<O>) {
      absl::c_sort(_lone, [](const LoneText& l, const LoneText& r) {
        return l.text < r.text;
      });
      std::array<uint32_t, 8 * encoding::LoneTexts::kMost> texts;
      for (size_t first = 0; first < _lone.size(); first += texts.size()) {
        const auto some = std::span{_lone}.subspan(
          first, std::min(texts.size(), _lone.size() - first));
        absl::c_transform(some, texts.begin(),
                          [](const LoneText& lone) { return lone.text; });
        _part.Texts().ReadEach(std::span{texts}.first(some.size()),
                               [&](size_t i, std::string_view text) {
                                 out[some[i].to] = ValueOf(text, result);
                               });
      }
      _lone.clear();
    }
  }

  bool ServesWhole(uint64_t expected) const noexcept {
    constexpr uint64_t kPerEntry = 4;
    return _entries.Ready() ||
           (_entries.Fits() && expected * kPerEntry >= _part.Entries());
  }

  struct LoneText {
    uint32_t text;
    uint32_t to;
  };

  struct Window {
    uint64_t first = ~uint64_t{0};
    idx_t count = 0;
    unsigned pieces = 0;
    bool nulls = false;
    bool kept = false;
  };

  static unsigned BitOf(const Piece& piece) noexcept {
    return 1U << (piece.done + kBlockRows - 1) / kBlockRows;
  }

  bool Decoded(uint64_t first, idx_t count, const Piece& piece) const noexcept {
    return _window.first == first && _window.count == count &&
           (_window.pieces & BitOf(piece)) != 0;
  }

  bool OpenWindow(uint64_t first, idx_t count) {
    if (_window.first == first && _window.count == count) {
      return false;
    }
    _window = {.first = first, .count = count};
    const auto room =
      std::max<idx_t>(count, STANDARD_VECTOR_SIZE) + RowsByEntry::kRoom;
    if (!_codes || _codes->Capacity() < room) {
      _codes.emplace(room);
      std::fill_n(_codes->data(), room, kNullEntry);
    }
    return true;
  }

  bool HasKept(uint64_t first, idx_t count) const noexcept {
    return _window.kept && _window.first == first && _window.count == count;
  }

  uint32_t* Decode(uint64_t first, idx_t count, const Piece& piece) {
    OpenWindow(first, count);
    auto* const to = _codes->data() + piece.done;
    if ((_window.pieces & BitOf(piece)) == 0) {
      _window.pieces |= BitOf(piece);
      if (piece.rows == kBlockRows) {
        _part.Codes()->Read(piece.block, to);
      } else {
        std::copy_n(_part.Codes().Block(piece.block) + piece.at, piece.rows,
                    to);
      }
    }
    return to;
  }

  const duckdb::SelectionVector& Codes(uint64_t first, idx_t count) {
    if (_by_entry.Moved()) {
      if (OpenWindow(first, count)) {
        _by_entry.Codes(first, count, _codes->data());
      }
      return *_codes;
    }
    ForEachPiece(first, count,
                 [&](const Piece& piece) { Decode(first, count, piece); });
    if (_part.Nulls().Any() && !std::exchange(_window.nulls, true)) {
      ForEachPiece(first, count, [&](const Piece& piece) {
        const auto* const valid = _part.Nulls().Valid(piece.block);
        if (!valid) {
          return;
        }
        ClearNulls(valid, piece, _codes->data() + piece.done);
      });
    }
    return *_codes;
  }

  const duckdb::SelectionVector& CodesOf(uint64_t first, idx_t count,
                                         const duckdb::SelectionVector& sel,
                                         idx_t sel_count) {
    if (HasKept(first, count)) {
      return *_codes;
    }
    const bool started = _window.first == first && _window.count == count;
    if (started || _by_entry.Moved() || !AreFew(sel_count, count)) {
      return Codes(first, count);
    }
    std::array<uint32_t, STANDARD_VECTOR_SIZE / kFewShare> entries;
    EntriesOf(first, count, sel, sel_count, entries.data());
    OpenWindow(first, count);
    _window = {};
    auto* const codes = _codes->data();
    for (idx_t i = 0; i < sel_count; ++i) {
      codes[sel.get_index(i)] = entries[i];
    }
    return *_codes;
  }

  template<typename F>
  void ForEachCodes(uint64_t first, idx_t count, F&& f) {
    alignas(64) std::array<uint32_t, kBlockRows> room;
    auto& codes = _part.Codes();
    ForEachPiece(first, count, [&](const Piece& piece) {
      const uint32_t* from = room.data();
      if (Decoded(first, count, piece) || HasKept(first, count)) {
        from = _codes->data() + piece.done;
      } else if (piece.rows == encoding::RowsOf(piece.block, _part.Rows())) {
        codes->Read(piece.block, room.data());
      } else {
        from = codes.Block(piece.block) + piece.at;
      }
      f(piece, from);
    });
  }

  void ScanEntries(uint64_t first, idx_t count, duckdb::Vector& result,
                   idx_t offset) {
    _entries.Trim();
    _entries.Allocate();
    const auto* const values = _entries.Values();
    auto* const out =
      duckdb::FlatVector::GetDataMutable<Value>(result) + offset;
    if (_by_entry.Moved()) {
      const bool nullable = _part.Nulls().Any();
      auto& validity = duckdb::FlatVector::ValidityMutable(result);
      const auto& codes = Codes(first, count);
      for (idx_t i = 0; i < count; ++i) {
        const auto code = codes.get_index(i);
        if (nullable && code == kNullEntry) {
          validity.SetInvalid(offset + i);
          continue;
        }
        _entries.NeedEntry(code);
        out[i] = values[code];
      }
      _entries.Refer(result);
      return;
    }
    Resolve(_entries.Ready(), [&]<bool kReady> {
      ForEachCodes(first, count,
                   [&](const Piece& piece, const uint32_t* codes) {
                     auto* const to = out + piece.done;
                     const auto write = [&](idx_t i) IRS_FORCE_INLINE {
                       if constexpr (!kReady) {
                         _entries.NeedEntry(codes[i]);
                       }
                       to[i] = values[codes[i]];
                     };
                     const auto* const valid = _part.Nulls().Valid(piece.block);
                     if (!valid) {
                       for (idx_t i = 0; i < piece.rows; ++i) {
                         write(i);
                       }
                       return;
                     }
                     ForEachValid(valid, piece, write);
                     _part.Nulls().CopyValidity(piece, result, offset);
                   });
    });
    _entries.Refer(result);
  }

  template<typename PlaceOf>
  void WriteSome(uint64_t first, idx_t count,
                 const duckdb::SelectionVector& sel, idx_t sel_count,
                 uint64_t expected, duckdb::Vector& result,
                 PlaceOf&& place_of) {
    if (_part.Dictionary()) {
      SelectEntries(first, count, sel, sel_count, expected, result, place_of);
    } else {
      SelectRows(first, sel, sel_count, result, place_of);
    }
  }

  void WriteKept(uint64_t first, idx_t count,
                 const duckdb::SelectionVector& sel, idx_t sel_count,
                 uint64_t expected, duckdb::Vector& result) {
    auto& validity = duckdb::FlatVector::ValidityMutable(result);
    validity.SetAllInvalid(STANDARD_VECTOR_SIZE);
    WriteSome(first, count, sel, sel_count, expected, result,
              [&](idx_t i, bool valid) IRS_FORCE_INLINE {
                const auto row = sel.get_index(i);
                if (valid) {
                  validity.SetValid(row);
                }
                return row;
              });
  }

  template<typename PlaceOf>
  void SelectEntries(uint64_t first, idx_t count,
                     const duckdb::SelectionVector& sel, idx_t sel_count,
                     uint64_t expected, duckdb::Vector& result,
                     PlaceOf&& place_of) {
    _entries.Trim();
    const bool scattered = AreScattered(expected);
    if (scattered || _by_entry.Moved()) {
      std::array<uint32_t, STANDARD_VECTOR_SIZE> entries;
      EntriesOf(first, count, sel, sel_count, entries.data());
      WriteEntries({entries.data(), sel_count}, scattered, result, place_of);
      return;
    }
    _entries.Allocate();
    const auto* const values = _entries.Values();
    auto* const out = duckdb::FlatVector::GetDataMutable<Value>(result);
    idx_t i = 0;
    Resolve(_entries.Ready(), [&]<bool kReady> {
      ForEachCodes(
        first, count, [&](const Piece& piece, const uint32_t* codes) {
          const auto end = piece.done + piece.rows;
          const auto* const valid = _part.Nulls().Valid(piece.block);
          for (; i < sel_count; ++i) {
            const auto row = sel.get_index(i);
            if (row >= end) {
              return;
            }
            const auto at = piece.at + (row - piece.done);
            const bool there = !valid || (valid[at / 64] >> at % 64 & 1) != 0;
            const auto to = place_of(i, there);
            if (!there) {
              continue;
            }
            const auto code = codes[row - piece.done];
            if constexpr (!kReady) {
              _entries.NeedEntry(code);
            }
            out[to] = values[code];
          }
        });
    });
    _entries.Refer(result);
  }

  enum class Passes : uint8_t {
    Unknown,
    None,
    Every,
    Blocks,
  };

  Passes Ask(duckdb::FilterExecutor& executor, uint64_t candidates) {
    if (_by_entry.Moved()) {
      return Passes::Unknown;
    }
    if (!_part.Dictionary()) {
      return HasNeedle(executor) ? Passes::Blocks : Passes::Unknown;
    }
    if (!Judge(executor, candidates, /*can_throw=*/false)) {
      return Passes::Unknown;
    }
    return _kept.None()    ? Passes::None
           : _kept.Every() ? Passes::Every
                           : Passes::Blocks;
  }

  const uint64_t* MaskOf(duckdb::FilterExecutor& executor, uint64_t block,
                         uint64_t candidates) {
    return _part.Dictionary() ? Verdicts(0, 0, {.block = block}, candidates)
                              : NeedleVerdicts(executor, block);
  }

  typename PageDecoder<O>::Page& Page() {
    if (!_page) {
      _page = std::make_unique<typename PageDecoder<O>::Page>();
    }
    return *_page;
  }

  void DecodePage(size_t page, duckdb::Vector& result, Value* out) {
    HoldIfRead(page);
    _decoder.Decode(_part, page, result, out);
  }

  void HoldIfRead(size_t page) {
    if ((_decoder.PagesRead() + _searched_pages) * kPerHeld > page) {
      _part.Hold();
    }
  }

  void ScanRows(uint64_t first, idx_t count, duckdb::Vector& result,
                idx_t offset) {
    auto* const out =
      duckdb::FlatVector::GetDataMutable<Value>(result) + offset;
    uint64_t text = _part.TextOf(first);
    size_t page = ~size_t{0};
    auto& texts = Page();
    const auto decode = [&](size_t wanted) {
      if (wanted != page) {
        page = wanted;
        DecodePage(page, result, texts.data());
      }
    };
    ForEachPiece(first, count, [&](const Piece& piece) {
      if (const auto* const valid = _part.Nulls().Valid(piece.block)) {
        ForEachValid(valid, piece, [&](idx_t i) IRS_FORCE_INLINE {
          decode(text / kPageTexts);
          out[piece.done + i] = texts[text++ % kPageTexts];
        });
        _part.Nulls().CopyValidity(piece, result, offset);
        return;
      }
      for (idx_t i = 0; i < piece.rows;) {
        const size_t at = text % kPageTexts;
        const auto taken = std::min<idx_t>(piece.rows - i, kPageTexts - at);
        if (taken == _part.Texts().TextsIn(text / kPageTexts)) {
          DecodePage(text / kPageTexts, result, out + piece.done + i);
        } else {
          decode(text / kPageTexts);
          std::copy_n(texts.data() + at, taken, out + piece.done + i);
        }
        i += taken;
        text += taken;
      }
    });
  }

  template<typename PlaceOf>
  void SelectRows(uint64_t first, const duckdb::SelectionVector& sel,
                  idx_t sel_count, duckdb::Vector& result, PlaceOf&& place_of) {
    auto* const out = duckdb::FlatVector::GetDataMutable<Value>(result);
    auto& nulls = _part.Nulls();
    _texts.resize(sel_count);
    idx_t some = 0;
    for (idx_t i = 0; i < sel_count;) {
      const uint64_t block = (first + sel.get_index(i)) / kBlockRows;
      const auto* const valid = nulls.Valid(block);
      uint64_t missing = nulls.BeforeBlock(block);
      size_t word = 0;
      for (; i < sel_count; ++i) {
        const uint64_t row = first + sel.get_index(i);
        if (row / kBlockRows != block) {
          break;
        }
        const auto at = row % kBlockRows;
        uint64_t text = row - missing;
        if (valid) {
          for (; word != at / 64; ++word) {
            missing += std::popcount(~valid[word]);
          }
          const uint64_t bit = uint64_t{1} << at % 64;
          if ((valid[word] & bit) == 0) {
            place_of(i, false);
            continue;
          }
          text = row - missing - std::popcount(~valid[word] & (bit - 1));
        }
        _texts[some++] = {text, place_of(i, true)};
      }
    }
    for (idx_t i = 0; i < some;) {
      const size_t page = _texts[i].first / kPageTexts;
      auto end = i + 1;
      while (end < some && _texts[end].first / kPageTexts == page) {
        ++end;
      }
      const bool few =
        (end - i - 1) * kAloneBytes < _part.Texts().BytesIn(page);
      if (!few) {
        DecodePage(page, result, Page().data());
      }
      for (; i != end; ++i) {
        const auto [text, to] = _texts[i];
        if (few) {
          Lone(static_cast<uint32_t>(text), to, result, out);
        } else {
          out[to] = Page()[text % kPageTexts];
        }
      }
    }
    ReadLone(result, out);
  }

  bool Judge(duckdb::FilterExecutor& executor, uint64_t candidates,
             bool can_throw) {
    if (_kept.Known() && !(_lookup && _lookup->BoundMoved())) {
      return true;
    }
    _verdicts.block = BlockVerdicts::kNone;
    const size_t size = _entries.Size();
    const bool nullable = _part.HasNulls();
    if constexpr (O == ColumnOutput::Values) {
      if (!_lookup) {
        _lookup.emplace(_part);
      }
      EntryRanges ranges;
      if (executor.FindEntries(*_lookup, ranges)) {
        if (!nullable && !ranges.empty() && ranges.front().lo == kFirstEntry) {
          ranges.front().lo = kNullEntry;
        }
        KeepRanges(ranges);
        return true;
      }
      _lookup.reset();
      if (!can_throw && candidates * kPerSearched >= _part.Entries() &&
          HasNeedle(executor)) {
        _kept.Set(JudgePages(executor, /*by_needle=*/true), size);
        return true;
      }
    }
    if (can_throw || candidates * 2 < _part.Entries()) {
      return false;
    }
    if constexpr (O == ColumnOutput::Values) {
      _part.Hold();
    }
    if (_part.RawBytes() > kMostCached && !_part.Decoded()) {
      _kept.Set(JudgePages(executor, /*by_needle=*/false), size);
      return true;
    }
    std::vector<uint64_t> mask(size / 64 + 1);
    KeepValues(executor, _entries.Whole()->data, size, mask.data());
    _kept.Set(std::move(mask), size);
    return true;
  }

  bool HasNeedle(duckdb::FilterExecutor& executor) {
    if constexpr (O == ColumnOutput::Values) {
      if (!std::exchange(_needles_known, true) &&
          executor.FindNeedles(_needles)) {
        std::erase_if(_needles.texts, [](auto text) { return text.empty(); });
        absl::c_sort(_needles.texts, [](auto a, auto b) {
          return std::pair{b.size(), a} < std::pair{a.size(), b};
        });
        _needles.texts.erase(std::ranges::unique(_needles.texts).begin(),
                             _needles.texts.end());
        for (const auto needle : _needles.texts) {
          _plain.push_back({.search = {needle, _needles.prefix}});
        }
      }
    }
    return !_plain.empty();
  }

  struct PlainNeedle {
    static constexpr size_t kTried = 1024;

    bool Useless() const noexcept {
      return asked >= kTried && (asked - kept) * 8 < asked;
    }

    encoding::PlainSearch search;
    size_t asked = 0;
    size_t kept = 0;
  };

  std::span<const encoding::PieceSearch> Searches() {
    if (!std::exchange(_searches_known, true)) {
      for (const auto needle : _needles.texts) {
        if (auto search = _part.SearchFor(needle, _needles.prefix)) {
          _searches.push_back(std::move(*search));
        }
      }
      absl::c_sort(_searches, [](const auto& a, const auto& b) {
        return a.Wanted() < b.Wanted();
      });
    }
    return _searches;
  }

  PageMask Holding(size_t page) {
    auto& texts = _part.Texts();
    auto holding = FirstTexts(texts.TextsIn(page));
    const auto keep = [&](const PageMask& found) {
      holding[0] &= found[0];
      holding[1] &= found[1];
      return (holding[0] | holding[1]) != 0;
    };
    std::array<uint32_t, kPageTexts + 1> ends;
    bool opened = false;
    const char* from = texts.PlainAt(page);
    if (!from) {
      bool known = false;
      for (const auto& search : Searches()) {
        PageMask found;
        if (texts.Find(page, search, found)) {
          known = true;
          if (!keep(found)) {
            break;
          }
        }
      }
      if (known) {
        return holding;
      }
      auto* const to = RoomFor(_read, texts.BytesIn(page) + kTextRoom);
      texts.Read(page, to, ends.data());
      from = to;
      opened = true;
      ++_searched_pages;
    }
    const auto ends_of = [&] {
      if (!opened) {
        texts.EndsIn(page, ends.data());
        opened = true;
      }
      return std::span<const uint32_t>{ends}.first(texts.TextsIn(page) + 1);
    };
    for (auto& plain : _plain) {
      if (!_needles.decides && plain.Useless()) {
        continue;
      }
      plain.asked += CountBits(holding.data(), holding.size());
      if (!keep(plain.search.Find(from, texts.BytesIn(page), ends_of))) {
        break;
      }
      plain.kept += CountBits(holding.data(), holding.size());
    }
    return holding;
  }

  void JudgeByNeedle(duckdb::FilterExecutor& executor, size_t page, size_t end,
                     uint64_t* kept) {
    if constexpr (O == ColumnOutput::Values) {
      auto& texts = _part.Texts();
      std::optional<duckdb::Vector> batch;
      std::array<uint32_t, STANDARD_VECTOR_SIZE> places;
      idx_t some = 0;
      const auto check = [&](size_t at, const PageMask& holding) {
        if (!batch) {
          batch.emplace(_type, STANDARD_VECTOR_SIZE);
        }
        auto* const values = duckdb::FlatVector::GetDataMutable<Value>(*batch);
        const bool few = CountBits(holding.data(), holding.size()) < kFewOfPage;
        if (!few && !_decoder.Look(texts, at, Page().data())) {
          _decoder.Decode(_part, at, *batch, Page().data());
        }
        for (size_t word = 0; word != holding.size(); ++word) {
          ForEachSetBit(holding[word], [&](uint32_t bit) {
            const size_t text = 64 * word + bit;
            values[some] =
              few ? One(at * kPageTexts + text, *batch) : Page()[text];
            places[some++] =
              static_cast<uint32_t>((at - page) * kPageTexts + text);
          });
        }
      };
      for (size_t at = page; at != end; ++at) {
        const auto all = FirstTexts(texts.TextsIn(at));
        const auto holding = Holding(at);
        if (!_needles.decides && (holding[0] | holding[1]) != 0) {
          check(at, holding);
        }
        for (size_t word = 0; word != holding.size(); ++word) {
          const uint64_t with = _needles.decides ? holding[word] : 0;
          *kept++ = _needles.negated ? all[word] & ~holding[word] : with;
        }
      }
      if (some == 0) {
        return;
      }
      kept -= (end - page) * PageMask{}.size();
      duckdb::FlatVector::SetSize(*batch, some);
      std::array<uint64_t, duckdb::MASK_WORDS> passed;
      KeepValues(executor, *batch, some, passed.data());
      for (idx_t i = 0; i < some; ++i) {
        kept[places[i] / 64] |= (passed[i / 64] >> i % 64 & 1)
                                << places[i] % 64;
      }
    }
  }

  uint64_t* NeedleVerdicts(duckdb::FilterExecutor& executor, uint64_t block) {
    auto& mask = _verdicts.mask;
    if (_verdicts.block == block) {
      return mask.data();
    }
    _verdicts.block = block;
    mask.fill(0);
    auto& nulls = _part.Nulls();
    const size_t rows = encoding::RowsOf(block, _part.Rows());
    const auto* const valid = nulls.Valid(block);
    const auto places_of = [&](size_t word) {
      return (valid ? valid[word] : ~uint64_t{0}) &
             LowBits(std::min<size_t>(64, rows - 64 * word));
    };
    const size_t words = (rows + 63) / 64;
    size_t texts = 0;
    for (size_t word = 0; word != words; ++word) {
      texts += static_cast<size_t>(std::popcount(places_of(word)));
    }
    if (texts == 0) {
      return mask.data();
    }
    const uint64_t first = _part.TextOf(block * kBlockRows);
    const size_t page = first / kPageTexts;
    constexpr size_t kMostPages = kBlockRows / kPageTexts + 1;
    std::array<uint64_t, kMostPages * PageMask{}.size() + 1> passed{};
    HoldIfRead(page);
    JudgeByNeedle(executor, page, (first + texts - 1) / kPageTexts + 1,
                  passed.data());
    for (size_t word = 0, at = first % kPageTexts; word != words; ++word) {
      const uint64_t places = places_of(word);
      const uint64_t bits =
        passed[at / 64] >> at % 64 | passed[at / 64 + 1] << 1 << (63 - at % 64);
      mask[word] = DepositBits(bits, places);
      at += static_cast<size_t>(std::popcount(places));
    }
    return mask.data();
  }

  std::vector<uint64_t> JudgePages(duckdb::FilterExecutor& executor,
                                   bool by_needle) {
    constexpr size_t kPages = STANDARD_VECTOR_SIZE / kPageTexts;
    auto& texts = _part.Texts();
    std::vector<uint64_t> kept(texts.Size() / 64 + 2);
    const size_t read_before = _decoder.PagesRead() + _searched_pages;
    for (size_t page = 0; page < texts.Pages(); page += kPages) {
      const size_t end = std::min(page + kPages, texts.Pages());
      auto* const words = kept.data() + page * kPageTexts / 64;
      const size_t read = _decoder.PagesRead() + _searched_pages - read_before;
      if (read * kPerHeld > page) {
        _part.Hold();
      }
      if (by_needle) {
        JudgeByNeedle(executor, page, end, words);
      } else {
        JudgeBatch(executor, page, end, words);
      }
    }
    const uint64_t of_null =
      _part.HasNulls() ? uint64_t{KeepsNull(executor, _type)} : kept[0] & 1;
    for (size_t word = kept.size(); word-- != 1;) {
      kept[word] = kept[word] << kFirstEntry | kept[word - 1] >> 63;
    }
    kept[0] = kept[0] << kFirstEntry | of_null;
    kept.resize((texts.Size() + kFirstEntry) / 64 + 1);
    return kept;
  }

  void JudgeBatch(duckdb::FilterExecutor& executor, size_t page, size_t end,
                  uint64_t* kept) {
    auto& texts = _part.Texts();
    duckdb::Vector batch{_type, STANDARD_VECTOR_SIZE};
    auto* out = duckdb::FlatVector::GetDataMutable<Value>(batch);
    idx_t rows = 0;
    if constexpr (O == ColumnOutput::Values) {
      size_t room = kTextRoom;
      for (size_t at = page; at != end; ++at) {
        room += texts.BytesIn(at);
      }
      auto* to = RoomFor(_read, room);
      for (size_t at = page; at != end; ++at) {
        if (!_decoder.Look(texts, at, out + rows)) {
          to += _decoder.DecodeTo(texts, at, to, /*stream=*/false, out + rows);
        }
        rows += texts.TextsIn(at);
      }
    } else {
      for (size_t at = page; at != end; ++at) {
        _decoder.Decode(_part, at, batch, out + rows);
        rows += texts.TextsIn(at);
      }
    }
    duckdb::FlatVector::SetSize(batch, rows);
    KeepValues(executor, batch, rows, kept);
  }

  void KeepSomeRows(duckdb::FilterExecutor& executor, uint64_t first,
                    idx_t count, duckdb::SelectionVector& sel, idx_t& sel_count,
                    uint64_t candidates) {
    const auto judged = [&](std::vector<uint64_t>& mask, uint32_t entry) {
      return (mask[entry / 64] >> entry % 64 & 1) != 0;
    };
    const auto mark = [&](std::vector<uint64_t>& mask, uint32_t entry) {
      mask[entry / 64] |= uint64_t{1} << entry % 64;
    };
    if (_judged.empty()) {
      _judged.resize(_entries.Size() / 64 + 1);
      _passed.resize(_judged.size());
      if (_part.Nulls().Any()) {
        mark(_judged, kNullEntry);
        if (KeepsNull(executor, _type)) {
          mark(_passed, kNullEntry);
        }
      }
    }
    if (sel_count == count) {
      std::iota(sel.data(), sel.data() + count, duckdb::sel_t{0});
    }
    std::array<uint32_t, STANDARD_VECTOR_SIZE> entries;
    EntriesOf(first, count, sel, sel_count, entries.data());
    std::array<uint32_t, STANDARD_VECTOR_SIZE> fresh;
    idx_t some = 0;
    for (idx_t i = 0; i < sel_count; ++i) {
      fresh[some] = entries[i];
      some += judged(_judged, entries[i]) ? 0 : 1;
      mark(_judged, entries[i]);
    }
    if (some != 0) {
      absl::Cleanup forget = [&] {
        for (idx_t i = 0; i < some; ++i) {
          _judged[fresh[i] / 64] &= ~(uint64_t{1} << fresh[i] % 64);
        }
      };
      duckdb::Vector batch{_type, STANDARD_VECTOR_SIZE};
      WriteEntries({fresh.data(), some}, AreScattered(candidates), batch,
                   [](idx_t i, bool) IRS_FORCE_INLINE { return i; });
      std::array<uint64_t, duckdb::MASK_WORDS> mask;
      duckdb::FlatVector::SetSize(batch, some);
      KeepValues(executor, batch, some, mask.data());
      std::move(forget).Cancel();
      for (idx_t i = 0; i < some; ++i) {
        if ((mask[i / 64] >> i % 64 & 1) != 0) {
          mark(_passed, fresh[i]);
        }
      }
    }
    idx_t kept = 0;
    for (idx_t i = 0; i < sel_count; ++i) {
      const auto row = sel.get_index(i);
      sel.set_index(kept, row);
      kept += judged(_passed, entries[i]) ? 1 : 0;
    }
    sel_count = kept;
  }

  void EntriesOf(uint64_t first, idx_t count,
                 const duckdb::SelectionVector& sel, idx_t sel_count,
                 uint32_t* entries) {
    if (_by_entry.Moved() || HasKept(first, count)) {
      const auto& codes = _by_entry.Moved() ? Codes(first, count) : *_codes;
      for (idx_t i = 0; i < sel_count; ++i) {
        entries[i] = codes.get_index(sel.get_index(i));
      }
      return;
    }
    EntriesAt<RowOrder::Ascending>(
      sel_count,
      [&](idx_t i) IRS_FORCE_INLINE { return first + sel.get_index(i); },
      entries);
  }

  template<RowOrder Order, typename RowOf>
  void EntriesAt(idx_t count, RowOf row_of, uint32_t* entries) {
    const auto ahead = [&](uint64_t block, uint64_t row) {
      _part.Codes()->Prefetch(block, row);
    };
    const auto pick = [&](uint64_t block, idx_t from, idx_t end) {
      const auto at = [&](idx_t i) IRS_FORCE_INLINE {
        return row_of(from + i) % kBlockRows;
      };
      _part.Codes().Pick(block, end - from, at,
                         [&](idx_t i, uint32_t code)
                           IRS_FORCE_INLINE { entries[from + i] = code; });
      const auto* const valid = _part.Nulls().Valid(block);
      for (idx_t i = 0; valid && i != end - from; ++i) {
        if ((valid[at(i) / 64] >> at(i) % 64 & 1) == 0) {
          entries[from + i] = kNullEntry;
        }
      }
    };
    if constexpr (Order == RowOrder::Ascending) {
      ForEachBlockInOrder(count, row_of, pick);
    } else {
      ForEachBlockAhead(count, row_of, ahead, pick);
    }
  }

  void KeepRanges(const EntryRanges& ranges) {
    const size_t size = _entries.Size();
    if (ranges.size() <= 1) {
      const auto range = ranges.empty() ? EntryRange{} : ranges.front();
      _kept.SetRange(range.lo, range.hi - range.lo, size);
      return;
    }
    std::vector<uint64_t> mask(size / 64 + 1);
    for (const auto& [lo, hi] : ranges) {
      for (size_t entry = lo; entry != hi; ++entry) {
        mask[entry / 64] |= uint64_t{1} << entry % 64;
      }
    }
    _kept.Set(std::move(mask), size);
  }

  bool KeepRuns(uint64_t first, idx_t count, duckdb::SelectionVector& sel,
                idx_t& sel_count) {
    if (sel_count != count || _by_entry.Moved() || _part.Nulls().Any()) {
      return false;
    }
    OpenWindow(first, count);
    _window = {};
    const auto by_code = [&](const uint32_t* codes, size_t size,
                             uint64_t* mask) { _kept.Mask(codes, size, mask); };
    idx_t kept = 0;
    bool in_runs = true;
    ForEachPiece(first, count, [&](const Piece& piece) {
      encoding::ValueRange<uint32_t> range;
      if (!in_runs || (_part.CodeBounds(piece.block, range) &&
                       _kept.KeepsNoneOf(range.least, range.most))) {
        return;
      }
      in_runs = _part.Codes()->FilterRuns(piece.block, by_code, _runs_kept);
      if (in_runs) {
        kept =
          GiveRuns(_runs_kept, piece, count, sel.data(), kept, _codes->data());
      }
    });
    if (!in_runs) {
      return false;
    }
    _window = {.first = first, .count = count, .kept = true};
    sel_count = kept;
    return true;
  }

  void KeepRows(uint64_t first, idx_t count, duckdb::SelectionVector& sel,
                idx_t& sel_count, uint64_t candidates, bool filter_only) {
    if (_kept.None()) {
      sel_count = 0;
      return;
    }
    if (_kept.Every()) {
      return;
    }
    if (AreFew(sel_count, count)) {
      std::array<uint32_t, STANDARD_VECTOR_SIZE / kFewShare> entries;
      EntriesOf(first, count, sel, sel_count, entries.data());
      idx_t kept = 0;
      for (idx_t i = 0; i < sel_count; ++i) {
        sel.set_index(kept, sel.get_index(i));
        kept += _kept.Keeps(entries[i]) ? 1 : 0;
      }
      sel_count = kept;
      return;
    }
    if (!filter_only && KeepRuns(first, count, sel, sel_count)) {
      return;
    }
    RowKeeper keeper{count, sel, sel_count};
    if (_by_entry.Moved()) {
      std::array<uint64_t, duckdb::MASK_WORDS> mask;
      _kept.Mask(Codes(first, count).data(), count, mask.data());
      keeper.Keep<duckdb::MASK_WORDS>({.rows = count}, mask.data());
    } else {
      ForEachPiece(first, count, [&](const Piece& piece) {
        if (keeper.Wants(piece)) {
          keeper.Keep(piece, Verdicts(first, count, piece, candidates));
        }
      });
    }
    keeper.Finish();
  }

  bool KeepsRange(uint64_t block, uint64_t* mask) {
    return _kept.IsRange() && _kept.Last() >= kFirstEntry &&
           _part.Codes()->Within(block,
                                 {static_cast<uint32_t>(std::max<size_t>(
                                    _kept.First(), kFirstEntry)),
                                  static_cast<uint32_t>(_kept.Last())},
                                 mask);
  }

  uint64_t* Verdicts(uint64_t first, idx_t count, const Piece& piece,
                     uint64_t candidates) {
    auto& mask = _verdicts.mask;
    if (_verdicts.block == piece.block) {
      return mask.data();
    }
    _verdicts.block = piece.block;
    auto& codes = _part.Codes();
    const auto by_code = [&](const uint32_t* values, size_t size,
                             uint64_t* kept) {
      _kept.Mask(values, size, kept);
    };
    const bool bound_moves = _lookup && _lookup->bound;
    encoding::ValueRange<uint32_t> range;
    const bool bounded = _part.CodeBounds(piece.block, range);
    if (bounded && _kept.KeepsNoneOf(range.least, range.most)) {
      mask.fill(0);
    } else if (bounded && _kept.KeepsEveryOf(range.least, range.most)) {
      mask.fill(~uint64_t{0});
    } else if (!KeepsRange(piece.block, mask.data()) &&
               (bound_moves || !codes->Filter(piece.block, candidates, by_code,
                                              mask.data()))) {
      const bool whole = piece.rows == kBlockRows;
      _kept.Mask(whole ? Decode(first, count, piece) : codes.Block(piece.block),
                 encoding::RowsOf(piece.block, _part.Rows()), mask.data());
    }
    if (const auto* const valid = _part.Nulls().Valid(piece.block)) {
      KeepNulls(valid, _kept.Keeps(kNullEntry),
                std::span{mask}.first<encoding::kMaskWords>());
    }
    return mask.data();
  }

  duckdb::LogicalType _type;
  TextPart _part;
  Entries<O> _entries;
  PageDecoder<O> _decoder;
  std::optional<duckdb::SelectionVector> _codes;
  Window _window;
  RowsByEntry _by_entry;
  MarkedRuns<uint32_t> _runs;
  std::optional<size_t> _listed;
  std::unique_ptr<typename PageDecoder<O>::Page> _page;
  std::vector<std::pair<uint64_t, idx_t>> _texts;
  std::vector<LoneText> _lone;
  encoding::KeptEntries _kept;
  encoding::KeptRuns<uint32_t> _runs_kept;
  BlockVerdicts _verdicts;
  std::vector<uint64_t> _judged;
  std::vector<uint64_t> _passed;
  std::optional<EntryLookup> _lookup;
  bool _needles_known = false;
  bool _searches_known = false;
  duckdb::TextNeedles _needles;
  std::vector<PlainNeedle> _plain;
  std::vector<encoding::PieceSearch> _searches;
  ScratchVector<char> _read;
  size_t _searched_pages = 0;
};

uint64_t ExpectedRows(const ColumnSegment& segment,
                      const ColumnScanState& state, idx_t rows, idx_t count) {
  return std::min<uint64_t>(
    RowsAtThisRate(segment, state, rows, count),
    std::max(state.rows_expected, state.rows_read + rows));
}

template<ColumnOutput O>
std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  return std::make_unique<TextScan<O>>(segment);
}

template<ColumnOutput O>
TextScan<O>& ScanOf(ColumnScanState& state) {
  auto& scan = utils::downCast<TextScan<O>>(*state.scan_state);
  if (state.any_order) {
    scan.OrderByEntry();
  }
  return scan;
}

template<ColumnOutput O>
void Scan(const ColumnSegment&, ColumnScanState& state, idx_t count,
          duckdb::Vector& result, idx_t offset, ScanVectorType scan_type) {
  ScanOf<O>(state).Scan(state.GetPositionInSegment(), count, result, offset,
                        scan_type);
}

template<ColumnOutput O>
void Select(const ColumnSegment& segment, ColumnScanState& state, idx_t count,
            duckdb::Vector& result, idx_t offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            ScanVectorType scan_type) {
  ScanOf<O>(state).Select(state.GetPositionInSegment(), count, result, offset,
                          sel, sel_count, scan_type,
                          ExpectedRows(segment, state, sel_count, count));
}

template<ColumnOutput O>
void Filter(const ColumnSegment& segment, ColumnScanState& state, idx_t count,
            duckdb::Vector& result, duckdb::SelectionVector& sel,
            idx_t& sel_count, duckdb::TableFilterState& filter_state) {
  ScanOf<O>(state).Filter(state.GetPositionInSegment(), count, result, sel,
                          sel_count, filter_state, state.filter_only,
                          RowsAtThisRate(segment, state, sel_count, count),
                          ExpectedRows(segment, state, sel_count, count));
}

template<ColumnOutput O>
void ScanNulls(const ColumnSegment&, ColumnScanState& state, idx_t count,
               duckdb::Vector& result) {
  ScanOf<O>(state).ScanNulls(state.GetPositionInSegment(), count, result);
}

template<ColumnOutput O>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t offset) {
  state
    .GetOrCreateSegmentState<TextScan<O>>(
      [&] { return std::make_unique<TextScan<O>>(segment); })
    .Fetch(rows, count, result, result_sel, offset);
}

template<ColumnOutput O>
std::unique_ptr<SegmentScanState> OpenList(const ColumnSegment& segment) {
  return std::make_unique<TextScan<O>>(segment, /*lists=*/true);
}

template<ColumnOutput O>
DistinctScan ListValues(const ColumnSegment& segment, SegmentScanState& list,
                        idx_t most, duckdb::TableFilterState* filter_state,
                        duckdb::Vector& result) {
  return utils::downCast<TextScan<O>>(list).List(segment, most, filter_state,
                                                 result);
}

template<ColumnOutput O>
uint64_t MarkChanges(const ColumnSegment&, ColumnScanState& state,
                     uint32_t rows, uint64_t* changes) {
  return ScanOf<O>(state).MarkChanges(state.GetPositionInSegment(), rows,
                                      changes);
}

template<ColumnOutput O>
uint64_t RepeatRuns(const ColumnSegment&, ColumnScanState& state,
                    const uint64_t* changes, idx_t count,
                    duckdb::Vector& result, idx_t offset) {
  return ScanOf<O>(state).RepeatRuns(changes, count, result, offset);
}

template<ColumnOutput O>
bool Count(const ColumnSegment& segment, ColumnScanState& state, uint64_t rows,
           duckdb::TableFilterState& filter_state, uint64_t& passing) {
  const uint64_t first = state.GetPositionInSegment();
  return ScanOf<O>(state).Count(first, rows, *filter_state.executor,
                                segment.count - first, passing);
}

template<ColumnOutput O>
uint64_t NextLive(const ColumnSegment&, ColumnScanState& state,
                  duckdb::TableFilterState& filter_state) {
  return ScanOf<O>(state).NextLive(state.GetPositionInSegment(),
                                   *filter_state.executor);
}

void Describe(const ColumnSegment& segment, std::string& out) {
  TextPart part{segment};
  part.OpenTexts(PoolOf(segment));
  part.Describe(out);
}

template<ColumnOutput O>
constexpr ReadFunctions kRead{
  .init_scan = InitScan<O>,
  .scan = Scan<O>,
  .select = Select<O>,
  .filter = Filter<O>,
  .scan_nulls = ScanNulls<O>,
  .fetch_rows = FetchRows<O>,
  .describe = Describe,
  .open_list = OpenList<O>,
  .list_values = ListValues<O>,
  .mark_changes = MarkChanges<O>,
  .repeat_runs = RepeatRuns<O>,
  .count = Count<O>,
  .next_live = NextLive<O>,
  .repeats_entries = true,
  .reads_front = kMeasured<O>,
  .filters_only_selected = true,
};

constexpr Codec kCodec{
  .kind = Kind::Texts,
  .tables = TablesOf([]<ColumnOutput O> { return &kRead<O>; }),
};

}  // namespace

const Codec* TextsCodec(duckdb::PhysicalType physical) noexcept {
  return physical == duckdb::PhysicalType::VARCHAR ? &kCodec : nullptr;
}

}  // namespace irs::codecs
