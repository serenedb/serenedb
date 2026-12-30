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

#include <absl/strings/match.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/bytes/codec.hpp"
#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/frame_meta.hpp"
#include "iresearch/formats/column/codecs/text/dictionary_scan.hpp"
#include "iresearch/formats/column/codecs/text/fsst.hpp"
#include "iresearch/formats/column/codecs/text/plain_scan.hpp"
#include "iresearch/formats/column/codecs/text/segment_rows.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/string_tuning.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"

namespace irs::codecs::text::fsst_plus {
namespace {

template<typename Rows>
class CompressionState final : public SortedCompressionState<Rows> {
  using Base = SortedCompressionState<Rows>;

 public:
  static constexpr ByteCodec kCodec = ByteCodec::FsstPlus;

  CompressionState(ColumnDataCheckpointData& data, DedupScratch& dedup)
    : Base{kCodec, data.type, dedup, data.tuning.strings,
           data.params.segment_target},
      _codec{data.Get<fsst::SharedEncoder<fsst::Fsst8, kCodec>>().encoder} {}

  void FinalizeCompress();

 private:
  using Base::_frames;
  using Base::_out;
  using Base::_rows;
  using Base::_target;
  using Base::Written;

  struct Node {
    uint32_t left;
    uint32_t right;
  };

  struct Range {
    uint32_t first;
    uint32_t last;
    uint32_t node;
  };

  void Cleave(uint32_t first_entry);

  fsst::Encoder<fsst::Fsst8>& _codec;
  TrackedString _encoded;
  TrackedString _prefixes;
  TrackedString _side;
  TrackedVector<uint32_t> _encoded_lengths;
  TrackedVector<std::string_view> _codes;
  TrackedVector<uint32_t> _shared;
  TrackedVector<uint32_t> _ids;
  TrackedVector<uint32_t> _ends;
  TrackedVector<uint32_t> _lcp;
  TrackedVector<Node> _tree;
  TrackedVector<uint32_t> _order;
  TrackedVector<uint32_t> _size;
  TrackedVector<uint64_t> _saved;
  TrackedVector<uint8_t> _whole;
  TrackedVector<Range> _ranges;
};

class Prefixes {
 public:
  bool Open(std::string_view section, uint32_t table_size,
            fsst::Decoder<fsst::Fsst8>& decoder) {
    SDB_ASSERT(section.size() >=
               static_cast<uint64_t>(table_size) + sizeof(uint32_t));
    if (table_size != 0 && !decoder.Import(section.substr(0, table_size))) {
      return false;
    }
    const auto rest = section.substr(table_size);
    _count = duckdb::Load<uint32_t>(
      reinterpret_cast<duckdb::const_data_ptr_t>(rest.data()));
    const auto head = sizeof(uint32_t) * (uint64_t{_count} + 1);
    if (head > rest.size() || (table_size == 0 && _count != 0)) {
      return false;
    }
    _ends = rest.data() + sizeof(uint32_t);
    _bytes = rest.substr(head);
    uint32_t prev = 0;
    for (uint32_t g = 0; g < _count; ++g) {
      const auto end = End(g);
      if (end <= prev || end > _bytes.size()) {
        return false;
      }
      prev = end;
    }
    return prev == _bytes.size();
  }

  uint32_t Count() const noexcept { return _count; }

  size_t Bytes() const noexcept { return _bytes.size(); }

  std::string_view Encoded(uint32_t id) const noexcept {
    SDB_ASSERT(id != 0 && id <= _count);
    const auto from = id == 1 ? 0 : End(id - 2);
    return _bytes.substr(from, End(id - 1) - from);
  }

 private:
  uint32_t End(uint32_t g) const noexcept {
    return duckdb::Load<uint32_t>(
      reinterpret_cast<duckdb::const_data_ptr_t>(_ends + g * sizeof(uint32_t)));
  }

  const char* _ends = nullptr;
  std::string_view _bytes;
  uint32_t _count = 0;
};

std::string_view SymbolTable(const Header& h,
                             duckdb::const_data_ptr_t base) noexcept {
  return {reinterpret_cast<const char*>(base + h.off_symtab), h.symtab_size};
}

IRS_FORCE_INLINE void CheckEntry(const Prefixes& prefixes, uint32_t id,
                                 uint64_t end, uint64_t limit) {
  if (!(id <= prefixes.Count() && end <= limit)) [[unlikely]] {
    ThrowCorrupted("text", "entry is inconsistent");
  }
}

struct Fetch;

struct Scan : EntryScan {
  static constexpr ByteCodec kCodec = ByteCodec::FsstPlus;
  static constexpr bool kStoredSizes = false;
  static constexpr bool kPrefixedEntries = true;
  using Fetch = fsst_plus::Fetch;

  template<typename Frames>
  Scan(const ColumnSegment&, const Frames& s) : EntryScan{s} {
    if (!prefixes.Open(SymbolTable(s.header, s.base), s.header.dictionary_size,
                       decoder)) [[unlikely]] {
      ThrowCorrupted("text", "symbol table is inconsistent");
    }
    decoded_prefixes.resize(prefixes.Count() + 1);
    heap.resize(prefixes.Bytes() * fsst::kMaxExpansion + kFrameSlack);
    decoded_prefixes[0] = {heap.data(), 0};
  }

  void DecodePrefixesThrough(uint32_t last) {
    if (last > prefixes.Count()) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    for (; next_prefix <= last; ++next_prefix) {
      Prefix(next_prefix);
    }
  }

  IRS_FORCE_INLINE std::string_view Prefix(uint32_t id) {
    const auto prefix = decoded_prefixes[id];
    return prefix.data() ? prefix : DecodePrefix(id);
  }

  IRS_NO_INLINE std::string_view DecodePrefix(uint32_t id) {
    const auto encoded = prefixes.Encoded(id);
    auto* out = heap.data() + heap_bytes;
    const auto room = heap.size() - kFrameSlack - heap_bytes;
    const auto n = decoder.Decode(encoded.data(), encoded.size(), out, room);
    if (n > room) [[unlikely]] {
      ThrowCorrupted("text", "prefix is inconsistent");
    }
    heap_bytes += n;
    return decoded_prefixes[id] = {out, n};
  }

  template<typename Frames, typename Entry, typename Visit>
  IRS_FORCE_INLINE void WalkEntries(Frames& s, uint32_t f, duckdb::idx_t i,
                                    duckdb::idx_t end, Entry entry_at,
                                    Visit&& visit) {
    const auto& m = s.frames[f];
    const uint64_t enc_end = CompEnd(m);
    groups.ForEach(
      s.length_reader, m, f, i, end, entry_at,
      [&](duckdb::idx_t i, uint64_t enc_off, uint64_t enc, uint32_t id)
        IRS_FORCE_INLINE {
          CheckEntry(prefixes, id, enc_off + enc, enc_end);
          visit(i, id, enc_off, enc);
        },
      s.prefix_reader);
  }

  template<typename Frames, typename Visit>
  void WalkFrame(Frames& s, uint32_t f, char* out, Visit&& visit) {
    const auto& m = s.frames[f];
    const auto end = s.FrameEnd(f);
    const uint64_t enc_end = CompEnd(m);
    const std::string_view data{s.Data(), s.header.data_size};
    uint64_t enc_off = m.comp_off;
    uint64_t off = 0;
    fsst::Batch batch;
    std::array<uint32_t, fsst::kBatchStrings> id;
    std::array<const char*, fsst::kBatchStrings> prefix;
    const auto each = [&](uint32_t e, uint32_t i) {
      const uint64_t enc = batch.sizes[i];
      const uint64_t shared = batch.gaps[i];
      if (off + shared > m.raw_len || enc_off + enc > enc_end) [[unlikely]] {
        ThrowCorrupted("text", "frame is inconsistent");
      }
      fsst::CopyChunks(out + off, prefix[i], shared);
      const auto room = m.raw_len - off - shared;
      const auto dec = enc == 0 ? 0
                                : decoder.Decode(data.data() + enc_off, enc,
                                                 out + off + shared, room);
      if (dec > room) [[unlikely]] {
        ThrowCorrupted("text", "entry is inconsistent");
      }
      const std::string_view value{out + off, shared + dec};
      visit(e, value);
      off += value.size();
      enc_off += enc;
    };
    for (auto e = m.first_entry; e < end;) {
      const auto strings = std::min(end - e, fsst::kBatchStrings);
      s.length_reader.Read(e, strings, batch.sizes.data());
      s.prefix_reader.Read(e, strings, id.data());
      uint32_t last = 0;
      for (uint32_t i = 0; i < strings; ++i) {
        last = std::max(last, id[i]);
      }
      DecodePrefixesThrough(last);
      for (uint32_t i = 0; i < strings; ++i) {
        const auto shared = decoded_prefixes[id[i]];
        prefix[i] = shared.data();
        batch.gaps[i] = static_cast<uint32_t>(shared.size());
      }
      const auto done = decoder.DecodeBatch<false>(
        data.substr(enc_off), enc_end - enc_off, batch, strings, out + off,
        m.raw_len - off, [&](uint32_t i) IRS_FORCE_INLINE { return prefix[i]; },
        [&](uint32_t i, std::string_view value)
          IRS_FORCE_INLINE { visit(e + i, value); });
      if (done.strings == 0) {
        for (uint32_t i = 0; i < strings; ++i, ++e) {
          each(e, i);
        }
        continue;
      }
      e += static_cast<uint32_t>(done.strings);
      off += done.written;
      enc_off += done.read;
    }
    if (off != m.raw_len || enc_off != enc_end) [[unlikely]] {
      ThrowCorrupted("text", "frame is inconsistent");
    }
  }

  template<typename Frames>
  void DecodeFrame(Frames& s, uint32_t f, char* out) {
    WalkFrame(s, f, out, [&](uint32_t e, std::string_view v) { s.Keep(e, v); });
  }

  template<typename Frames>
  void Stream(Frames& s, uint32_t f, char* out, uint32_t* ends) {
    WalkFrame(s, f, out, [&](uint32_t, std::string_view v) {
      *ends++ = static_cast<uint32_t>(v.data() + v.size() - out);
    });
  }

  template<typename Frames, typename Out>
  std::string_view Decode(Frames& s, uint32_t e, uint32_t f, Out& out) {
    const auto& m = s.frames[f];
    const auto enc_off = groups.EntryOffset(s.length_reader, m, f, e);
    const uint64_t enc = s.length_reader.At(e);
    const auto id = s.prefix_reader.At(e);
    CheckEntry(prefixes, id, enc_off + enc, CompEnd(m));
    return DecodeAfter<fsst::kMaxExpansion>(decoder, Prefix(id),
                                            s.Data() + enc_off, enc, out);
  }

  template<ColumnOutput O, typename Frames, typename Entry, typename Visit>
  void FrameLengths(Frames& s, uint32_t f, duckdb::idx_t i, duckdb::idx_t end,
                    Entry entry_at, Visit&& visit) {
    WalkEntries(s, f, i, end, entry_at,
                [&](duckdb::idx_t i, uint32_t id, uint64_t enc_off,
                    uint64_t enc) IRS_FORCE_INLINE {
                  const auto* in = s.Data() + enc_off;
                  if constexpr (O == ColumnOutput::ByteLength) {
                    visit(i, Prefix(id).size() + decoder.DecodedSize(in, enc));
                  } else {
                    visit(i, OutputOf<O>(DecodeAfter<fsst::kMaxExpansion>(
                               decoder, Prefix(id), in, enc, heads)));
                  }
                });
  }

  IRS_FORCE_INLINE std::string_view Head(std::string_view prefix,
                                         const char* in, uint64_t enc,
                                         uint64_t bytes) {
    if (prefix.size() >= bytes || enc == 0) {
      return prefix;
    }
    auto* out = Reserve(heads, bytes + fsst::kPrefixSlack);
    if (!prefix.empty()) {
      std::memcpy(out, prefix.data(), prefix.size());
    }
    return {out,
            prefix.size() + decoder.DecodeHead(in, enc, out + prefix.size(),
                                               bytes - prefix.size())};
  }

  template<typename Frames, typename Entry>
  void FrameHeads(Frames& s, uint32_t f, duckdb::idx_t i, duckdb::idx_t end,
                  Entry entry_at, SliceWriter& slices) {
    auto prev = std::numeric_limits<uint32_t>::max();
    WalkEntries(
      s, f, i, end, entry_at,
      [&](duckdb::idx_t i, uint32_t id, uint64_t enc_off, uint64_t enc)
        IRS_FORCE_INLINE {
          const auto prefix = Prefix(id);
          if (id == std::exchange(prev, id) && prefix.size() >= slices.Want()) {
            slices.Same(i);
            return;
          }
          slices.Cut(i, s.frames[f].raw_len,
                     [&](uint64_t bytes) IRS_FORCE_INLINE {
                       return Head(prefix, s.Data() + enc_off, enc, bytes);
                     });
        });
  }

  uint64_t HeapBytes() const noexcept { return entry_heap_bytes + heap_bytes; }

  fsst::Decoder<fsst::Fsst8> decoder;
  Prefixes prefixes;
  TrackedVector<std::string_view> decoded_prefixes;
  ScratchVector<char> heap;
  uint64_t heap_bytes = 0;
  uint32_t next_prefix = 1;
};

static_assert(kFrameSlack >= irs::fsst::kOutputSlack);

struct Fetch {
  void Reset(const Header& h, duckdb::data_ptr_t base) {
    decoder.reset();
    groups.Clear();
    ids = PackedReader{base + h.off_lcps, h.lcp_width};
    walked = 0;
  }

  uint64_t Walked() const noexcept { return walked; }

  uint64_t DecodedBytes() const noexcept { return 0; }

  struct Codes {
    std::string_view prefix;
    std::string_view suffix;
  };

  IRS_FORCE_INLINE Codes EntryCodes(const Header& h, duckdb::data_ptr_t base,
                                    PackedReader& lengths, uint32_t lo,
                                    const FrameMeta& f, uint32_t entry) {
    if (groups.Empty()) {
      Open(h, base);
    }
    const auto enc_off = groups.EntryOffset(lengths, f, lo, entry);
    const uint64_t enc = lengths.At(entry);
    const auto id = ids.At(entry);
    CheckEntry(prefixes, id, enc_off + enc, CompEnd(f));
    return {.prefix = id == 0 ? std::string_view{} : prefixes.Encoded(id),
            .suffix = {
              reinterpret_cast<const char*>(base + h.off_data) + enc_off, enc}};
  }

  uint64_t ByteLength(const ColumnSegment&, const Header& h,
                      duckdb::data_ptr_t base, PackedReader& lengths,
                      uint32_t lo, const FrameMeta& f, uint32_t entry) {
    ++walked;
    const auto [prefix, suffix] = EntryCodes(h, base, lengths, lo, f, entry);
    return decoder->DecodedSize(prefix.data(), prefix.size()) +
           decoder->DecodedSize(suffix.data(), suffix.size());
  }

  void Emit(const ColumnSegment&, const Header& h, duckdb::data_ptr_t base,
            PackedReader& lengths, uint32_t lo, const FrameMeta& f,
            uint32_t entry, duckdb::Vector& result, duckdb::idx_t result_idx,
            bool) {
    const auto [prefix, suffix] = EntryCodes(h, base, lengths, lo, f, entry);
    const auto capacity = (prefix.size() + suffix.size()) * fsst::kMaxExpansion;
    auto* at = Reserve(buf, capacity);
    const auto head =
      prefix.empty()
        ? 0
        : decoder->Decode(prefix.data(), prefix.size(), at, capacity);
    if (head > capacity) [[unlikely]] {
      ThrowCorrupted("text", "prefix is inconsistent");
    }
    const auto room = capacity - head;
    const auto dec =
      suffix.empty()
        ? 0
        : decoder->Decode(suffix.data(), suffix.size(), at + head, room);
    if (dec > room) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    ++walked;
    auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
    out[result_idx] =
      duckdb::StringVector::AddStringOrBlob(result, at, head + dec);
  }

  void Open(const Header& h, duckdb::const_data_ptr_t base) {
    decoder.emplace();
    if (!prefixes.Open(SymbolTable(h, base), h.dictionary_size, *decoder))
      [[unlikely]] {
      ThrowCorrupted("text", "symbol table is inconsistent");
    }
    groups.Reset(h, base);
  }

  std::optional<fsst::Decoder<fsst::Fsst8>> decoder;
  Prefixes prefixes;
  PackedReader ids{nullptr, 0};
  ChainGroups groups;
  TrackedString buf;
  uint64_t walked = 0;
};

constexpr uint32_t kNoNode = std::numeric_limits<uint32_t>::max();
constexpr uint64_t kGroupCost = sizeof(uint32_t);

size_t SharedCodes(std::string_view a, std::string_view b) noexcept {
  auto n = absl::FindLongestCommonPrefix(a, b).size();
  while (n != 0 && static_cast<uint8_t>(a[n - 1]) == irs::fsst::kEscape) {
    --n;
  }
  return n;
}

void AppendU32(TrackedString& out, uint32_t value) {
  char bytes[sizeof(uint32_t)];
  duckdb::Store<uint32_t>(value, duckdb::data_ptr_cast(bytes));
  out.append(bytes, sizeof(bytes));
}

template<typename Rows>
void CompressionState<Rows>::FinalizeCompress() {
  this->Sort();
  const auto lengths = _rows.Lengths();
  const auto rows = _rows.View();
  const auto entries = rows.entries;
  const auto first_entry = rows.first_entry;
  const auto n = entries.size();
  _shared.assign(n, 0);
  _encoded_lengths.resize(n);
  uint64_t total = 0;
  for (const auto& entry : entries) {
    total += entry.GetSize();
  }
  fsst::Encoded encoded;
  _encoded.resize_and_overwrite(
    fsst::kEncodeExpansion * total + fsst::kEncodeSlack,
    [&](char* out, size_t capacity) {
      encoded =
        _codec.Encode(entries, _shared, out, capacity, _encoded_lengths);
      return encoded.bytes;
    });
  SDB_ENSURE(encoded.strings == n, "fsst: compression ran out of space");
  _codes.resize(n);
  uint64_t at = 0;
  for (size_t i = 0; i < n; ++i) {
    _codes[i] = std::string_view{_encoded}.substr(at, _encoded_lengths[i]);
    at += _encoded_lengths[i];
  }
  _ids.assign(first_entry + n, 0);
  _ends.clear();
  _prefixes.clear();
  Cleave(first_entry);
  _frames.clear();
  uint32_t max_length = 0;
  uint64_t frame_raw = 0;
  uint64_t frame_first = 0;
  uint64_t frame_off = 0;
  const auto close = [&](uint64_t end) {
    _frames.emplace_back(static_cast<uint32_t>(frame_first + first_entry),
                         static_cast<uint32_t>(frame_raw),
                         static_cast<uint32_t>(frame_off),
                         static_cast<uint32_t>(end - frame_off));
  };
  for (size_t i = 0; i < n; ++i) {
    const auto size = entries[i].GetSize();
    if (frame_raw != 0 && frame_raw + size > kFsstFrameRawBytes) {
      close(Written());
      frame_raw = 0;
      frame_first = i;
      frame_off = Written();
    }
    const auto suffix = _codes[i].substr(_shared[i]);
    if (!suffix.empty()) {
      std::memcpy(_out->bytes.Extend(suffix.size()), suffix.data(),
                  suffix.size());
    }
    lengths[i] = static_cast<uint32_t>(suffix.size());
    max_length = std::max(max_length, lengths[i]);
    frame_raw += size;
  }
  if (n != 0) {
    close(Written());
  }
  const auto table = _codec.SymbolTable();
  _side.assign(table);
  AppendU32(_side, static_cast<uint32_t>(_ends.size()));
  for (const auto end : _ends) {
    AppendU32(_side, end);
  }
  _side.append(_prefixes);
  _ids.resize(
    duckdb::BitpackingPrimitives::RoundUpToAlgorithmGroupSize(EntryCount(rows)),
    0);
  RecordRatio(this->History(), rows.raw, Written() + _side.size(), _target);
  _rows.Write(
    {
      .codec = kCodec,
      .max_length = max_length,
      .frames = _frames,
      .lcps = _ids,
      .max_lcp = static_cast<uint32_t>(_ends.size()),
      .dictionary_size = static_cast<uint32_t>(table.size()),
      .symtab = _side,
    },
    *_out);
}

template<typename Rows>
void CompressionState<Rows>::Cleave(uint32_t first_entry) {
  const auto n = static_cast<uint32_t>(_codes.size());
  if (n < 2) {
    return;
  }
  const uint32_t m = n - 1;
  _lcp.resize(m);
  for (uint32_t i = 0; i < m; ++i) {
    _lcp[i] = static_cast<uint32_t>(SharedCodes(_codes[i], _codes[i + 1]));
  }
  _tree.assign(m, {kNoNode, kNoNode});
  _order.clear();
  uint32_t root = 0;
  irs::containers::ReserveMore(_order, m);
  for (uint32_t i = 0; i < m; ++i) {
    uint32_t last = kNoNode;
    while (!_order.empty() && _lcp[_order.back()] > _lcp[i]) {
      last = _order.back();
      _order.pop_back();
    }
    _tree[i].left = last;
    if (_order.empty()) {
      root = i;
    } else {
      _tree[_order.back()].right = i;
    }
    _order.push_back(i);
  }
  _order.clear();
  _ranges.clear();
  _ranges.push_back({0, 0, root});
  while (!_ranges.empty()) {
    const auto i = _ranges.back().node;
    _ranges.pop_back();
    _order.push_back(i);
    for (const auto child : {_tree[i].left, _tree[i].right}) {
      if (child != kNoNode) {
        _ranges.push_back({0, 0, child});
      }
    }
  }
  _size.resize(m);
  _saved.resize(m);
  _whole.assign(m, 0);
  for (const auto i : std::views::reverse(_order)) {
    const auto [left, right] = _tree[i];
    const uint64_t below = (left == kNoNode ? 0 : _saved[left]) +
                           (right == kNoNode ? 0 : _saved[right]);
    _size[i] = 1 + (left == kNoNode ? 0 : _size[left]) +
               (right == kNoNode ? 0 : _size[right]);
    const uint64_t whole = uint64_t{_size[i]} * _lcp[i];
    if (whole >= below + kGroupCost) {
      _saved[i] = whole - kGroupCost;
      _whole[i] = 1;
    } else {
      _saved[i] = below;
    }
  }
  _ranges.clear();
  _ranges.push_back({0, m, root});
  while (!_ranges.empty()) {
    const auto [first, last, mid] = _ranges.back();
    _ranges.pop_back();
    if (first == last) {
      continue;
    }
    if (!_whole[mid]) {
      _ranges.push_back({mid + 1, last, _tree[mid].right});
      _ranges.push_back({first, mid, _tree[mid].left});
      continue;
    }
    const auto id = static_cast<uint32_t>(_ends.size()) + 1;
    _prefixes.append(_codes[first].substr(0, _lcp[mid]));
    _ends.push_back(static_cast<uint32_t>(_prefixes.size()));
    for (auto i = first; i <= last; ++i) {
      _shared[i] = _lcp[mid];
      _ids[first_entry + i] = id;
    }
  }
}

}  // namespace
}  // namespace irs::codecs::text::fsst_plus
namespace irs::codecs {

/*
FSST+ segments (fsst_plus, dict_fsst_plus) keep the layout of the fsst
segments (fsst_front.cpp), with entries grouped instead of front-coded: a group
of neighbouring entries stores the FSST codes they share once, and each entry
stores the rest of its codes.
+------------------------------------------------------+
|                    Entry lengths                     |
|   +----------------------------------------------+   |
|   |   bitpacked encoded length[entry_count]      |   |
|   +----------------------------------------------+   |
|   length of each entry's codes after its group's     |
|   shared codes                                       |
+------------------------------------------------------+
|                    Entry groups                      |
|   +----------------------------------------------+   |
|   |   bitpacked group[entry_count]               |   |
|   +----------------------------------------------+   |
|   1-based group of each entry, 0 for none            |
+------------------------------------------------------+
|                     Symbol table                     |
|   +----------------------------------------------+   |
|   |   FSST symbol table, dictionary_size bytes   |   |
|   |   uint32 group_count                         |   |
|   |   uint32 shared_end[group_count]             |   |
|   |   shared codes of every group                |   |
|   +----------------------------------------------+   |
|   group g's shared codes end at shared_end[g - 1]    |
+------------------------------------------------------+
|                         Data                         |
|   +----------------------------------------------+   |
|   |   each entry's codes after its group's       |   |
|   +----------------------------------------------+   |
|   frames of up to 16 KiB of decoded entries; a       |
|   longer entry is a frame of its own                 |
+------------------------------------------------------+
*/

constinit const Codec kFsstPlusCodec =
  text::StringCodec<text::PlainScan<text::fsst_plus::Scan>,
                    text::fsst_plus::CompressionState<text::PlainRows>>();

constinit const Codec kDictFsstPlusCodec =
  text::StringCodec<text::DictionaryScan<text::Outputs<text::fsst_plus::Scan,
                                                       ColumnOutput::Values>>,
                    text::fsst_plus::CompressionState<text::DictionaryRows>>();

}  // namespace irs::codecs
