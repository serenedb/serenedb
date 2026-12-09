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

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace irs::codecs::text::onpair {

class Codec;
class Table;

}  // namespace irs::codecs::text::onpair
namespace codec_x {

// Values of one corpus column, outside the columnstore format. A NULL row holds
// the previous valid value (0 or "" before the first one); validity is costed
// by the lab, the same for every arm.
struct IntColumn {
  uint8_t width = 8;
  bool is_signed = true;
  std::vector<int64_t> values;
  std::vector<uint8_t> valid;
  uint64_t nulls = 0;
};

struct TextColumn {
  std::string arena;
  std::vector<std::string_view> values;
  std::vector<uint8_t> valid;
  uint64_t nulls = 0;
};

struct FloatColumn {
  uint8_t width = 8;
  std::vector<double> values;
  std::vector<uint8_t> valid;
  uint64_t nulls = 0;
};

struct Encoded {
  std::vector<std::string> blocks;
  std::string shared;
  std::map<std::string, uint64_t> chosen;
  uint32_t block_rows = 0;
  uint64_t rows = 0;

  uint64_t Bytes() const noexcept {
    uint64_t n = shared.size();
    for (const auto& b : blocks) {
      n += b.size();
    }
    return n;
  }
  uint32_t RowsIn(size_t block) const noexcept {
    const auto begin = static_cast<uint64_t>(block) * block_rows;
    return static_cast<uint32_t>(std::min<uint64_t>(rows - begin, block_rows));
  }
};

// Per scan: whatever an arm decodes once per scan (a shared dictionary, the
// last decoded block for point reads). Its cost is part of every timing.
struct State {
  virtual ~State() = default;
  size_t cached_block = SIZE_MAX;
  std::vector<int64_t> ints;
  std::vector<std::string_view> views;
  std::string arena;
  std::vector<double> doubles;
};

class IntArm {
 public:
  virtual ~IntArm() = default;
  virtual std::string_view Name() const = 0;
  virtual Encoded Encode(const IntColumn& column,
                         uint32_t block_rows) const = 0;
  virtual std::unique_ptr<State> Open(const Encoded&) const {
    return std::make_unique<State>();
  }
  virtual void Decode(State& state, const Encoded& e, size_t block,
                      std::span<int64_t> out) const = 0;
  virtual void DecodeNarrow(State& state, const Encoded& e, size_t block,
                            std::span<uint32_t> out) const;
  virtual void DecodeNarrow(State& state, const Encoded& e, size_t block,
                            std::span<uint16_t> out) const;
  // Rows of the block whose stored value equals `value`.
  virtual uint64_t CountEq(State& state, const Encoded& e, size_t block,
                           int64_t value) const;
  // One row of a block; points arrive in row order.
  virtual int64_t Get(State& state, const Encoded& e, size_t block,
                      uint32_t row) const;
  // Rows of one block, ascending and local to the block: out[i] = row rows[i].
  virtual void Gather(State& state, const Encoded& e, size_t block,
                      std::span<const uint32_t> rows,
                      std::span<int64_t> out) const;
};

class TextArm {
 public:
  virtual ~TextArm() = default;
  virtual std::string_view Name() const = 0;
  virtual Encoded Encode(const TextColumn& column,
                         uint32_t block_rows) const = 0;
  virtual std::unique_ptr<State> Open(const Encoded&) const {
    return std::make_unique<State>();
  }
  virtual void Forget(State&) const {}
  // out[i] views bytes owned by the state or by `arena`, which the caller
  // clears before every block.
  virtual void Decode(State& state, const Encoded& e, size_t block,
                      std::span<std::string_view> out,
                      std::string& arena) const = 0;
  // Dictionary form of a block, as a dictionary vector would carry it: the
  // row codes into a dictionary decoded once per scan. False when the arm has
  // no dictionary; scans then time Decode.
  virtual bool DecodeCodes(State&, const Encoded&, size_t,
                           std::span<uint32_t>) const {
    return false;
  }
  virtual uint64_t CountEq(State& state, const Encoded& e, size_t block,
                           std::string_view value) const;
  virtual std::string_view Get(State& state, const Encoded& e, size_t block,
                               uint32_t row) const;
  virtual void Gather(State& state, const Encoded& e, size_t block,
                      std::span<const uint32_t> rows,
                      std::span<std::string_view> out) const;
};

class FloatArm {
 public:
  virtual ~FloatArm() = default;
  virtual std::string_view Name() const = 0;
  virtual Encoded Encode(const FloatColumn& column,
                         uint32_t block_rows) const = 0;
  virtual std::unique_ptr<State> Open(const Encoded&) const {
    return std::make_unique<State>();
  }
  virtual void Decode(State& state, const Encoded& e, size_t block,
                      std::span<double> out) const = 0;
  virtual uint64_t CountEq(State& state, const Encoded& e, size_t block,
                           double value) const;
  virtual double Get(State& state, const Encoded& e, size_t block,
                     uint32_t row) const;
  virtual void Gather(State& state, const Encoded& e, size_t block,
                      std::span<const uint32_t> rows,
                      std::span<double> out) const;
};

const std::vector<std::unique_ptr<IntArm>>& IntArms();
const std::vector<std::unique_ptr<TextArm>>& TextArms();
const std::vector<std::unique_ptr<FloatArm>>& FloatArms();

// Registration from the arm files, before main runs.
void Register(std::unique_ptr<IntArm> arm);
void Register(std::unique_ptr<TextArm> arm);
void Register(std::unique_ptr<FloatArm> arm);

struct IntScratch {
  std::vector<uint64_t> a;
  std::vector<uint64_t> b;
  std::vector<uint64_t> c;
  std::vector<uint64_t> d;
  std::vector<uint64_t> e;
};

std::string EncodeInts(std::span<const int64_t> values, bool entropy,
                       std::string* pick = nullptr);
const uint8_t* DecodeInts(IntScratch& scratch, const uint8_t* in,
                          std::span<int64_t> out);
uint64_t CountInts(IntScratch& scratch, const uint8_t* in, size_t rows,
                   int64_t value);

struct AutoEstimate {
  double bytes = 0;
  double ns = 0;
  double access = 0;
};

struct AutoPick {
  uint8_t kind = 0;
  uint8_t first = 0;
  uint8_t second = 0;
  uint8_t values = 0;
  uint8_t frame = 0;
  uint32_t page = 0;
  AutoEstimate est;
  double cost = 0;
};

struct AutoParams;

struct AutoPlan {
  const int64_t* data = nullptr;
  size_t size = 0;
  const AutoParams* params = nullptr;
  std::vector<AutoPick> picks;
};

struct AutoScratch {
  std::vector<int64_t> runs;
  std::vector<int64_t> literals;
  std::vector<int64_t> dict;
  std::vector<uint64_t> lengths;
  std::vector<uint64_t> sample;
  std::vector<uint64_t> lows;
  std::vector<uint64_t> highs;
  std::vector<uint64_t> bitmap;
  std::vector<uint64_t> rows;
  std::vector<uint64_t> derived;
  std::vector<AutoPlan> plans;
};

struct AutoParams {
  double lambda = 0;
  double mu = 0;
  std::vector<uint32_t> pages{0};
  bool direct = false;
  bool plain = false;
  double nu = 0;
  bool split = true;

  double Cost(const AutoEstimate& e, double rows = 0) const noexcept {
    return e.bytes + lambda * e.ns + mu * e.access + nu * e.access * rows;
  }
  AutoParams Flat() const {
    return {lambda, mu, {0}, direct, plain, nu, split};
  }
};

struct AutoChoice {
  std::string name;
  AutoEstimate estimate;
  double actual = 0;
  bool runner_up = false;
};

void EncodeIntsAuto(std::span<const int64_t> values, const AutoParams& params,
                    AutoScratch& scratch, std::string& out,
                    AutoChoice* choice = nullptr);
AutoEstimate EstimateIntsAuto(std::span<const int64_t> values,
                              const AutoParams& params, AutoScratch& scratch);
double DistinctInts(std::span<const int64_t> values, AutoScratch& scratch);
void RecordChoice(const AutoChoice& choice, uint64_t rows,
                  std::map<std::string, uint64_t>& chosen);

struct AutoArm {
  std::string suffix;
  AutoParams params;
};

const std::vector<AutoArm>& AutoArms();

// Variable-length unsigned integers (LEB128).
void PutVarint(std::string& out, uint64_t v);
uint64_t GetVarint(const uint8_t*& p);

// LSB-first bit stream of up to 64-bit fields. The reader may load 8 bytes
// past the last field: writers end streams with kPadding zero bytes.
inline constexpr size_t kPadding = 8;

class BitWriter {
 public:
  explicit BitWriter(std::string& out) : _out{out} {}
  void Put(uint64_t value, unsigned bits) {
    if (bits == 0) {
      return;
    }
    if (bits < 64) {
      value &= (uint64_t{1} << bits) - 1;
    }
    _acc |= value << _fill;
    const auto room = 64 - _fill;
    if (bits >= room) {
      Emit(_acc);
      _acc = room == 64 ? 0 : value >> room;
      _fill = bits - room;
    } else {
      _fill += bits;
    }
  }
  void Finish() {
    if (_fill != 0) {
      Emit(_acc);
    }
    _out.append(kPadding, '\0');
    _acc = 0;
    _fill = 0;
  }

 private:
  void Emit(uint64_t word) {
    char buf[8];
    std::memcpy(buf, &word, 8);
    _out.append(buf, 8);
  }
  std::string& _out;
  uint64_t _acc = 0;
  unsigned _fill = 0;
};

class BitReader {
 public:
  explicit BitReader(const uint8_t* data) : _p{data} {}
  uint64_t Get(unsigned bits) {
    if (bits == 0) {
      return 0;
    }
    const auto byte = _bit >> 3;
    const auto shift = _bit & 7;
    uint64_t lo;
    std::memcpy(&lo, _p + byte, 8);
    uint64_t v = lo >> shift;
    if (shift + bits > 64) {
      v |= static_cast<uint64_t>(_p[byte + 8]) << (64 - shift);
    }
    _bit += bits;
    return bits == 64 ? v : v & ((uint64_t{1} << bits) - 1);
  }
  uint64_t Position() const noexcept { return _bit; }

 private:
  const uint8_t* _p;
  uint64_t _bit = 0;
};

// Leaves: self-describing encodings of unsigned 64-bit latents, the last
// stage of every arm. Each appends to `out` and decodes exactly what it wrote,
// returning the bytes consumed.
enum class Leaf : uint8_t {
  // Frame of reference + bit packing per 1024 latents (DuckDB bitpacking).
  Bitpack,
  // Latents in up to 256 bins [lower, lower + 2^width): bin ids entropy
  // coded, offsets as raw bits (the pcodec scheme).
  BinsHuf,
  BinsFse,
  Patched,
};

void EncodeLeaf(Leaf leaf, std::span<const uint64_t> latents, std::string& out,
                uint32_t page = 0);
void EncodeLeafSampled(Leaf leaf, std::span<const uint64_t> latents,
                       std::string& out, uint32_t page = 0);

struct BinsEstimate {
  double huf = 0;
  double fse = 0;
  size_t bins = 0;
};

BinsEstimate EstimateBins(std::span<uint64_t> sample, uint64_t count,
                          uint64_t outliers = 0, unsigned width = 0);
uint64_t BitpackSize(std::span<const uint64_t> lows,
                     std::span<const uint64_t> highs, uint64_t count);
const uint8_t* GatherLeaf(const uint8_t* in, std::span<const uint32_t> rows,
                          std::span<uint64_t> out, uint64_t base);
size_t DecodeLeaf(const uint8_t* in, std::span<uint64_t> latents);
size_t DecodeLeaf(const uint8_t* in, std::span<uint64_t> latents,
                  uint64_t base);
size_t ConstantLeaf(const uint8_t* in, uint64_t count, uint64_t& value);
template<typename T>
size_t DecodePackedLeaf(const uint8_t* in, std::span<T> out, uint64_t base,
                        uint64_t scale = 1);
// Latent `index` without decoding the others where the leaf allows it.
uint64_t GetLeaf(const uint8_t* in, uint64_t count, uint64_t index);
std::string_view LeafName(Leaf leaf);

// Entropy coding of a byte stream with zstd's Huffman or FSE stage alone.
enum class ByteCoder : uint8_t {
  Raw,
  Rle,
  Huf,
  Fse,
};
void EncodeBytes(ByteCoder coder, std::span<const uint8_t> bytes,
                 std::string& out);
size_t DecodeBytes(const uint8_t* in, std::span<uint8_t> bytes);
void EncodePagedBytes(ByteCoder coder, std::span<const uint8_t> bytes,
                      uint32_t page, std::string& out);

void PutSteps(std::span<const uint64_t> steps, std::string& out);
const uint8_t* GetStarts(const uint8_t* in, size_t steps, uint64_t first,
                         std::vector<uint64_t>& starts);
const uint8_t* SkipSteps(const uint8_t* in, size_t steps);

inline uint64_t PageCount(uint64_t count, uint64_t page) noexcept {
  return (count + page - 1) / page;
}

class PagedBytes {
 public:
  static constexpr size_t kBatch = 4;

  const uint8_t* Open(const uint8_t* in, uint64_t page, bool scan);
  uint64_t Size() const noexcept { return _size; }
  uint64_t PageSize() const noexcept { return _page; }
  const uint8_t* Raw() const noexcept {
    return _coder == ByteCoder::Raw && !_paged ? _data : nullptr;
  }
  bool Interleaved() const noexcept;
  void Page(size_t k, uint8_t* out) const;
  void All(uint8_t* out) const;
  size_t Pages(std::span<const size_t, kBatch> pages,
               std::span<uint8_t* const, kBatch> outs, size_t count) const;
  void Start(size_t k, uint8_t* out);
  size_t Advance(size_t target);

 private:
  bool Interleave(std::span<const size_t, kBatch> pages,
                  std::span<uint8_t* const, kBatch> outs, size_t count) const;

  ByteCoder _coder = ByteCoder::Raw;
  bool _paged = false;
  bool _fast = false;
  uint8_t _how = 0;
  uint64_t _size = 0;
  uint64_t _page = 0;
  const uint8_t* _in = nullptr;
  const uint8_t* _data = nullptr;
  std::vector<uint64_t> _starts;
  std::vector<uint32_t> _table;
  uint8_t* _out = nullptr;
  size_t _done = 0;
  size_t _len = 0;
  alignas(8) std::array<std::byte, 96> _stream{};
};

class LeafCursor {
 public:
  const uint8_t* Open(const uint8_t* in, uint64_t page);
  uint64_t Count() const noexcept { return _count; }
  uint64_t PageSize() const noexcept { return _page; }
  bool Batched() const noexcept { return _batched; }
  void Prefetch(std::span<const size_t, PagedBytes::kBatch> pages,
                std::span<const size_t, PagedBytes::kBatch> counts);
  std::span<const uint64_t> Page(size_t k);
  std::span<const uint64_t> Prefix(size_t k, size_t count);
  uint64_t At(uint64_t i);
  std::pair<uint64_t, uint64_t> Pair(uint64_t i);
  bool Packed() const noexcept;
  bool Constant(uint64_t& value) const noexcept;
  void GatherSorted(std::span<const uint32_t> rows, std::span<uint64_t> out);

 private:
  void Unpack(uint64_t begin, std::span<uint64_t> out);
  void Patch(uint64_t begin, std::span<uint64_t> out) const;
  uint64_t Base(uint64_t m) const noexcept;
  uint64_t BitStart(size_t k) const noexcept;

  uint64_t PatchAt(uint64_t i) const noexcept;
  uint64_t PatchBound(uint64_t lo, uint64_t hi, uint64_t local) const noexcept;

  uint8_t _leaf = 0;
  unsigned _patch_width = 0;
  const uint8_t* _patch_bits = nullptr;
  unsigned _patch_high_width = 0;
  uint64_t _patch_locals = 0;
  uint64_t _patch_highs = 0;
  std::vector<uint64_t> _patch_starts;
  bool _paged = false;
  bool _uniform = false;
  bool _batched = false;
  uint64_t _count = 0;
  uint64_t _page = 0;
  uint64_t _min = 0;
  unsigned _base_width = 0;
  const uint8_t* _widths = nullptr;
  const uint8_t* _bases = nullptr;
  const uint8_t* _data = nullptr;
  std::vector<uint64_t> _offsets;
  size_t _bins = 0;
  unsigned _top = 0;
  std::array<uint64_t, 256> _lowers{};
  std::array<uint8_t, 256> _bin_widths{};
  PagedBytes _ids;
  std::vector<uint64_t> _bit_starts;
  const uint8_t* _bits = nullptr;
  std::vector<uint8_t> _id_page;
  std::vector<uint64_t> _buf;
  size_t _cached = SIZE_MAX;
  size_t _ready = 0;
  uint64_t _bitpos = 0;
  std::array<size_t, PagedBytes::kBatch> _slot_page{};
  std::array<size_t, PagedBytes::kBatch> _slot_ready{};
  std::vector<uint64_t> _slots;
  std::vector<uint8_t> _slot_ids;
};

class ValueReader {
 public:
  const uint8_t* Open(const uint8_t* in, uint64_t count, uint64_t page);
  uint64_t At(uint64_t i);
  std::pair<uint64_t, uint64_t> Pair(uint64_t i);
  bool GatherSorted(std::span<const uint32_t> rows, std::span<int64_t> out);
  std::span<const uint64_t> Values(size_t k, size_t count);
  uint64_t PageSize() const noexcept { return _page; }
  LeafCursor& Leaf() noexcept { return _leaf; }
  bool Linear() const noexcept { return _linear; }

 private:
  uint8_t _kind = 0;
  bool _linear = false;
  uint64_t _count = 0;
  uint64_t _page = 0;
  uint64_t _base = 0;
  uint64_t _gcd = 1;
  uint64_t _step = 0;
  std::vector<uint64_t> _starts;
  LeafCursor _leaf;
  std::vector<uint64_t> _buf;
  size_t _cached = SIZE_MAX;
  size_t _ready = 0;
  uint64_t _acc = 0;
};

class IntReader {
 public:
  const uint8_t* Open(const uint8_t* in, uint64_t rows);
  int64_t Get(uint64_t row);
  std::pair<uint64_t, uint64_t> Pair(uint64_t row);
  void Gather(std::span<const uint32_t> rows, std::span<int64_t> out);
  bool Direct() noexcept;

 private:
  size_t PageFor(uint64_t row) const;

  uint8_t _kind = 0;
  unsigned _frame = 0;
  uint64_t _rows = 0;
  uint64_t _items = 0;
  uint64_t _page = 0;
  uint64_t _base = 0;
  uint64_t _gcd = 1;
  ValueReader _values;
  LeafCursor _codes;
  LeafCursor _bases;
  LeafCursor _lists;
  uint64_t _modulus = 0;
  std::unique_ptr<IntReader> _days;
  std::unique_ptr<IntReader> _times;
  std::vector<int64_t> _split;
  std::vector<uint64_t> _dict;
  std::vector<uint64_t> _starts;
  std::vector<uint64_t> _buf;
  size_t _cached = SIZE_MAX;
  size_t _cached_size = 0;
  uint64_t _next = 0;
  std::vector<uint64_t> _pending;
};

inline uint64_t Pick(bool cond, uint64_t a, uint64_t b) noexcept {
#if defined(__x86_64__)
  asm("test %[c], %[c]\n\tcmovnz %[a], %[b]"
      : [b] "+r"(b)
      : [a] "r"(a), [c] "r"(static_cast<uint64_t>(cond))
      : "cc");
  return b;
#else
  auto mask = -static_cast<uint64_t>(cond);
  asm("" : "+r"(mask));
  return (a & mask) | (b & ~mask);
#endif
}

inline uint64_t ZigZag(int64_t v) noexcept {
  return (static_cast<uint64_t>(v) << 1) ^ static_cast<uint64_t>(v >> 63);
}
inline int64_t UnZigZag(uint64_t v) noexcept {
  return static_cast<int64_t>(v >> 1) ^ -static_cast<int64_t>(v & 1);
}

inline size_t SampleAt(size_t i, size_t stride) noexcept {
  const auto jitter =
    stride > 1 ? static_cast<size_t>((i * 0x9E3779B97F4A7C15ULL) >> 40) % stride
               : 0;
  return i * stride + jitter;
}

class Arena {
 public:
  char* Allocate(size_t size, size_t slack = 0);
  void Clear() noexcept {
    _chunk = 0;
    _used = 0;
  }

 private:
  static constexpr size_t kChunk = size_t{64} << 10;

  std::vector<std::unique_ptr<char[]>> _chunks;
  std::vector<size_t> _sizes;
  size_t _chunk = 0;
  size_t _used = 0;
};

enum class RlzSelect : uint8_t {
  Sampled,
  Strings,
  Segments,
};

struct RlzParams {
  size_t reference = size_t{4} << 20;
  RlzSelect select = RlzSelect::Strings;
  bool hot = true;
  bool entropy = true;
  bool lazy = true;
  bool optimal = false;
  bool self = true;
  uint32_t passes = 1;
  bool deep = true;
  uint32_t near_bits = 8;
  uint32_t window = 0;
  double cover = 0.125;
  double scale = 1;
  uint32_t min_match = 6;
  uint32_t chain = 64;
  uint32_t group = 32;
  uint32_t page = 256;
  uint32_t byte_page = 512;
  bool raw_literals = false;
  const irs::codecs::text::onpair::Codec* literals = nullptr;
  bool reference_entropy = true;
};

struct RlzStats {
  uint64_t raw = 0;
  uint64_t ref_raw = 0;
  uint64_t ref_bytes = 0;
  uint64_t lits_bytes = 0;
  uint64_t lens_bytes = 0;
  uint64_t offs_bytes = 0;
  uint64_t literal_raw = 0;
  uint64_t literal_bytes = 0;
  uint64_t index_bytes = 0;
  uint64_t matches = 0;
  uint64_t near = 0;
  uint64_t intra = 0;
  uint64_t copied = 0;
};

struct RlzIndex;
class RlzReference;

RlzReference BuildRlzReference(std::span<const std::string_view> sample,
                               const RlzParams& params);
std::string EncodeRlz(std::span<const std::string_view> values,
                      const RlzParams& params, const RlzReference& ref,
                      RlzStats* stats = nullptr);

class RlzReference {
 public:
  bool Open(std::string_view blob);
  void Export(std::string& out) const;
  uint64_t Size() const noexcept { return _size; }
  std::string_view Bytes() const noexcept { return {_bytes.data(), _size}; }

 private:
  friend RlzReference BuildRlzReference(std::span<const std::string_view>,
                                        const RlzParams&);
  friend std::string EncodeRlz(std::span<const std::string_view>,
                               const RlzParams&, const RlzReference&,
                               RlzStats*);
  friend class RlzReader;

  std::string _bytes;
  uint64_t _size = 0;
  bool _hot = false;
  RlzParams _params;
  mutable std::shared_ptr<RlzIndex> _index;
};

class RlzReader {
 public:
  bool Open(std::string_view blob, const RlzReference& ref,
            const irs::codecs::text::onpair::Table* literals = nullptr);
  bool Packed() const noexcept { return _packed; }
  uint64_t Size() const noexcept { return _count; }
  std::string_view Get(uint64_t i, Arena& arena);
  void DecodeAll(std::string& bytes, std::vector<uint64_t>& offsets);

 private:
  std::span<const uint64_t> Window(LeafCursor& leaf, uint64_t at,
                                   uint64_t want);
  void Range(LeafCursor& leaf, uint64_t begin, uint64_t end,
             std::vector<uint64_t>& out);
  void Literals(uint64_t begin, uint64_t size, char* out);

  uint64_t _count = 0;
  uint64_t _group = 1;
  uint64_t _min = 0;
  uint64_t _far = 1;
  uint64_t _entries = 0;
  uint64_t _matches = 0;
  uint64_t _literals = 0;
  uint64_t _ref_size = 0;
  const char* _ref = nullptr;
  const uint8_t* _lits_in = nullptr;
  const uint8_t* _lens_in = nullptr;
  const uint8_t* _offs_in = nullptr;
  const uint8_t* _bytes_in = nullptr;
  LeafCursor _lits;
  LeafCursor _lens;
  LeafCursor _offs;
  PagedBytes _bytes;
  std::vector<uint64_t> _entry_starts;
  std::vector<uint64_t> _byte_starts;
  std::vector<uint64_t> _l;
  std::vector<uint64_t> _n;
  std::vector<uint64_t> _o;
  std::vector<uint8_t> _page_buf;
  std::string _literal_buf;
  size_t _byte_page_of = SIZE_MAX;
  const char* _raw_literals = nullptr;
  const irs::codecs::text::onpair::Table* _table = nullptr;
  bool _tokens = false;
  bool _packed = false;
  const uint8_t* _token_data = nullptr;
  uint64_t _token_count = 0;
  LeafCursor _token_counts;
};

}  // namespace codec_x
