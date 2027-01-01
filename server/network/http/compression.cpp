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

#include "server/network/http/compression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <snappy-sinksource.h>
#include <snappy.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <utility>

#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/network/http/codec.hpp"

namespace sdb::network::http {
namespace {

struct CodingInfo {
  ContentCoding coding;
  std::string_view token;
  LevelRange levels;
};

constexpr std::array kContentCodings = {
  CodingInfo{ContentCoding::Identity, "identity", {}},
  CodingInfo{ContentCoding::Zstd, "zstd", kZstdLevels},
  CodingInfo{ContentCoding::Brotli, "br", kBrotliLevels},
  CodingInfo{ContentCoding::Gzip, "gzip", kDeflateLevels},
  CodingInfo{ContentCoding::Deflate, "deflate", kDeflateLevels},
  CodingInfo{ContentCoding::Lz4, "lz4", kLz4Levels},
  CodingInfo{ContentCoding::Snappy, "snappy", {}},
  CodingInfo{ContentCoding::Unknown, {}, {}},
};

static_assert(absl::c_all_of(
  std::views::iota(size_t{0}, kContentCodings.size()), [](size_t i) {
    return static_cast<size_t>(kContentCodings[i].coding) == i;
  }));

constexpr size_t kFirstCompressing = static_cast<size_t>(ContentCoding::Zstd);
constexpr size_t kEndCompressing = static_cast<size_t>(ContentCoding::Unknown);

const CodingInfo& Info(ContentCoding coding) noexcept {
  return kContentCodings[static_cast<size_t>(coding)];
}

struct AcceptedCoding {
  std::string_view token;
  int level = kNoLevel;
  double quality = 1.0;
};

// codings = coding [ ";" parameter ]... ; only the "q" weight is defined for
// Accept-Encoding, but other parameters must not hide it.
// https://www.rfc-editor.org/rfc/rfc9110#name-quality-values
std::optional<double> ParseQValue(std::string_view text) {
  if (text.empty() || (text[0] != '0' && text[0] != '1')) {
    return std::nullopt;
  }
  const bool one = text[0] == '1';
  text.remove_prefix(1);
  if (text.empty()) {
    return one ? 1.0 : 0.0;
  }
  if (text[0] != '.' || text.size() > 4) {
    return std::nullopt;
  }
  text.remove_prefix(1);
  double fraction = 0.0;
  double scale = 0.1;
  for (const char digit : text) {
    if (digit < '0' || digit > '9' || (one && digit != '0')) {
      return std::nullopt;
    }
    fraction += (digit - '0') * scale;
    scale /= 10;
  }
  return one ? 1.0 : fraction;
}

std::string_view CanonicalToken(std::string_view token) {
  return absl::EqualsIgnoreCase(token, "x-gzip") ? "gzip" : token;
}

bool SplitLevel(std::string_view& token, int& level) {
  const auto open = token.find('(');
  if (open == std::string_view::npos) {
    return true;
  }
  if (token.back() != ')') {
    return false;
  }
  const auto coding = absl::StripTrailingAsciiWhitespace(token.substr(0, open));
  int value = 0;
  if (coding.empty() ||
      !absl::SimpleAtoi(token.substr(open + 1, token.size() - open - 2),
                        &value)) {
    return false;
  }
  token = coding;
  level = value;
  return true;
}

std::optional<AcceptedCoding> ParseAccepted(std::string_view element) {
  element = absl::StripAsciiWhitespace(element);
  if (element.empty()) {
    return std::nullopt;
  }
  AcceptedCoding accepted;
  bool first = true;
  for (std::string_view part : absl::StrSplit(element, ';')) {
    part = absl::StripAsciiWhitespace(part);
    if (std::exchange(first, false)) {
      if (!SplitLevel(part, accepted.level)) {
        return std::nullopt;
      }
      accepted.token = CanonicalToken(part);
      continue;
    }
    if (absl::StartsWithIgnoreCase(part, "q=")) {
      part.remove_prefix(2);
      const auto quality = ParseQValue(part);
      if (!quality) {
        return std::nullopt;
      }
      accepted.quality = *quality;
    }
  }
  return accepted;
}

}  // namespace

std::string_view ContentCodingToken(ContentCoding coding) noexcept {
  return Info(coding).token;
}

LevelRange ContentCodingLevels(ContentCoding coding) noexcept {
  return Info(coding).levels;
}

ContentCoding FindContentCoding(std::string_view token) {
  token = CanonicalToken(token);
  for (const auto& info : kContentCodings) {
    if (absl::EqualsIgnoreCase(info.token, token)) {
      return info.coding;
    }
  }
  return ContentCoding::Unknown;
}

namespace {

inline constexpr int kZlibDefaultLevel = 6;
inline constexpr int kBrotliDefaultLevel = 5;
// https://www.rfc-editor.org/rfc/rfc8878#section-3.1.1.1.2 : an HTTP decoder
// need not accept windows above 8 MiB.
inline constexpr int kZstdMaxWindowLog = 23;

duckdb::BlockCodec BlockCodecOf(ContentCoding coding) {
  switch (coding) {
    case ContentCoding::Zstd:
      return duckdb::BlockCodec::ZSTD;
    case ContentCoding::Brotli:
      return duckdb::BlockCodec::BROTLI;
    case ContentCoding::Gzip:
      return duckdb::BlockCodec::GZIP;
    case ContentCoding::Deflate:
      return duckdb::BlockCodec::ZLIB;
    case ContentCoding::Lz4:
      return duckdb::BlockCodec::LZ4_FRAME;
    case ContentCoding::Snappy:
      return duckdb::BlockCodec::SNAPPY;
    case ContentCoding::Identity:
    case ContentCoding::Unknown:
      break;
  }
  SDB_ASSERT(false);
  return duckdb::BlockCodec::GZIP;
}

int EncoderLevel(ContentCoding coding, int level) {
  if (level != kNoLevel) {
    return level;
  }
  switch (coding) {
    case ContentCoding::Gzip:
    case ContentCoding::Deflate:
      return kZlibDefaultLevel;
    case ContentCoding::Brotli:
      return kBrotliDefaultLevel;
    default:
      return kNoLevel;
  }
}

std::span<const duckdb::data_t> Bytes(std::string_view in) {
  return {reinterpret_cast<const duckdb::data_t*>(in.data()), in.size()};
}

template<typename Op>
void Encoding(ContentCoding coding, Op op) {
  try {
    op();
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(
      absl::StrCat("HTTP response compression (", ContentCodingToken(coding),
                   ") failed"),
      e);
  }
}

}  // namespace

ContentEncoder::ContentEncoder(ContentCoding coding, int level)
  : _coding{coding} {
  SDB_ASSERT(coding != ContentCoding::Identity &&
             coding != ContentCoding::Unknown);
  SDB_ASSERT(ContentCodingLevels(coding).Contains(level));
  Encoding(coding, [&] {
    _block = std::make_unique<duckdb::BlockStreamEncoder>(
      BlockCodecOf(coding), EncoderLevel(coding, level));
  });
}

ContentEncoder::ContentEncoder(ContentEncoder&&) noexcept = default;
ContentEncoder& ContentEncoder::operator=(ContentEncoder&&) noexcept = default;
ContentEncoder::~ContentEncoder() = default;

void ContentEncoder::Encode(std::string_view in, bool finish,
                            message::Writer& out) {
  Encoding(_coding, [&] { _block->Encode(Bytes(in), finish, out); });
}

void ContentEncoder::EncodeAll(std::string_view in, message::Writer& out) {
  Encoding(_coding, [&] { _block->EncodeAll(Bytes(in), out); });
}

namespace {

class ChunkSource final : public snappy::Source {
 public:
  explicit ChunkSource(const message::SequenceView& body)
    : _it{body.begin()}, _end{body.end()} {
    for (const auto chunk : body) {
      _left += chunk.size();
    }
    Settle();
  }

  size_t Available() const final { return _left; }

  const char* Peek(size_t* len) final {
    *len = _chunk.size();
    return _chunk.data();
  }

  void Skip(size_t n) final {
    _left -= n;
    while (n > _chunk.size()) {
      n -= _chunk.size();
      _chunk = {};
      Settle();
    }
    _chunk.remove_prefix(n);
    Settle();
  }

 private:
  void Settle() {
    while (_chunk.empty() && _it != _end) {
      const auto bytes = *_it++;
      _chunk = {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
    }
  }

  message::SequenceView::ConstIterator _it;
  message::SequenceView::ConstIterator _end;
  std::string_view _chunk;
  size_t _left = 0;
};

template<typename MakeSource>
void Snappy(MakeSource make_source, DecodeSink sink) {
  auto probe = make_source();
  const auto compressed = probe.Available();
  uint32_t length = 0;
  if (!snappy::GetUncompressedLength(&probe, &length) ||
      length >
        duckdb::MaxUncompressedLength(duckdb::BlockCodec::SNAPPY, compressed)) {
    ThrowCorrupt("snappy", "corrupt or truncated body");
  }
  const auto decoded = std::make_unique_for_overwrite<char[]>(length);
  auto source = make_source();
  if (!snappy::RawUncompress(&source, decoded.get())) {
    ThrowCorrupt("snappy", "corrupt or truncated body");
  }
  if (length != 0) {
    sink({decoded.get(), length});
  }
}

}  // namespace

struct ContentDecoder::Codec {
  explicit Codec(ContentCoding coding_p) : coding{coding_p} {
    if (coding == ContentCoding::Snappy) {
      return;
    }
    block = std::make_unique<duckdb::BlockStreamDecoder>(BlockCodecOf(coding));
    if (coding == ContentCoding::Zstd) {
      block->LimitWindow(kZstdMaxWindowLog);
    }
  }

  void Decode(std::string_view in, bool finish, DecodeSink sink) {
    const auto name = ContentCodingToken(coding);
    const auto* data = reinterpret_cast<const duckdb::data_t*>(in.data());
    duckdb::idx_t size = in.size();
    for (;;) {
      if (block->Ended()) {
        if (size != 0) {
          ThrowCorrupt(name, "data after the end of the stream");
        }
        break;
      }
      auto* dst = out.data();
      duckdb::idx_t room = out.size();
      std::string error;
      if (!block->Decode(data, size, dst, room, error)) {
        ThrowCorrupt(name, error);
      }
      const auto produced = out.size() - room;
      if (produced != 0) {
        sink({reinterpret_cast<const char*>(out.data()), produced});
      }
      if (size == 0 && room != 0) {
        break;
      }
    }
    if (finish && (!block->Started() || block->InStream())) {
      ThrowCorrupt(name, "truncated body");
    }
  }

  void DecodeSnappy(std::string_view in, bool finish, DecodeSink sink) {
    if (!finish) {
      pending.append(in);
      return;
    }
    if (!pending.empty()) {
      pending.append(in);
      in = pending;
    }
    Snappy([&] { return snappy::ByteArraySource{in.data(), in.size()}; }, sink);
    pending.clear();
  }

  ContentCoding coding;
  std::unique_ptr<duckdb::BlockStreamDecoder> block;
  std::string pending;
  std::array<duckdb::data_t, kOutBlock> out;
};

ContentDecoder::ContentDecoder(ContentCoding coding) {
  SDB_ASSERT(coding != ContentCoding::Identity &&
             coding != ContentCoding::Unknown);
  _codec = std::make_unique<Codec>(coding);
}

ContentDecoder::ContentDecoder(ContentDecoder&&) noexcept = default;
ContentDecoder& ContentDecoder::operator=(ContentDecoder&&) noexcept = default;
ContentDecoder::~ContentDecoder() = default;

void ContentDecoder::Decode(std::string_view in, bool finish,
                            absl::FunctionRef<void(std::string_view)> sink) {
  if (_codec->block) {
    _codec->Decode(in, finish, sink);
  } else {
    _codec->DecodeSnappy(in, finish, sink);
  }
}

void ContentDecoder::Decode(const message::SequenceView& body,
                            absl::FunctionRef<void(std::string_view)> sink) {
  if (!_codec->block) {
    Snappy([&] { return ChunkSource{body}; }, sink);
    return;
  }
  for (const auto chunk : body) {
    _codec->Decode({reinterpret_cast<const char*>(chunk.data()), chunk.size()},
                   false, sink);
  }
  _codec->Decode({}, true, sink);
}

Negotiation NegotiateContentCoding(std::string_view accept_encoding) {
  if (absl::StripAsciiWhitespace(accept_encoding).empty()) {
    // No field, or an empty one: the body goes out uncompressed. (RFC 9110
    // lets a server compress when the field is absent; clients that cannot
    // decode outnumber the bytes that would save.)
    return {};
  }

  std::array<std::optional<double>, kContentCodings.size()> weights;
  std::array<int, kContentCodings.size()> levels{};
  std::optional<double> identity;
  std::optional<double> wildcard;
  for (const auto element : absl::StrSplit(accept_encoding, ',')) {
    if (absl::StripAsciiWhitespace(element).empty()) {
      continue;
    }
    const auto parsed = ParseAccepted(element);
    if (!parsed) {
      return {.acceptance = Acceptance::Malformed};
    }
    if (parsed->token == "*") {
      wildcard = parsed->quality;
      continue;
    }
    if (absl::EqualsIgnoreCase(parsed->token, "identity")) {
      if (!identity) {
        identity = parsed->quality;
      }
      continue;
    }
    for (size_t i = kFirstCompressing; i < kEndCompressing; ++i) {
      if (!absl::EqualsIgnoreCase(kContentCodings[i].token, parsed->token)) {
        continue;
      }
      if (!kContentCodings[i].levels.Contains(parsed->level)) {
        return {.acceptance = Acceptance::UnsupportedLevel};
      }
      if (!weights[i]) {
        weights[i] = parsed->quality;
        levels[i] = parsed->level;
      }
    }
  }

  // An explicit weight wins over the wildcard, whatever their order.
  const auto quality_of = [&](const std::optional<double>& weight) {
    return weight ? weight : wildcard;
  };

  // "the acceptable content coding with the highest non-zero qvalue is
  // preferred"; server order breaks ties, which is the usual case since most
  // clients send no weights at all.
  size_t best = kEndCompressing;
  double best_quality = 0.0;
  for (size_t i = kFirstCompressing; i < kEndCompressing; ++i) {
    const double quality = quality_of(weights[i]).value_or(0.0);
    if (quality > best_quality) {
      best = i;
      best_quality = quality;
    }
  }
  if (best != kEndCompressing) {
    return {.coding = kContentCodings[best].coding, .level = levels[best]};
  }

  // Nothing we encode is acceptable. The uncompressed form still is, unless
  // the client ruled it out too -- then there is no representation to send.
  // https://www.rfc-editor.org/rfc/rfc9110#name-accept-encoding
  if (quality_of(identity).value_or(1.0) > 0.0) {
    return {};
  }
  return {.acceptance = Acceptance::NotAcceptable};
}

std::optional<ContentCodings> ParseContentEncoding(
  std::string_view content_encoding) {
  ContentCodings codings;
  for (const auto element : absl::StrSplit(content_encoding, ',')) {
    auto token = absl::StripAsciiWhitespace(element);
    int level = kNoLevel;
    if (!SplitLevel(token, level)) {
      return std::nullopt;
    }
    if (token.empty()) {
      continue;
    }
    const auto coding = FindContentCoding(token);
    if (coding == ContentCoding::Unknown) {
      return std::nullopt;
    }
    if (coding == ContentCoding::Identity) {
      continue;
    }
    if (codings.size() == kMaxContentCodings) {
      return std::nullopt;
    }
    codings.emplace_back(coding);
  }
  return codings;
}

void DecodeContent(const message::SequenceView& body,
                   std::span<const ContentCoding> codings,
                   absl::FunctionRef<void(std::string_view)> sink,
                   size_t max_bytes) {
  if (codings.empty()) {
    for (const auto chunk : body) {
      sink({reinterpret_cast<const char*>(chunk.data()), chunk.size()});
    }
    return;
  }
  std::string staged;
  for (size_t stage = codings.size(); stage-- > 0;) {
    std::string next;
    size_t total = 0;
    const auto emit = [&](std::string_view part) {
      total += part.size();
      if (total > max_bytes) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
          ERR_MSG("HTTP request body decodes past ", max_bytes, " bytes"));
      }
      if (stage == 0) {
        sink(part);
      } else {
        next.append(part);
      }
    };
    ContentDecoder decoder{codings[stage]};
    if (stage + 1 == codings.size()) {
      decoder.Decode(body, emit);
    } else {
      decoder.Decode(staged, true, emit);
    }
    staged = std::move(next);
  }
}

}  // namespace sdb::network::http
