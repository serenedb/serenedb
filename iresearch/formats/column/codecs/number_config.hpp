#pragma once

#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/text_writer.hpp"

namespace irs::codecs {

inline encoding::NumberConfig NumberConfigFor(
  const Compression& compression) noexcept {
  encoding::NumberConfig config{.bit_price = compression.ns_per_bit};
  if (compression.kind == CompressionKind::Compact) {
    config.sampled_blocks = 4;
    config.looks_twice = true;
  }
  return config;
}

inline encoding::TextConfig TextConfigFor(
  const Compression& compression) noexcept {
  auto config = encoding::TextConfig::At(compression.ns_per_bit);
  if (compression.kind == CompressionKind::Compact) {
    config.learn = {.share = 0.4, .least = 4};
  }
  return config;
}

}  // namespace irs::codecs
