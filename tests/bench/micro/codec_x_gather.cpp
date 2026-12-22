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

#include "codec_x.h"

namespace codec_x {
namespace {

// Sparse gathers read row by row (random access where the arm has it); dense
// ones decode the block once and pick.
constexpr uint32_t kSparse = 16;

template<typename Arm, typename Value>
void GatherRows(const Arm& arm, State& state, const Encoded& e, size_t block,
                std::span<const uint32_t> rows, std::span<Value> out,
                std::vector<Value>& decoded, auto&& decode) {
  if (rows.size() * kSparse < e.RowsIn(block)) {
    for (size_t i = 0; i < rows.size(); ++i) {
      out[i] = arm.Get(state, e, block, rows[i]);
    }
    return;
  }
  if (state.cached_block != block) {
    decoded.resize(e.RowsIn(block));
    decode();
    state.cached_block = block;
  }
  for (size_t i = 0; i < rows.size(); ++i) {
    out[i] = decoded[rows[i]];
  }
}

template<typename T>
void NarrowDecode(const IntArm& arm, State& state, const Encoded& e,
                  size_t block, std::span<T> out) {
  state.ints.resize(out.size());
  state.cached_block = SIZE_MAX;
  arm.Decode(state, e, block, state.ints);
  for (size_t i = 0; i < out.size(); ++i) {
    out[i] = static_cast<T>(state.ints[i]);
  }
}

}  // namespace

void IntArm::DecodeNarrow(State& state, const Encoded& e, size_t block,
                          std::span<uint32_t> out) const {
  NarrowDecode(*this, state, e, block, out);
}

void IntArm::DecodeNarrow(State& state, const Encoded& e, size_t block,
                          std::span<uint16_t> out) const {
  NarrowDecode(*this, state, e, block, out);
}

void IntArm::Gather(State& state, const Encoded& e, size_t block,
                    std::span<const uint32_t> rows,
                    std::span<int64_t> out) const {
  GatherRows(*this, state, e, block, rows, out, state.ints,
             [&] { Decode(state, e, block, state.ints); });
}

void TextArm::Gather(State& state, const Encoded& e, size_t block,
                     std::span<const uint32_t> rows,
                     std::span<std::string_view> out) const {
  GatherRows(*this, state, e, block, rows, out, state.views, [&] {
    state.arena.clear();
    Decode(state, e, block, state.views, state.arena);
  });
}

void FloatArm::Gather(State& state, const Encoded& e, size_t block,
                      std::span<const uint32_t> rows,
                      std::span<double> out) const {
  GatherRows(*this, state, e, block, rows, out, state.doubles,
             [&] { Decode(state, e, block, state.doubles); });
}

}  // namespace codec_x
