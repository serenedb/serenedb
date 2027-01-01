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

#include <cstring>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/aggregate/executor.hpp"
#include "server/function/aggregate_state.hpp"

namespace duckdb {

struct AggregateFrameRows {
  const DataChunk& chunk;
  const ValidityArray& filter_mask;
  idx_t begin = 0;
  idx_t end = 0;
};

struct AggregateFrameSlide {
  const idx_t* frame_begins = nullptr;
  const idx_t* frame_ends = nullptr;
  idx_t frame_count = 0;
  idx_t begin = 0;
  idx_t middle = 0;
  idx_t end = 0;
  data_ptr_t suffixes = nullptr;
  data_ptr_t rest = nullptr;
  optional_ptr<AggregateFinalizeData> finalize;
  data_ptr_t targets = nullptr;
  optional_ptr<AggregateInputData> target_input;
};

struct AggregateFrameKernels {
  void (*initialize)(data_ptr_t states, idx_t count);
  void (*update)(AggregateInputData& aggr_input, const AggregateFrameRows& rows,
                 idx_t begin, idx_t end, idx_t fanout, data_ptr_t states);
  void (*combine)(AggregateInputData& aggr_input, const_data_ptr_t sources,
                  idx_t count, idx_t fanout, data_ptr_t targets);
  void (*suffixes)(AggregateInputData& aggr_input,
                   const AggregateFrameRows& rows, idx_t begin, idx_t end,
                   data_ptr_t states);
  idx_t (*slide)(AggregateInputData& aggr_input, const AggregateFrameRows& rows,
                 AggregateFrameSlide& slide, idx_t frame);
  bool (*run)(AggregateInputData& borrower, AggregateInputData& owner,
              const AggregateFrameRows& rows, data_ptr_t state,
              AggregateFinalizeData& finalize);
  bool has_strings;
};

template<typename STATE, typename INPUT_TYPE, typename OP>
struct AggregateUnaryFrameReader {
  static constexpr bool HAS_STRINGS = std::is_same_v<INPUT_TYPE, string_t>;

  AggregateUnaryFrameReader(AggregateInputData& aggr_input,
                            const DataChunk& chunk)
    : data(FlatVector::GetData<INPUT_TYPE>(chunk.data[0])),
      input(aggr_input, FlatVector::Validity(chunk.data[0])) {}

  bool SkipsNulls() const {
    return OP::IgnoreNull() && input.input_mask.CanHaveNull();
  }
  bool IsNull(const idx_t row) const {
    return !input.input_mask.RowIsValid(row);
  }
  void Update(STATE& state, const idx_t row) {
    input.input_idx = row;
    OP::template Operation<INPUT_TYPE, STATE, OP>(state, data[row], input);
  }

  const INPUT_TYPE* data;
  AggregateUnaryInput input;
};

template<typename STATE, typename A_TYPE, typename B_TYPE, typename OP>
struct AggregateBinaryFrameReader {
  static constexpr bool HAS_STRINGS =
    std::is_same_v<A_TYPE, string_t> || std::is_same_v<B_TYPE, string_t>;

  AggregateBinaryFrameReader(AggregateInputData& aggr_input,
                             const DataChunk& chunk)
    : adata(FlatVector::GetData<A_TYPE>(chunk.data[0])),
      bdata(FlatVector::GetData<B_TYPE>(chunk.data[1])),
      input(aggr_input, FlatVector::Validity(chunk.data[0]),
            FlatVector::Validity(chunk.data[1])) {}

  bool SkipsNulls() const {
    return OP::IgnoreNull() &&
           (input.left_mask.CanHaveNull() || input.right_mask.CanHaveNull());
  }
  bool IsNull(const idx_t row) const {
    return !input.left_mask.RowIsValid(row) ||
           !input.right_mask.RowIsValid(row);
  }
  void Update(STATE& state, const idx_t row) {
    input.lidx = row;
    input.ridx = row;
    OP::template Operation<A_TYPE, B_TYPE, STATE, OP>(state, adata[row],
                                                      bdata[row], input);
  }

  const A_TYPE* adata;
  const B_TYPE* bdata;
  AggregateBinaryInput input;
};

template<typename STATE, typename RESULT_TYPE, typename OP, typename READER>
class AggregateFrameKernel {
  static_assert(std::is_trivially_copyable_v<STATE>,
                "The states of a sliding aggregate must be plain values");

  static bool IsSame(STATE& state, const STATE& clean) {
    __builtin_clear_padding(&state);
    return std::memcmp(&state, &clean, sizeof(STATE)) == 0;
  }

  class ResultWriter {
   public:
    explicit ResultWriter(optional_ptr<AggregateFinalizeData> finalize)
      : finalize(finalize),
        results(finalize
                  ? FlatVector::GetDataMutable<RESULT_TYPE>(finalize->result)
                  : nullptr) {}

    IRS_FORCE_INLINE void Write(STATE& state, const idx_t row) {
      if constexpr (REPEATS_RESULTS) {
        if (last_result && IsSame(state, last_state)) {
          results[row] = *last_result;
          return;
        }
      }
      finalize->result_idx = row;
      OP::template Finalize<RESULT_TYPE, STATE>(state, results[row], *finalize);
      if constexpr (REPEATS_RESULTS) {
        last_result = FlatVector::Validity(finalize->result).RowIsValid(row)
                        ? results + row
                        : nullptr;
        last_state = state;
        __builtin_clear_padding(&last_state);
      }
    }

   private:
    static constexpr bool REPEATS_RESULTS =
      std::is_same_v<RESULT_TYPE, string_t>;

    optional_ptr<AggregateFinalizeData> finalize;
    RESULT_TYPE* results;
    const RESULT_TYPE* last_result = nullptr;
    STATE last_state;
  };

  static void Initialize(data_ptr_t states, const idx_t count) {
    for (idx_t i = 0; i < count; ++i) {
      AggregateExecutor::InitializeState<STATE, OP>(
        reinterpret_cast<STATE*>(states)[i]);
    }
  }

  static void Update(AggregateInputData& aggr_input,
                     const AggregateFrameRows& rows, idx_t begin,
                     const idx_t end, const idx_t fanout, data_ptr_t states) {
    READER reader(aggr_input, rows.chunk);
    const auto skips = rows.filter_mask.CanHaveNull() || reader.SkipsNulls();
    for (auto state = reinterpret_cast<STATE*>(states); begin < end; ++state) {
      const auto stop =
        std::min(end, begin - begin % fanout + std::min(fanout, end));
      if (skips) {
        UpdateRows<true>(reader, rows, begin, stop, *state);
      } else {
        UpdateRows<false>(reader, rows, begin, stop, *state);
      }
      begin = stop;
    }
  }

  static void Combine(AggregateInputData& aggr_input,
                      const_data_ptr_t sources_p, const idx_t count,
                      const idx_t fanout, data_ptr_t targets) {
    const auto sources = reinterpret_cast<const STATE*>(sources_p);
    auto target = reinterpret_cast<STATE*>(targets);
    for (idx_t i = 0; i < count; ++target) {
      STATE state = *target;
      for (const auto stop = std::min(count, i + std::min(fanout, count));
           i < stop; ++i) {
        OP::template Combine<STATE, OP>(sources[i], state, aggr_input);
      }
      *target = state;
    }
  }

  static void Suffixes(AggregateInputData& aggr_input,
                       const AggregateFrameRows& rows, const idx_t begin,
                       idx_t end, data_ptr_t states) {
    READER reader(aggr_input, rows.chunk);
    const auto skips = rows.filter_mask.CanHaveNull() || reader.SkipsNulls();
    STATE next;
    AggregateExecutor::InitializeState<STATE, OP>(next);
    while (end-- > begin) {
      STATE state;
      AggregateExecutor::InitializeState<STATE, OP>(state);
      if (!skips || !Skip(reader, rows, end)) {
        reader.Update(state, end - rows.begin);
      }
      OP::template Combine<STATE, OP>(next, state, aggr_input);
      reinterpret_cast<STATE*>(states)[end - begin] = state;
      next = state;
    }
  }

  static idx_t Slide(AggregateInputData& aggr_input,
                     const AggregateFrameRows& rows, AggregateFrameSlide& slide,
                     const idx_t frame) {
    READER reader(aggr_input, rows.chunk);
    if (rows.filter_mask.CanHaveNull() || reader.SkipsNulls()) {
      return SlideRows<true>(reader, aggr_input, rows, slide, frame);
    }
    return SlideRows<false>(reader, aggr_input, rows, slide, frame);
  }

  template<bool SKIPS>
  static idx_t SlideRows(READER& reader, AggregateInputData& aggr_input,
                         const AggregateFrameRows& rows,
                         AggregateFrameSlide& slide, idx_t frame) {
    const auto suffixes = reinterpret_cast<const STATE*>(slide.suffixes);
    const auto targets = reinterpret_cast<STATE*>(slide.targets);
    ResultWriter writer(slide.finalize);
    const bool finalizes = static_cast<bool>(slide.finalize);
    const auto frame_begins = slide.frame_begins;
    const auto frame_ends = slide.frame_ends;
    const auto frame_count = slide.frame_count;
    const auto rows_end = rows.end;
    const auto begin = slide.begin;
    const auto suffix_count = slide.middle - slide.begin;
    STATE rest = *reinterpret_cast<const STATE*>(slide.rest);
    auto end = slide.end;
    for (; frame < frame_count; ++frame) {
      const auto frame_begin = frame_begins[frame];
      const auto frame_end = frame_ends[frame];
      STATE state;
      if (frame_begin >= frame_end) {
        AggregateExecutor::InitializeState<STATE, OP>(state);
      } else {
        if (frame_begin - begin >= suffix_count || frame_end < end ||
            frame_end > rows_end) {
          break;
        }
        UpdateRows<SKIPS>(reader, rows, end, frame_end, rest);
        end = frame_end;
        state = suffixes[frame_begin - begin];
        OP::template Combine<STATE, OP>(rest, state, aggr_input);
      }
      if (finalizes) {
        writer.Write(state, frame);
      } else {
        OP::template Combine<STATE, OP>(state, targets[frame],
                                        *slide.target_input);
      }
    }
    *reinterpret_cast<STATE*>(slide.rest) = rest;
    slide.end = end;
    return frame;
  }

  static bool Run(AggregateInputData& borrower, AggregateInputData& owner,
                  const AggregateFrameRows& rows, data_ptr_t state_p,
                  AggregateFinalizeData& finalize) {
    READER reader(borrower, rows.chunk);
    auto& running = *reinterpret_cast<STATE*>(state_p);
    auto state = rows.filter_mask.CanHaveNull() || reader.SkipsNulls()
                   ? RunRows<true>(reader, rows, running, finalize)
                   : RunRows<false>(reader, rows, running, finalize);
    if constexpr (READER::HAS_STRINGS) {
      __builtin_clear_padding(&running);
      if (IsSame(state, running)) {
        return false;
      }
      AggregateExecutor::InitializeState<STATE, OP>(running);
      OP::template Combine<STATE, OP>(state, running, owner);
      return true;
    } else {
      running = state;
      return false;
    }
  }

  template<bool SKIPS>
  static STATE RunRows(READER& reader, const AggregateFrameRows& rows,
                       STATE state, AggregateFinalizeData& finalize) {
    ResultWriter writer(finalize);
    const auto begin = rows.begin;
    const auto count = rows.end - begin;
    for (idx_t row = 0; row < count; ++row) {
      if (!SKIPS || !Skip(reader, rows, begin + row)) {
        reader.Update(state, row);
      }
      writer.Write(state, row);
    }
    return state;
  }

  static bool Skip(const READER& reader, const AggregateFrameRows& rows,
                   const idx_t row) {
    return !rows.filter_mask.RowIsValid(row) ||
           (OP::IgnoreNull() && reader.IsNull(row - rows.begin));
  }

  template<bool SKIPS>
  static void UpdateRows(READER& reader, const AggregateFrameRows& rows,
                         idx_t begin, const idx_t end, STATE& state) {
    for (; begin < end; ++begin) {
      if (SKIPS && Skip(reader, rows, begin)) {
        continue;
      }
      reader.Update(state, begin - rows.begin);
    }
  }

 public:
  static constexpr AggregateFrameKernels KERNELS{
    Initialize, Update, Combine, Suffixes, Slide, Run, READER::HAS_STRINGS};
};

template<typename OP>
concept AggregateHasPlainState = requires { requires OP::PLAIN_STATE; };

}  // namespace duckdb
