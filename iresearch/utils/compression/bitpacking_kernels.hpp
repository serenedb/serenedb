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

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace duckdb {
namespace bitpacking {

template<bool FRAME, typename T, uint32_t LANES, uint32_t COUNT>
IRS_FORCE_INLINE void StoreLanes(const irs::simd::Vec<T, LANES>& lanes,
                                 T* IRS_RESTRICT out, T frame) {
  irs::simd::Vec<T, LANES> values = lanes;
  if constexpr (FRAME) {
    values += frame;
  }
  std::memcpy(out, &values, COUNT * sizeof(T));
}

constexpr idx_t StepsTouched(idx_t bytes, idx_t step) {
  return (bytes + step - 1) / step;
}

template<uint32_t VECTORS>
inline constexpr int UNROLLED = VECTORS < 4 ? 4 / VECTORS : 1;

template<uint32_t WIDTH, typename T, bool FRAME, irs::bitpack::Reads READS,
         uint32_t VALUES>
IRS_FORCE_INLINE void UnpackStep(const_data_ptr_t IRS_RESTRICT in,
                                 T* IRS_RESTRICT out, T frame) {
  irs::bitpack::UnpackStep<WIDTH, T, READS, VALUES>(
    in, [&]<uint32_t FIRST>(const auto& lanes) IRS_FORCE_INLINE {
      constexpr uint32_t LANES = sizeof(lanes) / sizeof(T);
      StoreLanes<FRAME, T, LANES, std::min(LANES, VALUES - FIRST)>(
        lanes, out + FIRST, frame);
    });
}

template<uint32_t WIDTH, typename T, bool FRAME>
IRS_FORCE_INLINE void UnpackWindows(const_data_ptr_t IRS_RESTRICT in,
                                    T* IRS_RESTRICT out, idx_t from,
                                    idx_t count, T frame) {
  constexpr uint32_t WINDOW = irs::bitpack::kWindow;
  for (idx_t i = from / WINDOW; i < count / WINDOW; i++) {
    UnpackStep<WIDTH, T, FRAME, irs::bitpack::Reads::kOwn, WINDOW>(
      in + i * WIDTH, out + i * WINDOW, frame);
  }
}

template<typename F>
IRS_FORCE_INLINE void WithFrame(bool frame, F&& unpack) {
  if (frame) {
    unpack.template operator()<true>();
  } else {
    unpack.template operator()<false>();
  }
}

template<uint32_t WIDTH, typename T>
void UnpackBuffer(const_data_ptr_t IRS_RESTRICT in, T* IRS_RESTRICT out,
                  idx_t count, T frame) {
  namespace bp = irs::bitpack;
  if constexpr (WIDTH == 0) {
    std::fill_n(out, count, frame);
  } else if constexpr (WIDTH == 8 * sizeof(T)) {
    std::memcpy(out, in, count * sizeof(T));
    if (frame) {
      for (idx_t i = 0; i < count; i++) {
        out[i] = static_cast<T>(out[i] + frame);
      }
    }
  } else {
    constexpr idx_t VALUES = bp::kGroup;
    constexpr idx_t BYTES = VALUES * WIDTH / 8;
    constexpr auto REACH = bp::ReachOf<WIDTH, T, bp::Reads::kAround>();
    constexpr idx_t FRONT = StepsTouched(REACH.before, BYTES);
    constexpr idx_t BACK = StepsTouched(REACH.past, BYTES);
    const idx_t groups = count / VALUES;
    const idx_t around = groups - std::min(groups, BACK);
    WithFrame(frame != 0, [&]<bool FRAME>() IRS_FORCE_INLINE {
      const auto unpack = [&]<bp::Reads READS>(idx_t i) IRS_FORCE_INLINE {
        UnpackStep<WIDTH, T, FRAME, READS, VALUES>(in + i * BYTES,
                                                   out + i * VALUES, frame);
      };
      idx_t i = 0;
      if constexpr (FRONT != 0) {
        for (; i < std::min(groups, FRONT); i++) {
          unpack.template operator()<bp::Reads::kOwn>(i);
        }
      }
#pragma clang loop unroll_count(UNROLLED<bp::kGroup / bp::kLaneCount<T>>)
      for (; i < around; i++) {
        unpack.template operator()<bp::Reads::kAround>(i);
      }
      if constexpr (BACK != 0) {
        for (; i < groups; i++) {
          unpack.template operator()<bp::Reads::kOwn>(i);
        }
      }
      UnpackWindows<WIDTH, T, FRAME>(in, out, groups * VALUES, count, frame);
    });
  }
}

template<uint32_t WIDTH, typename T>
void UnpackGroup(const_data_ptr_t IRS_RESTRICT in, T* IRS_RESTRICT out) {
  constexpr uint32_t VALUES = irs::bitpack::kGroup;
  if constexpr (WIDTH == 0) {
    std::fill_n(out, VALUES, T(0));
  } else if constexpr (WIDTH == 8 * sizeof(T)) {
    __builtin_memcpy_inline(out, in, VALUES * sizeof(T));
  } else {
    UnpackStep<WIDTH, T, false, irs::bitpack::Reads::kOwn, VALUES>(in, out,
                                                                   T(0));
  }
}

template<uint32_t WIDTH, typename T>
void PackBuffer(const T* IRS_RESTRICT in, data_ptr_t IRS_RESTRICT out,
                idx_t count) {
  namespace bp = irs::bitpack;
  if constexpr (WIDTH == 8 * sizeof(T)) {
    std::memcpy(out, in, count * sizeof(T));
  } else if constexpr (WIDTH != 0) {
    constexpr idx_t VALUES = bp::kGroup;
    constexpr idx_t BYTES = VALUES * WIDTH / 8;
    constexpr idx_t BACK = StepsTouched(bp::kPackPast<WIDTH>, BYTES);
    const idx_t groups = count / VALUES;
    idx_t i = 0;
#pragma clang loop unroll_count(UNROLLED<bp::kGroup / bp::kPackValues<WIDTH>>)
    for (; i < groups - std::min(groups, BACK); i++) {
      bp::PackGroup<WIDTH, T, false>(in + i * VALUES, out + i * BYTES);
    }
    if constexpr (BACK != 0) {
      for (; i < groups; i++) {
        bp::PackGroup<WIDTH, T, true>(in + i * VALUES, out + i * BYTES);
      }
    }
  }
}

#if defined(__x86_64__)
template<uint32_t WIDTH, typename T, bool FRAME, bool OWN, uint32_t VALUES>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 void UnpackStepWide(
  const_data_ptr_t IRS_RESTRICT in, T* IRS_RESTRICT out, T frame) {
  using Lanes = irs::bitpack::WideLanes<T>;
  irs::bitpack::UnpackWideStep<WIDTH, T, VALUES, OWN>(
    in, [&]<uint32_t FIRST>(const Lanes& lanes)
          IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
            constexpr uint32_t LANES = sizeof(lanes) / sizeof(T);
            StoreLanes<FRAME, T, LANES, std::min(LANES, VALUES - FIRST)>(
              lanes, out + FIRST, frame);
          });
}

template<uint32_t WIDTH, typename T>
IRS_TARGET_AVX512_VBMI2 void UnpackGroupWide(const_data_ptr_t IRS_RESTRICT in,
                                             T* IRS_RESTRICT out) {
  UnpackStepWide<WIDTH, T, false, true, irs::bitpack::kGroup>(in, out, T(0));
}

template<uint32_t WIDTH, typename T>
IRS_TARGET_AVX512_VBMI2 void UnpackBufferWide(const_data_ptr_t IRS_RESTRICT in,
                                              T* IRS_RESTRICT out, idx_t count,
                                              T frame) {
  namespace bp = irs::bitpack;
  constexpr uint32_t VALUES = bp::kWideStep<T>;
  constexpr idx_t BYTES = VALUES * WIDTH / 8;
  constexpr idx_t EXACT = StepsTouched(bp::kWidePast<WIDTH, T, VALUES>, BYTES);
  const idx_t steps = count / VALUES;
  const auto unpack =
    [&]<bool FRAME>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
      idx_t i = 0;
#pragma clang loop unroll_count( \
  UNROLLED<bp::kWideStep<T> / bp::kLaneCount<T, bp::kWideBytes>>)
      for (; i < steps - std::min(steps, EXACT); i++) {
        UnpackStepWide<WIDTH, T, FRAME, false, VALUES>(in + i * BYTES,
                                                       out + i * VALUES, frame);
      }
      if constexpr (EXACT != 0) {
        for (; i < steps; i++) {
          UnpackStepWide<WIDTH, T, FRAME, true, VALUES>(
            in + i * BYTES, out + i * VALUES, frame);
        }
      }
      idx_t done = steps * VALUES;
      if constexpr (VALUES > bp::kGroup) {
        if (count - done >= bp::kGroup) {
          UnpackStepWide<WIDTH, T, FRAME, true, bp::kGroup>(in + steps * BYTES,
                                                            out + done, frame);
          done += bp::kGroup;
        }
      }
      UnpackWindows<WIDTH, T, FRAME>(in, out, done, count, frame);
    };
  if (frame != 0) {
    unpack.template operator()<true>();
  } else {
    unpack.template operator()<false>();
  }
}

template<uint32_t WIDTH, typename T>
IRS_TARGET_AVX512_VBMI2 void PackBufferWide(const T* IRS_RESTRICT in,
                                            data_ptr_t IRS_RESTRICT out,
                                            idx_t count) {
  namespace bp = irs::bitpack;
  constexpr uint32_t LANES = bp::kPackWideValues<WIDTH>;
  constexpr uint32_t VALUES = std::max(bp::kGroup, LANES);
  constexpr idx_t BYTES = VALUES * WIDTH / 8;
  const idx_t steps = count / VALUES;
#pragma clang loop unroll_count( \
  UNROLLED<std::max(1U, bp::kGroup / bp::kPackWideValues<WIDTH>)>)
  for (idx_t i = 0; i < steps; i++) {
    [&]<uint32_t... V>(std::integer_sequence<uint32_t, V...>)
      IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        (bp::PackWideStep<WIDTH, T>(in + i * VALUES + V * LANES,
                                    out + i * BYTES + V * LANES * WIDTH / 8),
         ...);
      }(std::make_integer_sequence<uint32_t, VALUES / LANES>{});
  }
  if constexpr (VALUES > bp::kGroup) {
    if (count % VALUES != 0) {
      bp::PackGroup<WIDTH, T, true>(in + steps * VALUES, out + steps * BYTES);
    }
  }
}
#endif

template<typename T, bool AVX512, uint32_t WIDTH>
consteval Kernels<T> KernelsOf() {
#if defined(__x86_64__)
  if constexpr (AVX512 && 0 < WIDTH && WIDTH < 8 * sizeof(T)) {
    return {&UnpackBufferWide<WIDTH, T>, &UnpackGroupWide<WIDTH, T>,
            &PackBufferWide<WIDTH, T>};
  }
#endif
  return {&UnpackBuffer<WIDTH, T>, &UnpackGroup<WIDTH, T>,
          &PackBuffer<WIDTH, T>};
}

template<typename T, bool AVX512>
inline constexpr auto KERNELS_OF =
  []<uint32_t... WIDTH>(std::integer_sequence<uint32_t, WIDTH...>) {
    return std::array<Kernels<T>, sizeof...(WIDTH)>{
      KernelsOf<T, AVX512, WIDTH>()...};
  }(std::make_integer_sequence<uint32_t, 8 * sizeof(T) + 1>{});

template<typename T>
const Kernels<T>* const KERNELS =
  irs::HasAvx512Vbmi2() ? KERNELS_OF<T, true>.data()
                        : KERNELS_OF<T, false>.data();

}  // namespace bitpacking
}  // namespace duckdb
