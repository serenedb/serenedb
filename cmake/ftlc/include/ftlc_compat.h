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

#include <sys/syscall.h>
#include <sys/types.h>

#ifndef SYS_mbind
#define SYS_mbind 237
#endif
#ifndef SYS_set_mempolicy
#define SYS_set_mempolicy 238
#endif
#ifndef SYS_preadv
#define SYS_preadv 295
#endif
#ifndef SYS_pwritev
#define SYS_pwritev 296
#endif
#ifndef SYS_rt_tgsigqueueinfo
#define SYS_rt_tgsigqueueinfo 297
#endif
#ifndef SYS_preadv2
#define SYS_preadv2 327
#endif

#ifndef __ASSEMBLER__
#ifdef __cplusplus
extern "C" {
#endif
struct iovec;
ssize_t preadv(int fd, const struct iovec* iov, int count, off_t offset);
ssize_t pwritev(int fd, const struct iovec* iov, int count, off_t offset);
#ifdef __cplusplus
}
#endif
#endif

#ifdef __cplusplus

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>
#include <version>

namespace ftlc_compat {

template<typename V>
struct LaneOf {
  using Type = std::remove_cvref_t<decltype(std::declval<V&>()[0])>;
};

template<typename V>
  requires std::is_arithmetic_v<V>
struct LaneOf<V> {
  using Type = V;
};

template<typename V>
using Lane = typename LaneOf<std::remove_cvref_t<V>>::Type;

template<typename V, typename F>
constexpr V Each(V a, F f) noexcept {
  if constexpr (std::is_arithmetic_v<V>) {
    return static_cast<V>(f(a, 0));
  } else {
    for (size_t i = 0; i != sizeof(V) / sizeof(Lane<V>); ++i) {
      a[i] = static_cast<Lane<V>>(f(a[i], i));
    }
    return a;
  }
}

template<typename V>
constexpr Lane<V> At(const V& v, size_t i) noexcept {
  if constexpr (std::is_arithmetic_v<V>) {
    return v;
  } else {
    return v[i];
  }
}

template<typename V, typename F>
constexpr Lane<V> Fold(const V& v, F f) noexcept {
  Lane<V> result = v[0];
  for (size_t i = 1; i != sizeof(V) / sizeof(Lane<V>); ++i) {
    result = static_cast<Lane<V>>(f(result, v[i]));
  }
  return result;
}

template<typename V>
constexpr Lane<V> ReduceAdd(const V& v) noexcept {
  return Fold(v, [](auto a, auto b) { return a + b; });
}

template<typename V>
constexpr Lane<V> ReduceOr(const V& v) noexcept {
  return Fold(v, [](auto a, auto b) { return a | b; });
}

template<typename V>
constexpr Lane<V> ReduceMin(const V& v) noexcept {
  return Fold(v, [](auto a, auto b) { return b < a ? b : a; });
}

template<typename V>
constexpr Lane<V> ReduceMax(const V& v) noexcept {
  return Fold(v, [](auto a, auto b) { return a < b ? b : a; });
}

template<typename V>
constexpr V Min(V a, V b) noexcept {
  return Each(a, [&](auto x, size_t i) { return At(b, i) < x ? At(b, i) : x; });
}

template<typename V>
constexpr V Max(V a, V b) noexcept {
  return Each(a, [&](auto x, size_t i) { return x < At(b, i) ? At(b, i) : x; });
}

template<typename V>
constexpr V Maximum(V a, V b) noexcept {
  return Each(a, [&](auto x, size_t i) {
    const auto y = At(b, i);
    if (x != x || y != y) {
      return x + y;
    }
    if (x == y) {
      return std::signbit(x) ? y : x;
    }
    return x < y ? y : x;
  });
}

template<typename V>
constexpr V Abs(V a) noexcept {
  return Each(a, [](auto x, size_t) { return x < 0 ? -x : x; });
}

template<typename V>
constexpr V Fma(V a, V b, V c) noexcept {
  return Each(
    a, [&](auto x, size_t i) { return std::fma(x, At(b, i), At(c, i)); });
}

template<typename V>
constexpr V Popcount(V a) noexcept {
  return Each(a, [](auto x, size_t) {
    return __builtin_popcountll(
      static_cast<std::make_unsigned_t<decltype(x)>>(x));
  });
}

template<typename V>
constexpr V SubSat(V a, V b) noexcept {
  static_assert(std::is_unsigned_v<Lane<V>>);
  return Each(a, [&](auto x, size_t i) {
    return x < At(b, i) ? decltype(x){0}
                        : static_cast<decltype(x)>(x - At(b, i));
  });
}

template<typename V>
constexpr V Fshr(V high, V low, V shift) noexcept {
  static_assert(std::is_unsigned_v<Lane<V>>);
  return Each(high, [&](auto x, size_t i) {
    constexpr unsigned kBits = 8 * sizeof(x);
    const unsigned by = At(shift, i) % kBits;
    return by == 0 ? At(low, i)
                   : static_cast<decltype(x)>((x << (kBits - by)) |
                                              (At(low, i) >> by));
  });
}

}  // namespace ftlc_compat

#define __builtin_stack_address() __builtin_frame_address(0)
#define __builtin_reduce_add(...) ::ftlc_compat::ReduceAdd(__VA_ARGS__)
#define __builtin_reduce_or(...) ::ftlc_compat::ReduceOr(__VA_ARGS__)
#define __builtin_reduce_min(...) ::ftlc_compat::ReduceMin(__VA_ARGS__)
#define __builtin_reduce_max(...) ::ftlc_compat::ReduceMax(__VA_ARGS__)
#define __builtin_elementwise_min(...) ::ftlc_compat::Min(__VA_ARGS__)
#define __builtin_elementwise_max(...) ::ftlc_compat::Max(__VA_ARGS__)
#define __builtin_elementwise_maximum(...) ::ftlc_compat::Maximum(__VA_ARGS__)
#define __builtin_elementwise_abs(...) ::ftlc_compat::Abs(__VA_ARGS__)
#define __builtin_elementwise_fma(...) ::ftlc_compat::Fma(__VA_ARGS__)
#define __builtin_elementwise_nearbyint(value) \
  ::ftlc_compat::Each((value), [](auto x, size_t) { return std::nearbyint(x); })
#define __builtin_nontemporal_store(value, ptr) (*(ptr) = (value))
#define __builtin_elementwise_popcount(...) ::ftlc_compat::Popcount(__VA_ARGS__)
#define __builtin_elementwise_sub_sat(...) ::ftlc_compat::SubSat(__VA_ARGS__)
#define __builtin_elementwise_fshr(...) ::ftlc_compat::Fshr(__VA_ARGS__)

#endif
