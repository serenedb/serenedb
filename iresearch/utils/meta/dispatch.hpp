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
#include <magic_enum/magic_enum.hpp>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"

namespace irs {

template<auto First, auto... Rest>
struct Axis {
  using Key = decltype(First);
  static constexpr std::array<Key, 1 + sizeof...(Rest)> kKeys{First, Rest...};

  template<Key K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    return std::forward<F>(f).template operator()<K>();
  }
};

struct BoolAxis : Axis<true, false> {
  static constexpr bool Of(bool value) noexcept { return value; }
};

template<auto Values, typename = std::make_index_sequence<Values.size()>>
struct ArrayAxis;

template<auto Values, size_t... I>
struct ArrayAxis<Values, std::index_sequence<I...>> : Axis<Values[I]...> {
  using Key = typename Axis<Values[I]...>::Key;

  static constexpr Key Of(Key value) noexcept { return value; }
};

inline constexpr size_t kAnyArity = 0;

template<size_t Max, size_t Min>
consteval auto ArityKeys() {
  static_assert(Min != kAnyArity && Min <= Max);
  std::array<size_t, Max - Min + 2> keys{};
  for (size_t i = 0; i + 1 < keys.size(); ++i) {
    keys[i] = Max - i;
  }
  keys.back() = kAnyArity;
  return keys;
}

template<size_t Max, size_t Min>
struct ArityAxis : ArrayAxis<ArityKeys<Max, Min>()> {
  static constexpr size_t Of(size_t count) noexcept {
    SDB_ASSERT(count != kAnyArity);
    return count;
  }

  static constexpr bool Matches(size_t count, size_t key) noexcept {
    return key != kAnyArity ? count == key : count < Min || Max < count;
  }
};

template<typename Enum>
using EnumAxis = ArrayAxis<magic_enum::enum_values<Enum>()>;

template<auto Id, typename T>
struct TypeEntry {
  static constexpr auto kId = Id;
  using Type = T;
};

template<typename... Entries>
struct TypeAxis : Axis<Entries::kId...> {
  using Key = typename Axis<Entries::kId...>::Key;

  template<typename... More>
  using With = TypeAxis<Entries..., More...>;
  template<typename Other>
  using Join = typename Other::template With<Entries...>;

  static constexpr Key Of(Key key) noexcept { return key; }

  static constexpr bool Contains(Key key) noexcept {
    return ((key == Entries::kId) || ...);
  }

  template<Key K>
  static constexpr size_t kIndexOf = [] {
    size_t at = 0;
    while (TypeAxis::kKeys[at] != K) {
      ++at;
    }
    return at;
  }();
  template<Key K>
  using TypeOf = typename Entries...[kIndexOf<K>] ::Type;

  template<Key K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    if constexpr (requires { f.template operator()<TypeOf<K>, K>(); }) {
      return std::forward<F>(f).template operator()<TypeOf<K>, K>();
    } else {
      return std::forward<F>(f).template operator()<TypeOf<K>>();
    }
  }

  template<typename F>
  static constexpr void ForEach(F&& f) {
    (f.template operator()<typename Entries::Type, Entries::kId>(), ...);
  }

  template<size_t I = 0, typename F, typename Otherwise>
  IRS_FORCE_INLINE static auto Dispatch(Key key, F&& f, Otherwise&& otherwise) {
    if constexpr (I == sizeof...(Entries)) {
      return otherwise();
    } else {
      constexpr auto kKey = TypeAxis::kKeys[I];
      if (key == kKey) {
        return f.template operator()<kKey>();
      }
      return Dispatch<I + 1>(key, f, otherwise);
    }
  }
};

template<typename T>
struct AxisFor;

template<>
struct AxisFor<bool> {
  using Type = BoolAxis;
};

template<typename T>
struct AxisFor<T*> {
  using Type = BoolAxis;
};

template<typename E>
  requires std::is_enum_v<E>
struct AxisFor<E> {
  using Type = EnumAxis<E>;
};

template<typename T>
using AxisOf = typename AxisFor<std::remove_cvref_t<T>>::Type;

template<typename A>
concept DispatchAxis = requires { A::kKeys; };

template<typename A, auto K>
struct Pin {
  using Axis = A;
  static constexpr typename A::Key kKey = K;
};

template<typename... Ps>
struct Pins {
  template<typename A>
  static constexpr bool kHas = (std::is_same_v<A, typename Ps::Axis> || ...);

  template<typename A>
  static consteval typename A::Key KeyOf() {
    static_assert(kHas<A>);
    return Find<A, Ps...>();
  }

  template<typename A>
  static consteval bool Pinned(typename A::Key key) {
    if constexpr (kHas<A>) {
      return KeyOf<A>() == key;
    } else {
      return false;
    }
  }

 private:
  template<typename A, typename P, typename... Rest>
  static consteval typename A::Key Find() {
    if constexpr (std::is_same_v<A, typename P::Axis>) {
      return P::kKey;
    } else {
      return Find<A, Rest...>();
    }
  }
};

using NoPins = Pins<>;

template<typename T>
inline constexpr bool kIsPins = false;

template<typename... Ps>
inline constexpr bool kIsPins<Pins<Ps...>> = true;

template<typename P, typename... As>
using Restrict = Pins<Pin<As, P::template KeyOf<As>()>...>;

namespace dispatch {

template<typename A, typename Value>
constexpr bool Matches(Value value, typename A::Key key) noexcept {
  if constexpr (requires { A::Matches(value, key); }) {
    return A::Matches(value, key);
  } else {
    return value == key;
  }
}

template<typename A, size_t I, typename Value, typename F>
IRS_FORCE_INLINE decltype(auto) KeyAt(Value key, F& f) {
  constexpr auto kKey = A::kKeys[I];
  if constexpr (I + 1 == A::kKeys.size()) {
    SDB_ASSERT(Matches<A>(key, kKey));
    return f.template operator()<kKey>();
  } else {
    if (key == kKey) {
      return f.template operator()<kKey>();
    }
    return KeyAt<A, I + 1>(key, f);
  }
}

template<typename Acc, typename... As>
struct PinsOf;

template<typename... Ps>
struct PinsOf<Pins<Ps...>> {
  template<size_t I, typename Tuple, typename F>
  IRS_FORCE_INLINE static decltype(auto) Run(const Tuple&, F& f) {
    return f.template operator()<Pins<Ps...>>();
  }
};

}  // namespace dispatch

template<typename A, typename P = NoPins, typename Selector, typename F>
IRS_FORCE_INLINE decltype(auto) ResolveKey(
  [[maybe_unused]] const Selector& selector, F&& f) {
  if constexpr (P::template kHas<A>) {
    constexpr auto kKey = P::template KeyOf<A>();
    SDB_ASSERT(dispatch::Matches<A>(A::Of(selector), kKey));
    return std::forward<F>(f).template operator()<kKey>();
  } else if constexpr (requires { A::Dispatch(A::Of(selector), f); }) {
    return A::Dispatch(A::Of(selector), f);
  } else {
    return dispatch::KeyAt<A, 0>(A::Of(selector), f);
  }
}

template<DispatchAxis A, typename P = NoPins, typename Selector, typename F>
IRS_FORCE_INLINE decltype(auto) Resolve(const Selector& selector, F&& f) {
  return ResolveKey<A, P>(
    selector, [&]<typename A::Key K> IRS_FORCE_INLINE -> decltype(auto) {
      return A::template Call<K>(f);
    });
}

template<DispatchAxis A, typename Selector, typename F, typename Otherwise>
IRS_FORCE_INLINE auto ResolveOr(const Selector& selector, F&& f,
                                Otherwise&& otherwise) {
  auto call = [&]<typename A::Key K> IRS_FORCE_INLINE -> decltype(auto) {
    return A::template Call<K>(f);
  };
  return A::Dispatch(A::Of(selector), call, otherwise);
}

template<typename P = NoPins, typename Selector, typename F>
  requires kIsPins<P>
IRS_FORCE_INLINE decltype(auto) Resolve(const Selector& selector, F&& f) {
  return Resolve<AxisOf<Selector>, P>(selector, std::forward<F>(f));
}

namespace dispatch {

template<typename... Ps, typename A, typename... As>
struct PinsOf<Pins<Ps...>, A, As...> {
  template<size_t I, typename Tuple, typename F>
  IRS_FORCE_INLINE static decltype(auto) Run(const Tuple& selectors, F& f) {
    return ResolveKey<A>(
      std::get<I>(selectors),
      [&]<typename A::Key K> IRS_FORCE_INLINE -> decltype(auto) {
        return PinsOf<Pins<Ps..., Pin<A, K>>, As...>::template Run<I + 1>(
          selectors, f);
      });
  }
};

}  // namespace dispatch

template<typename Base, typename... As, typename... Selectors, typename F>
IRS_FORCE_INLINE decltype(auto) ResolvePinsFrom(
  const std::tuple<Selectors...>& selectors, F&& f) {
  static_assert(sizeof...(As) == sizeof...(Selectors));
  return dispatch::PinsOf<Base, As...>::template Run<0>(selectors, f);
}

template<typename... As, typename... Selectors, typename F>
IRS_FORCE_INLINE decltype(auto) ResolvePins(
  const std::tuple<Selectors...>& selectors, F&& f) {
  return ResolvePinsFrom<NoPins, As...>(selectors, std::forward<F>(f));
}

namespace dispatch {

template<size_t I, bool... Known, size_t N, typename F>
IRS_FORCE_INLINE decltype(auto) FlagsFrom(const bool (&flags)[N], F& f) {
  if constexpr (I == N) {
    return f.template operator()<Known...>();
  } else {
    return flags[I] ? FlagsFrom<I + 1, Known..., true>(flags, f)
                    : FlagsFrom<I + 1, Known..., false>(flags, f);
  }
}

}  // namespace dispatch

template<size_t N, typename F>
IRS_FORCE_INLINE decltype(auto) ResolveFlags(const bool (&flags)[N], F&& f) {
  return dispatch::FlagsFrom<0>(flags, f);
}

#define IRS_DISPATCH_CASE(V)                                      \
  case (V):                                                       \
    if constexpr ((V) < N) {                                      \
      return std::forward<Func>(func).template operator()<(V)>(); \
    }                                                             \
    break;
#define IRS_DISPATCH_CASES4(V) \
  IRS_DISPATCH_CASE(V)         \
  IRS_DISPATCH_CASE(V + 1)     \
  IRS_DISPATCH_CASE(V + 2)     \
  IRS_DISPATCH_CASE(V + 3)
#define IRS_DISPATCH_CASES16(V) \
  IRS_DISPATCH_CASES4(V)        \
  IRS_DISPATCH_CASES4(V + 4)    \
  IRS_DISPATCH_CASES4(V + 8)    \
  IRS_DISPATCH_CASES4(V + 12)
#define IRS_DISPATCH_CASES64(V) \
  IRS_DISPATCH_CASES16(V)       \
  IRS_DISPATCH_CASES16(V + 16)  \
  IRS_DISPATCH_CASES16(V + 32)  \
  IRS_DISPATCH_CASES16(V + 48)

template<uint32_t N, typename = std::make_integer_sequence<uint32_t, N>>
struct ByteKeys;

template<uint32_t N, uint32_t... V>
struct ByteKeys<N, std::integer_sequence<uint32_t, V...>> : Axis<V...> {};

template<uint32_t N>
struct ByteAxis : ByteKeys<N> {
  static_assert(N <= 256);

  static constexpr uint32_t Of(uint32_t value) noexcept {
    SDB_ASSERT(value < N);
    return value;
  }

  template<typename Func>
  IRS_FORCE_INLINE static decltype(auto) Dispatch(uint32_t value, Func&& func) {
    switch (value) {
      IRS_DISPATCH_CASES64(0)
      IRS_DISPATCH_CASES64(64)
      IRS_DISPATCH_CASES64(128)
      IRS_DISPATCH_CASES64(192)
    }
    SDB_UNREACHABLE();
  }
};

#undef IRS_DISPATCH_CASES64
#undef IRS_DISPATCH_CASES16
#undef IRS_DISPATCH_CASES4
#undef IRS_DISPATCH_CASE

}  // namespace irs
