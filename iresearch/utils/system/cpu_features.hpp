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

#include <cstdint>
#include <string_view>

#if defined(__x86_64__)
#define IRS_AVX512_FEATURES \
  "bmi,bmi2,lzcnt,popcnt,avx512f,avx512cd,avx512vl,avx512bw,avx512dq"
#define IRS_TARGET_AVX512 __attribute__((target(IRS_AVX512_FEATURES)))
#define IRS_TARGET_AVX512_VBMI2 \
  __attribute__((target(IRS_AVX512_FEATURES ",avx512vbmi,avx512vbmi2")))
#define IRS_TARGET_AVX512_VPOPCNTDQ \
  __attribute__((target(IRS_AVX512_FEATURES ",avx512vpopcntdq")))
#define IRS_TARGET_AVX512_VNNI \
  __attribute__((target(IRS_AVX512_FEATURES ",avx512vnni")))
#define IRS_TARGET_AVX512_IFMA \
  __attribute__((target(IRS_AVX512_FEATURES ",avx512ifma")))
#define IRS_TARGET_AVX512_VAES \
  __attribute__((target(IRS_AVX512_FEATURES ",vaes")))
#else
#define IRS_TARGET_AVX512
#define IRS_TARGET_AVX512_VBMI2
#define IRS_TARGET_AVX512_VPOPCNTDQ
#define IRS_TARGET_AVX512_VNNI
#define IRS_TARGET_AVX512_IFMA
#define IRS_TARGET_AVX512_VAES
#endif

#if defined(__aarch64__)
#define IRS_TARGET_DOTPROD __attribute__((target("dotprod")))
#if !defined(__ARM_FEATURE_DOTPROD)
#define IRS_DOTPROD_DISPATCH 1
#endif
#define IRS_TARGET_I8MM __attribute__((target("i8mm")))
#define IRS_TARGET_SVE __attribute__((target("sve")))
#else
#define IRS_TARGET_DOTPROD
#endif

namespace irs {

struct CpuFeatures {
  bool avx512 = false;
  bool avx512_vbmi2 = false;
  bool avx512_vpopcntdq = false;
  bool avx512_bitalg = false;
  bool avx512_vnni = false;
  bool avx512_vaes = false;
  bool avx512_ifma = false;
  bool dotprod = false;
  bool i8mm = false;
  bool sve = false;
  bool sve2 = false;
  uint32_t sve_bytes = 0;
};

extern CpuFeatures gCpuFeatures;

#if defined(__linux__)
CpuFeatures DetectCpuFeatures(const long* startup_stack) noexcept;
#endif

inline bool HasAvx512() noexcept { return gCpuFeatures.avx512; }

template<typename F>
IRS_TARGET_AVX512 auto CallAvx512(const F& f) {
  return f();
}

template<typename F>
auto WithAvx512(const F& f) {
  return HasAvx512() ? CallAvx512(f) : f();
}

inline bool HasAvx512Vbmi2() noexcept { return gCpuFeatures.avx512_vbmi2; }

inline bool HasAvx512Vpopcntdq() noexcept {
  return gCpuFeatures.avx512_vpopcntdq;
}

inline bool HasAvx512Vnni() noexcept { return gCpuFeatures.avx512_vnni; }

inline bool HasAvx512Vaes() noexcept { return gCpuFeatures.avx512_vaes; }

inline bool HasAvx512Ifma() noexcept { return gCpuFeatures.avx512_ifma; }

inline bool HasDotprod() noexcept { return gCpuFeatures.dotprod; }

inline bool HasI8mm() noexcept { return gCpuFeatures.i8mm; }

inline bool HasSve() noexcept { return gCpuFeatures.sve; }

inline bool HasSve2() noexcept { return gCpuFeatures.sve2; }

#if defined(__x86_64__)
enum class CpuidRegister : uint8_t {
  kEax,
  kEbx,
  kEcx,
  kEdx,
};

enum class CpuState : uint8_t {
  kNone,
  kAvx,
  kAvx512,
};

struct RequiredCpuFeature {
  const char* name = nullptr;
  uint32_t leaf = 0;
  CpuidRegister reg = CpuidRegister::kEax;
  uint32_t mask = 0;
  CpuState state = CpuState::kNone;
};
#elif defined(__aarch64__) && defined(__linux__)
struct RequiredCpuFeature {
  const char* name = nullptr;
  uint64_t mask = 0;
};
#else
struct RequiredCpuFeature {
  const char* name = nullptr;
};
#endif

extern const RequiredCpuFeature kRequiredCpuFeatures[];

}  // namespace irs
