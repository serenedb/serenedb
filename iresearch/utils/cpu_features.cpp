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

#include "iresearch/utils/cpu_features.hpp"

#include <cstdint>
#include <cstdlib>
#include <string_view>

#if defined(__x86_64__)
#include <cpuid.h>
#elif defined(__aarch64__) && defined(__linux__)
#include <sys/auxv.h>
#include <sys/prctl.h>
#endif

namespace irs {

#if defined(__x86_64__)

namespace {

bool HasMicrocodedPdep() noexcept {
  constexpr uint32_t kAmd = 0x68747541;
  constexpr uint32_t kHygon = 0x6f677948;
  constexpr uint32_t kZen3Family = 0x19;
  uint32_t eax = 0;
  uint32_t ebx = 0;
  uint32_t ecx = 0;
  uint32_t edx = 0;
  if (__get_cpuid(0, &eax, &ebx, &ecx, &edx) == 0 ||
      (ebx != kAmd && ebx != kHygon)) {
    return false;
  }
  if (__get_cpuid(1, &eax, &ebx, &ecx, &edx) == 0) {
    return true;
  }
  const uint32_t base = (eax >> 8) & 0xF;
  const uint32_t family = base == 0xF ? base + ((eax >> 20) & 0xFF) : base;
  return family < kZen3Family;
}

}  // namespace
#endif

CpuFeatures DetectCpuFeatures() noexcept {
  CpuFeatures features;
#if defined(__x86_64__)
  __builtin_cpu_init();
  features.avx512 =
    __builtin_cpu_supports("bmi") && __builtin_cpu_supports("bmi2") &&
    __builtin_cpu_supports("lzcnt") && __builtin_cpu_supports("popcnt") &&
    __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512cd") &&
    __builtin_cpu_supports("avx512vl") && __builtin_cpu_supports("avx512bw") &&
    __builtin_cpu_supports("avx512dq");
  features.avx512_vbmi2 = features.avx512 &&
                          __builtin_cpu_supports("avx512vbmi") &&
                          __builtin_cpu_supports("avx512vbmi2");
  features.avx512_vpopcntdq =
    features.avx512 && __builtin_cpu_supports("avx512vpopcntdq");
  features.avx512_vnni =
    features.avx512 && __builtin_cpu_supports("avx512vnni");
  features.fast_pdep = __builtin_cpu_supports("bmi2") && !HasMicrocodedPdep();
#elif defined(__aarch64__) && defined(__linux__)
  features.dotprod = (getauxval(AT_HWCAP) & HWCAP_ASIMDDP) != 0;
  features.sve = (getauxval(AT_HWCAP) & HWCAP_SVE) != 0;
  features.sve2 = features.sve && (getauxval(AT_HWCAP2) & HWCAP2_SVE2) != 0;
  if (features.sve) {
    const int vl = prctl(PR_SVE_GET_VL);
    features.sve_bytes =
      vl > 0 ? static_cast<uint32_t>(vl & PR_SVE_VL_LEN_MASK) : 0;
  }
#endif
  if (const char* level = std::getenv("IRS_SIMD_LEVEL"); level != nullptr) {
    const std::string_view name{level};
    if (name == "baseline") {
      return {};
    }
    if (name == "pdep") {
      return {.fast_pdep = features.fast_pdep};
    }
  }
  return features;
}

#if defined(__x86_64__)
using enum CpuidRegister;
using enum CpuState;
#endif

constinit const RequiredCpuFeature kRequiredCpuFeatures[] = {
#if defined(__x86_64__)
#ifdef __SSE3__
  {"SSE3", 1, kEcx, bit_SSE3},
#endif
#ifdef __SSSE3__
  {"SSSE3", 1, kEcx, bit_SSSE3},
#endif
#ifdef __SSE4_1__
  {"SSE4.1", 1, kEcx, bit_SSE4_1},
#endif
#ifdef __SSE4_2__
  {"SSE4.2", 1, kEcx, bit_SSE4_2},
#endif
#ifdef __POPCNT__
  {"POPCNT", 1, kEcx, bit_POPCNT},
#endif
#ifdef __GCC_HAVE_SYNC_COMPARE_AND_SWAP_16
  {"CMPXCHG16B", 1, kEcx, bit_CMPXCHG16B},
#endif
#ifdef __LAHF_SAHF__
  {"LAHF-SAHF", 0x80000001, kEcx, bit_LAHF_LM},
#endif
#ifdef __PCLMUL__
  {"PCLMULQDQ", 1, kEcx, bit_PCLMULQDQ},
#endif
#ifdef __AES__
  {"AES", 1, kEcx, bit_AES},
#endif
#ifdef __XSAVE__
  {"XSAVE", 1, kEcx, bit_XSAVE},
#endif
#ifdef __AVX__
  {"AVX", 1, kEcx, bit_AVX, kAvx},
#endif
#ifdef __AVX2__
  {"AVX2", 7, kEbx, bit_AVX2, kAvx},
#endif
#ifdef __BMI__
  {"BMI1", 7, kEbx, bit_BMI},
#endif
#ifdef __BMI2__
  {"BMI2", 7, kEbx, bit_BMI2},
#endif
#ifdef __F16C__
  {"F16C", 1, kEcx, bit_F16C, kAvx},
#endif
#ifdef __FMA__
  {"FMA", 1, kEcx, bit_FMA, kAvx},
#endif
#ifdef __LZCNT__
  {"LZCNT", 0x80000001, kEcx, bit_LZCNT},
#endif
#ifdef __MOVBE__
  {"MOVBE", 1, kEcx, bit_MOVBE},
#endif
#ifdef __AVX512F__
  {"AVX512F", 7, kEbx, bit_AVX512F, kAvx512},
#endif
#ifdef __AVX512BW__
  {"AVX512BW", 7, kEbx, bit_AVX512BW, kAvx512},
#endif
#ifdef __AVX512CD__
  {"AVX512CD", 7, kEbx, bit_AVX512CD, kAvx512},
#endif
#ifdef __AVX512DQ__
  {"AVX512DQ", 7, kEbx, bit_AVX512DQ, kAvx512},
#endif
#ifdef __AVX512VL__
  {"AVX512VL", 7, kEbx, bit_AVX512VL, kAvx512},
#endif
#ifdef __AVX512VBMI__
  {"AVX512VBMI", 7, kEcx, bit_AVX512VBMI, kAvx512},
#endif
#ifdef __AVX512VBMI2__
  {"AVX512VBMI2", 7, kEcx, bit_AVX512VBMI2, kAvx512},
#endif
#elif defined(__aarch64__) && defined(__linux__)
#ifdef __ARM_FEATURE_CRC32
  {"CRC32", HWCAP_CRC32},
#endif
#ifdef __ARM_FEATURE_AES
  {"AES", HWCAP_AES},
  {"PMULL", HWCAP_PMULL},
#endif
#ifdef __ARM_FEATURE_SHA2
  {"SHA1", HWCAP_SHA1},
  {"SHA2", HWCAP_SHA2},
#endif
#ifdef __ARM_FEATURE_ATOMICS
  {"LSE", HWCAP_ATOMICS},
#endif
#ifdef __ARM_FEATURE_QRDMX
  {"RDM", HWCAP_ASIMDRDM},
#endif
#ifdef __ARM_FEATURE_DOTPROD
  {"DOTPROD", HWCAP_ASIMDDP},
#endif
#ifdef __ARM_FEATURE_FP16_SCALAR_ARITHMETIC
  {"FP16", HWCAP_FPHP},
#endif
#ifdef __ARM_FEATURE_FP16_VECTOR_ARITHMETIC
  {"ASIMDHP", HWCAP_ASIMDHP},
#endif
#ifdef __ARM_FEATURE_RCPC
  {"RCPC", HWCAP_LRCPC},
#endif
#endif
  {},
};

}  // namespace irs
