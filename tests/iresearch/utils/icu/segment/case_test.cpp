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

#include <gtest/gtest.h>
#include <util/utf.h>

#include "iresearch/utils/icu/segment/case.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace {

using irs::analysis::casing::CaseConvertTermViewAscii;
using irs::analysis::casing::CaseConvertTermViewUtf8;
using irs::analysis::casing::CaseConvertUtf8;
using irs::analysis::casing::CaseConvertUtf8Bound;
using irs::analysis::casing::kCasedLeads;
using irs::analysis::classify::HasLead;

template<bool ToLower>
std::string Reference(std::string_view in) {
  std::string out;
  const auto* it = reinterpret_cast<const irs::byte_type*>(in.data());
  const auto* end = it + in.size();
  while (it != end) {
    const auto* start = it;
    uint32_t cp = irs::utf8_utils::ToChar32(it, end);
    if (cp > re2::Runemax) {
      out.append(reinterpret_cast<const char*>(start),
                 static_cast<size_t>(it - start));
      continue;
    }
    const re2::Rune rune = ToLower ? irs::utf8_utils::CharToLowerSimple(cp)
                                   : irs::utf8_utils::CharToUpperSimple(cp);
    char buf[re2::UTFmax];
    out.append(buf, re2::runetochar(buf, &rune));
  }
  return out;
}

template<bool ToLower>
std::string Convert(std::string_view in) {
  std::string out(CaseConvertUtf8Bound(in.size()), '\xAA');
  const auto n =
    CaseConvertUtf8<ToLower>(in, reinterpret_cast<irs::byte_type*>(out.data()));
  EXPECT_LE(n, out.size()) << in;
  out.resize(n);
  return out;
}

void Check(std::string_view in) {
  ASSERT_EQ(Reference<true>(in), Convert<true>(in)) << in;
  ASSERT_EQ(Reference<false>(in), Convert<false>(in)) << in;
}

std::string Encode(re2::Rune cp) {
  char buf[re2::UTFmax];
  return {buf, static_cast<size_t>(re2::runetochar(buf, &cp))};
}

template<bool ToLower>
bool KeepsEveryLength(std::string_view in) {
  const auto* it = reinterpret_cast<const irs::byte_type*>(in.data());
  const auto* end = it + in.size();
  while (it != end) {
    const auto* start = it;
    const uint32_t cp = irs::utf8_utils::ToChar32(it, end);
    const auto mapped = ToLower ? irs::utf8_utils::CharToLowerSimple(cp)
                                : irs::utf8_utils::CharToUpperSimple(cp);
    if (it - start > 3 ||
        Encode(mapped).size() != static_cast<size_t>(it - start)) {
      return false;
    }
  }
  return true;
}

template<bool ToLower>
void CheckInlined(std::string_view in) {
  const auto want = Reference<ToLower>(in);
  const auto check = [&](const duckdb::string_t& got) {
    const duckdb::string_t rebuilt{want};
    ASSERT_EQ(0, std::memcmp(&got, &rebuilt, sizeof got))
      << in << " " << got.AsView();
  };
  const duckdb::string_t text{in};
  if (!HasLead(text, kCasedLeads<ToLower>)) {
    check(CaseConvertTermViewAscii<ToLower>(text));
  }
  if (irs::utf8_utils::IsAscii(in.data(), in.size())) {
    return;
  }
  duckdb::string_t converted;
  if (CaseConvertTermViewUtf8<ToLower>(text, converted)) {
    check(converted);
  } else {
    ASSERT_FALSE(KeepsEveryLength<ToLower>(in)) << in;
  }
}

void CheckInlined(std::string_view in) {
  CheckInlined<true>(in);
  CheckInlined<false>(in);
}

const std::vector<std::string_view> kPieces{
  "A",
  "z",
  "Mm",
  "Kn0",
  "\xC3\x84",
  "\xC3\xA9",
  "\xC3\x97",
  "\xC3\x9F",
  "\xC3\xB7",
  "\xC3\xBF",
  "\xD0\x80",
  "\xD0\xAF",
  "\xD1\x8F",
  "\xD1\x90",
  "\xD1\xA0",
  "\xD1\xA1",
  "\xD1\xBF",
  "\xCE\xA9",
  "\xCF\x89",
  "\xCE\x91",
  "\xCE\x86",
  "\xCE\x90",
  "\xCE\xA0",
  "\xCE\xA2",
  "\xCE\xAB",
  "\xCE\xAC",
  "\xCE\xB0",
  "\xCE\xB1",
  "\xCF\x82",
  "\xCF\x8F",
  "\xCF\x90",
  "\xCE",
  "\xCF",
  "\xD0\x94",
  "\xD1\x84",
  "\xCC\x81",
  "\xCD\x85",
  "\xCD\xAF",
  "\xCD\xB0",
  "\xCD\xBF",
  "\xCC",
  "\xD4\xB1",
  "\xE4\xB8\x80",
  "\xEA\xB0\x80",
  "\xE2\x80\x9C",
  "\xE0\x80\x80",
  "\xED\xA0\x80",
  "\xE1\x83\x90",
  "\xE1\x8E\xA0",
  "\xEA\xAD\xB0",
  "\xF0\x90\x90\x80",
  "\xF0\x9E\xA4\x80",
  "\xF0\x9F\x98\x80",
  "\xFF",
  "\xE0\x41",
  "\xC3",
};

}  // namespace

TEST(case_convert_utf8_test, ascii_runs_across_block_boundaries) {
  const std::string ascii =
    "The Quick BROWN fox Jumps over the lazy dog 0123456789 ABCDEFGHIJKLMNOP";
  for (size_t n = 0; n <= ascii.size(); ++n) {
    Check(std::string_view{ascii}.substr(0, n));
  }
  for (size_t n = 0; n <= 70; ++n) {
    Check(ascii.substr(0, n) + "\xCE\xA9" + ascii.substr(0, n));
    Check("\xD0\x94" + ascii.substr(0, n) + "\xD0\xB4");
  }
}

TEST(case_convert_utf8_test, non_ascii_only) {
  Check("\xD0\x91\xD1\x8B\xD1\x81\xD1\x82\xD1\x80\xD0\xB0\xD1\x8F");
  Check("\xCE\x91\xCE\xBB\xCF\x86\xCE\xAC\xCE\xB2\xCE\xB7\xCF\x84\xCE\xBF");
  Check("\xE1\x8E\xA0\xE1\x8E\xA1\xEA\xAD\xB0\xF0\x90\x90\x80\xF0\x9E\xA4\x80");
}

TEST(case_convert_utf8_test, invalid_bytes_pass_through) {
  Check("\xFF");
  Check("abc\xFFxyz");
  Check(std::string(40, 'A') + "\xE0\x41" + std::string(40, 'b'));
  Check(std::string(31, 'A') + "\xC3");
  Check(std::string(32, 'A') + "\xC3");
}

TEST(case_convert_utf8_test, ffff_keeps_all_its_bytes) {
  EXPECT_EQ(
    "ab\xEF\xBF\xBF"
    "c",
    Convert<true>("aB\xEF\xBF\xBF"
                  "C"));
  EXPECT_EQ(
    "AB\xEF\xBF\xBF"
    "C",
    Convert<false>("aB\xEF\xBF\xBF"
                   "c"));
  EXPECT_EQ("\xEF\xBF\xBE", Convert<true>("\xEF\xBF\xBE"));
  Check(std::string(31, 'A') + "\xEF\xBF\xBF" + std::string(31, 'b'));
}

TEST(case_convert_utf8_test, past_the_code_points_keeps_all_its_bytes) {
  EXPECT_EQ(
    "ab\xF4\x90\x80\x80"
    "c",
    Convert<true>("aB\xF4\x90\x80\x80"
                  "C"));
  EXPECT_EQ(
    "AB\xF4\x90\x80\x80"
    "C",
    Convert<false>("aB\xF4\x90\x80\x80"
                   "c"));
  EXPECT_EQ("\xF7\xBF\xBF\xBF", Convert<true>("\xF7\xBF\xBF\xBF"));
}

TEST(case_convert_utf8_test, every_two_byte_codepoint_at_block_offsets) {
  for (re2::Rune cp = 0; cp < 0x800; ++cp) {
    char buf[re2::UTFmax];
    const std::string c(buf, re2::runetochar(buf, &cp));
    for (const size_t pad : {0, 1, 29, 30, 31, 32, 61, 62, 63}) {
      Check(std::string(pad, 'a') + c + "Zz" + c + std::string(pad % 7, 'Q'));
    }
  }
}

TEST(case_convert_utf8_test, every_codepoint_in_an_inlined_string) {
  for (re2::Rune cp = 0; cp <= re2::Runemax; cp += cp < 0x20000 ? 1 : 0xFFF) {
    if (cp >= 0xD800 && cp < 0xE000) {
      continue;
    }
    const auto c = Encode(cp);
    const size_t room = duckdb::string_t::INLINE_LENGTH - c.size();
    for (size_t pad = 0; pad <= room; pad += cp < 0x800 ? 1 : room) {
      CheckInlined(std::string(pad, 'k') + c);
      CheckInlined(std::string(pad, 'K') + c + std::string(room - pad, 'q'));
      ASSERT_FALSE(HasFailure()) << cp << " " << pad;
    }
  }
}

TEST(case_convert_utf8_test, random_inlined_mixes_match_reference) {
  std::vector<std::string_view> pieces;
  for (const auto piece : kPieces) {
    if (irs::utf8_utils::IsValid(piece.data(), piece.size())) {
      pieces.push_back(piece);
    }
  }
  std::mt19937 rng{7};
  for (size_t iteration = 0; iteration < 200000; ++iteration) {
    std::string in;
    for (;;) {
      const auto piece = pieces[rng() % pieces.size()];
      if (rng() % 8 == 0 ||
          in.size() + piece.size() > duckdb::string_t::INLINE_LENGTH) {
        break;
      }
      in += piece;
    }
    CheckInlined(in);
    ASSERT_FALSE(HasFailure());
  }
}

TEST(case_convert_utf8_test, random_mixes_match_reference) {
  std::mt19937 rng{42};
  for (size_t iteration = 0; iteration < 5000; ++iteration) {
    std::string in;
    const size_t pieces = rng() % 48;
    for (size_t i = 0; i < pieces; ++i) {
      if (rng() % 3 == 0) {
        in.append(rng() % 40, static_cast<char>('A' + rng() % 26));
      } else {
        in.append(kPieces[rng() % kPieces.size()]);
      }
    }
    Check(in);
  }
}
