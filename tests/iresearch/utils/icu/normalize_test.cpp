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

#include <fstream>
#include <iterator>
#include <magic_enum/magic_enum.hpp>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/icu/casing.hpp"
#include "iresearch/utils/icu/normalizer.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::text::CaseFolding;
using duckdb::text::CaseMap;
using duckdb::text::NormalizationForm;
using duckdb::text::Normalizer;

constexpr NormalizationForm kForms[] = {
  NormalizationForm::NFC, NormalizationForm::NFD, NormalizationForm::NFKC,
  NormalizationForm::NFKD, NormalizationForm::NFKC_CF};

std::string Normalize(std::string_view text, NormalizationForm form) {
  std::string out(Normalizer::Utf8Bound(form, text.size()), '\0');
  out.resize(Normalizer::Normalize(form, text, out.data()));
  return out;
}

std::string NormalizeCodePoints(std::string_view text, NormalizationForm form) {
  irs::TrackedVector<uint32_t> chars;
  irs::TrackedVector<uint32_t> normalized;
  irs::utf8_utils::DecodeReplacing(text, chars);
  Normalizer::Normalize(form, chars.data(), chars.size(), normalized);
  std::string out;
  irs::utf8_utils::FromUTF32(normalized, out);
  return out;
}

std::string Fold(std::string_view text) {
  std::string out(CaseMap::FoldBound(text.size()), '\0');
  bool expanded = false;
  out.resize(CaseMap::Fold(text, out.data(), expanded));
  return out;
}

std::string Utf8(uint32_t cp) {
  const re2::Rune rune = cp;
  char buf[re2::UTFmax];
  return {buf, static_cast<size_t>(re2::runetochar(buf, &rune))};
}

struct Case {
  std::string columns[5];
  std::string line;
  bool part1;
};

std::vector<Case> LoadCases(std::vector<bool>& part1_cps) {
  std::ifstream in(TestEnv::resource("unicode/NormalizationTest.txt"));
  EXPECT_TRUE(in.is_open());
  std::vector<Case> cases;
  std::string line;
  bool in_part1 = false;
  while (std::getline(in, line)) {
    if (line.starts_with("@Part")) {
      in_part1 = line.starts_with("@Part1");
      continue;
    }
    if (const auto pos = line.find('#'); pos != std::string::npos) {
      line.resize(pos);
    }
    if (line.empty()) {
      continue;
    }
    Case c;
    c.line = line;
    c.part1 = in_part1;
    std::istringstream fields(line);
    std::string field;
    size_t column = 0;
    while (column < 5 && std::getline(fields, field, ';')) {
      std::istringstream cps(field);
      std::string cp_hex;
      while (cps >> cp_hex) {
        const auto cp = static_cast<uint32_t>(std::stoul(cp_hex, nullptr, 16));
        if (column == 0 && in_part1) {
          part1_cps[cp] = true;
        }
        c.columns[column] += Utf8(cp);
      }
      ++column;
    }
    if (column == 5) {
      cases.push_back(std::move(c));
    }
  }
  return cases;
}

TEST(normalize_utf8_test, normalization_test_conformance) {
  std::vector<bool> part1_cps(0x110000);
  const auto cases = LoadCases(part1_cps);
  ASSERT_GT(cases.size(), 18000u);
  size_t failures = 0;
  const auto check = [&](const std::string& expected, const std::string& input,
                         NormalizationForm form, const Case& c) {
    const auto actual = Normalize(input, form);
    if (actual != expected) {
      ++failures;
      EXPECT_EQ(expected, actual)
        << "form: " << magic_enum::enum_name(form) << " line: " << c.line;
    }
    if (Normalizer::IsNormalized(form, input) != (input == expected)) {
      ++failures;
      EXPECT_EQ(input == expected, Normalizer::IsNormalized(form, input))
        << "form: " << magic_enum::enum_name(form) << " line: " << c.line;
    }
  };
  for (const auto& c : cases) {
    const auto& [c1, c2, c3, c4, c5] = c.columns;
    for (const auto* input : {&c1, &c2, &c3}) {
      check(c2, *input, NormalizationForm::NFC, c);
      check(c3, *input, NormalizationForm::NFD, c);
    }
    for (const auto* input : {&c4, &c5}) {
      check(c4, *input, NormalizationForm::NFC, c);
      check(c5, *input, NormalizationForm::NFD, c);
    }
    for (const auto* input : {&c1, &c2, &c3, &c4, &c5}) {
      check(c4, *input, NormalizationForm::NFKC, c);
      check(c5, *input, NormalizationForm::NFKD, c);
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, part1_unlisted_codepoints_are_normalization_inert) {
  std::vector<bool> part1_cps(0x110000);
  const auto cases = LoadCases(part1_cps);
  ASSERT_FALSE(cases.empty());
  size_t failures = 0;
  for (uint32_t cp = 0; cp < 0x110000 && failures <= 20; ++cp) {
    if (part1_cps[cp] || (cp >= 0xD800 && cp <= 0xDFFF)) {
      continue;
    }
    const auto text = Utf8(cp);
    for (const auto form : {NormalizationForm::NFC, NormalizationForm::NFD,
                            NormalizationForm::NFKC, NormalizationForm::NFKD}) {
      if (!Normalizer::IsNormalized(form, text) ||
          Normalize(text, form) != text) {
        ++failures;
        ADD_FAILURE() << "cp: " << std::hex << cp
                      << " form: " << magic_enum::enum_name(form);
      }
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, matches_code_points_and_bound) {
  size_t failures = 0;
  const std::string contexts[] = {"", "e", "\xCC\x81", "\xE1\x84\x80"};
  for (uint32_t cp = 0; cp < 0x110000 && failures <= 20; ++cp) {
    if (cp >= 0xD800 && cp <= 0xDFFF) {
      continue;
    }
    const auto c = Utf8(cp);
    for (const auto form : kForms) {
      for (const auto& before : contexts) {
        for (const auto& after : contexts) {
          const auto text = before + c + after;
          const auto actual = Normalize(text, form);
          if (actual != NormalizeCodePoints(text, form) ||
              actual.size() > Normalizer::Utf8Bound(form, text.size())) {
            ++failures;
            ADD_FAILURE() << "cp: " << std::hex << cp
                          << " form: " << magic_enum::enum_name(form);
          }
        }
      }
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, invalid_bytes_pass_through) {
  const std::string invalid[] = {"\xFF",     "\xC3",         "\xE2\x82",
                                 "\x80\x80", "\xED\xA0\x80", "\xC0\xAF"};
  for (const auto form : kForms) {
    for (const auto& bytes : invalid) {
      for (const auto& text : {bytes, "e" + bytes + "\xCC\x81",
                               "e\xCC\x81" + bytes + "A", bytes + "\xCC\x81"}) {
        std::string expected;
        for (size_t i = 0; i < text.size();) {
          const auto run = irs::utf8_utils::ValidPrefixLength(text.data() + i,
                                                              text.size() - i);
          expected += NormalizeCodePoints(text.substr(i, run), form);
          i += run;
          if (i < text.size()) {
            const auto length = irs::utf8_utils::InvalidSequenceLength(
              text.data() + i, text.size() - i);
            expected.append(text, i, length);
            i += length;
          }
        }
        EXPECT_EQ(expected, Normalize(text, form))
          << "form: " << magic_enum::enum_name(form) << " text: " << text;
      }
    }
  }
}

TEST(normalize_utf8_test, random_mixes_match_code_points) {
  const std::string_view pieces[] = {"e",
                                     "A",
                                     "\xCC\x81",
                                     "\xCC\x82",
                                     "\xCC\xA3",
                                     "\xCD\x84",
                                     "\xE0\xBD\xB3",
                                     "\xC3\xA9",
                                     "\xE1\xBA\xBF",
                                     "\xEA\xB0\x80",
                                     "\xE1\x84\x80",
                                     "\xE1\x85\xA1",
                                     "\xE1\x86\xA8",
                                     "\xEF\xAC\x81",
                                     "\xE2\x84\xAB",
                                     "\xC5\xBF",
                                     "\xF0\x9D\x85\x9E",
                                     "\xFF",
                                     "\xC3"};
  std::mt19937 rng{3};
  size_t failures = 0;
  for (size_t iteration = 0; iteration < 5000 && failures < 10; ++iteration) {
    std::string text;
    const size_t count = rng() % 40;
    for (size_t i = 0; i < count; ++i) {
      if (rng() % 4 == 0) {
        text.append(rng() % 100, static_cast<char>('a' + rng() % 26));
      } else {
        text.append(pieces[rng() % std::size(pieces)]);
      }
    }
    for (const auto form : kForms) {
      std::string expected;
      for (size_t i = 0; i < text.size();) {
        const auto run =
          irs::utf8_utils::ValidPrefixLength(text.data() + i, text.size() - i);
        expected += NormalizeCodePoints(text.substr(i, run), form);
        i += run;
        if (i < text.size()) {
          const auto length = irs::utf8_utils::InvalidSequenceLength(
            text.data() + i, text.size() - i);
          expected.append(text, i, length);
          i += length;
        }
      }
      const auto actual = Normalize(text, form);
      const bool normalized = Normalizer::IsNormalized(form, text);
      if (actual != expected || normalized != (actual == text)) {
        ++failures;
        ADD_FAILURE() << "iteration: " << iteration
                      << " form: " << magic_enum::enum_name(form);
      }
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, strip_marks) {
  const auto strip = [](std::string_view text) {
    std::string out(Normalizer::StripMarksBound(text.size()), '\0');
    out.resize(Normalizer::StripMarks(text, out.data()));
    return out;
  };
  EXPECT_EQ("", strip(""));
  EXPECT_EQ("hello", strip("hello"));
  EXPECT_EQ("Cafe creme brulee", strip("Café crème brûlée"));
  EXPECT_EQ("Cafe", strip("Cafe\xCC\x81"));
  EXPECT_EQ("\xEA\xB0\x80", strip("\xE1\x84\x80\xE1\x85\xA1"));
  EXPECT_EQ("\xE0\xA4\x95", strip("\xE0\xA4\x95\xE0\xA4\xBF"));
  EXPECT_EQ("\xCF\x85", strip("\xE1\xBF\xA0"));
  EXPECT_EQ(
    "a\xFF"
    "b",
    strip("a\xFF"
          "b\xCC\x81"));
  size_t failures = 0;
  for (uint32_t cp = 0; cp < 0x110000 && failures <= 20; ++cp) {
    if (cp >= 0xD800 && cp <= 0xDFFF) {
      continue;
    }
    const auto text = Utf8(cp);
    const auto stripped = strip(text);
    const bool mark = irs::utf8_utils::CharPrimaryCategory(cp) == 'M';
    if (stripped.size() > Normalizer::StripMarksBound(text.size()) ||
        (mark && !stripped.empty())) {
      ++failures;
      ADD_FAILURE() << "cp: " << std::hex << cp;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, canonical_order_of_marks) {
  std::vector<uint32_t> marks;
  for (uint32_t c = 0x300; c < 0x700; ++c) {
    if (Normalizer::CombiningClass(c) != 0) {
      marks.push_back(c);
    }
  }
  ASSERT_LT(100, marks.size());
  for (const auto first : marks) {
    for (const auto second : marks) {
      ASSERT_EQ(
        Normalizer::CombiningClass(first) <= Normalizer::CombiningClass(second),
        Normalizer::IsCanonicallyOrdered(
          std::vector<uint32_t>{'a', first, second}))
        << first << " " << second;
    }
  }
  ASSERT_TRUE(Normalizer::IsCanonicallyOrdered({}));
  ASSERT_FALSE(
    Normalizer::IsCanonicallyOrdered(std::vector<uint32_t>{0xE9, 0x323}));
  ASSERT_TRUE(
    Normalizer::IsCanonicallyOrdered(std::vector<uint32_t>{0xE9, 'a', 0x323}));
}

TEST(normalize_utf8_test, decomposes_only_hangul) {
  irs::TrackedVector<uint32_t> hangul;
  irs::TrackedVector<uint32_t> decomposed;
  for (auto c = Normalizer::FIRST_HANGUL_SYLLABLE;
       c <= Normalizer::LAST_HANGUL_SYLLABLE; ++c) {
    Normalizer::DecomposeHangul({&c, 1}, hangul);
    Normalizer::Normalize(NormalizationForm::NFD, &c, 1, decomposed);
    ASSERT_EQ(decomposed, hangul);
  }
  Normalizer::DecomposeHangul(std::vector<uint32_t>{0xE9, 0xAC01, 'a'}, hangul);
  ASSERT_EQ((irs::TrackedVector<uint32_t>{0xE9, 0x1100, 0x1161, 0x11A8, 'a'}),
            hangul);
}

TEST(fold_utf8_test, matches_code_points_and_bound) {
  const auto reference = [](std::string_view text) {
    irs::TrackedVector<uint32_t> chars;
    irs::TrackedVector<uint32_t> folded;
    irs::utf8_utils::DecodeReplacing(text, chars);
    CaseMap::Fold(CaseFolding::DEFAULT, chars.data(), chars.size(), folded);
    std::string out;
    irs::utf8_utils::FromUTF32(folded, out);
    return out;
  };
  size_t failures = 0;
  std::string all;
  for (uint32_t cp = 0; cp < 0x110000 && failures <= 20; ++cp) {
    if (cp >= 0xD800 && cp <= 0xDFFF) {
      continue;
    }
    const auto text = Utf8(cp);
    const auto actual = Fold(text);
    if (actual != reference(text) ||
        actual.size() > CaseMap::FoldBound(text.size())) {
      ++failures;
      ADD_FAILURE() << "cp: " << std::hex << cp;
    }
    all += text;
  }
  EXPECT_EQ(reference(all), Fold(all));
  EXPECT_EQ("strasse \xFF ss \xC3 \xCE\xB9\xCC\x88\xCC\x81",
            Fold("STRASSE \xFF \xC3\x9F \xC3 \xCE\x90"));
  EXPECT_EQ(0u, failures);
}

TEST(fold_utf8_test, reports_expansions) {
  const auto expands = [](std::string_view text) {
    std::string out(CaseMap::FoldBound(text.size()), '\0');
    bool expanded = false;
    CaseMap::Fold(text, out.data(), expanded);
    return expanded;
  };
  EXPECT_FALSE(expands("STRASSE \xC3\x84 \xD0\x96 \xCE\xA3 \xE4\xB8\x80"));
  EXPECT_FALSE(expands("\xEF\xBC\xA1 \xF0\x90\x90\x80"));
  EXPECT_TRUE(
    expands("Stra\xC3\x9F"
            "e"));
  EXPECT_TRUE(expands("\xC5\x89"));
  EXPECT_TRUE(expands("\xCE\x90"));
  EXPECT_TRUE(expands("\xEF\xAC\x81"));
  EXPECT_TRUE(expands(std::string(40, 'a') + "\xE1\xBA\x9E"));
}

TEST(normalize_utf8_test, normality) {
  using duckdb::text::Normality;
  const auto nfc = [](std::string_view text) {
    return Normalizer::GetNormality(NormalizationForm::NFC, text);
  };
  EXPECT_EQ(Normality::CLEAN, nfc(""));
  EXPECT_EQ(Normality::CLEAN, nfc("plain ascii"));
  EXPECT_EQ(Normality::CLEAN, nfc("\xD0\x96\xD0\xB8\xD0\xB7\xD0\xBD\xD1\x8C "
                                  "\xCE\x91\xCE\xBB\xCF\x86\xCE\xAC"));
  EXPECT_EQ(Normality::CLEAN, nfc("\xED\x95\x9C\xEA\xB5\xAD\xEC\x96\xB4"));
  EXPECT_EQ(Normality::CLEAN, nfc("\xC3"
                                  "A"));
  EXPECT_EQ(Normality::NORMALIZED, nfc("H\xCC\xB1"));
  EXPECT_EQ(Normality::NORMALIZED, nfc("e\xCC"
                                       "A"));
  EXPECT_EQ(Normality::DENORMALIZED, nfc("e\xCC\x81"));
  EXPECT_EQ(Normality::NORMALIZED, nfc(std::string(50, 'x') + "H\xCC\xB1"));
  EXPECT_EQ(Normality::DENORMALIZED, nfc(std::string(50, 'x') + "e\xCC\x81"));
  EXPECT_EQ(Normality::DENORMALIZED,
            Normalizer::GetNormality(NormalizationForm::NFKC_CF, "Plain"));
  EXPECT_EQ(Normality::CLEAN,
            Normalizer::GetNormality(NormalizationForm::NFKC_CF, "plain"));
}

TEST(normalize_utf8_test, clean_exactly_when_every_code_point_passes) {
  size_t failures = 0;
  for (const auto form : kForms) {
    for (uint32_t cp = 0x80; cp < 0x110000 && failures <= 20; ++cp) {
      if (cp >= 0xD800 && cp <= 0xDFFF) {
        continue;
      }
      const bool clean = Normalizer::GetNormality(form, Utf8(cp)) ==
                         duckdb::text::Normality::CLEAN;
      if (clean != Normalizer::IsInert(form, cp)) {
        ++failures;
        ADD_FAILURE() << "form: " << magic_enum::enum_name(form)
                      << " cp: " << std::hex << cp;
      }
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, one_to_one_case_maps_keep_code_points_passing) {
  size_t failures = 0;
  irs::TrackedVector<uint32_t> folded;
  for (const auto form : {NormalizationForm::NFC, NormalizationForm::NFKC}) {
    for (uint32_t cp = 0; cp < 0x110000 && failures <= 20; ++cp) {
      if ((cp >= 0xD800 && cp <= 0xDFFF) || !Normalizer::IsInert(form, cp)) {
        continue;
      }
      CaseMap::Fold(CaseFolding::DEFAULT, &cp, 1, folded);
      for (const auto mapped : {irs::utf8_utils::CharToLowerSimple(cp),
                                irs::utf8_utils::CharToUpperSimple(cp),
                                folded.size() == 1 ? folded[0] : cp}) {
        if (!Normalizer::IsInert(form, mapped)) {
          ++failures;
          ADD_FAILURE() << "form: " << magic_enum::enum_name(form)
                        << " cp: " << std::hex << cp << " mapped: " << mapped;
        }
      }
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(fold_utf8_test, random_mixes_match_code_points) {
  const auto reference = [](std::string_view text) {
    std::string out;
    for (size_t i = 0; i < text.size();) {
      const auto run =
        irs::utf8_utils::ValidPrefixLength(text.data() + i, text.size() - i);
      irs::TrackedVector<uint32_t> chars;
      irs::TrackedVector<uint32_t> folded;
      irs::utf8_utils::DecodeReplacing(text.substr(i, run), chars);
      CaseMap::Fold(CaseFolding::DEFAULT, chars.data(), chars.size(), folded);
      irs::utf8_utils::FromUTF32(folded, out);
      i += run;
      if (i < text.size()) {
        const auto length = irs::utf8_utils::InvalidSequenceLength(
          text.data() + i, text.size() - i);
        out.append(text, i, length);
        i += length;
      }
    }
    return out;
  };
  const std::string_view pieces[] = {"A",
                                     "z",
                                     "\xC3\x84",
                                     "\xC3\xA9",
                                     "\xC3\x97",
                                     "\xC3\x9F",
                                     "\xC3\xBF",
                                     "\xD0\x80",
                                     "\xD0\xAF",
                                     "\xD1\x8F",
                                     "\xD1\xA0",
                                     "\xD1\xA1",
                                     "\xC2\xA0",
                                     "\xC2\xB5",
                                     "\xCC\x81",
                                     "\xCD\x85",
                                     "\xCE\x90",
                                     "\xD4\xB1",
                                     "\xCE\x91",
                                     "\xCE\x86",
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
                                     "\xE1\xBA\x9E",
                                     "\xE2\x80\x9C",
                                     "\xE2\x84\xAA",
                                     "\xE2\x93\x90",
                                     "\xEA\xAD\xB0",
                                     "\xEA\xB0\x80",
                                     "\xEF\xAC\x81",
                                     "\xEF\xBC\xA1",
                                     "\xE4\xB8\x80",
                                     "\xF0\x90\x90\x80",
                                     "\xF0\x9E\xA4\x80",
                                     "\xF0\x9F\x98\x80",
                                     "\xFF",
                                     "\xE0\x41",
                                     "\xC3",
                                     "\xE2\x80",
                                     "\xF0\x90\x90"};
  std::mt19937 rng{42};
  size_t failures = 0;
  for (size_t iteration = 0; iteration < 20000 && failures < 10; ++iteration) {
    std::string text;
    const size_t count = rng() % 60;
    for (size_t i = 0; i < count; ++i) {
      if (rng() % 3 == 0) {
        text.append(rng() % 70, static_cast<char>('A' + rng() % 26));
      } else {
        text.append(pieces[rng() % std::size(pieces)]);
      }
    }
    if (Fold(text) != reference(text)) {
      ++failures;
      ADD_FAILURE() << "iteration: " << iteration;
    }
  }
  EXPECT_EQ(0u, failures);
}

template<NormalizationForm Form>
void CheckClassify() {
  std::vector<bool> part1_cps(0x110000);
  const auto cases = LoadCases(part1_cps);
  ASSERT_GT(cases.size(), 18000u);
  size_t failures = 0;
  for (const auto& c : cases) {
    for (const auto& s : c.columns) {
      const bool normalized = Normalizer::IsNormalized(Form, s);
      const bool denormalized = Normalize(s, Form) != s;
      if (normalized != !denormalized) {
        ++failures;
        EXPECT_EQ(normalized, !denormalized) << "line: " << c.line;
      }
      const std::string padded =
        std::string(37, '.') + s + std::string(29, '.');
      if (Normalizer::IsNormalized(Form, padded) !=
          (Normalize(padded, Form) == padded)) {
        ++failures;
        ADD_FAILURE() << "padded, line: " << c.line;
      }
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, classify_nfc_conformance) {
  CheckClassify<NormalizationForm::NFC>();
}

TEST(normalize_utf8_test, classify_nfkc_conformance) {
  CheckClassify<NormalizationForm::NFKC>();
}

template<NormalizationForm Form>
void CheckQuickCheckEveryCodepoint() {
  constexpr std::string_view kAcute = "\xCC\x81";
  size_t failures = 0;
  std::string text;
  for (uint32_t cp = 0; cp < 0x110000 && failures <= 20; ++cp) {
    if (cp >= 0xD800 && cp <= 0xDFFF) {
      continue;
    }
    const auto c = Utf8(cp);
    const auto check = [&](std::string_view prefix, std::string_view suffix) {
      text.assign(prefix);
      text.append(c);
      text.append(suffix);
      if (Normalizer::IsNormalized(Form, text) !=
          (Normalize(text, Form) == text)) {
        ++failures;
        ADD_FAILURE() << "cp: " << std::hex << cp << " size: " << std::dec
                      << text.size();
      }
    };
    check({}, {});
    check("e", {});
    check({}, kAcute);
    check("e", kAcute);
    for (const size_t pad : {29, 30, 31, 61}) {
      const std::string before(pad, '.');
      check(before, std::string(40, '.'));
      check(before, std::string(kAcute) + std::string(40, '.'));
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(normalize_utf8_test, quick_check_nfc_every_codepoint) {
  CheckQuickCheckEveryCodepoint<NormalizationForm::NFC>();
}

TEST(normalize_utf8_test, quick_check_nfkc_every_codepoint) {
  CheckQuickCheckEveryCodepoint<NormalizationForm::NFKC>();
}

}  // namespace
