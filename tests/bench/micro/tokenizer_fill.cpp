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

#include <benchmark/benchmark.h>

#include <array>
#include <cstring>
#include <functional>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/tokenizers/collation.hpp"
#include "iresearch/analysis/tokenizers/delimited.hpp"
#include "iresearch/analysis/tokenizers/geo.hpp"
#include "iresearch/analysis/tokenizers/icu_text.hpp"
#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/analysis/tokenizers/multi_delimited.hpp"
#include "iresearch/analysis/tokenizers/ngram.hpp"
#include "iresearch/analysis/tokenizers/normalizing.hpp"
#include "iresearch/analysis/tokenizers/path_hierarchy.hpp"
#include "iresearch/analysis/tokenizers/pattern.hpp"
#include "iresearch/analysis/tokenizers/pipeline.hpp"
#include "iresearch/analysis/tokenizers/shingle.hpp"
#include "iresearch/analysis/tokenizers/solr_synonyms.hpp"
#include "iresearch/analysis/tokenizers/sparse_ngram.hpp"
#include "iresearch/analysis/tokenizers/split_by_non_alpha.hpp"
#include "iresearch/analysis/tokenizers/stemming.hpp"
#include "iresearch/analysis/tokenizers/stopwords.hpp"
#include "iresearch/analysis/tokenizers/text.hpp"
#include "iresearch/analysis/tokenizers/union.hpp"
#include "iresearch/analysis/tokenizers/wildcard.hpp"
#include "iresearch/analysis/tokenizers/wordnet_synonyms.hpp"
#include "iresearch/index/inverter/columnar_flush.hpp"
#include "iresearch/index/inverter/fields_inverter.hpp"
#include "server/catalog/tokenizer/config.hpp"
#include "server/catalog/tokenizer/sql.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/server/catalog/tokenizer/bound_config.hpp"

namespace {

using namespace irs;
using namespace irs::analysis;

constexpr size_t kValues = 4096;

const std::vector<std::string>& WordCorpus() {
  static const auto corpus = [] {
    const char* roots[] = {"Running",  "Consideration", "Fox",
                           "Jumping",  "Database",      "Tokenizer",
                           "Grateful", "Performance"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      out.push_back(std::string{roots[i % 8]} + std::to_string(i % 97));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& TextCorpus();

const std::vector<std::string>& TextUnicodeCorpus() {
  static const auto corpus = [] {
    auto out = TextCorpus();
    for (auto& v : out) {
      v += " \xCF\x89\xCF\x89\xCF\x89";
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& CjkCorpus() {
  static const auto corpus = [] {
    const char* phrases[] = {"中文测试文本分词性能",
                             "日本語のテキストを分割する",
                             "ภาษาไทยทดสอบการแบ่งคำ",
                             "по вечерам ежик ходил к медвежонку",
                             "mixed 日本語 and English 文本 tokens",
                             "한국어 텍스트 분석 성능 측정",
                             "Ελληνικό κείμενο για δοκιμή"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t w = 0; w < 6; ++w) {
        v += phrases[(i * 5 + w * 3) % 7];
        v += ' ';
      }
      v.pop_back();
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& ProseCorpus() {
  static const auto corpus = [] {
    const char* sentences[] = {
      "The quick brown fox jumps over the lazy dog. ",
      "Mr. Smith arrived at 3.30 p.m. and left early! ",
      "Did the U.S. delegation agree?\n",
      "Быстрая коричневая лиса прыгает через ленивую собаку. ",
      "日本語のテキストを分割する。中文测试文本分词性能。",
      "\"Quoted,\" she said. (Parenthetical.) Next one.\r\n\r\n",
      "Ελληνικό κείμενο για δοκιμή; Τέλος.\xE2\x80\xA9",
      "Crème brûlée, naïve café, résumé e\xCC\x81te\xCC\x81.\n\n",
    };
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t s = 0; s < 6; ++s) {
        v += sentences[(i * 5 + s * 3) % 8];
      }
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& TextMixedCorpus() {
  static const auto corpus = [] {
    auto out = TextCorpus();
    for (size_t i = 9; i < out.size(); i += 10) {
      out[i] += " \xCF\x89\xCF\x89\xCF\x89";
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& TextCyrillicCorpus() {
  static const auto corpus = [] {
    const char* sentences[] = {
      "Быстрая Коричневая Лиса Прыгает Через Ленивую Собаку Номер ",
      "Съешь Же Ещё Этих Мягких Французских Булок Да Выпей Чаю ",
      "Αλφάβητο Ελληνικό Κείμενο Για Τον Έλεγχο Της Απόδοσης ",
    };
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      out.push_back(std::string{sentences[i % 3]} + std::to_string(i % 97));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& LongTextCorpus() {
  static const auto corpus = [] {
    constexpr size_t kLongValues = 32;
    constexpr size_t kLongSize = 20000;
    const char* vocab[] = {"the",     "quick", "brown",   "fox",   "jumps",
                           "over",    "lazy",  "dog",     "while", "seven",
                           "wizards", "brew",  "potions", "under", "moonlight",
                           "and",     "watch", "distant", "ships", "sail"};
    std::vector<std::string> out;
    out.reserve(kLongValues);
    for (size_t i = 0; i < kLongValues; ++i) {
      std::string v;
      for (size_t w = 0; v.size() < kLongSize; ++w) {
        v += vocab[(i * 7 + w * 3) % 20];
        v += ' ';
      }
      v.resize(kLongSize);
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& TextCorpus() {
  static const auto corpus = [] {
    const char* vocab[] = {"the",     "quick", "brown",   "fox",   "jumps",
                           "over",    "lazy",  "dog",     "while", "seven",
                           "wizards", "brew",  "potions", "under", "moonlight",
                           "and",     "watch", "distant", "ships", "sail"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t w = 0; w < 15; ++w) {
        v += vocab[(i * 7 + w * 3) % 20];
        v += ' ';
      }
      v.pop_back();
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& MixedCsvCorpus() {
  static const auto corpus = [] {
    constexpr uint32_t kLens[] = {1, 2, 2, 3, 3, 3, 4,  4,  5,  5,
                                  6, 6, 7, 7, 8, 9, 10, 11, 12, 3};
    std::mt19937_64 rng{11};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 25; ++f) {
        const auto len = kLens[rng() % std::size(kLens)];
        for (uint32_t j = 0; j < len; ++j) {
          v += static_cast<char>('a' + rng() % 26);
        }
        v += ',';
      }
      v.pop_back();
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& CsvCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 15; ++f) {
        v += "field" + std::to_string((i + f * 11) % 199) + ",";
      }
      v.pop_back();
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& SepCsvCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 15; ++f) {
        v += "field" + std::to_string((i + f * 11) % 199) + ", ";
      }
      v.resize(v.size() - 2);
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& MultiSepCsvCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 15; ++f) {
        v += "field" + std::to_string((i + f * 11) % 199);
        v += (f & 1) ? "; " : ", ";
      }
      v.resize(v.size() - 2);
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& LongSepCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 5; ++f) {
        v += "payload_field_value_" + std::to_string((i + f * 11) % 199);
        v += "|====SPLIT====|";
      }
      v.resize(v.size() - 15);
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& HostileRunCorpus() {
  static const auto corpus = [] {
    const std::string run(48, 'a');
    const std::string needle = std::string(15, 'a') + "b";
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v = run + needle + run + needle + run;
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& MarkupCorpus() {
  static const auto corpus = [] {
    const char* words[] = {"lorem", "ipsum", "dolor", "sit",
                           "amet",  "sed",   "elit"};
    const char* tags[] = {"<div>", "<span>",     "<b>",  "</b>",
                          "<i>",   "</i>",       "<td>", "<tr>",
                          "<br>",  "</section>", "<em>", "<li>"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t w = 0; w < 20; ++w) {
        v += words[(i * 7 + w * 3) % 7];
        v += tags[(i * 5 + w * 11) % 12];
      }
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& ProseMarkupCorpus() {
  static const auto corpus = [] {
    const char* words[] = {"lorem",       "ipsum", "dolor",     "sit",
                           "caf&eacute;", "amet",  "don&#39;t", "sed",
                           "elit",        "&amp;", "&nbsp;",    "tempor"};
    const char* tags[] = {
      "<p>",  "</p>",  "<a href=\"/x?a=1&amp;b=2\">", "</a>",   "<b>", "</b>",
      "<em>", "</em>", "<span class=\"note\">",       "</span>"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t w = 0; w < 24; ++w) {
        v += words[(i * 7 + w * 5) % 12];
        v += (i + w) % 3 == 0 ? tags[(i * 3 + w * 7) % 10] : " ";
      }
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& HardTagCorpus() {
  static const auto corpus = [] {
    const char* words[] = {"data", "text", "node", "item", "cell"};
    const char* near[] = {"</sect99>",  "</sectXY>", "</longer>", "</longXY>",
                          "<metadata>", "<metaXY>",  "</secret>", "</sect>"};
    const char* hits[] = {"</sect03>", "</long05>", "<meta02>", "</sect11>"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t w = 0; w < 16; ++w) {
        v += words[(i + w) % 5];
        if ((i * 3 + w) % 4 == 0) {
          v += hits[(i + w) % 4];
        } else {
          v += near[(i * 7 + w) % 8];
        }
      }
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& MixedSepProseCorpus() {
  static const auto corpus = [] {
    const char* seps[] = {", ", "; ", ": ", " - ", " | ", "\t", "--", "\r\n"};
    const char* words[] = {"alpha", "beta gamma", "delta", "epsilon zeta",
                           "eta",   "theta iota", "kappa"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 15; ++f) {
        v += words[(i * 7 + f * 3) % 7];
        v += seps[(i + f * 5) % 8];
      }
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& GeoJsonPointCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      const double lng = -180.0 + 360.0 * double((i * 131) % 1000) / 1000.0;
      const double lat = -85.0 + 170.0 * double((i * 173) % 997) / 997.0;
      out.push_back(R"({"type":"Point","coordinates":[)" + std::to_string(lng) +
                    "," + std::to_string(lat) + "]}");
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& GeoWkbPointCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      const double lng = -180.0 + 360.0 * double((i * 131) % 1000) / 1000.0;
      const double lat = -85.0 + 170.0 * double((i * 173) % 997) / 997.0;
      std::string wkb;
      const uint8_t le = 1;
      const uint32_t type = 1;
      wkb.append(reinterpret_cast<const char*>(&le), 1);
      wkb.append(reinterpret_cast<const char*>(&type), 4);
      wkb.append(reinterpret_cast<const char*>(&lng), 8);
      wkb.append(reinterpret_cast<const char*>(&lat), 8);
      out.push_back(std::move(wkb));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& GeoPointArrayCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      const double lng = -180.0 + 360.0 * double((i * 131) % 1000) / 1000.0;
      const double lat = -85.0 + 170.0 * double((i * 173) % 997) / 997.0;
      out.push_back("[" + std::to_string(lat) + ", " + std::to_string(lng) +
                    "]");
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& GeoJsonShapeCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    const size_t n = kValues / 8;
    out.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const double lng = -170.0 + 340.0 * double((i * 131) % 499) / 499.0;
      const double lat = -80.0 + 160.0 * double((i * 173) % 503) / 503.0;
      const double d = 0.05 + 0.001 * double(i % 40);
      const auto p = [](double x, double y) {
        return "[" + std::to_string(x) + "," + std::to_string(y) + "]";
      };
      out.push_back(R"({"type":"Polygon","coordinates":[[)" +
                    p(lng - d, lat - d) + "," + p(lng + d, lat - d) + "," +
                    p(lng + d, lat + d) + "," + p(lng - d, lat + d) + "," +
                    p(lng - d, lat - d) + "]]}");
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& LongCsvCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 15; ++f) {
        v += "longfieldtokenvalue_" + std::to_string((i + f * 11) % 199) +
             "_suffix,";
      }
      v.pop_back();
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& ColonCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 15; ++f) {
        v += "field" + std::to_string((i + f * 11) % 199) + "::";
      }
      v.resize(v.size() - 2);
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::string& VLongNeedle() {
  static const std::string needle =
    "-----BEGIN~SERENEDB~RECORD~SEPARATOR~MARKER-----";
  return needle;
}

const std::vector<std::string>& VLongSepCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 4; ++f) {
        for (size_t w = 0; w < 24; ++w) {
          v += "payload" + std::to_string((i + f * 7 + w * 11) % 199);
          v += ' ';
        }
        v += VLongNeedle();
      }
      v.resize(v.size() - VLongNeedle().size());
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::string& CollideNeedle() {
  static const std::string needle =
    "x" + std::string(30, 'a') + std::string(8, 'c') + "y";
  return needle;
}

const std::vector<std::string>& CollideCorpus() {
  static const auto corpus = [] {
    const std::string decoy =
      "x" + std::string(30, 'a') + std::string(8, 'd') + "y";
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 12; ++f) {
        v += decoy;
      }
      v += CollideNeedle();
      v += decoy;
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::string& BannerNeedle() {
  static const std::string needle = "===== BEGIN SECTION =====";
  return needle;
}

const std::vector<std::string>& BannerCorpus() {
  static const auto corpus = [] {
    const char* decoys[] = {
      "===== BEGIN REQUEST =====", "===== BEGIN PAYLOAD =====",
      "===== FINAL SEGMENT ====="};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t f = 0; f < 6; ++f) {
        for (size_t w = 0; w < 24; ++w) {
          v += "payload" + std::to_string((i + f * 7 + w * 11) % 199);
          v += ' ';
        }
        v += (f % 3 == 2) ? BannerNeedle() : decoys[(i + f) % 3];
      }
      v.resize(v.size() - BannerNeedle().size());
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& AccentCorpus() {
  static const auto corpus = [] {
    const char* vocab[] = {"café",        "naïve",   "résumé", "Ångström",
                           "señor",       "crème",   "brûlée", "façade",
                           "jalapeño",    "Zürich",  "über",   "piñata",
                           "déjà",        "fiancée", "cliché", "Ærø",
                           "smörgåsbord", "Þórr",    "œuvre",  "garçon"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t w = 0; w < 15; ++w) {
        v += vocab[(i * 7 + w * 3) % 20];
        v += ' ';
      }
      v.pop_back();
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& PathCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      std::string v;
      for (size_t d = 0; d < 8; ++d) {
        v += "/dir" + std::to_string((i + d * 13) % 211);
      }
      out.push_back(std::move(v));
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& SynonymCorpus() {
  static const auto corpus = [] {
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      if (i % 2 == 0) {
        out.push_back("syn" + std::to_string(i % 64) + "a");
      } else {
        out.push_back("unknown" + std::to_string(i));
      }
    }
    return out;
  }();
  return corpus;
}

std::string SolrSynonymsText() {
  std::string text;
  for (size_t i = 0; i < 64; ++i) {
    const auto n = std::to_string(i);
    text += "syn" + n + "a, syn" + n + "b, syn" + n + "c\n";
  }
  return text;
}

std::string WordnetSynonymsText() {
  std::string text;
  for (size_t i = 0; i < 64; ++i) {
    const auto id = std::to_string(100000000 + i);
    const auto n = std::to_string(i);
    text += "s(" + id + ",1,'syn" + n + "a',a,1,0).\n";
    text += "s(" + id + ",2,'syn" + n + "b',a,1,0).\n";
    text += "s(" + id + ",3,'syn" + n + "c',a,1,0).\n";
  }
  return text;
}

constexpr size_t kLargeSynonymGroups = 50000;

std::vector<std::string> MakeVocabulary(size_t n) {
  static constexpr size_t kLenWeight[] = {6, 10, 14, 16, 15, 13, 10, 8, 8};
  static constexpr std::string_view kInitials =
    "ttttaaassssoowwiiccbbpphhffmmddrreeennngglluuvvkjqxyz";
  size_t total = 0;
  for (const auto weight : kLenWeight) {
    total += weight;
  }
  std::array<size_t, std::size(kLenWeight)> counter{};
  std::vector<std::string> out;
  out.reserve(n);
  for (size_t cursor = 0; out.size() < n; ++cursor) {
    size_t r = cursor % total;
    size_t li = 0;
    while (r >= kLenWeight[li]) {
      r -= kLenWeight[li];
      ++li;
    }
    size_t v = counter[li]++;
    std::string word;
    word.reserve(li + 4);
    word.push_back(kInitials[v % kInitials.size()]);
    v /= kInitials.size();
    for (size_t k = 1; k < li + 4; ++k) {
      word.push_back(static_cast<char>('a' + v % 26));
      v /= 26;
    }
    out.push_back(std::move(word));
  }
  return out;
}

const std::vector<std::string>& LargeSynonymVocab() {
  static const auto vocab = MakeVocabulary(3 * kLargeSynonymGroups + kValues);
  return vocab;
}

const std::vector<std::string>& LargeSynonymCorpus() {
  static const auto corpus = [] {
    const auto& vocab = LargeSynonymVocab();
    const size_t members = 3 * kLargeSynonymGroups;
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      const bool hit = ((i * 2654435761u) >> 13) % 5 < 2;
      out.push_back(hit ? vocab[(i * 7919) % members] : vocab[members + i]);
    }
    return out;
  }();
  return corpus;
}

constexpr size_t kHighCardValues = 200000;

const std::vector<std::string>& HighCardWordCorpus() {
  static const auto corpus = MakeVocabulary(kHighCardValues);
  return corpus;
}

std::string SolrSynonymsTextLarge() {
  const auto& vocab = LargeSynonymVocab();
  std::string text;
  for (size_t g = 0; g < kLargeSynonymGroups; ++g) {
    text += vocab[3 * g];
    text += ", ";
    text += vocab[3 * g + 1];
    text += ", ";
    text += vocab[3 * g + 2];
    text += "\n";
  }
  return text;
}

std::string WordnetSynonymsTextLarge() {
  const auto& vocab = LargeSynonymVocab();
  std::string text;
  for (size_t g = 0; g < kLargeSynonymGroups; ++g) {
    const auto id = std::to_string(100000000 + g);
    for (size_t k = 0; k < 3; ++k) {
      text += "s(" + id + "," + std::to_string(k + 1) + ",'" +
              vocab[3 * g + k] + "',a,1,0).\n";
    }
  }
  return text;
}

class BenchSink final : public TokenConsumer, public StoreSink {
 public:
  explicit BenchSink(TokenLayout l) : layout{l} { writer.Bind(*this, this); }

  void OnStore(doc_id_t, bytes_view) final {}

  TokenLayout layout;

  void Consume(TokenBatch& batch, DocRuns) final {
    uint64_t h = 0;
    for (uint32_t i = 0; i < batch.count; ++i) {
      uint64_t lo;
      uint64_t hi;
      std::memcpy(&lo, &batch.terms[i], sizeof lo);
      std::memcpy(&hi, reinterpret_cast<const char*>(&batch.terms[i]) + 8,
                  sizeof hi);
      h ^= lo + hi;
    }
    benchmark::DoNotOptimize(h);
    consumed += batch.count;
  }

  TokenSink writer;
  size_t consumed = 0;
};

using Factory = std::function<Tokenizer::ptr()>;
using CorpusFn = const std::vector<std::string>& (*)();

std::vector<duckdb::string_t> AsValues(const std::vector<std::string>& corpus) {
  std::vector<duckdb::string_t> values;
  values.reserve(corpus.size());
  for (const auto& v : corpus) {
    values.emplace_back(v.c_str(), static_cast<uint32_t>(v.size()));
  }
  return values;
}

constinit std::unique_ptr<duckdb::Connection> gBinder;

duckdb::ClientContext& BinderContext() {
  if (!gBinder) {
    gBinder = std::make_unique<duckdb::Connection>();
  }
  return *gBinder->context;
}

irs::analysis::Tokenizer::ptr MakeBound(Factory make) {
  auto& context = BinderContext();
  auto stream = make();
  stream->Bind(context);
  return stream;
}

void BM_Fill(benchmark::State& state, Factory make, CorpusFn corpus_fn) {
  auto stream = MakeBound(make);
  const auto values = AsValues(corpus_fn());
  BenchSink sink{TokenLayout::Terms};
  for (auto _ : state) {
    for (const auto& v : values) {
      if (!stream->Fill(v, sink.writer, {sink.layout})) {
        continue;
      }
    }
    sink.writer.Finish();
  }
  state.counters["tokens/s"] = benchmark::Counter(
    static_cast<double>(sink.consumed), benchmark::Counter::kIsRate);
}

void FillColumnSpan(analysis::Tokenizer& stream,
                    std::span<const duckdb::string_t> vals, doc_id_t first_doc,
                    TokenSink& sink, TokenLayout layout) {
  duckdb::UnifiedVectorFormat fmt;
  fmt.sel = duckdb::FlatVector::IncrementalSelectionVector();
  fmt.data = reinterpret_cast<duckdb::const_data_ptr_t>(vals.data());
  fmt.physical_type = duckdb::PhysicalType::VARCHAR;
  stream.Fill(fmt, static_cast<uint32_t>(vals.size()), first_doc, sink,
              {layout});
}

void BM_FillColumn(benchmark::State& state, Factory make, CorpusFn corpus_fn) {
  auto stream = MakeBound(make);
  const auto& corpus = corpus_fn();
  std::vector<duckdb::string_t> vals;
  vals.reserve(corpus.size());
  for (size_t i = 0; i < corpus.size(); ++i) {
    vals.emplace_back(corpus[i].data(),
                      static_cast<uint32_t>(corpus[i].size()));
  }
  BenchSink sink{TokenLayout::Terms};
  for (auto _ : state) {
    FillColumnSpan(*stream, vals, 1, sink.writer, sink.layout);
    sink.writer.Finish();
  }
  state.counters["tokens/s"] = benchmark::Counter(
    static_cast<double>(sink.consumed), benchmark::Counter::kIsRate);
}

[[gnu::noinline]] uint64_t ConsumeBatch(TermDictionary& dict, TokenBatch& buf) {
  uint64_t h = 0;
  for (uint32_t i = 0; i < buf.count; ++i) {
    h ^= dict.Insert(buf.terms[i]);
  }
  return h;
}

void BM_FillResolve(benchmark::State& state, Factory make, CorpusFn corpus_fn) {
  auto stream = MakeBound(make);
  const auto values = AsValues(corpus_fn());
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  TermDictionary dict{arena};
  size_t consumed = 0;
  struct ResolveSink final : TokenConsumer, StoreSink {
    ResolveSink(TermDictionary& d, size_t& c) : dict(d), c(c) {
      writer.Bind(*this, this);
    }

    void OnStore(doc_id_t, bytes_view) final {}
    void Consume(TokenBatch& batch, DocRuns) final {
      benchmark::DoNotOptimize(ConsumeBatch(dict, batch));
      c += batch.count;
    }
    TermDictionary& dict;
    size_t& c;
    TokenSink writer;
  } sink{dict, consumed};
  for (auto _ : state) {
    for (const auto& v : values) {
      if (!stream->Fill(v, sink.writer, {TokenLayout::Terms})) {
        continue;
      }
    }
    sink.writer.Finish();
  }
  state.counters["tokens/s"] = benchmark::Counter(static_cast<double>(consumed),
                                                  benchmark::Counter::kIsRate);
}

Tokenizer::ptr MakeKeyword() {
  return KeywordTokenizer::Make({}, tests::MakeCtx());
}

Tokenizer::ptr MakeNorm() {
  NormalizingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  opts.case_convert = Case::Lower;
  opts.accent = false;
  return NormalizingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNormNfkcAccent() {
  NormalizingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  opts.case_convert = Case::Lower;
  opts.accent = false;
  opts.form = NormForm::Nfkc;
  return NormalizingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNormLower() {
  NormalizingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  opts.case_convert = Case::Lower;
  return NormalizingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNormNfc() {
  NormalizingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  return NormalizingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNormFold() {
  NormalizingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  opts.fold = true;
  return NormalizingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNormNfd() {
  NormalizingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  opts.case_convert = Case::Lower;
  opts.form = NormForm::Nfd;
  return NormalizingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNormNfkcCf() {
  NormalizingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  opts.form = NormForm::NfkcCf;
  return NormalizingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeCollation() {
  CollationTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("de");
  return CollationTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeGeoJsonPoint() {
  return GeoJsonTokenizer::Make({.type = GeoJsonTokenizer::Type::Point,
                                 .coding = GeoJsonTokenizer::Coding::S2Point},
                                tests::MakeCtx());
}

Tokenizer::ptr MakeGeoJsonShape() {
  return GeoJsonTokenizer::Make({.type = GeoJsonTokenizer::Type::Shape,
                                 .coding = GeoJsonTokenizer::Coding::Source},
                                tests::MakeCtx());
}

Tokenizer::ptr MakeGeoJsonPointWkb() {
  return GeoJsonTokenizer::Make(
    {.type = GeoJsonTokenizer::Type::Point,
     .coding = GeoJsonTokenizer::Coding::S2Point},
    tests::MakeCtx(duckdb::LogicalTypeId::GEOMETRY));
}

Tokenizer::ptr MakeGeoPoint() {
  return GeoPointTokenizer::Make({}, tests::MakeCtx());
}

Tokenizer::ptr MakeGeoPointWkb() {
  return GeoPointTokenizer::Make(
    {}, tests::MakeCtx(duckdb::LogicalTypeId::GEOMETRY));
}

Tokenizer::ptr MakeStem() {
  StemmingTokenizer::Options opts;
  opts.locale = duckdb::text::Locale::FromName("en");
  return StemmingTokenizer::Make(std::move(opts), tests::MakeCtx());
}

const std::vector<std::string>& LowerWordCorpus() {
  static const auto corpus = [] {
    const char* words[] = {
      "the",     "quick", "brown",     "fox",    "jumps",    "over",
      "lazy",    "dog",   "while",     "seven",  "wizards",  "brew",
      "potions", "under", "moonlight", "and",    "watch",    "distant",
      "ships",   "sail",  "running",   "jumped", "mountain", "river",
      "stone",   "cloud", "wind",      "fire",   "water",    "earth",
      "this",    "those"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      out.push_back(words[(i * 7) % std::size(words)]);
    }
    return out;
  }();
  return corpus;
}

const std::vector<std::string>& ProseWordCorpus() {
  static const auto corpus = [] {
    const char* stop[] = {"the",  "and", "of",  "to",   "is",   "in",
                          "that", "was", "for", "with", "this", "have"};
    const char* content[] = {"quick",    "brown",    "fox",     "jumps",
                             "lazy",     "wizards",  "potions", "moonlight",
                             "database", "mountain", "river",   "distant",
                             "ships",    "stone",    "running", "seven"};
    std::vector<std::string> out;
    out.reserve(kValues);
    for (size_t i = 0; i < kValues; ++i) {
      if (i % 5 < 2) {
        out.push_back(stop[(i * 7) % std::size(stop)]);
      } else {
        out.push_back(content[(i * 11) % std::size(content)]);
      }
    }
    return out;
  }();
  return corpus;
}

Tokenizer::ptr MakeStopwordsEn() {
  return StopwordsTokenizer::Make(
    {.stopwords = tests::Stopwords(
       {"the",  "and",   "over", "under", "a",    "an",   "as",  "at",
        "be",   "by",    "for",  "from",  "has",  "he",   "in",  "is",
        "it",   "its",   "of",   "on",    "that", "to",   "was", "were",
        "will", "with",  "this", "but",   "they", "have", "had", "what",
        "when", "where", "who",  "which", "why",  "how",  "all", "each"})},
    tests::MakeCtx());
}

Tokenizer::ptr MakeStopwords() {
  return StopwordsTokenizer::Make(
    {.stopwords = tests::Stopwords({"the", "and", "over", "under"})},
    tests::MakeCtx());
}

Tokenizer::ptr MakeDelimiter() {
  return DelimitedTokenizer::Make({","}, tests::MakeCtx());
}

Tokenizer::ptr MakeSql(std::string expression) {
  return tests::MakeBound(irs::analysis::TokenizerOptions{SqlTokenizer::Options{
                            .expression = std::move(expression)}},
                          duckdb::LogicalType::VARCHAR, *gBinder->context);
}

Tokenizer::ptr MakeFilterPredicate(std::string predicate) {
  return tests::MakeBound(
    irs::analysis::TokenizerOptions{
      FilterTokensTokenizer::Options{.predicate = std::move(predicate)}},
    duckdb::LogicalType::VARCHAR, *gBinder->context);
}

Tokenizer::ptr MakeSqlUpper() { return MakeSql("upper(input)"); }

Tokenizer::ptr MakeSqlSplit() { return MakeSql("string_split(input, ',')"); }

Tokenizer::ptr MakeSqlSplitLower() {
  return MakeSql("string_split(lower(input), ',')");
}

Tokenizer::ptr MakeUnion2() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(MakeDelimiter());
  subs.push_back(KeywordTokenizer::Make({}, tests::MakeCtx()));
  return std::make_unique<UnionTokenizer>(std::move(subs));
}

Tokenizer::ptr MakeShingle() {
  ShingleConfig::Options opts;
  opts.min_shingle_size = 2;
  opts.max_shingle_size = 4;
  return std::make_unique<ShingleTokenizer>(MakeDelimiter(), std::move(opts));
}

Tokenizer::ptr MakeShingleFrequent() {
  ShingleConfig::Options opts;
  opts.min_shingle_size = 2;
  opts.max_shingle_size = 3;
  for (const char* w : {"the", "and", "over", "under"}) {
    opts.frequent_words.emplace_back(reinterpret_cast<const byte_type*>(w),
                                     std::strlen(w));
  }
  return std::make_unique<ShingleTokenizer>(
    DelimitedTokenizer::Make({" "}, tests::MakeCtx()), std::move(opts));
}

Tokenizer::ptr MakeMultiDelimiterStr() {
  MultiDelimitedTokenizer::Options opts;
  opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>(", "), 2);
  return MultiDelimitedTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeMultiDelimiterStrings() {
  MultiDelimitedTokenizer::Options opts;
  opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>(", "), 2);
  opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>("; "), 2);
  return MultiDelimitedTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeMultiDelimiterFrom(std::initializer_list<const char*> ds) {
  MultiDelimitedTokenizer::Options opts;
  for (const char* d : ds) {
    opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>(d),
                                 std::strlen(d));
  }
  return MultiDelimitedTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeMultiDelimiterStrLong() {
  return MakeMultiDelimiterFrom({"|====SPLIT====|"});
}

Tokenizer::ptr MakeMultiDelimiterStrHostile() {
  return MakeMultiDelimiterFrom({"aaaaaaaaaaaaaaab"});
}

Tokenizer::ptr MakeMultiDelimiterStrVLong() {
  return MakeMultiDelimiterFrom({VLongNeedle().c_str()});
}

Tokenizer::ptr MakeMultiDelimiterStrCollide() {
  return MakeMultiDelimiterFrom({CollideNeedle().c_str()});
}

Tokenizer::ptr MakeMultiDelimiterStrBanner() {
  return MakeMultiDelimiterFrom({BannerNeedle().c_str()});
}

Tokenizer::ptr MakeMultiDelimiterStrTag() {
  return MakeMultiDelimiterFrom({"</section>"});
}

Tokenizer::ptr MakeMultiDelimiterTags() {
  return MakeMultiDelimiterFrom({"</b>", "</i>", "<br>", "<td>", "<tr>", "<em>",
                                 "<li>", "<ul>", "<ol>", "<hr>", "</p>", "</a>",
                                 "</s>", "</u>", "</h2>", "</h3>"});
}

Tokenizer::ptr MakeMultiDelimiterTagsHard() {
  MultiDelimitedTokenizer::Options opts;
  const auto add = [&](const std::string& s) {
    opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>(s.data()),
                                 s.size());
  };
  const auto pad2 = [](int k) {
    return (k < 10 ? "0" : "") + std::to_string(k);
  };
  for (int k = 1; k <= 12; ++k) {
    add("</sect" + pad2(k) + ">");
  }
  for (int k = 1; k <= 8; ++k) {
    add("</long" + pad2(k) + ">");
  }
  for (int k = 1; k <= 4; ++k) {
    add("<meta" + pad2(k) + ">");
  }
  return MultiDelimitedTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeMultiDelimiterMixed8() {
  return MakeMultiDelimiterFrom(
    {", ", "; ", ": ", " - ", " | ", "\t", "--", "\r\n"});
}

Tokenizer::ptr MakeMultiDelimiterChars12() {
  return MakeMultiDelimiterFrom(
    {",", ";", "|", "\t", ":", ".", "!", "?", "/", "\\", "#", "&"});
}

Tokenizer::ptr MakeMultiDelimiter() {
  MultiDelimitedTokenizer::Options opts;
  opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>(","), 1);
  opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>(";"), 1);
  opts.delimiters.emplace_back(reinterpret_cast<const byte_type*>("|"), 1);
  return MultiDelimitedTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakePattern() {
  return PatternTokenizer::Make({.pattern = "\\s+", .group = -1},
                                tests::MakeCtx());
}

Tokenizer::ptr MakePatternChar() {
  return PatternTokenizer::Make({.pattern = ",", .group = -1},
                                tests::MakeCtx());
}

Tokenizer::ptr MakePatternLiteral() {
  return PatternTokenizer::Make({.pattern = "::", .group = -1},
                                tests::MakeCtx());
}
Tokenizer::ptr MakePatternLiteralRegex() {
  return PatternTokenizer::Make({.pattern = ":{2}", .group = -1},
                                tests::MakeCtx());
}
Tokenizer::ptr MakePatternNonWord() {
  return PatternTokenizer::Make({.pattern = "\\W+", .group = -1},
                                tests::MakeCtx());
}
Tokenizer::ptr MakePatternWords() {
  return PatternTokenizer::Make({.pattern = "\\S+", .group = 0},
                                tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlpha() {
  return SplitByNonAlphaTokenizer::Make({}, tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlphaLower() {
  return SplitByNonAlphaTokenizer::Make({.case_convert = Case::Lower},
                                        tests::MakeCtx());
}
using SplitChars = SplitByNonAlphaTokenizer::Options::Chars;
Tokenizer::ptr MakeSplitNonAlphaBytes() {
  return SplitByNonAlphaTokenizer::Make({.chars = SplitChars::AsciiBytes},
                                        tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlphaBytesLower() {
  return SplitByNonAlphaTokenizer::Make(
    {.case_convert = Case::Lower, .chars = SplitChars::AsciiBytes},
    tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlphaAlnum() {
  return SplitByNonAlphaTokenizer::Make({.chars = SplitChars::Alnum},
                                        tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlphaAlnumLower() {
  return SplitByNonAlphaTokenizer::Make(
    {.case_convert = Case::Lower, .chars = SplitChars::Alnum},
    tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlphaLetters() {
  return SplitByNonAlphaTokenizer::Make({.chars = SplitChars::Letters},
                                        tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlphaWhitespace() {
  return SplitByNonAlphaTokenizer::Make({.chars = SplitChars::Whitespace},
                                        tests::MakeCtx());
}
Tokenizer::ptr MakeSplitNonAlphaWhitespaceLower() {
  return SplitByNonAlphaTokenizer::Make(
    {.case_convert = Case::Lower, .chars = SplitChars::Whitespace},
    tests::MakeCtx());
}

Tokenizer::ptr MakePathHierarchy() {
  return PathHierarchyTokenizer::Make({}, tests::MakeCtx());
}

Tokenizer::ptr MakePathHierarchyReverse() {
  return PathHierarchyTokenizer::Make({.reverse = true}, tests::MakeCtx());
}

Tokenizer::ptr MakePathHierarchyReplace() {
  return PathHierarchyTokenizer::Make({.replacement = "__"}, tests::MakeCtx());
}

Tokenizer::ptr MakePathHierarchyReverseReplace() {
  return PathHierarchyTokenizer::Make({.replacement = "__", .reverse = true},
                                      tests::MakeCtx());
}

Tokenizer::ptr MakeNGram(NGramTokenizer::InputType input) {
  NGramTokenizer::Options opts;
  opts.min_gram = 3;
  opts.max_gram = 3;
  opts.preserve_original = false;
  opts.stream_bytes_type = input;
  return NGramTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNGramVariable() {
  NGramTokenizer::Options opts;
  opts.min_gram = 2;
  opts.max_gram = 4;
  opts.preserve_original = false;
  opts.stream_bytes_type = NGramTokenizer::InputType::Binary;
  return NGramTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNGramMode(NGramTokenizer::NGramMode mode) {
  NGramTokenizer::Options opts;
  opts.min_gram = 2;
  opts.max_gram = 4;
  opts.preserve_original = false;
  opts.stream_bytes_type = NGramTokenizer::InputType::Binary;
  opts.ngram_mode = mode;
  return NGramTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNGramPrefix() {
  return MakeNGramMode(NGramTokenizer::NGramMode::Prefix);
}

Tokenizer::ptr MakeNGramSuffix() {
  return MakeNGramMode(NGramTokenizer::NGramMode::Suffix);
}

Tokenizer::ptr MakeNGramPrefixSuffix() {
  return MakeNGramMode(NGramTokenizer::NGramMode::PrefixAndSuffix);
}

Tokenizer::ptr MakeNGramVariableMarked() {
  NGramTokenizer::Options opts;
  opts.min_gram = 2;
  opts.max_gram = 4;
  opts.preserve_original = true;
  opts.stream_bytes_type = NGramTokenizer::InputType::Binary;
  opts.end_marker = irs::ViewCast<irs::byte_type>(std::string_view{"$"});
  return NGramTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNGramFixedMarked() {
  NGramTokenizer::Options opts;
  opts.min_gram = 3;
  opts.max_gram = 3;
  opts.preserve_original = true;
  opts.stream_bytes_type = NGramTokenizer::InputType::Binary;
  opts.start_marker = irs::ViewCast<irs::byte_type>(std::string_view{"^"});
  opts.end_marker = irs::ViewCast<irs::byte_type>(std::string_view{"$"});
  return NGramTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNGramPrefixSuffixMarked() {
  NGramTokenizer::Options opts;
  opts.min_gram = 2;
  opts.max_gram = 4;
  opts.preserve_original = true;
  opts.stream_bytes_type = NGramTokenizer::InputType::Binary;
  opts.start_marker = irs::ViewCast<irs::byte_type>(std::string_view{"^"});
  opts.end_marker = irs::ViewCast<irs::byte_type>(std::string_view{"$"});
  opts.ngram_mode = NGramTokenizer::NGramMode::PrefixAndSuffix;
  return NGramTokenizer::Make(std::move(opts), tests::MakeCtx());
}

Tokenizer::ptr MakeNGramBinary() {
  return MakeNGram(NGramTokenizer::InputType::Binary);
}

Tokenizer::ptr MakeNGramUtf8() {
  return MakeNGram(NGramTokenizer::InputType::UTF8);
}

Tokenizer::ptr MakeSparseNGram() {
  return SparseNGramTokenizer::Make({}, tests::MakeCtx());
}

Tokenizer::ptr MakeSparseNGramCovering() {
  return SparseNGramTokenizer::Make({.covering = true}, tests::MakeCtx());
}

Tokenizer::ptr MakeSparseNGramMin4() {
  return SparseNGramTokenizer::Make({.min_ngram_length = 4}, tests::MakeCtx());
}

Tokenizer::ptr MakeSparseNGramCutoff5() {
  return SparseNGramTokenizer::Make({.min_cutoff_length = 5}, tests::MakeCtx());
}

Tokenizer::ptr MakeWildcard() {
  return WildcardConfig::Make({}, tests::MakeCtx());
}

Tokenizer::ptr MakeText() { return TextTokenizer::Make({}, tests::MakeCtx()); }

Tokenizer::ptr MakeTextGrapheme() {
  return TextTokenizer::Make(
    {.separate = TextTokenizer::Options::Separate::Grapheme,
     .accept = TextTokenizer::Options::Accept::Graphic,
     .convert = Case::None},
    tests::MakeCtx());
}

template<TextTokenizer::Options::Separate Separate>
Tokenizer::ptr MakeTextSeparate() {
  return TextTokenizer::Make({.separate = Separate,
                              .accept = TextTokenizer::Options::Accept::Any,
                              .convert = Case::None},
                             tests::MakeCtx());
}

Tokenizer::ptr MakeIcuText() {
  return IcuTextTokenizer::Make(
    {.locale = duckdb::text::Locale::FromName("en_US")}, tests::MakeCtx());
}

Tokenizer::ptr MakeIcuSentence() {
  return IcuTextTokenizer::Make(
    {.separate = IcuTextTokenizer::Options::Separate::Sentence,
     .locale = duckdb::text::Locale::FromName("en_US")},
    tests::MakeCtx());
}

Tokenizer::ptr MakeSolrSynonyms() {
  return SolrSynonymsTokenizer::Make({.synonyms_text = SolrSynonymsText()},
                                     tests::MakeCtx());
}

Tokenizer::ptr MakeSolrSynonymsLarge() {
  return SolrSynonymsTokenizer::Make({.synonyms_text = SolrSynonymsTextLarge()},
                                     tests::MakeCtx());
}

Tokenizer::ptr MakePipelineTextImpl(bool seg_lower) {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(TextTokenizer::Make(
    {.convert = seg_lower ? irs::Case::Lower : irs::Case::None},
    tests::MakeCtx()));
  {
    NormalizingTokenizer::Options o;
    o.locale = duckdb::text::Locale::FromName("en");
    o.case_convert = seg_lower ? Case::None : Case::Lower;
    o.accent = false;
    subs.push_back(NormalizingTokenizer::Make(std::move(o), tests::MakeCtx()));
  }
  {
    StopwordsTokenizer::Options s;
    s.stopwords = tests::Stopwords({"the", "and", "of", "a"});
    subs.push_back(StopwordsTokenizer::Make(std::move(s), tests::MakeCtx()));
  }
  {
    StemmingTokenizer::Options o;
    o.locale = duckdb::text::Locale::FromName("en");
    subs.push_back(StemmingTokenizer::Make(std::move(o), tests::MakeCtx()));
  }
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineText() { return MakePipelineTextImpl(false); }
Tokenizer::ptr MakePipelineTextSegLower() { return MakePipelineTextImpl(true); }

Tokenizer::ptr MakePipelineSegNGram() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(
    TextTokenizer::Make({.convert = irs::Case::Lower}, tests::MakeCtx()));
  NGramTokenizer::Options o;
  o.min_gram = 3;
  o.max_gram = 3;
  o.preserve_original = false;
  o.stream_bytes_type = NGramTokenizer::InputType::UTF8;
  subs.push_back(NGramTokenizer::Make(std::move(o), tests::MakeCtx()));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineT2() {
  PipelineConfig::Options popts;
  auto add = [&](TokenizerOptions cfg) {
    popts.children.push_back(
      std::make_unique<TokenizerOptions>(std::move(cfg)));
  };
  {
    TokenizerOptions c;
    c.config = DelimitedTokenizer::Options{.delimiter = ","};
    add(std::move(c));
  }
  {
    TokenizerOptions c;
    StopwordsTokenizer::Options s;
    s.stopwords = tests::Stopwords({"field1", "field3", "field5", "field7"});
    c.config = std::move(s);
    add(std::move(c));
  }
  TokenizerOptions cfg;
  cfg.config = std::move(popts);
  return tests::MakeBound(cfg, duckdb::LogicalType::VARCHAR, BinderContext());
}

Tokenizer::ptr MakePipelineT2NGram() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(DelimitedTokenizer::Make({","}, tests::MakeCtx()));
  NGramTokenizer::Options o;
  o.min_gram = 2;
  o.max_gram = 3;
  o.preserve_original = false;
  o.stream_bytes_type = NGramTokenizer::InputType::UTF8;
  subs.push_back(NGramTokenizer::Make(std::move(o), tests::MakeCtx()));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

std::string PipelineSynText() {
  std::string text;
  for (size_t i = 0; i < 16; ++i) {
    const auto n = std::to_string(i * 12 + 2);
    text += "field" + n + " => f" + n + "a, f" + n + "b\n";
  }
  return text;
}

Tokenizer::ptr MakePipelineT2Syn() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(DelimitedTokenizer::Make({","}, tests::MakeCtx()));
  StopwordsTokenizer::Options s;
  s.stopwords = tests::Stopwords({"field1", "field3", "field5", "field7"});
  subs.push_back(StopwordsTokenizer::Make(std::move(s), tests::MakeCtx()));
  subs.push_back(SolrSynonymsTokenizer::Make(
    {.synonyms_text = PipelineSynText()}, tests::MakeCtx()));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineT2RewriteImpl(bool with_stem) {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(DelimitedTokenizer::Make({","}, tests::MakeCtx()));
  {
    NormalizingTokenizer::Options o;
    o.locale = duckdb::text::Locale::FromName("en");
    o.case_convert = Case::Lower;
    o.accent = false;
    subs.push_back(NormalizingTokenizer::Make(std::move(o), tests::MakeCtx()));
  }
  if (with_stem) {
    StemmingTokenizer::Options o;
    o.locale = duckdb::text::Locale::FromName("en");
    subs.push_back(StemmingTokenizer::Make(std::move(o), tests::MakeCtx()));
  }
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}
Tokenizer::ptr MakePipelineT2Coll() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(DelimitedTokenizer::Make({","}, tests::MakeCtx()));
  subs.push_back(CollationTokenizer::Make(
    {.locale = duckdb::text::Locale::FromName("en_US.UTF-8")},
    tests::MakeCtx()));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineSegStop() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(
    TextTokenizer::Make({.convert = irs::Case::None}, tests::MakeCtx()));
  {
    StopwordsTokenizer::Options o;
    o.stopwords = tests::Stopwords({"the", "and", "of", "a"});
    subs.push_back(StopwordsTokenizer::Make(std::move(o), tests::MakeCtx()));
  }
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineSegThen(Tokenizer::ptr stage) {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(
    TextTokenizer::Make({.convert = irs::Case::Lower}, tests::MakeCtx()));
  subs.push_back(std::move(stage));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineSegLength() {
  return MakePipelineSegThen(FilterTokensTokenizer::Make(
    {.min_length = 2, .max_length = 6}, tests::MakeCtx()));
}

Tokenizer::ptr MakePipelineSegLengthLambda() {
  return MakePipelineSegThen(
    MakeFilterPredicate("length(input) BETWEEN 2 AND 6"));
}

Tokenizer::ptr MakePipelineSegLengthSql() {
  return MakePipelineSegThen(
    MakeSql("CASE WHEN length(input) BETWEEN 2 AND 6 THEN input END"));
}

Tokenizer::ptr MakePipelineSegStopLambda() {
  return MakePipelineSegThen(
    MakeFilterPredicate("input NOT IN ('the', 'and', 'of', 'a')"));
}

Tokenizer::ptr MakeHtmlStrip() {
  return HtmlStripTokenizer::Make({}, tests::MakeCtx());
}

Tokenizer::ptr MakeHtmlStripJoin() {
  return HtmlStripTokenizer::Make({.join_inline_tags = true}, tests::MakeCtx());
}

Tokenizer::ptr MakePipelineHtmlSplit() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(HtmlStripTokenizer::Make({}, tests::MakeCtx()));
  subs.push_back(SplitByNonAlphaTokenizer::Make({.case_convert = Case::Lower},
                                                tests::MakeCtx()));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineHtmlText() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(HtmlStripTokenizer::Make({}, tests::MakeCtx()));
  subs.push_back(TextTokenizer::Make({}, tests::MakeCtx()));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineT2Norm() { return MakePipelineT2RewriteImpl(false); }
Tokenizer::ptr MakePipelineT2Stem() { return MakePipelineT2RewriteImpl(true); }

Tokenizer::ptr MakePipelineT2Sql() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(DelimitedTokenizer::Make({","}, tests::MakeCtx()));
  subs.push_back(MakeSql("upper(input)"));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakePipelineSqlSplitNorm() {
  std::vector<Tokenizer::ptr> subs;
  subs.push_back(MakeSql("string_split(input, ',')"));
  NormalizingTokenizer::Options o;
  o.locale = duckdb::text::Locale::FromName("en");
  o.case_convert = Case::Lower;
  o.accent = false;
  subs.push_back(NormalizingTokenizer::Make(std::move(o), tests::MakeCtx()));
  return std::make_unique<PipelineTokenizer>(std::move(subs));
}

Tokenizer::ptr MakeWordnetSynonyms() {
  return WordnetSynonymsTokenizer::Make(
    {.synonyms_text = WordnetSynonymsText()}, tests::MakeCtx());
}

Tokenizer::ptr MakeWordnetSynonymsLarge() {
  return WordnetSynonymsTokenizer::Make(
    {.synonyms_text = WordnetSynonymsTextLarge()}, tests::MakeCtx());
}

#define TOKENIZER_BENCH(name, factory, corpus)               \
  BENCHMARK_CAPTURE(BM_Fill, name, &factory, &corpus)        \
    ->Unit(benchmark::kMillisecond);                         \
  BENCHMARK_CAPTURE(BM_FillColumn, name, &factory, &corpus)  \
    ->Unit(benchmark::kMillisecond);                         \
  BENCHMARK_CAPTURE(BM_FillResolve, name, &factory, &corpus) \
    ->Unit(benchmark::kMillisecond)

TOKENIZER_BENCH(keyword, MakeKeyword, WordCorpus);
TOKENIZER_BENCH(norm, MakeNorm, WordCorpus);
BENCHMARK_CAPTURE(BM_Fill, norm_nfkc_accent, &MakeNormNfkcAccent, &AccentCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_unicode, &MakeNorm, &TextUnicodeCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_cyrillic, &MakeNorm, &TextCyrillicCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_lower, &MakeNormLower, &WordCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_lower_accent, &MakeNormLower, &AccentCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_lower_cyrillic, &MakeNormLower,
                  &TextCyrillicCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_fold, &MakeNormFold, &WordCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_fold_accent, &MakeNormFold, &AccentCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_fold_cyrillic, &MakeNormFold,
                  &TextCyrillicCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_nfd_accent, &MakeNormNfd, &AccentCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_nfkc_cf, &MakeNormNfkcCf, &WordCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_nfkc_cf_accent, &MakeNormNfkcCf, &AccentCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(collation, MakeCollation, WordCorpus);
TOKENIZER_BENCH(geojson_point, MakeGeoJsonPoint, GeoJsonPointCorpus);
TOKENIZER_BENCH(geojson_point_wkb, MakeGeoJsonPointWkb, GeoWkbPointCorpus);
TOKENIZER_BENCH(geojson_shape, MakeGeoJsonShape, GeoJsonShapeCorpus);
TOKENIZER_BENCH(geopoint, MakeGeoPoint, GeoPointArrayCorpus);
TOKENIZER_BENCH(geopoint_wkb, MakeGeoPointWkb, GeoWkbPointCorpus);
TOKENIZER_BENCH(stem, MakeStem, WordCorpus);
BENCHMARK_CAPTURE(BM_Fill, stem_highcard, &MakeStem, &HighCardWordCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(stopwords, MakeStopwords, WordCorpus);
TOKENIZER_BENCH(stopwords_en, MakeStopwordsEn, LowerWordCorpus);
TOKENIZER_BENCH(stopwords_en_prose, MakeStopwordsEn, ProseWordCorpus);
TOKENIZER_BENCH(delimiter, MakeDelimiter, CsvCorpus);
TOKENIZER_BENCH(sql_upper, MakeSqlUpper, WordCorpus);
TOKENIZER_BENCH(sql_split, MakeSqlSplit, CsvCorpus);
TOKENIZER_BENCH(sql_split_lower, MakeSqlSplitLower, CsvCorpus);
TOKENIZER_BENCH(shingle, MakeShingle, CsvCorpus);
TOKENIZER_BENCH(shingle_long, MakeShingle, LongCsvCorpus);
TOKENIZER_BENCH(shingle_frequent, MakeShingleFrequent, TextCorpus);
TOKENIZER_BENCH(union_2, MakeUnion2, CsvCorpus);
TOKENIZER_BENCH(union_2_long, MakeUnion2, LongCsvCorpus);
TOKENIZER_BENCH(delimiter_mixed, MakeDelimiter, MixedCsvCorpus);
TOKENIZER_BENCH(multi_delimiter, MakeMultiDelimiter, CsvCorpus);
TOKENIZER_BENCH(multi_delimiter_mixed, MakeMultiDelimiter, MixedCsvCorpus);
TOKENIZER_BENCH(multi_delimiter_str, MakeMultiDelimiterStr, SepCsvCorpus);
TOKENIZER_BENCH(multi_delimiter_strings, MakeMultiDelimiterStrings,
                MultiSepCsvCorpus);
TOKENIZER_BENCH(multi_delimiter_str_long, MakeMultiDelimiterStrLong,
                LongSepCorpus);
TOKENIZER_BENCH(multi_delimiter_str_hostile, MakeMultiDelimiterStrHostile,
                HostileRunCorpus);
TOKENIZER_BENCH(multi_delimiter_str_vlong, MakeMultiDelimiterStrVLong,
                VLongSepCorpus);
TOKENIZER_BENCH(multi_delimiter_str_collide, MakeMultiDelimiterStrCollide,
                CollideCorpus);
TOKENIZER_BENCH(multi_delimiter_str_banner, MakeMultiDelimiterStrBanner,
                BannerCorpus);
TOKENIZER_BENCH(multi_delimiter_str_tag, MakeMultiDelimiterStrTag,
                MarkupCorpus);
TOKENIZER_BENCH(multi_delimiter_tags, MakeMultiDelimiterTags, MarkupCorpus);
TOKENIZER_BENCH(multi_delimiter_tags_hard, MakeMultiDelimiterTagsHard,
                HardTagCorpus);
TOKENIZER_BENCH(multi_delimiter_mixed8, MakeMultiDelimiterMixed8,
                MixedSepProseCorpus);
BENCHMARK_CAPTURE(BM_Fill, multi_delimiter_chars12, &MakeMultiDelimiterChars12,
                  &CsvCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, multi_delimiter_chars12_prose,
                  &MakeMultiDelimiterChars12, &MixedSepProseCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(pattern, MakePattern, TextCorpus);
BENCHMARK_CAPTURE(BM_Fill, pattern_char, &MakePatternChar, &CsvCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, pattern_char_sparse, &MakePatternChar, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, pattern_literal, &MakePatternLiteral, &ColonCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, pattern_literal_regex, &MakePatternLiteralRegex,
                  &ColonCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, pattern_nonword, &MakePatternNonWord, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, pattern_words, &MakePatternWords, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha, &MakeSplitNonAlpha, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_lower, &MakeSplitNonAlphaLower,
                  &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_ascii_bytes, &MakeSplitNonAlphaBytes,
                  &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_ascii_bytes_lower,
                  &MakeSplitNonAlphaBytesLower, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_cjk, &MakeSplitNonAlpha, &CjkCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_ascii_bytes_cjk,
                  &MakeSplitNonAlphaBytes, &CjkCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_ascii_bytes_lower_cyrillic,
                  &MakeSplitNonAlphaBytesLower, &TextCyrillicCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_alnum, &MakeSplitNonAlphaAlnum,
                  &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_alnum_lower,
                  &MakeSplitNonAlphaAlnumLower, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_alnum_cjk, &MakeSplitNonAlphaAlnum,
                  &CjkCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_alnum_lower_cyrillic,
                  &MakeSplitNonAlphaAlnumLower, &TextCyrillicCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_letters, &MakeSplitNonAlphaLetters,
                  &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_whitespace,
                  &MakeSplitNonAlphaWhitespace, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_whitespace_lower,
                  &MakeSplitNonAlphaWhitespaceLower, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_whitespace_cjk,
                  &MakeSplitNonAlphaWhitespace, &CjkCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, split_non_alpha_whitespace_lower_cyrillic,
                  &MakeSplitNonAlphaWhitespaceLower, &TextCyrillicCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(path_hierarchy, MakePathHierarchy, PathCorpus);
TOKENIZER_BENCH(path_hierarchy_reverse, MakePathHierarchyReverse, PathCorpus);
TOKENIZER_BENCH(path_hierarchy_replace, MakePathHierarchyReplace, PathCorpus);
TOKENIZER_BENCH(path_hierarchy_reverse_replace, MakePathHierarchyReverseReplace,
                PathCorpus);
TOKENIZER_BENCH(ngram_binary, MakeNGramBinary, TextCorpus);
TOKENIZER_BENCH(ngram_variable, MakeNGramVariable, TextCorpus);
TOKENIZER_BENCH(ngram_variable_words, MakeNGramVariable, WordCorpus);
TOKENIZER_BENCH(ngram_variable_long, MakeNGramVariable, LongTextCorpus);
TOKENIZER_BENCH(ngram_variable_marked, MakeNGramVariableMarked, TextCorpus);
TOKENIZER_BENCH(ngram_variable_marked_long, MakeNGramVariableMarked,
                LongTextCorpus);
TOKENIZER_BENCH(ngram_fixed_marked, MakeNGramFixedMarked, TextCorpus);
TOKENIZER_BENCH(ngram_prefix_suffix_marked, MakeNGramPrefixSuffixMarked,
                TextCorpus);
TOKENIZER_BENCH(ngram_prefix, MakeNGramPrefix, TextCorpus);
TOKENIZER_BENCH(ngram_suffix, MakeNGramSuffix, TextCorpus);
TOKENIZER_BENCH(ngram_prefix_suffix, MakeNGramPrefixSuffix, TextCorpus);
TOKENIZER_BENCH(ngram_utf8, MakeNGramUtf8, TextCorpus);
BENCHMARK_CAPTURE(BM_Fill, ngram_utf8_unicode, &MakeNGramUtf8,
                  &TextUnicodeCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(sparse_ngram, MakeSparseNGram, TextCorpus);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_covering, &MakeSparseNGramCovering,
                  &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_long, &MakeSparseNGram, &LongTextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_long_covering, &MakeSparseNGramCovering,
                  &LongTextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_min4, &MakeSparseNGramMin4, &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_cutoff5, &MakeSparseNGramCutoff5,
                  &TextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_long_min4, &MakeSparseNGramMin4,
                  &LongTextCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_cjk, &MakeSparseNGram, &CjkCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, sparse_ngram_cjk_min4, &MakeSparseNGramMin4,
                  &CjkCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(wildcard, MakeWildcard, TextCorpus);
BENCHMARK_CAPTURE(BM_Fill, wildcard_unicode, &MakeWildcard, &TextUnicodeCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(text, MakeText, TextCorpus);
BENCHMARK_CAPTURE(BM_Fill, text_unicode, &MakeText, &TextUnicodeCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(text_grapheme, MakeTextGrapheme, TextCorpus);
TOKENIZER_BENCH(text_grapheme_cjk, MakeTextGrapheme, CjkCorpus);
BENCHMARK_CAPTURE(BM_Fill, text_grapheme_prose, &MakeTextGrapheme, &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, text_sentence,
                  &MakeTextSeparate<TextTokenizer::Options::Separate::Sentence>,
                  &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, text_line,
                  &MakeTextSeparate<TextTokenizer::Options::Separate::Line>,
                  &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(
  BM_Fill, text_paragraph,
  &MakeTextSeparate<TextTokenizer::Options::Separate::Paragraph>, &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_nfc_prose, &MakeNormNfc, &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_lower_prose, &MakeNormLower, &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_fold_prose, &MakeNormFold, &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, norm_nfd_prose, &MakeNormNfd, &ProseCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(icu_text, MakeIcuText, TextCorpus);
BENCHMARK_CAPTURE(BM_Fill, icu_text_unicode, &MakeIcuText, &TextUnicodeCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(icu_text_cjk, MakeIcuText, CjkCorpus);
TOKENIZER_BENCH(icu_text_sentence, MakeIcuSentence, TextCorpus);
TOKENIZER_BENCH(pipeline_text_en, MakePipelineText, TextCorpus);
BENCHMARK_CAPTURE(BM_FillColumn, pipeline_text_en_mixed, &MakePipelineText,
                  &TextMixedCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(pipeline_text_en_seglower, MakePipelineTextSegLower,
                TextCorpus);
TOKENIZER_BENCH(pipeline_seg_ngram, MakePipelineSegNGram, TextCorpus);
TOKENIZER_BENCH(pipeline_seg_stop, MakePipelineSegStop, TextCorpus);
TOKENIZER_BENCH(pipeline_seg_length, MakePipelineSegLength, TextCorpus);
TOKENIZER_BENCH(pipeline_seg_length_lambda, MakePipelineSegLengthLambda,
                TextCorpus);
TOKENIZER_BENCH(pipeline_seg_length_sql, MakePipelineSegLengthSql, TextCorpus);
TOKENIZER_BENCH(pipeline_seg_stop_lambda, MakePipelineSegStopLambda,
                TextCorpus);
BENCHMARK_CAPTURE(BM_Fill, pipeline_seg_length_cyrillic, &MakePipelineSegLength,
                  &TextCyrillicCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(strip_html, MakeHtmlStrip, MarkupCorpus);
TOKENIZER_BENCH(strip_html_join, MakeHtmlStripJoin, MarkupCorpus);
TOKENIZER_BENCH(strip_html_prose, MakeHtmlStrip, ProseMarkupCorpus);
TOKENIZER_BENCH(strip_html_join_prose, MakeHtmlStripJoin, ProseMarkupCorpus);
TOKENIZER_BENCH(pipeline_strip_html_split, MakePipelineHtmlSplit, MarkupCorpus);
TOKENIZER_BENCH(pipeline_strip_html_text, MakePipelineHtmlText,
                ProseMarkupCorpus);
BENCHMARK_CAPTURE(BM_Fill, pipeline_t2coll, &MakePipelineT2Coll, &CsvCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, pipeline_text_en_unicode, &MakePipelineText,
                  &TextUnicodeCorpus)
  ->Unit(benchmark::kMillisecond);
BENCHMARK_CAPTURE(BM_Fill, pipeline_text_en_seglower_unicode,
                  &MakePipelineTextSegLower, &TextUnicodeCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(solr_synonyms, MakeSolrSynonyms, SynonymCorpus);
TOKENIZER_BENCH(solr_synonyms_large, MakeSolrSynonymsLarge, LargeSynonymCorpus);
TOKENIZER_BENCH(pipeline_t2, MakePipelineT2, CsvCorpus);
TOKENIZER_BENCH(pipeline_t2_ngram, MakePipelineT2NGram, CsvCorpus);
BENCHMARK_CAPTURE(BM_FillColumn, pipeline_t2_ngram_long, &MakePipelineT2NGram,
                  &LongCsvCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(pipeline_t2syn, MakePipelineT2Syn, CsvCorpus);
TOKENIZER_BENCH(pipeline_t2norm, MakePipelineT2Norm, CsvCorpus);
BENCHMARK_CAPTURE(BM_Fill, pipeline_t2norm_long, &MakePipelineT2Norm,
                  &LongCsvCorpus)
  ->Unit(benchmark::kMillisecond);
TOKENIZER_BENCH(pipeline_t2stem, MakePipelineT2Stem, CsvCorpus);
TOKENIZER_BENCH(pipeline_t2sql, MakePipelineT2Sql, CsvCorpus);
TOKENIZER_BENCH(pipeline_sqlsplit_norm, MakePipelineSqlSplitNorm, CsvCorpus);
TOKENIZER_BENCH(wordnet_synonyms, MakeWordnetSynonyms, SynonymCorpus);
TOKENIZER_BENCH(wordnet_synonyms_large, MakeWordnetSynonymsLarge,
                LargeSynonymCorpus);

}  // namespace

static int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  const int rc = sdb::bench::RunBenchmarks(argc, argv);
  gBinder.reset();
  sdb::bench::StopEngine();
  return rc;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
