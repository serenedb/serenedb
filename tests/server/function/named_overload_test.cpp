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

#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "server/function/overloads.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/set.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

TEST(NamedOverloadTest, AliasWinsOverBaseAndCanFallBackToBase) {
  const auto json = LogicalType::JSON();
  const LogicalType text{LogicalType::VARCHAR};
  ScalarFunctionSet named{"identify_json"};
  named.AddFunction(ScalarFunction{{text}, LogicalType::INTEGER, nullptr});
  EXPECT_EQ(ChooseOverloads(named, ArgumentTypes{{{}, &json}}),
            OverloadIndexes{0});
  named.AddFunction(ScalarFunction{{json}, LogicalType::INTEGER, nullptr});
  EXPECT_EQ(ChooseOverloads(named, ArgumentTypes{{{}, &json}}),
            OverloadIndexes{1});
  EXPECT_EQ(ChooseOverloads(named, ArgumentTypes{{{}, &text}}),
            OverloadIndexes{0});
}

TEST(NamedOverloadTest, ScopedCallsNeedTheNamedArgument) {
  const auto point = GeoTypes::POINT_2D();
  const LogicalType text{LogicalType::VARCHAR};
  const LogicalType number{LogicalType::INTEGER};
  ScalarFunctionSet functions{"identify_point"};
  functions.AddFunction(ScalarFunction{{text}, number, nullptr});
  ScalarFunction scoped{{point}, number, nullptr};
  scoped.GetSignature().SetTypeScoped();
  functions.AddFunction(std::move(scoped));
  EXPECT_TRUE(ChooseOverloads(functions, ArgumentTypes{{{}, &number}}).empty());
  EXPECT_EQ(ChooseOverloads(functions, ArgumentTypes{{{}, &point}}),
            OverloadIndexes{1});
  ScalarFunctionSet added{"identify_point"};
  added.AddFunction(ScalarFunction{{number}, number, nullptr});
  ASSERT_TRUE(functions.Merge(std::move(added)));
  EXPECT_EQ(ChooseOverloads(functions, ArgumentTypes{{{}, &text}}),
            OverloadIndexes{0});
  EXPECT_EQ(ChooseOverloads(functions, ArgumentTypes{{{}, &number}}),
            OverloadIndexes{1});
  EXPECT_EQ(ChooseOverloads(functions, ArgumentTypes{{{}, &point}}),
            OverloadIndexes{2});
}

}  // namespace
}  // namespace duckdb
