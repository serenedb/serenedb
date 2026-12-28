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

#include <absl/strings/match.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <type_traits>
#include <utility>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace down_cast_test {

using irs::utils::downCast;

enum class Kind {
  Any,
  Cat,
  Dog,
};

struct Animal {
  explicit Animal(Kind kind) : kind{kind} {}
  virtual ~Animal() = default;

  template<typename T>
  bool AllowsDownCast() const {
    return T::TYPE == Kind::Any || kind == T::TYPE;
  }

  Kind kind;
};

struct Pet : Animal {
  static constexpr auto TYPE = Kind::Any;

  using Animal::Animal;
};

struct Cat : Pet {
  static constexpr auto TYPE = Kind::Cat;

  explicit Cat(Kind kind = TYPE) : Pet{kind} {}
};

struct Dog : Pet {
  static constexpr auto TYPE = Kind::Dog;

  Dog() : Pet{TYPE} {}
};

struct Token {
  Token(Kind kind, int& destroyed) : kind{kind}, destroyed{destroyed} {}
  ~Token() { ++destroyed; }

  template<typename T>
  bool AllowsDownCast() const {
    return kind == T::TYPE;
  }

  Kind kind;
  int& destroyed;
};

struct CatToken : Token {
  static constexpr auto TYPE = Kind::Cat;

  explicit CatToken(int& destroyed) : Token{TYPE, destroyed} {}
};

struct DogToken : Token {
  static constexpr auto TYPE = Kind::Dog;
};

struct Shape {
  virtual ~Shape() = default;
};

struct Circle : Shape {};

struct Square : Shape {};

template<typename Cast>
std::string ErrorOf(Cast&& cast) {
  try {
    cast();
  } catch (const duckdb::InternalException& e) {
    return e.what();
  }
  return {};
}

TEST(DownCast, TakesTheOwnTypeAndABase) {
  Cat cat;
  Animal& animal = cat;
  EXPECT_EQ(&downCast<Animal>(animal), &animal);
  EXPECT_EQ(&downCast<Animal>(cat), &animal);
  static_assert(noexcept(downCast<Animal>(animal)));

  std::unique_ptr<Cat> unique = std::make_unique<Cat>();
  const auto* const address = unique.get();
  EXPECT_EQ(downCast<Animal>(std::move(unique)).get(), address);
}

TEST(DownCast, KeepsTheObjectAndItsConst) {
  Cat cat;
  Animal& animal = cat;
  EXPECT_EQ(&downCast<Cat>(animal), &cat);
  EXPECT_EQ(downCast<Cat>(&animal), &cat);
  static_assert(std::is_same_v<decltype(downCast<Cat>(animal)), Cat&>);
  static_assert(
    std::is_same_v<decltype(downCast<Cat>(std::as_const(animal))), const Cat&>);
  static_assert(std::is_same_v<decltype(downCast<Cat>(&std::as_const(animal))),
                               const Cat*>);

  const std::shared_ptr<Animal> shared = std::make_shared<Cat>();
  EXPECT_EQ(downCast<Cat>(shared), shared);

  std::unique_ptr<Animal> unique = std::make_unique<Cat>();
  const auto* const address = unique.get();
  EXPECT_EQ(downCast<Cat>(std::move(unique)).get(), address);
}

TEST(DownCast, NullStaysNull) {
  EXPECT_FALSE(downCast<Cat>(static_cast<Animal*>(nullptr)));
  EXPECT_FALSE(downCast<Cat>(std::shared_ptr<Animal>{}));
  EXPECT_FALSE(downCast<Cat>(std::unique_ptr<Animal>{}));
}

TEST(DownCast, AbstractTargetTakesEveryTag) {
  Cat cat;
  Dog dog;
  EXPECT_EQ(&downCast<Pet>(static_cast<Animal&>(cat)), &cat);
  EXPECT_EQ(&downCast<Pet>(static_cast<Animal&>(dog)), &dog);
}

TEST(DownCast, ClassWithoutATag) {
  Circle circle;
  Shape& shape = circle;
  EXPECT_EQ(&downCast<Circle>(shape), &circle);
  static_assert(noexcept(downCast<Circle>(shape)));
}

TEST(DownCast, WrongTagThrows) {
  Cat mislabeled{Kind::Dog};
  Animal& animal = mislabeled;
  static_assert(!noexcept(downCast<Cat>(animal)));
  EXPECT_TRUE(absl::StrContains(
    ErrorOf([&] { downCast<Cat>(animal); }),
    "Failed to cast down_cast_test::Cat to down_cast_test::Cat"));
}

TEST(DownCast, ClassWithoutVirtualFunctions) {
  int destroyed = 0;
  CatToken cat{destroyed};
  Token& token = cat;
  EXPECT_EQ(&downCast<CatToken>(token), &cat);
  constexpr auto* kError =
    "Failed to cast down_cast_test::Token to down_cast_test::DogToken";
  EXPECT_TRUE(
    absl::StrContains(ErrorOf([&] { downCast<DogToken>(token); }), kError));
  EXPECT_TRUE(absl::StrContains(ErrorOf([&] {
                                  downCast<DogToken>(std::make_shared<Token>(
                                    Kind::Cat, destroyed));
                                }),
                                kError));
  EXPECT_EQ(destroyed, 1);
  EXPECT_TRUE(absl::StrContains(ErrorOf([&] {
                                  downCast<DogToken>(std::make_unique<Token>(
                                    Kind::Cat, destroyed));
                                }),
                                kError));
  EXPECT_EQ(destroyed, 2);
}

#ifdef SDB_DEV
TEST(DownCast, WrongTypeDies) {
  Cat cat;
  Animal& animal = cat;
  EXPECT_DEATH(downCast<Dog>(animal), "dynamic_cast");
  Circle circle;
  Shape& shape = circle;
  EXPECT_DEATH(downCast<Square>(shape), "dynamic_cast");
}
#endif

}  // namespace down_cast_test
