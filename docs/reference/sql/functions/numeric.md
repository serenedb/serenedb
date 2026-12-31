---
redirect_from:
    - /docs/sql/functions/numeric
title: "Numeric functions: math, rounding, formatting"
sidebar_label: Numeric Functions
description: "Use arithmetic operators and math functions such as round, abs and sqrt in SQL. Covers integer division, overflow and number formatting with to_char."
split: headings
sidebar_position: 5
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->

## Numeric Operators

The table below shows the available mathematical operators for [numeric types](../types/numeric.md).

<!-- markdownlint-disable MD056 -->

| Operator | Description               | Example    | Result |
| -------- | ------------------------- | ---------- | ------ |
| `+`      | Addition                  | `2 + 3`    | `5`    |
| `-`      | Subtraction               | `2 - 3`    | `-1`   |
| `*`      | Multiplication            | `2 * 3`    | `6`    |
| `/`      | Division                  | `5 / 2`    | `2`    |
| `//`     | Division                  | `5 // 2`   | `2`    |
| `%`      | Modulo (remainder)        | `5 % 4`    | `1`    |
| `**`     | Exponent                  | `3 ** 4`   | `81`   |
| `^`      | Exponent (alias for `**`) | `3 ^ 4`    | `81`   |
| `&`      | Bitwise AND               | `91 & 15`  | `11`   |
| <code>&#124;</code> | Bitwise OR | <code>32 &#124; 3</code> | `35` |
| `<<`     | Bitwise shift left        | `1 << 4`   | `16`   |
| `>>`     | Bitwise shift right       | `8 >> 2`   | `2`    |
| `~`      | Bitwise negation          | `~15`      | `-16`  |
| `!`      | Factorial of `x`          | `4!`       | `24`   |

<!-- markdownlint-enable MD056 -->

### Division and Modulo Operators

There are two division operators: `/` and `//`. They are equivalent when at least one of the operands is a `DECIMAL`, a `FLOAT` or a `DOUBLE`. When both operands are integers, `//` performs integer division (`5 // 2 = 2`) and `/` follows the [`integer_division`](../../settings.md#other) setting, on by default: a server and `serenedb shell` truncate like PostgreSQL (`5 / 2 = 2`). Write `5 / 2.0` for a fractional result. A division or modulo by zero fails with a `Division by zero` error, SQLSTATE `22012` as in PostgreSQL. To return `NULL` for one expression, wrap it in `TRY(...)`:

<SqlLogicTest id="reference/sql/functions/numeric/division_by_zero" />

### Integer Overflow

Integer `+`, `-`, `*` and unary minus fail with an overflow error when the result does not fit the type. After `SET integer_overflow = 'wrap'` they keep the low bits of the result instead, the two's complement wraparound of machine arithmetic; `RESET integer_overflow` restores the error. Casts and division are always checked. An overflow with each setting:

<SqlLogicTest id="reference/sql/functions/numeric/integer_overflow" />

`wrap` trades exactness on overflow for speed: comparisons and sums are still rewritten as if integer arithmetic could not overflow. When a result does wrap, a comparison or a sum over it may see the exact value instead of the wrapped one. For example, `x + 1 < 0` can be `false` for the largest `INTEGER` while `x + 1` itself returns a negative number, and `SUM(x + 1)` can return the exact sum. Queries whose arithmetic does not overflow return the same results in both modes.

### Supported Types

The bitwise operators and the factorial work only on [fixed-width integer types](../types/numeric.md#fixed-width-integer-types). The other operators are available for all numeric data types.

## Numeric Functions

The table below shows the available mathematical functions.

| Name                                                                   | Description                                                                                                                                                                                    |
| :--------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`@(x)`](#x)                                                           | Absolute value, as a prefix operator. Alias of `abs`.                                                                                                                                          |
| [`abs(x)`](#absx)                                                      | Absolute value.                                                                                                                                                                                |
| [`acos(x)`](#acosx)                                                    | Computes the inverse cosine of `x`.                                                                                                                                                            |
| [`acosd(x)`](#acosdx)                                                  | Computes the inverse cosine of `x` in degrees.                                                                                                                                                 |
| [`acosh(x)`](#acoshx)                                                  | Computes the inverse hyperbolic cosine of `x`.                                                                                                                                                 |
| [`add(x, y)`](#addx-y)                                                 | Alias for `x + y`.                                                                                                                                                                             |
| [`asin(x)`](#asinx)                                                    | Computes the inverse sine of `x`.                                                                                                                                                              |
| [`asind(x)`](#asindx)                                                  | Computes the inverse sine of `x` in degrees.                                                                                                                                                   |
| [`asinh(x)`](#asinhx)                                                  | Computes the inverse hyperbolic sine of `x`.                                                                                                                                                   |
| [`atan(x)`](#atanx)                                                    | Computes the inverse tangent of `x`.                                                                                                                                                           |
| [`atand(x)`](#atandx)                                                  | Computes the inverse tangent of `x` in degrees.                                                                                                                                                |
| [`atanh(x)`](#atanhx)                                                  | Computes the inverse hyperbolic tangent of `x`.                                                                                                                                                |
| [`atan2(y, x)`](#atan2y-x)                                             | Computes the inverse tangent of `(y, x)`.                                                                                                                                                      |
| [`atan2d(y, x)`](#atan2dy-x)                                           | Computes the inverse tangent of `(y, x)` in degrees.                                                                                                                                           |
| [`bin(x)`](#binx)                                                      | Converts the integer `x` to binary.                                                                                                                                                            |
| [`binom(n, k)`](#binomn-k)                                             | Computes the number of ways to choose `k` of `n` items.                                                                                                                                        |
| [`bit_count(x)`](#bit_countx)                                          | Returns the number of bits that are set.                                                                                                                                                       |
| [`cbrt(x)`](#cbrtx)                                                    | Returns the cube root of the number.                                                                                                                                                           |
| [`ceil(x)`](#ceilx)                                                    | Rounds the number up.                                                                                                                                                                          |
| [`ceiling(x)`](#ceilingx)                                              | Rounds the number up. Alias of `ceil`.                                                                                                                                                         |
| [`clamp(x, min, max)`](#clampx-min-max)                                | Limits `x` to the range from `min` to `max`.                                                                                                                                                   |
| [`cos(x)`](#cosx)                                                      | Computes the cosine of `x`.                                                                                                                                                                    |
| [`cosd(x)`](#cosdx)                                                    | Computes the cosine of `x` degrees.                                                                                                                                                            |
| [`cosh(x)`](#coshx)                                                    | Computes the hyperbolic cosine of `x`.                                                                                                                                                         |
| [`cot(x)`](#cotx)                                                      | Computes the cotangent of `x`.                                                                                                                                                                 |
| [`cotd(x)`](#cotdx)                                                    | Computes the cotangent of `x` degrees.                                                                                                                                                         |
| [`degrees(x)`](#degreesx)                                              | Converts radians to degrees.                                                                                                                                                                   |
| [`div(x, y)`](#divx-y)                                                 | Divides `x` by `y` and drops the fraction. Returns a `BIGINT` value.                                                                                                                           |
| [`divide(x, y)`](#dividex-y)                                           | Alias for `x // y`.                                                                                                                                                                            |
| [`erf(x)`](#erfx)                                                      | Computes the error function of `x`.                                                                                                                                                            |
| [`erfc(x)`](#erfcx)                                                    | Computes the complementary error function of `x`, which is `1 - erf(x)`.                                                                                                                       |
| [`even(x)`](#evenx)                                                    | Round to next even number by rounding away from zero.                                                                                                                                          |
| [`exp(x)`](#expx)                                                      | Computes `e ** x`.                                                                                                                                                                             |
| [`factorial(x)`](#factorialx)                                          | See the `!` operator. Computes the product of the current integer and all integers below it.                                                                                                   |
| [`fdiv(x, y)`](#fdivx-y)                                               | Performs integer division (`x // y`) but returns a `DOUBLE` value.                                                                                                                             |
| [`floor(x)`](#floorx)                                                  | Rounds the number down.                                                                                                                                                                        |
| [`fmod(x, y)`](#fmodx-y)                                               | Calculates the remainder of the floored division of `x` by `y`, which has the sign of `y`.                                                                                                     |
| [`gamma(x)`](#gammax)                                                  | Interpolation of the factorial of `x - 1`. Fractional inputs are allowed.                                                                                                                      |
| [`gcd(x, y)`](#gcdx-y)                                                 | Computes the greatest common divisor of `x` and `y`.                                                                                                                                           |
| [`greatest_common_divisor(x, y)`](#greatest_common_divisorx-y)         | Computes the greatest common divisor of `x` and `y`.                                                                                                                                           |
| [`greatest(x1, x2, ...)`](#greatestx1-x2-)                             | Selects the largest value.                                                                                                                                                                     |
| [`hex(x)`](#hexx)                                                      | Converts the integer `x` to uppercase hexadecimal.                                                                                                                                             |
| [`isfinite(x)`](#isfinitex)                                            | Returns true if the floating point value is finite, false otherwise.                                                                                                                           |
| [`isinf(x)`](#isinfx)                                                  | Returns true if the floating point value is infinite, false otherwise.                                                                                                                         |
| [`isnan(x)`](#isnanx)                                                  | Returns true if the floating point value is not a number, false otherwise.                                                                                                                     |
| [`lcm(x, y)`](#lcmx-y)                                                 | Computes the least common multiple of `x` and `y`.                                                                                                                                             |
| [`least_common_multiple(x, y)`](#least_common_multiplex-y)             | Computes the least common multiple of `x` and `y`.                                                                                                                                             |
| [`least(x1, x2, ...)`](#leastx1-x2-)                                   | Selects the smallest value.                                                                                                                                                                    |
| [`lgamma(x)`](#lgammax)                                                | Computes the log of the `gamma` function.                                                                                                                                                      |
| [`ln(x)`](#lnx)                                                        | Computes the natural logarithm of `x`.                                                                                                                                                         |
| [`log(x)`](#logx)                                                      | Computes the base-10 logarithm of `x`.                                                                                                                                                         |
| [`log(b, x)`](#logb-x)                                                 | Computes the logarithm of `x` to the base `b`.                                                                                                                                                 |
| [`log10(x)`](#log10x)                                                  | Alias of `log`. Computes the base-10 logarithm of `x`.                                                                                                                                         |
| [`log2(x)`](#log2x)                                                    | Computes the base-2 log of `x`.                                                                                                                                                                |
| [`mod(x, y)`](#modx-y)                                                 | Alias for `x % y`.                                                                                                                                                                             |
| [`multiply(x, y)`](#multiplyx-y)                                       | Alias for `x * y`.                                                                                                                                                                             |
| [`nextafter(x, y)`](#nextafterx-y)                                     | Return the next floating point value after `x` in the direction of `y`.                                                                                                                        |
| [`pi()`](#pi)                                                          | Returns the value of pi.                                                                                                                                                                       |
| [`pow(x, y)`](#powx-y)                                                 | Computes `x` to the power of `y`.                                                                                                                                                              |
| [`power(x, y)`](#powerx-y)                                             | Alias of `pow`. Computes `x` to the power of `y`.                                                                                                                                              |
| [`radians(x)`](#radiansx)                                              | Converts degrees to radians.                                                                                                                                                                   |
| [`random()`](#random)                                                  | Returns a random number `x` in the range `0.0 <= x < 1.0`.                                                                                                                                     |
| [`random(min, max)`](#randommin-max)                                   | Returns a random integer from `min` to `max`, both included. |
| [`random_normal([mean[, stddev]])`](#random_normalmean-stddev)         | Returns a random number from the normal distribution with the mean `mean` and the standard deviation `stddev`.                                                                                 |
| [`round_even(v NUMERIC, s INTEGER)`](#round_evenv-numeric-s-integer)   | Alias of `roundbankers(v, s)`. Round to `s` decimal places using the [_rounding half to even_ rule](https://en.wikipedia.org/wiki/Rounding#Rounding_half_to_even). Values `s < 0` are allowed. |
| [`roundbankers(v NUMERIC, s INTEGER)`](#round_evenv-numeric-s-integer) | Alias of `round_even(v, s)`. Round to `s` decimal places using the [_rounding half to even_ rule](https://en.wikipedia.org/wiki/Rounding#Rounding_half_to_even). Values `s < 0` are allowed.   |
| [`round(v NUMERIC, s INTEGER)`](#roundv-numeric-s-integer)             | Round to `s` decimal places. Values `s < 0` are allowed.                                                                                                                                       |
| [`setseed(x)`](#setseedx)                                              | Sets the seed to be used for `random()`, `random(min, max)` and `random_normal()`.                                                                                                                                 |
| [`sign(x)`](#signx)                                                    | Returns the sign of `x` as -1, 0 or 1.                                                                                                                                                         |
| [`signbit(x)`](#signbitx)                                              | Returns whether the signbit is set or not.                                                                                                                                                     |
| [`sin(x)`](#sinx)                                                      | Computes the sin of `x`.                                                                                                                                                                       |
| [`sind(x)`](#sindx)                                                    | Computes the sine of `x` degrees.                                                                                                                                                              |
| [`sinh(x)`](#sinhx)                                                    | Computes the hyperbolic sine of `x`.                                                                                                                                                           |
| [`sqrt(x)`](#sqrtx)                                                    | Returns the square root of the number.                                                                                                                                                         |
| [`subtract(x, y)`](#subtractx-y)                                       | Alias for `x - y`.                                                                                                                                                                             |
| [`tan(x)`](#tanx)                                                      | Computes the tangent of `x`.                                                                                                                                                                   |
| [`tand(x)`](#tandx)                                                    | Computes the tangent of `x` degrees.                                                                                                                                                           |
| [`tanh(x)`](#tanhx)                                                    | Computes the hyperbolic tangent of `x`.                                                                                                                                                        |
| [`to_bin(x)`](#to_binx)                                                | Converts the integer `x` to binary, as PostgreSQL does.                                                                                                                                        |
| [`to_char(x, format)`](#to_charx-format)                               | Formats the number `x` as text according to the [numeric template](#numeric-template-patterns) `format`, as PostgreSQL does.                                                                  |
| [`to_hex(x)`](#to_hexx)                                                | Converts the integer `x` to lowercase hexadecimal, as PostgreSQL does.                                                                                                                         |
| [`to_number(text, format)`](#to_numbertext-format)                     | Reads a number from `text` according to the [numeric template](#numeric-template-patterns) `format`, as PostgreSQL does.                                                                      |
| [`to_oct(x)`](#to_octx)                                                | Converts the integer `x` to octal, as PostgreSQL does.                                                                                                                                         |
| [`trunc(x)`](#truncx)                                                  | Truncates the number.                                                                                                                                                                          |
| [`trunc(x, n)`](#truncx-n)                                             | Truncates the number to `n` decimal places. Values `n < 0` are allowed.                                                                                                                        |
| [`width_bucket(x, low, high, count)`](#width_bucketx-low-high-count)   | Returns the number of the bucket that `x` falls into, out of `count` equal buckets from `low` to `high`.                                                                                       |
| [`xor(x, y)`](#xorx-y)                                                 | Bitwise XOR.                                                                                                                                                                                   |

#### `@(x)`

<div className="docs-table-properties">

| **Description** | Absolute value, as a prefix operator. It applies to the whole arithmetic expression after it: `@ 2 - 5` is `3`. Before a minus sign, write a space or parentheses: `@ -17.4` or `@(-17.4)`. |
| :--- | :--- |
| **Example** | `@(-17.4)` |
| **Result** | `17.4` |
| **Alias** | `abs` |

</div>

#### `abs(x)`

Absolute value. Alias: `@`.

<SqlLogicTest id="reference/sql/functions/numeric/abs" />

#### `acos(x)`

Computes the inverse cosine of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/acos" />

#### `acosd(x)`

Computes the inverse cosine of `x` in degrees: `acosd(0)` is `90`.

#### `acosh(x)`

Computes the inverse hyperbolic cosine of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/acosh" />

#### `add(x, y)`

Alias for `x + y`.

<SqlLogicTest id="reference/sql/functions/numeric/add" />

#### `asin(x)`

Computes the inverse sine of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/asin" />

#### `asind(x)`

Computes the inverse sine of `x` in degrees: `asind(1)` is `90`.

#### `asinh(x)`

Computes the inverse hyperbolic sine of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/asinh" />

#### `atan(x)`

Computes the inverse tangent of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/atan" />

#### `atand(x)`

Computes the inverse tangent of `x` in degrees: `atand(1)` is `45`.

#### `atanh(x)`

Computes the inverse hyperbolic tangent of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/atanh" />

#### `atan2(y, x)`

Computes the inverse tangent of `(y, x)`.

<SqlLogicTest id="reference/sql/functions/numeric/atan2" />

#### `atan2d(y, x)`

Computes the inverse tangent of `(y, x)` in degrees: `atan2d(1, 1)` is `45`.

#### `bin(x)`

Converts the integer `x` to binary: `bin(10)` is `1010`. Negative values print as they do in [`hex`](#hexx). Alias: `to_binary`. For a string, see [`bin(string)`](./text.md#binstring).

#### `binom(n, k)`

Computes the number of ways to choose `k` of `n` items (the binomial coefficient) as a `HUGEINT`: `binom(5, 2)` is `10`.

#### `bit_count(x)`

Returns the number of bits that are set.

<SqlLogicTest id="reference/sql/functions/numeric/bit_count" />

#### `cbrt(x)`

Returns the cube root of the number.

<SqlLogicTest id="reference/sql/functions/numeric/cbrt" />

#### `ceil(x)`

Rounds the number up.

<SqlLogicTest id="reference/sql/functions/numeric/ceil" />

#### `ceiling(x)`

Rounds the number up. Alias of `ceil`.

<SqlLogicTest id="reference/sql/functions/numeric/ceiling" />

#### `clamp(x, min, max)`

Returns `min` if `x` is smaller than `min`, `max` if `x` is larger than `max`, and `x` otherwise. The arguments are converted to their common type, so `clamp` works on any ordered type: numbers, strings, dates, intervals, lists. The result is NULL if any argument is NULL, and it is an error if `min` is larger than `max`. As in comparisons, NaN is larger than every other number.

<SqlLogicTest id="reference/sql/functions/numeric/clamp" />

#### `cos(x)`

Computes the cosine of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/cos" />

#### `cosd(x)`

Computes the cosine of `x` degrees: `cosd(180)` is `-1`.

#### `cosh(x)`

Computes the hyperbolic cosine of `x`: `cosh(0)` is `1`.

#### `cot(x)`

Computes the cotangent of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/cot" />

#### `cotd(x)`

Computes the cotangent of `x` degrees: `cotd(0)` is `Infinity`.

#### `degrees(x)`

Converts radians to degrees.

<SqlLogicTest id="reference/sql/functions/numeric/degrees" />

#### `div(x, y)`

Divides `x` by `y` and drops the fraction. Returns a `BIGINT` value: `div(7, 2)` is `3`, and `div(-7, 2)` is `-3`.

#### `divide(x, y)`

Alias for `x // y`.

<SqlLogicTest id="reference/sql/functions/numeric/divide" />

#### `erf(x)`

Computes the error function of `x`: `erf(0)` is `0`.

#### `erfc(x)`

Computes the complementary error function of `x`, which is `1 - erf(x)`: `erfc(0)` is `1`.

#### `even(x)`

Round to next even number by rounding away from zero.

<SqlLogicTest id="reference/sql/functions/numeric/even" />

#### `exp(x)`

Computes `e ** x`.

<SqlLogicTest id="reference/sql/functions/numeric/exp" />

#### `factorial(x)`

See the `!` operator. Computes the product of the current integer and all integers below it.

<SqlLogicTest id="reference/sql/functions/numeric/factorial" />

#### `fdiv(x, y)`

Performs integer division (`x // y`) but returns a `DOUBLE` value.

<SqlLogicTest id="reference/sql/functions/numeric/fdiv" />

#### `floor(x)`

Rounds the number down.

<SqlLogicTest id="reference/sql/functions/numeric/floor" />

#### `fmod(x, y)`

Calculates the remainder of the floored division of `x` by `y`, which has the sign of `y`: `fmod(-10, 3)` is `2`. The `%` operator truncates the division instead, so that `-10 % 3` is `-1`. Returns a `DOUBLE`, or a `FLOAT` for `FLOAT` arguments.

<SqlLogicTest id="reference/sql/functions/numeric/fmod" />

#### `gamma(x)`

Interpolation of the factorial of `x - 1`. Fractional inputs are allowed.

<SqlLogicTest id="reference/sql/functions/numeric/gamma" />

#### `gcd(x, y)`

Computes the greatest common divisor of `x` and `y`.

<SqlLogicTest id="reference/sql/functions/numeric/gcd" />

#### `greatest_common_divisor(x, y)`

Computes the greatest common divisor of `x` and `y`.

<SqlLogicTest id="reference/sql/functions/numeric/greatest_common_divisor" />

#### `greatest(x1, x2, ...)`

Selects the largest value.

<SqlLogicTest id="reference/sql/functions/numeric/greatest" />

#### `hex(x)`

Converts the integer `x` to uppercase hexadecimal. A negative value is shown in two's complement, a `HUGEINT` with 128 bits and a smaller type with 64. A `BIGNUM` has no fixed width: a negative one is a minus sign before the digits of its absolute value. For a string or a blob, see [`hex(string)`](./text.md#hexstring).

<SqlLogicTest id="reference/sql/functions/numeric/hex" />

#### `isfinite(x)`

Returns true if the floating point value is finite, false otherwise.

<SqlLogicTest id="reference/sql/functions/numeric/isfinite" />

#### `isinf(x)`

Returns true if the floating point value is infinite, false otherwise.

<SqlLogicTest id="reference/sql/functions/numeric/isinf" />

#### `isnan(x)`

Returns true if the floating point value is not a number, false otherwise.

<SqlLogicTest id="reference/sql/functions/numeric/isnan" />

#### `lcm(x, y)`

Computes the least common multiple of `x` and `y`.

<SqlLogicTest id="reference/sql/functions/numeric/lcm" />

#### `least_common_multiple(x, y)`

Computes the least common multiple of `x` and `y`.

<SqlLogicTest id="reference/sql/functions/numeric/least_common_multiple" />

#### `least(x1, x2, ...)`

Selects the smallest value.

<SqlLogicTest id="reference/sql/functions/numeric/least" />

#### `lgamma(x)`

Computes the log of the `gamma` function.

<SqlLogicTest id="reference/sql/functions/numeric/lgamma" />

#### `ln(x)`

Computes the natural logarithm of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/ln" />

#### `log(x)`

Computes the base-10 logarithm of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/log" />

#### `log(b, x)`

Computes the logarithm of `x` to the base `b`: `log(2, 8)` is `3`.

#### `log10(x)`

Alias of `log`. Computes the base-10 logarithm of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/log10" />

#### `log2(x)`

Computes the base-2 log of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/log2" />

#### `mod(x, y)`

Alias for `x % y`: `mod(7, 4)` is `3`, and `mod(-7, 4)` is `-3`.

#### `multiply(x, y)`

Alias for `x * y`.

<SqlLogicTest id="reference/sql/functions/numeric/multiply" />

#### `nextafter(x, y)`

Return the next floating point value after `x` in the direction of `y`.

<SqlLogicTest id="reference/sql/functions/numeric/nextafter" />

#### `pi()`

Returns the value of pi.

<SqlLogicTest id="reference/sql/functions/numeric/pi" />

#### `pow(x, y)`

Computes `x` to the power of `y`.

<SqlLogicTest id="reference/sql/functions/numeric/pow" />

#### `power(x, y)`

Alias of `pow`. Computes `x` to the power of `y`.

<SqlLogicTest id="reference/sql/functions/numeric/power" />

#### `radians(x)`

Converts degrees to radians.

<SqlLogicTest id="reference/sql/functions/numeric/radians" />

#### `random()`

<div className="docs-table-properties">

| **Description** | Returns a random number `x` in the range `0.0 <= x < 1.0`. |
| :--- | :--- |
| **Example** | `random()` |
| **Result** | various |

</div>

#### `random(min, max)`

Returns a random integer from `min` to `max`, both included and all equally likely. The bounds are integers: two `INTEGER` bounds give an `INTEGER`, and a `BIGINT` one gives a `BIGINT`. A `min` above `max` fails with `lower bound must be less than or equal to upper bound`.

<SqlLogicTest id="reference/sql/functions/numeric/random_between" />

#### `random_normal([mean[, stddev]])`

Returns a random number from the normal distribution with the mean `mean`, `0` by default, and the standard deviation `stddev`, `1` by default.

#### `round_even(v NUMERIC, s INTEGER)`

Alias of `roundbankers(v, s)`. Round to `s` decimal places using the [_rounding half to even_ rule](https://en.wikipedia.org/wiki/Rounding#Rounding_half_to_even). Values `s < 0` are allowed.

<SqlLogicTest id="reference/sql/functions/numeric/round_even" />

#### `roundbankers(v NUMERIC, s INTEGER)`

Alias of `round_even(v, s)`. Round to `s` decimal places using the [_rounding half to even_ rule](https://en.wikipedia.org/wiki/Rounding#Rounding_half_to_even). Values `s < 0` are allowed.

<SqlLogicTest id="reference/sql/functions/numeric/roundbankers" />

#### `round(v NUMERIC, s INTEGER)`

Round to `s` decimal places. Values `s < 0` are allowed. A `DECIMAL` is padded with zeros to `s` decimal places, up to 18: `round(0.1, 3)` is `0.100`.

<SqlLogicTest id="reference/sql/functions/numeric/round" />

A `REAL` or a `DOUBLE` is rounded by the binary number it holds, which is rarely the decimal it was written as. `2.675::DOUBLE` holds slightly less than 2.675, so it rounds down, while the `DECIMAL` constant `2.675` rounds up:

<SqlLogicTest id="reference/sql/functions/numeric/round_double" />

#### `setseed(x)`

<div className="docs-table-properties">

| **Description** | Sets the seed to be used for `random()`, `random(min, max)` and `random_normal()`. |
| :--- | :--- |
| **Example** | `setseed(0.42)` |

</div>

#### `sign(x)`

Returns the sign of `x` as -1, 0 or 1.

<SqlLogicTest id="reference/sql/functions/numeric/sign" />

#### `signbit(x)`

Returns whether the signbit is set or not.

<SqlLogicTest id="reference/sql/functions/numeric/signbit" />

#### `sin(x)`

Computes the sin of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/sin" />

#### `sind(x)`

Computes the sine of `x` degrees: `sind(90)` is `1`.

#### `sinh(x)`

Computes the hyperbolic sine of `x`: `sinh(0)` is `0`.

#### `sqrt(x)`

Returns the square root of the number.

<SqlLogicTest id="reference/sql/functions/numeric/sqrt" />

#### `subtract(x, y)`

Alias for `x - y`.

<SqlLogicTest id="reference/sql/functions/numeric/subtract" />

#### `tan(x)`

Computes the tangent of `x`.

<SqlLogicTest id="reference/sql/functions/numeric/tan" />

#### `tand(x)`

Computes the tangent of `x` degrees: `tand(0)` is `0`.

#### `tanh(x)`

Computes the hyperbolic tangent of `x`: `tanh(0)` is `0`.

#### `to_bin(x)`

Converts the `integer` or `bigint` `x` to binary, as PostgreSQL does: `to_bin(10)` is `1010`. Negative values print as they do in [`to_hex`](#to_hexx).

#### `to_char(x, format)`

Formats the `integer`, `bigint`, `real`, `double precision` or `numeric` value `x` as text according to the [numeric template](#numeric-template-patterns) `format`. A value that does not fit the digits of the template prints as `#` characters. An empty template returns an empty string. To format dates and times, see [`to_char(timestamp, format)`](./date-formatting.md#to_chartimestamp-format).

<SqlLogicTest id="reference/sql/functions/numeric/to_char" />

#### `to_hex(x)`

Converts the `integer` or `bigint` `x` to lowercase hexadecimal, as PostgreSQL does. A negative value is shown in the two's complement of its own width: `to_hex(-1)` is `ffffffff`, `to_hex(-1::BIGINT)` is `ffffffffffffffff`. For a larger integer type, `to_hex` is an alias of [`hex`](#hexx), as it is for a [string or blob](./text.md#hexstring).

<SqlLogicTest id="reference/sql/functions/numeric/to_hex" />

#### `to_number(text, format)`

Reads a `numeric` value from `text` according to the [numeric template](#numeric-template-patterns) `format`. Characters of the template that are not patterns skip one character of the input. The result keeps the fractional digits that were read when both arguments are constants or query parameters, and as many fractional digits as the template allows otherwise; a template that is not a constant gives 3 fractional digits. `EEEE` is not supported for input.

<SqlLogicTest id="reference/sql/functions/numeric/to_number" />

#### `to_oct(x)`

Converts the `integer` or `bigint` `x` to octal, as PostgreSQL does: `to_oct(64)` is `100`. Negative values print as they do in [`to_hex`](#to_hexx).

#### `trunc(x)`

Truncates the number.

<SqlLogicTest id="reference/sql/functions/numeric/trunc" />

#### `trunc(x, n)`

Truncates the number to `n` decimal places. Values `n < 0` are allowed: `trunc(1.2345, 2)` is `1.23`, and `trunc(1234.5, -2)` is `1200`. A `DECIMAL` is padded with zeros as by `round`.

#### `width_bucket(x, low, high, count)`

Splits the range from `low` to `high` into `count` buckets of equal width and returns the number of the bucket that `x` falls into, starting from `1`: `width_bucket(5, 0, 10, 4)` is `3`. The result is `0` if `x` is below `low`, and `count + 1` if `x` is at `high` or above it. For buckets of different widths, pass a sorted array of their lower bounds: `width_bucket(5, ARRAY[1, 4, 10])` is `2`.

#### `xor(x, y)`

Bitwise XOR.

<SqlLogicTest id="reference/sql/functions/numeric/xor" />

## Numeric Template Patterns

[`to_char(x, format)`](#to_charx-format) and [`to_number(text, format)`](#to_numbertext-format) read their template as PostgreSQL does. Patterns are recognized in upper and lower case, and the other characters of the template are copied to the output. The locale-dependent patterns follow the C locale: `D` is a period, `G` a comma, and `L` prints a space.

| Pattern      | Description                                                                          |
| :----------- | :----------------------------------------------------------------------------------- |
| `9`          | Digit position, dropped if insignificant.                                            |
| `0`          | Digit position, kept even if insignificant.                                          |
| `.`          | Decimal point.                                                                       |
| `,`          | Group (thousands) separator.                                                         |
| `D`          | Decimal point of the locale.                                                         |
| `G`          | Group separator of the locale.                                                       |
| `L`          | Currency symbol of the locale.                                                       |
| `S`          | Sign anchored to the number.                                                         |
| `MI`         | Minus sign in the given position, if the number is negative.                         |
| `PL`         | Plus sign in the given position, if the number is positive.                          |
| `SG`         | Plus or minus sign in the given position.                                            |
| `PR`         | Negative value in angle brackets.                                                    |
| `RN`, `rn`   | Roman numeral in upper or lower case, for values from 1 to 3999.                     |
| `TH`, `th`   | Ordinal number suffix in upper or lower case.                                        |
| `V`          | Multiplies by 10 for each digit that follows, `to_char(12, 'FM99V9')` is `120`.      |
| `EEEE`       | Exponent for scientific notation, such as `4.86e-04`; only digits and a decimal point may come before it. |
| `FM`         | Fill mode: no padding blanks and no trailing zeros.                                  |

<SqlLogicTest id="reference/sql/functions/numeric/to_char_patterns" />
