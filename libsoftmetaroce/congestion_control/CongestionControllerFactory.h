/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <folly/Conv.h>
#include <folly/String.h>
#include <libsoftmetaroce/Constants.h>
#include <libsoftmetaroce/congestion_control/Baseline.h>
#include <libsoftmetaroce/congestion_control/BaselineWithRCN.h>
#include <libsoftmetaroce/congestion_control/CongestionController.h>
#include <libsoftmetaroce/congestion_control/FastStart.h>
#include <libsoftmetaroce/congestion_control/StaticQwnd.h>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace libsoftmetaroce {

// Parsed --libsoftmetaroce_cc_algorithm parameters for creating controllers
// without reparsing.
struct CongestionControllerSpec {
  enum class Algorithm : uint8_t {
    BaselineRcn,
    Baseline,
    FastStart,
    Static,
  };

  Algorithm algorithm{Algorithm::BaselineRcn};
  int epsilon{2};
  int beta{Baseline::kDefaultBeta};
  uint32_t gammaNumerator{BaselineWithRCN::kDefaultGammaNumerator};
  uint32_t omegaNs{BaselineWithRCN::kDefaultOmegaNs};
  int lambda{Baseline::kDefaultLambda};
  uint16_t staticFwnd{5};

  bool operator==(const CongestionControllerSpec&) const = default;
};

/**
 * Interface to create CongestionController instance.
 */
class CongestionControllerFactory {
 public:
  ~CongestionControllerFactory() = default;

  // Parse a --libsoftmetaroce_cc_algorithm spec: an algorithm name with
  // optional comma-separated constructor args after a colon, e.g.
  // "baseline_rcn", "baseline:2,1", "static:128". Args are positional; an
  // omitted trailing arg uses that constructor's default. Returns std::nullopt
  // for an unknown name, an unparseable or out-of-range arg, or more args than
  // the algorithm takes -- the gflag validator turns that into a startup
  // ("invalid argument") error.
  [[nodiscard]] static std::optional<CongestionControllerSpec> parseSpec(
      std::string_view spec) {
    const folly::StringPiece specPiece{spec.data(), spec.size()};
    folly::StringPiece name = specPiece;
    std::vector<folly::StringPiece> args;
    if (auto colon = spec.find(':'); colon != std::string_view::npos) {
      name = specPiece.subpiece(0, colon);
      // "name:" with no args means "use defaults"; folly::split on "" yields
      // one empty field that fails arg parsing, so only split a non-empty arg
      // list.
      if (const auto argsPiece = specPiece.subpiece(colon + 1);
          !argsPiece.empty()) {
        folly::split(',', argsPiece, args);
      }
    }
    bool ok = true;
    if (name == "baseline_rcn") {
      const CongestionControllerSpec parsed{
          .algorithm = CongestionControllerSpec::Algorithm::BaselineRcn,
          .epsilon = arg<int>(args, 0, 2, ok),
          .beta = shiftArg(args, 1, Baseline::kDefaultBeta, ok),
          .gammaNumerator = arg<uint32_t>(
              args, 2, BaselineWithRCN::kDefaultGammaNumerator, ok),
          .omegaNs =
              arg<uint32_t>(args, 3, BaselineWithRCN::kDefaultOmegaNs, ok),
          .lambda = shiftArg(args, 4, Baseline::kDefaultLambda, ok),
      };
      // gammaNumerator divides the qwnd_max computation, so a zero from the
      // spec string is an invalid argument, reported as one rather than
      // reaching the constructor.
      if (parsed.gammaNumerator == 0) {
        ok = false;
      }
      return (ok && args.size() <= 5) ? std::optional(parsed) : std::nullopt;
    }
    if (name == "baseline") {
      const CongestionControllerSpec parsed{
          .algorithm = CongestionControllerSpec::Algorithm::Baseline,
          .epsilon = arg<int>(args, 0, 2, ok),
          .beta = shiftArg(args, 1, Baseline::kDefaultBeta, ok),
          .lambda = shiftArg(args, 2, Baseline::kDefaultLambda, ok),
      };
      return (ok && args.size() <= 3) ? std::optional(parsed) : std::nullopt;
    }
    if (name == "faststart") {
      return args.empty()
          ? std::optional(
                CongestionControllerSpec{
                    .algorithm =
                        CongestionControllerSpec::Algorithm::FastStart})
          : std::nullopt;
    }
    if (name == "static") {
      const CongestionControllerSpec parsed{
          .algorithm = CongestionControllerSpec::Algorithm::Static,
          .staticFwnd = arg<uint16_t>(args, 0, 5, ok),
      };
      return (ok && args.size() <= 1 && parsed.staticFwnd >= 1 &&
              parsed.staticFwnd <= kMaxFwnd)
          ? std::optional(parsed)
          : std::nullopt;
    }
    return std::nullopt; // unknown algorithm
  }

  [[nodiscard]] static std::unique_ptr<CongestionController>
  makeCongestionController(
      const CongestionControllerSpec& spec,
      uint16_t maxFwnd) {
    switch (spec.algorithm) {
      case CongestionControllerSpec::Algorithm::BaselineRcn:
        return std::make_unique<BaselineWithRCN>(
            spec.epsilon,
            spec.beta,
            spec.gammaNumerator,
            spec.omegaNs,
            spec.lambda,
            maxFwnd);
      case CongestionControllerSpec::Algorithm::Baseline:
        return std::make_unique<Baseline>(
            spec.epsilon, spec.beta, spec.lambda, maxFwnd);
      case CongestionControllerSpec::Algorithm::FastStart:
        return std::make_unique<FastStart>(maxFwnd);
      case CongestionControllerSpec::Algorithm::Static:
        return std::make_unique<StaticQwnd>(spec.staticFwnd);
    }
    return nullptr;
  }

  // Build a controller from a --libsoftmetaroce_cc_algorithm spec string.
  std::unique_ptr<CongestionController> makeCongestionController(
      const std::string& spec) {
    const auto parsed = parseSpec(spec);
    if (!parsed) {
      return nullptr;
    }
    if (parsed->algorithm == CongestionControllerSpec::Algorithm::Static) {
      return std::make_unique<StaticQwnd>(parsed->staticFwnd);
    }
    return makeCongestionController(*parsed, maxFwndFlag());
  }

 private:
  // The i-th positional arg parsed as T, or deflt when absent; clears ok on a
  // present-but-unparseable arg.
  template <class T>
  static T arg(
      const std::vector<folly::StringPiece>& args,
      size_t i,
      T deflt,
      bool& ok) {
    if (i >= args.size()) {
      return deflt;
    }
    auto parsed = folly::tryTo<T>(args[i]);
    if (parsed.hasValue()) {
      return parsed.value();
    }
    ok = false;
    return deflt;
  }

  // As arg<int>, also clearing ok on a value that cannot shift an int.
  static int shiftArg(
      const std::vector<folly::StringPiece>& args,
      size_t i,
      int deflt,
      bool& ok) {
    const int shift = arg<int>(args, i, deflt, ok);
    if (shift < 0 || shift >= std::numeric_limits<int>::digits) {
      ok = false;
    }
    return shift;
  }
};
} // namespace libsoftmetaroce
