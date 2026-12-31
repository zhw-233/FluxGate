#include "fluxgate/admission.hpp"

#include <gtest/gtest.h>

#include <boost/beast/http/field.hpp>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace fluxgate {
namespace {
namespace http = boost::beast::http;
using namespace std::chrono_literals;
using enum AdmissionStatus;

const AdmissionKey a{false, "A"};
const AdmissionKey b{false, "B"};
const AdmissionKey c{false, "C"};

TEST(AdmissionKeyTest, ExtractsOwnedCaseSensitiveCredentialBeforeTrailers) {
  http::fields fields;
  fields.insert(http::field::authorization, " \tbEaReR\t  AbC+/== \t");
  const auto key = extract_admission_key(fields);
  fields.insert(http::field::authorization, "Bearer trailer");
  fields.insert(http::field::connection, "Authorization");
  EXPECT_EQ(key, (AdmissionKey{false, "AbC+/=="}));
}

TEST(AdmissionKeyTest, RejectsMalformedBearerOrDuplicateUnlessStrippedByConnection) {
  http::fields fields;
  for (auto value : {"Bearer", "Bearer \t", "BEARER a b", "bearer a\tb", "Bearer x,y", "Bearer a,",
                     "Bearer ,a"}) {
    fields.set(http::field::authorization, value);
    EXPECT_FALSE(extract_admission_key(fields)) << value;
  }
  fields.set(http::field::authorization, "Bearer A");
  fields.insert("aUtHoRiZaTiOn", "Basic B");
  EXPECT_FALSE(extract_admission_key(fields));
  fields.insert(http::field::connection, "keep-alive, x-authorization");
  EXPECT_FALSE(extract_admission_key(fields));
  fields.insert(http::field::connection, "close, AuThOrIzAtIoN");
  EXPECT_EQ(extract_admission_key(fields), AdmissionKey{});
}

TEST(AdmissionKeyTest, AnonymousFallbackDoesNotShareLiteralBearerBucket) {
  http::fields fields;
  EXPECT_EQ(extract_admission_key(fields), AdmissionKey{});
  for (auto value : {"", "Basic 123", "ApiKey x", "other", "BearerX"}) {
    fields.set(http::field::authorization, value);
    EXPECT_EQ(extract_admission_key(fields), AdmissionKey{}) << value;
  }
  fields.set(http::field::authorization, "Bearer __anonymous__");
  const auto key = extract_admission_key(fields);
  ASSERT_EQ(key, (AdmissionKey{false, "__anonymous__"}));
  Config config;
  config.rpm_limit = 1;
  auto controller = std::make_shared<AdmissionController>(config);
  EXPECT_EQ(controller->try_admit({}).status, Admitted);
  EXPECT_EQ(controller->try_admit(*key).status, Admitted);
  EXPECT_EQ(controller->tracked_api_keys(), 2U);
}

class AdmissionTest : public testing::Test {
 protected:
  std::shared_ptr<AdmissionController> make_controller() {
    return std::make_shared<AdmissionController>(config, [this] { return now; });
  }
  Config config;
  std::chrono::steady_clock::time_point now{};
};

TEST_F(AdmissionTest, ExactRetryAfterAndRefillAcrossRejections) {
  config.rpm_limit = 10;
  config.rpm_burst = 1;
  const auto controller = make_controller();
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
  EXPECT_EQ(controller->try_admit(a).retry_after_seconds, 6U);
  now += 1s - 1ns;
  EXPECT_EQ(controller->try_admit(a).retry_after_seconds, 6U);
  now += 1ns;
  EXPECT_EQ(controller->try_admit(a).retry_after_seconds, 5U);
  now += 5s - 1ns;
  EXPECT_EQ(controller->try_admit(a).retry_after_seconds, 1U);
  EXPECT_EQ(controller->in_flight(), 0U);
  now += 1ns;
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
}

TEST_F(AdmissionTest, MillisecondRefillsKeepFractionsWithoutDoubleCounting) {
  config.rpm_limit = 10;
  config.rpm_burst = 1;
  const auto controller = make_controller();
  ASSERT_EQ(controller->try_admit(a).status, Admitted);
  for (int elapsed = 1; elapsed < 6000; ++elapsed) {
    now += 1ms;
    ASSERT_EQ(controller->try_admit(a).status, RpmLimitExceeded) << elapsed;
  }
  now += 1ms;
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
  EXPECT_EQ(controller->try_admit(a).retry_after_seconds, 6U);
}

TEST_F(AdmissionTest, DefaultBurstAndSaturationAfterLargeElapsedTime) {
  config.rpm_limit = 4;
  auto controller = make_controller();
  for (int round = 0; round < 2; ++round) {
    for (int i = 0; i < 4; ++i) {
      EXPECT_EQ(controller->try_admit(a).status, Admitted);
    }
    EXPECT_EQ(controller->try_admit(a).status, RpmLimitExceeded);
    // 2^62 ns * 4 RPM would wrap to exactly zero in a uint64_t product.
    now = std::chrono::steady_clock::time_point(std::chrono::nanoseconds(1LL << 62));
  }
}

TEST_F(AdmissionTest, BackwardClockAddsNothingAndRefillSaturatesAtExplicitBurst) {
  config.rpm_limit = 60;
  config.rpm_burst = 1;
  const auto controller = make_controller();
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
  now -= 1s;
  EXPECT_EQ(controller->try_admit(a).status, RpmLimitExceeded);
  now += 1s;
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
  now += 1h;
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
  EXPECT_EQ(controller->try_admit(a).status, RpmLimitExceeded);
}

TEST_F(AdmissionTest, CheckedScalingAtMaximumRateAndCapacity) {
  if constexpr (sizeof(std::size_t) > 4) {
    config.rpm_limit = 18'446'744'073ULL;
    config.rpm_burst = 1;
    const auto controller = make_controller();
    EXPECT_EQ(controller->try_admit(a).status, Admitted);
    EXPECT_EQ(controller->try_admit(a).retry_after_seconds, 1U);
    now += 3ns;
    EXPECT_EQ(controller->try_admit(a).status, RpmLimitExceeded);
    now += 1ns;
    EXPECT_EQ(controller->try_admit(a).status, Admitted);
    ++config.rpm_limit;
    EXPECT_THROW(make_controller(), std::invalid_argument);
  }
  config.rpm_limit = 1;
  config.rpm_burst = 307'445'735;
  EXPECT_THROW(make_controller(), std::invalid_argument);
  config.rpm_burst = 0;
  config.max_tracked_api_keys = 0;
  EXPECT_THROW(make_controller(), std::invalid_argument);
}

TEST_F(AdmissionTest, InFlightRejectionsNeitherInsertNorSpendTokens) {
  config.max_in_flight = 2;
  config.max_in_flight_per_key = 1;
  config.rpm_limit = 6;
  config.rpm_burst = 2;
  const auto controller = make_controller();
  auto first = controller->try_admit(a);
  ASSERT_EQ(first.status, Admitted);
  EXPECT_EQ(controller->try_admit(a).status, MaxInFlightExceeded);
  auto second = controller->try_admit(b);
  ASSERT_EQ(second.status, Admitted);
  const auto full = controller->try_admit(c);
  EXPECT_EQ(full.status, MaxInFlightExceeded);
  EXPECT_EQ(full.retry_after_seconds, 1U);
  EXPECT_EQ(controller->tracked_api_keys(), 2U);
  first.guard.release();
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
  EXPECT_EQ(controller->try_admit(a).status, RpmLimitExceeded);
  EXPECT_EQ(controller->in_flight(), 1U);
  EXPECT_EQ(controller->try_admit(c).status, Admitted);
  EXPECT_EQ(controller->try_admit(c).status, Admitted);
  EXPECT_EQ(controller->try_admit(c).status, RpmLimitExceeded);
  EXPECT_EQ(controller->in_flight(), 1U);
  EXPECT_EQ(controller->peak_in_flight(), 2U);
}

TEST_F(AdmissionTest, RpmEvictionNeverEvictsActiveSlots) {
  config.max_tracked_api_keys = 1;
  config.max_in_flight_per_key = 1;
  config.rpm_limit = 1;
  const auto controller = make_controller();
  auto first = controller->try_admit(a);
  EXPECT_EQ(first.status, Admitted);
  EXPECT_EQ(controller->try_admit(b).status, Admitted);
  EXPECT_EQ(controller->tracked_api_keys(), 1U);
  EXPECT_EQ(controller->try_admit(a).status, MaxInFlightExceeded);
  EXPECT_EQ(controller->try_admit(b).status, RpmLimitExceeded);
  first.guard.release();
  EXPECT_EQ(controller->try_admit(a).status, Admitted);
  EXPECT_EQ(controller->tracked_api_keys(), 1U);
}

TEST_F(AdmissionTest, RpmRejectionsRefreshLruButInFlightRejectionsDoNot) {
  config.max_tracked_api_keys = 2;
  config.max_in_flight_per_key = 1;
  config.rpm_limit = 1;
  const auto controller = make_controller();
  auto first = controller->try_admit(a);
  EXPECT_EQ(controller->try_admit(b).status, Admitted);
  EXPECT_EQ(controller->try_admit(a).status, MaxInFlightExceeded);
  EXPECT_EQ(controller->try_admit(c).status, Admitted);  // Evicts A.
  first.guard.release();
  EXPECT_EQ(controller->try_admit(b).status, RpmLimitExceeded);
  EXPECT_EQ(controller->try_admit(a).status, Admitted);  // Evicts C.
  EXPECT_EQ(controller->try_admit(b).status, RpmLimitExceeded);
  EXPECT_EQ(controller->try_admit(c).status, Admitted);
  EXPECT_EQ(controller->tracked_api_keys(), 2U);
}

TEST_F(AdmissionTest, GuardTransfersExactlyOneSlotEvenOnMoveAssignment) {
  static_assert(!std::is_copy_constructible_v<InFlightGuard>);
  static_assert(!std::is_copy_assignable_v<InFlightGuard>);
  config.max_in_flight = 2;
  const auto controller = make_controller();
  {
    auto first = controller->try_admit(a);
    auto second = controller->try_admit(a);
    ASSERT_EQ(controller->in_flight(), 2U);
    EXPECT_EQ(controller->try_admit(a).status, MaxInFlightExceeded);
    EXPECT_EQ(controller->tracked_api_keys(), 0U);
    auto guard = std::move(first.guard);
    first.guard.release();
    EXPECT_EQ(controller->in_flight(), 2U);
    second.guard = std::move(guard);
    guard.release();
    EXPECT_EQ(controller->in_flight(), 1U);
    auto third = controller->try_admit(b);
    second.guard.release();
    second.guard.release();
    EXPECT_EQ(controller->in_flight(), 1U);
  }
  EXPECT_EQ(controller->in_flight(), 0U);
  EXPECT_EQ(controller->peak_in_flight(), 2U);
}

TEST_F(AdmissionTest, GuardCanOutliveController) {
  config.max_in_flight_per_key = 1;
  auto controller = make_controller();
  const std::weak_ptr<AdmissionController> weak = controller;
  auto slot = controller->try_admit(a);
  ASSERT_EQ(slot.status, Admitted);
  controller.reset();
  EXPECT_TRUE(weak.expired());
  slot.guard.release();
}

}  // namespace
}  // namespace fluxgate
