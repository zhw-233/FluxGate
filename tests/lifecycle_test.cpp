#include "fluxgate/lifecycle.hpp"

#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/local/connect_pair.hpp>
#include <boost/asio/local/stream_protocol.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/write.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http.hpp>
#include <chrono>
#include <exception>
#include <memory>
#include <nlohmann/json.hpp>
#include <string_view>
#include <utility>

#include "fluxgate/admission.hpp"
#include "fluxgate/session.hpp"
#include "fluxgate/stats.hpp"

namespace fluxgate {
namespace {
namespace asio = boost::asio;
namespace http = boost::beast::http;
using namespace std::chrono_literals;

TEST(GatewayStatsTest, OpenDescriptorsExcludeTheDirectoryItself) {
  const auto baseline = count_open_fds();
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(fd, 0);
  EXPECT_EQ(count_open_fds(), baseline + 1);
  EXPECT_EQ(::close(fd), 0);
  EXPECT_EQ(count_open_fds(), baseline);
}

TEST(GatewayStatsTest, ExactSchemaIncludesEveryCloseReasonAndExcludesSuccessfulAdmin) {
  Config config;
  config.max_in_flight = 1;
  config.rpm_limit = 1;
  auto controller = std::make_shared<AdmissionController>(
      config, [] { return std::chrono::steady_clock::time_point{}; });
  GatewayStats stats;
  stats.connection_opened();
  stats.connection_closed(std::nullopt);
  stats.connection_opened();
  const auto initial = stats.to_json(*controller);
  EXPECT_EQ(initial.at("active_connections"), 1);
  EXPECT_EQ(initial.at("close_reasons").size(), 13U);
  for (const auto& count : initial.at("close_reasons")) {
    EXPECT_EQ(count, 0);
  }

  auto slot = controller->try_admit({});
  stats.record_admission(slot.status);
  EXPECT_EQ(stats.to_json(*controller).at("in_flight"), 1);
  stats.record_admission(controller->try_admit({}).status);
  slot.guard.release();
  stats.record_admission(controller->try_admit({}).status);
  stats.record_admission(controller->try_admit({}).status);

  using enum CloseReason;
  int times = 0;
  for (auto reason :
       {NormalCompletion, RequestRejected, RateLimited, RequestReadTimeout, UpstreamTimeout,
        StreamIdleTimeout, DownstreamWriteTimeout, ClientDisconnected, UpstreamError, EventOverflow,
        DownstreamError, ServerStopped, InternalError}) {
    ++times;
    for (int i = 0; i < times; ++i) {
      stats.connection_opened();
      stats.connection_closed(reason);
    }
  }
  const nlohmann::json expected = {{"active_connections", 1},
                                   {"in_flight", 0},
                                   {"peak_in_flight", 1},
                                   {"tracked_api_keys", 1},
                                   {"open_fds", count_open_fds()},
                                   {"admitted_total", 1},
                                   {"rejected_in_flight_total", 1},
                                   {"rejected_rpm_total", 2},
                                   {"close_reasons",
                                    {{"normal_completion", 1},
                                     {"request_rejected", 2},
                                     {"rate_limited", 3},
                                     {"request_read_timeout", 4},
                                     {"upstream_timeout", 5},
                                     {"stream_idle_timeout", 6},
                                     {"downstream_write_timeout", 7},
                                     {"client_disconnected", 8},
                                     {"upstream_error", 9},
                                     {"event_overflow", 10},
                                     {"downstream_error", 11},
                                     {"server_stopped", 12},
                                     {"internal_error", 13}}}};
  EXPECT_EQ(stats.to_json(*controller), expected);
}

void check_stale_expiry(TimerPhase next) {
  asio::io_context context{1};
  PhaseTimer timer(context.get_executor());
  // Both waits have expired before run_one(). The reactor queues them together in
  // deadline order. Dispatch only the earlier one before changing the phase.
  asio::steady_timer earlier(context, std::chrono::steady_clock::time_point{});
  bool earlier_fired = false;
  earlier.async_wait([&](auto ec) { earlier_fired = !ec; });
  int stale_calls = 0;
  int current_calls = 0;
  timer.arm(TimerPhase::StreamIdle, 0ns, [&] { ++stale_calls; });
  ASSERT_EQ(context.run_one(), 1U);
  ASSERT_TRUE(earlier_fired);
  timer.disarm();
  timer.arm(next, 0ns, [&] { ++current_calls; });
  EXPECT_EQ(timer.stale_expirations(), 0U);
  ASSERT_EQ(context.run_one(), 1U);
  EXPECT_EQ(timer.stale_expirations(), 1U);  // Incremented only for !ec.
  EXPECT_EQ(stale_calls, 0);
  EXPECT_EQ(current_calls, 0);
  context.run();
  EXPECT_EQ(current_calls, 1);
  EXPECT_EQ(stale_calls, 0);
}

TEST(PhaseTimerTest, QueuedSuccessAfterChangingPhaseIsIgnored) {
  check_stale_expiry(TimerPhase::DownstreamWrite);
}

TEST(PhaseTimerTest, QueuedSuccessAfterRearmingSamePhaseIsIgnored) {
  check_stale_expiry(TimerPhase::StreamIdle);
}

TEST(PhaseTimerTest, CurrentDeadlineFiresAndCancellationIsNotASuccess) {
  asio::io_context context{1};
  PhaseTimer timer(context.get_executor());
  int calls = 0;
  timer.arm(TimerPhase::RequestRead, 1h, [] { FAIL() << "cancelled timer fired"; });
  timer.arm_until(TimerPhase::FirstResponse, std::chrono::steady_clock::now(), [&] { ++calls; });
  context.run();
  EXPECT_EQ(calls, 1);
  EXPECT_EQ(timer.stale_expirations(), 0U);
}

TEST(PhaseTimerTest, DestructionInvalidatesQueuedSuccess) {
  asio::io_context context{1};
  asio::steady_timer earlier(context, std::chrono::steady_clock::time_point{});
  earlier.async_wait([](auto ec) { EXPECT_FALSE(ec); });
  {
    PhaseTimer timer(context.get_executor());
    timer.arm(TimerPhase::RequestRead, 0ns, [] { FAIL() << "owner already destroyed"; });
    ASSERT_EQ(context.run_one(), 1U);
  }
  EXPECT_EQ(context.run(), 1U);
}

class DelayedResolver final : public EndpointResolver {
 public:
  asio::awaitable<Results> async_resolve(std::string host, std::string service) override {
    started = true;
    // The test controls when the OS lookup finishes, independently of cancel().
    co_await asio::post(lookup, asio::use_awaitable);
    co_return Results::create(asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 9000), host,
                              service);
  }

  void cancel() noexcept override {
    cancelled = true;
  }

  asio::io_context lookup;
  bool started = false;
  bool cancelled = false;
};

class SessionTest : public testing::Test {
 protected:
  using tcp = asio::ip::tcp;
  asio::io_context io{1};
  tcp::socket client{io};
  Config config;
  std::shared_ptr<AdmissionController> admission;
  std::shared_ptr<GatewayStats> stats = std::make_shared<GatewayStats>();
  std::weak_ptr<Session> lifetime;
  int closed = 0;
  bool finished = false;

  void start(std::string_view input, std::shared_ptr<EndpointResolver> resolver = {},
             asio::io_context* resume = nullptr) {
    tcp::acceptor listener(io, {asio::ip::address_v4::loopback(), 0});
    client.connect(listener.local_endpoint());
    auto socket = listener.accept();
    if (!input.empty()) {
      asio::write(client, asio::buffer(input));
    }
    admission = std::make_shared<AdmissionController>(config);
    auto session =
        std::make_shared<Session>(std::move(socket), config, admission, stats, std::move(resolver),
                                  [this](const auto&) { ++closed; });
    lifetime = session;
    asio::co_spawn(resume ? *resume : io, session->run(),
                   [this, session](std::exception_ptr error) {
                     EXPECT_FALSE(error);
                     finished = true;
                   });
  }

  void check_response(http::status status, std::string_view error_type) {
    ASSERT_EQ(closed, 1);
    boost::beast::flat_buffer buffer;
    http::response_parser<http::string_body> parser;
    parser.skip(error_type.empty());  // HEAD
    http::read(client, buffer, parser);
    const auto& response = parser.get();
    EXPECT_EQ(response.result(), status);
    EXPECT_EQ(response[http::field::connection], "close");
    EXPECT_EQ(response[http::field::content_type], "application/json");
    if (!error_type.empty()) {
      const auto body = nlohmann::json::parse(response.body());
      EXPECT_EQ(body.at("error").at("type"), error_type);
    }
    EXPECT_EQ(buffer.size(), 0U);
    char byte = 0;
    boost::system::error_code ec;
    EXPECT_EQ(client.read_some(asio::buffer(&byte, 1), ec), 0U);
    EXPECT_EQ(ec, asio::error::eof);
  }
};

TEST_F(SessionTest, GatewayTimeoutClosesBeforeDelayedResolverCompletes) {
  auto delayed = std::make_shared<DelayedResolver>();
  config.first_response_timeout_ms = 5;
  start("POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n",
        delayed);
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (!delayed->started && io.run_one_until(deadline)) {
  }
  ASSERT_TRUE(delayed->started);
  EXPECT_EQ(admission->in_flight(), 1U);
  EXPECT_EQ(stats->to_json(*admission).at("active_connections"), 1);
  while (!delayed->cancelled && io.run_one_until(deadline)) {
  }
  EXPECT_TRUE(delayed->cancelled);
  EXPECT_EQ(admission->in_flight(), 0U);
  while (closed == 0 && io.run_one_until(deadline)) {
  }
  check_response(http::status::gateway_timeout, "gateway_error");
  const auto snapshot = stats->to_json(*admission);
  EXPECT_EQ(snapshot.at("active_connections"), 0);
  EXPECT_EQ(snapshot.at("admitted_total"), 1);
  EXPECT_EQ(snapshot.at("close_reasons").at("upstream_timeout"), 1);
  EXPECT_FALSE(finished);
  EXPECT_FALSE(lifetime.expired());

  delayed->lookup.run();
  io.run_for(2s);
  EXPECT_TRUE(finished);
  EXPECT_TRUE(lifetime.expired());
  EXPECT_EQ(closed, 1);
  EXPECT_EQ(stats->to_json(*admission), snapshot);
}

TEST_F(SessionTest, PartialHeadTimeoutSuppressesBody) {
  config.request_read_timeout_ms = 10;
  start("HEAD /stats HTTP/1.1\r\nHost:");
  io.run_for(2s);
  check_response(http::status::request_timeout, {});
  EXPECT_EQ(admission->peak_in_flight(), 0U);
  EXPECT_EQ(stats->to_json(*admission).at("close_reasons").at("request_read_timeout"), 1);
}

TEST_F(SessionTest, SilentTimeoutSendsJsonWithoutAdmission) {
  config.request_read_timeout_ms = 10;
  start({});
  io.run_for(2s);
  check_response(http::status::request_timeout, "invalid_request_error");
  EXPECT_EQ(admission->peak_in_flight(), 0U);
  EXPECT_EQ(stats->to_json(*admission).at("close_reasons").at("request_read_timeout"), 1);
}

TEST_F(SessionTest, QueuedPostCannotAdmitWhileTimeoutOwnsResponse) {
  // Drive both contexts on one thread. Hold the read continuation until the
  // timeout has claimed the socket but before dispatching its write completion.
  asio::io_context resume{1};
  config.request_read_timeout_ms = 20;
  start({}, {}, &resume);
  ASSERT_EQ(resume.run_one_for(2s), 1U);
  constexpr std::string_view post =
      "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n";
  asio::write(client, asio::buffer(post));
  ASSERT_EQ(io.run_one_for(2s), 1U);  // Queue the successful read on resume.
  ASSERT_EQ(io.run_one_for(2s), 1U);  // RequestRead expires.
  ASSERT_EQ(closed, 0);
  ASSERT_FALSE(finished);
  resume.run_for(2s);
  EXPECT_TRUE(finished);
  EXPECT_EQ(closed, 0);
  EXPECT_EQ(admission->peak_in_flight(), 0U);
  io.run_for(2s);
  check_response(http::status::request_timeout, "invalid_request_error");
  EXPECT_EQ(stats->to_json(*admission).at("close_reasons").at("request_read_timeout"), 1);
}

TEST_F(SessionTest, InvalidCredentialsPrecedeBodyLimitAndBodyRead) {
  config.max_request_body_bytes = 1;
  start(
      "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\n"
      "Authorization: Bearer\r\nContent-Length: 2\r\n\r\n");
  io.run_for(2s);
  check_response(http::status::bad_request, "invalid_request_error");
  EXPECT_EQ(admission->peak_in_flight(), 0U);
  EXPECT_EQ(stats->to_json(*admission).at("close_reasons").at("request_rejected"), 1);
}

TEST(LifecycleTest, TimeoutDelivers504AndReleasesSlotBeforeDelayedLookupReturns) {
  asio::io_context context{1};
  asio::local::stream_protocol::socket downstream(context), client(context);
  asio::local::connect_pair(downstream, client);
  auto admission = std::make_shared<AdmissionController>(Config{});
  auto slot = admission->try_admit({});
  ASSERT_EQ(admission->in_flight(), 1U);
  auto delayed = std::make_shared<DelayedResolver>();
  const std::shared_ptr<EndpointResolver> resolver = delayed;
  auto response = std::make_shared<ResponseClaim>();
  const std::weak_ptr<ResponseClaim> lifetime = response;
  PhaseTimer timer(context.get_executor());
  bool resumed = false;
  bool connected = false;
  asio::co_spawn(
      context,
      [&, response, resolver]() -> asio::awaitable<void> {
        const auto endpoints = co_await resolver->async_resolve("localhost", "9000");
        resumed = true;
        EXPECT_FALSE(endpoints.empty());
        if (response->claimed()) {
          co_return;
        }
        connected = true;
      },
      [](std::exception_ptr error) { EXPECT_FALSE(error); });
  ASSERT_EQ(context.run_one(), 1U);
  ASSERT_TRUE(delayed->started);

  http::response<http::empty_body> timeout(http::status::gateway_timeout, 11);
  timeout.content_length(0);
  bool sent = false;
  timer.arm(TimerPhase::FirstResponse, 0ns, [&, response] {
    ASSERT_TRUE(response->try_claim());
    resolver->cancel();
    slot.guard.release();
    http::async_write(downstream, timeout, [&](auto ec, auto) { sent = !ec; });
  });
  ASSERT_EQ(context.run_one(), 1U);
  EXPECT_TRUE(delayed->cancelled);
  EXPECT_EQ(admission->in_flight(), 0U);
  context.poll();
  ASSERT_TRUE(sent);
  EXPECT_FALSE(resumed);
  downstream.close();
  boost::beast::flat_buffer buffer;
  http::response<http::empty_body> received;
  http::read(client, buffer, received);
  EXPECT_EQ(received.result(), http::status::gateway_timeout);

  response.reset();
  EXPECT_FALSE(lifetime.expired());
  delayed->lookup.run();
  context.run();
  EXPECT_TRUE(resumed);
  EXPECT_FALSE(connected);
  EXPECT_TRUE(lifetime.expired());
  EXPECT_EQ(admission->in_flight(), 0U);
}

TEST(LifecycleTest, SuccessfulReadQueuedBefore408CannotAdmitOrClaimAnotherResponse) {
  asio::io_context io{1};
  asio::io_context resume{1};
  asio::local::stream_protocol::socket downstream(io), client(io);
  asio::local::connect_pair(downstream, client);
  PhaseTimer timer(io.get_executor());
  auto admission = std::make_shared<AdmissionController>(Config{});
  ResponseClaim response;
  bool read_success = false;
  int replies = 0;
  asio::co_spawn(
      resume,
      [&]() -> asio::awaitable<void> {
        char byte = 0;
        const auto size =
            co_await downstream.async_read_some(asio::buffer(&byte, 1), asio::use_awaitable);
        read_success = size == 1 && byte == 'x';
        if (response.claimed()) {
          co_return;
        }
        auto slot = admission->try_admit({});
        if (response.try_claim()) {
          ++replies;
        }
      },
      [](std::exception_ptr error) { EXPECT_FALSE(error); });
  ASSERT_EQ(resume.run_one(), 1U);  // Initiate the read.
  ASSERT_EQ(client.write_some(asio::buffer("x", 1)), 1U);
  ASSERT_EQ(io.run_one(), 1U);  // Success is now queued on resume.
  EXPECT_FALSE(read_success);
  if (io.stopped()) {
    io.restart();
  }
  timer.arm(TimerPhase::RequestRead, 0ns, [&] {
    ASSERT_TRUE(response.try_claim());
    downstream.cancel();
    ++replies;  // 408
  });
  io.run();
  EXPECT_EQ(replies, 1);
  resume.run();
  EXPECT_TRUE(read_success);
  EXPECT_FALSE(response.try_claim());
  EXPECT_EQ(replies, 1);
  EXPECT_EQ(admission->peak_in_flight(), 0U);
}

TEST(LifecycleTest, AsioResolverReturnsConnectableNumericEndpoint) {
  asio::io_context context{1};
  AsioEndpointResolver resolver(context.get_executor());
  bool resolved = false;
  asio::co_spawn(context, resolver.async_resolve("127.0.0.1", "9000"),
                 [&](std::exception_ptr error, EndpointResolver::Results results) {
                   ASSERT_FALSE(error);
                   ASSERT_FALSE(results.empty());
                   const auto endpoint = results.begin()->endpoint();
                   EXPECT_EQ(endpoint.address(), asio::ip::address_v4::loopback());
                   EXPECT_EQ(endpoint.port(), 9000);
                   resolved = true;
                 });
  context.run();
  EXPECT_TRUE(resolved);
  resolver.cancel();
}

}  // namespace
}  // namespace fluxgate
