#include "fluxgate/lifecycle.hpp"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <libproc.h>
#elif defined(__linux__)
#include <fstream>
#endif

#include <algorithm>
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
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "fluxgate/ac_redactor.hpp"
#include "fluxgate/admission.hpp"
#include "fluxgate/server.hpp"
#include "fluxgate/session.hpp"
#include "fluxgate/stats.hpp"

namespace fluxgate {
namespace {
namespace asio = boost::asio;
namespace http = boost::beast::http;
using namespace std::chrono_literals;

static_assert(!std::is_copy_constructible_v<Server>);
static_assert(!std::is_copy_assignable_v<Server>);
static_assert(!std::is_move_constructible_v<Server>);
static_assert(!std::is_move_assignable_v<Server>);
static_assert(!std::is_copy_constructible_v<Session>);
static_assert(!std::is_copy_assignable_v<Session>);
static_assert(!std::is_move_constructible_v<Session>);
static_assert(!std::is_move_assignable_v<Session>);
static_assert(!std::is_copy_constructible_v<PhaseTimer>);
static_assert(!std::is_copy_assignable_v<PhaseTimer>);
static_assert(!std::is_move_constructible_v<PhaseTimer>);
static_assert(!std::is_move_assignable_v<PhaseTimer>);
static_assert(!std::is_copy_constructible_v<AdmissionController>);
static_assert(!std::is_copy_assignable_v<AdmissionController>);
static_assert(!std::is_move_constructible_v<AdmissionController>);
static_assert(!std::is_move_assignable_v<AdmissionController>);

TEST(ServerTest, CompilesRedactionDictionaryAtStartupAndReleasesRawPatterns) {
  asio::io_context io{1};
  Config config;
  config.listen_port = 0;
  config.redact_mode = RedactMode::StateAware;
  EXPECT_THROW(Server(io, config), std::invalid_argument);
  config.redact_patterns = std::make_shared<const std::vector<std::string>>();
  EXPECT_THROW(Server(io, config), std::invalid_argument);
  // A nonempty dictionary must also pass AcAutomaton's pattern validation.
  config.redact_patterns = std::make_shared<const std::vector<std::string>>(1, "");
  EXPECT_THROW(Server(io, config), std::invalid_argument);

  config.redact_patterns = std::make_shared<const std::vector<std::string>>(1, "password");
  const std::weak_ptr raw = config.redact_patterns;
  Server server(io, std::move(config));
  EXPECT_TRUE(raw.expired());
}

TEST(ServerTest, OffSkipsDictionaryCompilation) {
  asio::io_context io{1};
  Config config;
  config.listen_port = 0;
  config.redact_patterns = std::make_shared<const std::vector<std::string>>(1, "");
  config.redact_replacement = "\xff";
  EXPECT_NO_THROW(Server(io, config));
}

std::vector<std::string> invalid_replacements() {
  return {std::string(257, 'x'), "\xff", std::string("a\0b", 3)};
}

TEST(ServerTest, RejectsInvalidReplacementAtStartup) {
  asio::io_context io{1};
  Config config;
  config.listen_port = 0;
  config.redact_patterns = std::make_shared<const std::vector<std::string>>(1, "password");
  for (auto mode : {RedactMode::Fixed, RedactMode::StateAware}) {
    config.redact_mode = mode;
    for (const auto& replacement : invalid_replacements()) {
      config.redact_replacement = replacement;
      EXPECT_THROW(Server(io, config), std::invalid_argument);
    }
  }
}

std::size_t independent_open_fd_count() {
#if defined(__APPLE__)
  // With buffer == nullptr, XNU returns an upper-bound size (with headroom);
  // pass an actual buffer to retrieve the exact number of open descriptors.
  const int estimated = ::proc_pidinfo(::getpid(), PROC_PIDLISTFDS, 0, nullptr, 0);
  if (estimated > 0) {
    std::vector<proc_fdinfo> entries(static_cast<std::size_t>(estimated) / sizeof(proc_fdinfo) +
                                     16);
    const int used = ::proc_pidinfo(::getpid(), PROC_PIDLISTFDS, 0, entries.data(),
                                    static_cast<int>(entries.size() * sizeof(proc_fdinfo)));
    if (used >= 0) {
      return static_cast<std::size_t>(used) / sizeof(proc_fdinfo);
    }
  }
#endif
  int limit = 4096;
#if defined(__linux__)
  // Linux guarantees every open descriptor index is strictly less than FDSize.
  // Scope the status stream so its descriptor closes before scanning open FDs.
  {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
      if (line.starts_with("FDSize:")) {
        limit = std::stoi(line.substr(7));
        break;
      }
    }
  }
#else
  const long max_fds = ::sysconf(_SC_OPEN_MAX);
  if (max_fds > 0) {
    limit = static_cast<int>(std::min<long>(max_fds, 65536));
  }
#endif
  std::size_t open = 0;
  for (int fd = 0; fd < limit; ++fd) {
    if (::fcntl(fd, F_GETFD) != -1) {
      ++open;
    }
  }
  return open;
}

TEST(GatewayStatsTest, OpenDescriptorsExcludeTheDirectoryItself) {
  const auto reference = independent_open_fd_count();
  const auto baseline = count_open_fds();
  EXPECT_EQ(baseline, reference);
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
  EXPECT_EQ(initial.at("close_reasons").size(), 14U);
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
        DownstreamError, ServerStopped, InternalError, RedactionError}) {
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
                                     {"internal_error", 13},
                                     {"redaction_error", 14}}}};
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
  asio::io_context client_io{1};
  asio::io_context resume{1};
  asio::io_context io{1};
  tcp::socket client{client_io};
  Config config;
  std::shared_ptr<AdmissionController> admission;
  std::shared_ptr<GatewayStats> stats = std::make_shared<GatewayStats>();
  std::weak_ptr<Session> lifetime;
  bool dual_context = false;
  int closed = 0;
  bool finished = false;

  ~SessionTest() override {
    // Dual-context tests share an awaitable_thread across io and resume and
    // capture only `this`. Drain both contexts while both are alive so early
    // ASSERT_* exits cannot unwind into a destroyed executor.
    if (!dual_context) {
      return;
    }
    if (const auto live = lifetime.lock()) {
      live->stop();
    }
    boost::system::error_code ignored;
    client.close(ignored);
    for (int i = 0; i < 32; ++i) {
      io.restart();
      resume.restart();
      if (io.poll() + resume.poll() == 0) {
        break;
      }
    }
  }

  void start(std::string_view input, std::shared_ptr<EndpointResolver> resolver = {},
             asio::io_context* resume_ctx = nullptr) {
    if (resume_ctx != nullptr) {
      dual_context = true;
    }
    tcp::acceptor listener(io, {asio::ip::address_v4::loopback(), 0});
    client.connect(listener.local_endpoint());
    // Disable Nagle so multi-step 1-byte writes do not hit Linux's 40ms delayed-ACK stall.
    client.set_option(tcp::no_delay(true));
    auto socket = listener.accept();
    if (!input.empty()) {
      asio::write(client, asio::buffer(input));
    }
    admission = std::make_shared<AdmissionController>(config);
    auto session =
        std::make_shared<Session>(std::move(socket), config, admission, stats, std::move(resolver),
                                  [this](const auto&) { ++closed; });
    lifetime = session;
    asio::co_spawn(resume_ctx ? *resume_ctx : io, session->run(),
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

TEST_F(SessionTest, RedactionRequiresAutomatonBeforeCountingConnection) {
  admission = std::make_shared<AdmissionController>(config);
  for (auto mode : {RedactMode::Fixed, RedactMode::StateAware}) {
    config.redact_mode = mode;
    tcp::socket socket(io);
    const auto before = stats->to_json(*admission);
    EXPECT_THROW(Session(std::move(socket), config, admission, stats), std::invalid_argument);
    EXPECT_EQ(stats->to_json(*admission), before);
  }
}

TEST_F(SessionTest, RejectsInvalidReplacementBeforeCountingConnection) {
  admission = std::make_shared<AdmissionController>(config);
  const auto ac = std::make_shared<const AcAutomaton>(std::vector<std::string>{"password"});
  for (auto mode : {RedactMode::Fixed, RedactMode::StateAware}) {
    config.redact_mode = mode;
    for (const auto& replacement : invalid_replacements()) {
      config.redact_replacement = replacement;
      tcp::socket socket(io);
      const auto before = stats->to_json(*admission);
      EXPECT_THROW(Session(std::move(socket), config, admission, stats, {}, {}, ac),
                   std::invalid_argument);
      EXPECT_EQ(stats->to_json(*admission), before);
    }
  }
}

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

TEST_F(SessionTest, RepeatedDelayedResolverTimeoutsReleasePendingRequestBodiesImmediately) {
  // P1-3 regression: repeated DNS stalls with max_in_flight=1 must release both the admission
  // slot and the large request payload immediately on 504 before any delayed resolver returns.
  config.max_in_flight = 1;
  config.first_response_timeout_ms = 5;
  admission = std::make_shared<AdmissionController>(config);

  constexpr std::size_t body_bytes = 256 * 1024;
  constexpr int rounds = 5;
  const std::string request_wire =
      "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: " +
      std::to_string(body_bytes) + "\r\nConnection: close\r\n\r\n" + std::string(body_bytes, 'z');

  std::vector<std::shared_ptr<DelayedResolver>> resolvers;
  std::vector<std::weak_ptr<Session>> sessions;
  std::vector<bool> done_flags(rounds, false);
  resolvers.reserve(rounds);
  sessions.reserve(rounds);

  for (int i = 0; i < rounds; ++i) {
    io.restart();
    tcp::acceptor listener(io, {asio::ip::address_v4::loopback(), 0});
    tcp::socket round_client(io);
    round_client.connect(listener.local_endpoint());
    auto server_socket = listener.accept();

    // Send 256 KiB asynchronously while driving io so large writes never deadlock loopback.
    bool wrote_req = false;
    asio::async_write(round_client, asio::buffer(request_wire), [&](auto ec, auto) {
      ASSERT_FALSE(ec);
      wrote_req = true;
    });

    auto delayed = std::make_shared<DelayedResolver>();
    int round_closed = 0;
    auto session = std::make_shared<Session>(std::move(server_socket), config, admission, stats,
                                             delayed, [&](const auto&) { ++round_closed; });
    resolvers.push_back(delayed);
    sessions.push_back(session);
    asio::co_spawn(io, session->run(), [&, i, session](std::exception_ptr error) {
      EXPECT_FALSE(error);
      done_flags[static_cast<std::size_t>(i)] = true;
    });

    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while ((!wrote_req || !delayed->started) && io.run_one_until(deadline)) {
    }
    ASSERT_TRUE(wrote_req);
    ASSERT_TRUE(delayed->started);
    EXPECT_EQ(admission->in_flight(), 1U);
    EXPECT_EQ(session->pending_outbound_bytes(), body_bytes);

    while (round_closed == 0 && io.run_one_until(deadline)) {
    }
    ASSERT_EQ(round_closed, 1);
    EXPECT_TRUE(delayed->cancelled);
    EXPECT_EQ(admission->in_flight(), 0U);
    EXPECT_EQ(stats->to_json(*admission).at("active_connections"), 0);
    // Request body MUST already be freed even though the delayed resolver has not completed!
    EXPECT_EQ(session->pending_outbound_bytes(), 0U);
    EXPECT_FALSE(done_flags[static_cast<std::size_t>(i)]);

    boost::beast::flat_buffer resp_buf;
    http::response<http::string_body> received;
    http::read(round_client, resp_buf, received);
    EXPECT_EQ(received.result(), http::status::gateway_timeout);
    EXPECT_EQ(nlohmann::json::parse(received.body()).at("error").at("type"), "gateway_error");
  }

  // All 5 resolvers are still pending, yet aggregate retained request payload bytes == 0.
  std::size_t total_retained = 0;
  for (const auto& weak : sessions) {
    const auto live = weak.lock();
    ASSERT_TRUE(live);
    total_retained += live->pending_outbound_bytes();
  }
  EXPECT_EQ(total_retained, 0U);

  // Now complete every late resolver and verify clean teardown with zero UAF.
  io.restart();
  for (auto& delayed : resolvers) {
    delayed->lookup.run();
  }
  io.run_for(2s);
  for (int i = 0; i < rounds; ++i) {
    EXPECT_TRUE(done_flags[static_cast<std::size_t>(i)]);
    EXPECT_TRUE(sessions[static_cast<std::size_t>(i)].expired());
  }
  const auto final_stats = stats->to_json(*admission);
  EXPECT_EQ(final_stats.at("active_connections"), 0);
  EXPECT_EQ(final_stats.at("in_flight"), 0);
  EXPECT_EQ(final_stats.at("admitted_total"), rounds);
  EXPECT_EQ(final_stats.at("close_reasons").at("upstream_timeout"), rounds);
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
  config.request_read_timeout_ms = 100;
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

TEST_F(SessionTest, FourByteHeadTimeoutSendsBodyWhileFragmentedFiveByteSuppressesBody) {
  config.request_read_timeout_ms = 25;
  start("HEAD");
  io.run_for(2s);
  check_response(http::status::request_timeout, "invalid_request_error");
  EXPECT_EQ(stats->to_json(*admission).at("close_reasons").at("request_read_timeout"), 1);

  // Fragment "HEAD " one byte at a time across 5 separate synchronized reads, then stall.
  io.restart();
  resume.restart();
  client = tcp::socket(client_io);
  closed = 0;
  finished = false;
  config.request_read_timeout_ms = 250;
  start({}, {}, &resume);
  ASSERT_EQ(resume.run_one_for(2s), 1U);  // Session issues 1st async_read_some on io.
  for (const char ch : std::string_view("HEAD ")) {
    asio::write(client, asio::buffer(&ch, 1));
    const auto step_deadline = std::chrono::steady_clock::now() + 2s;
    std::size_t resumed = 0;
    // Loop until resume advances so zero-work reactor descriptor entries cannot skip a read.
    while (resumed == 0 && std::chrono::steady_clock::now() < step_deadline) {
      ASSERT_GT(io.run_one_until(step_deadline), 0U);
      if (resume.stopped()) {
        resume.restart();
      }
      resumed = resume.poll_one();
    }
    ASSERT_EQ(resumed, 1U);  // 1-byte read completed on io and Session resumed for the next byte.
    ASSERT_FALSE(finished);
    ASSERT_EQ(closed, 0);
  }
  // Allow RequestRead timeout to fire on io and finish writing bodyless 408.
  const auto head_deadline = std::chrono::steady_clock::now() + 2s;
  while ((!finished || closed == 0) && std::chrono::steady_clock::now() < head_deadline) {
    if (resume.stopped()) {
      resume.restart();
    }
    resume.poll();
    if (io.stopped()) {
      io.restart();
    }
    io.run_one_for(50ms);
  }
  if (resume.stopped()) {
    resume.restart();
  }
  resume.poll();
  if (io.stopped()) {
    io.restart();
  }
  io.poll();
  check_response(http::status::request_timeout, {});
  EXPECT_EQ(stats->to_json(*admission).at("close_reasons").at("request_read_timeout"), 2);
}

TEST_F(SessionTest, BufferedWriteErrorOverridesRateLimitCloseReasonButKeepsRejectionCount) {
  // Pause between reading the request and sending the 429 so client RST is deterministic.
  dual_context = true;
  config.rpm_limit = 1;
  config.rpm_burst = 1;
  tcp::acceptor listener(io, {asio::ip::address_v4::loopback(), 0});
  client.connect(listener.local_endpoint());
  client.set_option(tcp::no_delay(true));
  auto server_socket = listener.accept();
  const int server_fd = server_socket.native_handle();
  admission = std::make_shared<AdmissionController>(config);
  auto session = std::make_shared<Session>(std::move(server_socket), config, admission, stats,
                                           nullptr, [this](const auto&) { ++closed; });
  lifetime = session;
  asio::co_spawn(resume, session->run(), [this, session](std::exception_ptr error) {
    EXPECT_FALSE(error);
    finished = true;
  });
  // Pre-consume the sole token for anonymous traffic.
  auto spent = admission->try_admit({});
  ASSERT_EQ(spent.status, AdmissionStatus::Admitted);
  spent.guard.release();

  ASSERT_EQ(resume.run_one_for(2s), 1U);  // Start read_more on downstream.
  constexpr std::string_view post =
      "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n";
  asio::write(client, asio::buffer(post));
  ASSERT_EQ(io.run_one_for(2s), 1U);  // Complete read and queue resumption on resume.
  // Force an immediate TCP RST and wait until the kernel delivers it to downstream_.
  client.set_option(asio::socket_base::linger(true, 0));
  client.close();
  pollfd pfd{};
  pfd.fd = server_fd;
  pfd.events = POLLIN | POLLERR | POLLHUP;
  ASSERT_EQ(::poll(&pfd, 1, 1000), 1);

  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (!finished && std::chrono::steady_clock::now() < deadline) {
    resume.poll();
    io.run_one_for(20ms);
  }
  resume.poll();
  io.poll();
  EXPECT_TRUE(finished);
  EXPECT_EQ(closed, 1);
  const auto snapshot = stats->to_json(*admission);
  EXPECT_EQ(snapshot.at("rejected_rpm_total"), 1);
  EXPECT_EQ(snapshot.at("close_reasons").at("rate_limited"), 0);
  EXPECT_EQ(snapshot.at("close_reasons").at("downstream_error"), 1);
}

TEST_F(SessionTest, PathACoalescedTrailingBytesDiscardedAndDisconnectStillCancelsUpstream) {
  tcp::acceptor upstream_listener(io, {asio::ip::address_v4::loopback(), 0});
  config.upstream_host = "127.0.0.1";
  config.upstream_port = upstream_listener.local_endpoint().port();
  config.stream_idle_timeout_ms = 5000;

  // Write POST + trailing pipelined request BEFORE starting io so both land in the
  // kernel receive buffer and are read together into Session's initial flat_buffer.
  constexpr std::string_view body = R"({"hello":"world"})";
  const std::string coalesced =
      "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\n"
      "Content-Length: " +
      std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n" + std::string(body) +
      "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
  start(coalesced);

  tcp::socket upstream_peer(io);
  bool accepted = false;
  upstream_listener.async_accept(upstream_peer, [&](auto ec) {
    ASSERT_FALSE(ec);
    accepted = true;
  });
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (!accepted && io.run_one_until(deadline)) {
  }
  ASSERT_TRUE(accepted);

  // Use async_read on the single-threaded io_context so Session's write cannot deadlock.
  boost::beast::flat_buffer upstream_req_buf;
  http::request<http::string_body> forwarded;
  bool req_read_done = false;
  http::async_read(upstream_peer, upstream_req_buf, forwarded, [&](auto ec, auto) {
    ASSERT_FALSE(ec);
    req_read_done = true;
  });
  while (!req_read_done && io.run_one_until(deadline)) {
  }
  ASSERT_TRUE(req_read_done);
  EXPECT_EQ(forwarded.body(), body);

  // Send 200 text/event-stream + one role event asynchronously, then stall.
  constexpr std::string_view head_and_role =
      "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
      "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
      "21\r\ndata: {\"delta\":{\"role\":\"user\"}}\n\n\r\n";
  bool wrote_role = false;
  asio::async_write(upstream_peer, asio::buffer(head_and_role), [&](auto ec, auto) {
    ASSERT_FALSE(ec);
    wrote_role = true;
  });
  while (!wrote_role && io.run_one_until(deadline)) {
  }
  ASSERT_TRUE(wrote_role);

  // Drive io until client receives the headers + first chunk.
  std::string received;
  client.non_blocking(true);
  while (received.find("role") == std::string::npos &&
         std::chrono::steady_clock::now() < deadline) {
    io.run_one_for(20ms);
    char tmp[256];
    boost::system::error_code ec;
    const auto n = client.read_some(asio::buffer(tmp), ec);
    if (n > 0) {
      received.append(tmp, n);
    }
  }
  ASSERT_NE(received.find("role"), std::string::npos);

  // Start async EOF observation on upstream_peer with a bounded deadline, then close client.
  char eof_byte = 0;
  bool upstream_eof_done = false;
  boost::system::error_code upstream_ec;
  std::size_t upstream_read_n = 0;
  upstream_peer.async_read_some(asio::buffer(&eof_byte, 1), [&](auto ec, std::size_t n) {
    upstream_ec = ec;
    upstream_read_n = n;
    upstream_eof_done = true;
  });

  client.close();
  const auto close_deadline = std::chrono::steady_clock::now() + 2s;
  while ((!finished || !upstream_eof_done) && io.run_one_until(close_deadline)) {
  }
  ASSERT_TRUE(finished);
  ASSERT_TRUE(upstream_eof_done);
  EXPECT_EQ(closed, 1);
  EXPECT_EQ(upstream_read_n, 0U);
  EXPECT_TRUE(upstream_ec == asio::error::eof || upstream_ec == asio::error::connection_reset);
  EXPECT_EQ(stats->to_json(*admission).at("close_reasons").at("client_disconnected"), 1);
}

TEST_F(SessionTest, StreamIdleTimerDisarmedDuringSlowDownstreamWrite) {
  tcp::acceptor upstream_listener(io, {asio::ip::address_v4::loopback(), 0});
  config.upstream_host = "127.0.0.1";
  config.upstream_port = upstream_listener.local_endpoint().port();
  config.stream_idle_timeout_ms = 50;
  config.downstream_write_timeout_ms = 2000;

  tcp::acceptor downstream_listener(io, {asio::ip::address_v4::loopback(), 0});
  client.open(tcp::v4());
  client.set_option(asio::socket_base::receive_buffer_size(4096));
  client.connect(downstream_listener.local_endpoint());
  auto server_socket = downstream_listener.accept();
  server_socket.set_option(asio::socket_base::send_buffer_size(4096));
  constexpr std::string_view post =
      "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n";
  asio::write(client, asio::buffer(post));

  admission = std::make_shared<AdmissionController>(config);
  auto session = std::make_shared<Session>(std::move(server_socket), config, admission, stats,
                                           nullptr, [this](const auto&) { ++closed; });
  lifetime = session;
  asio::co_spawn(io, session->run(), [this, session](std::exception_ptr error) {
    EXPECT_FALSE(error);
    finished = true;
  });

  tcp::socket upstream_peer(io);
  bool accepted = false;
  upstream_listener.async_accept(upstream_peer, [&](auto ec) {
    ASSERT_FALSE(ec);
    accepted = true;
  });
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (!accepted && io.run_one_until(deadline)) {
  }
  ASSERT_TRUE(accepted);
  upstream_peer.set_option(asio::socket_base::send_buffer_size(4096));

  // Async read forwarded request on the single-threaded io_context (no blocking deadlock).
  boost::beast::flat_buffer req_buf;
  http::request<http::string_body> forwarded;
  bool req_read_done = false;
  http::async_read(upstream_peer, req_buf, forwarded, [&](auto ec, auto) {
    ASSERT_FALSE(ec);
    req_read_done = true;
  });
  while (!req_read_done && io.run_one_until(deadline)) {
  }
  ASSERT_TRUE(req_read_done);

  // Build 8 MiB of valid SSE events inside a chunked stream so downstream async_write
  // definitely stalls on bounded loopback buffers while client stays unread.
  const std::string event = "data: " + std::string(4080, 'x') + "\n\n";
  std::ostringstream hdr_stream;
  hdr_stream << std::hex << event.size() << "\r\n";
  const std::string one_chunk = hdr_stream.str() + event + "\r\n";
  constexpr std::size_t total_events = 2048;
  std::string upstream_wire =
      "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
      "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
  upstream_wire.reserve(upstream_wire.size() + one_chunk.size() * total_events + 5);
  for (std::size_t i = 0; i < total_events; ++i) {
    upstream_wire.append(one_chunk);
  }
  upstream_wire.append("0\r\n\r\n");

  bool upstream_done = false;
  asio::async_write(upstream_peer, asio::buffer(upstream_wire), [&](auto ec, auto) {
    EXPECT_FALSE(ec);
    upstream_done = true;
  });

  // Drive io for 180ms (> 3x stream_idle_timeout_ms=50ms) WITHOUT reading from client.
  // Session MUST stall in downstream async_write and MUST NOT trip StreamIdleTimeout!
  io.run_for(180ms);
  EXPECT_EQ(closed, 0);
  EXPECT_FALSE(finished);
  EXPECT_FALSE(upstream_done);

  // Drain client completely through EOF under an explicit deadline.
  client.non_blocking(true);
  std::size_t client_bytes = 0;
  bool client_eof = false;
  char buf[65536];
  const auto drain_deadline = std::chrono::steady_clock::now() + 5s;
  while ((!finished || !client_eof) && std::chrono::steady_clock::now() < drain_deadline) {
    io.poll();
    if (!client_eof) {
      boost::system::error_code ec;
      const auto n = client.read_some(asio::buffer(buf), ec);
      if (n > 0) {
        client_bytes += n;
        continue;
      }
      if (ec == asio::error::eof) {
        client_eof = true;
        continue;
      }
      if (ec && ec != asio::error::would_block && ec != asio::error::try_again) {
        FAIL() << "unexpected client read error: " << ec.message();
        break;
      }
    }
    io.run_one_for(20ms);
  }
  EXPECT_TRUE(upstream_done);
  EXPECT_TRUE(finished);
  EXPECT_TRUE(client_eof);
  EXPECT_EQ(closed, 1);
  EXPECT_GT(client_bytes, total_events * event.size());
  const auto snapshot = stats->to_json(*admission);
  EXPECT_EQ(snapshot.at("close_reasons").at("normal_completion"), 1);
  EXPECT_EQ(snapshot.at("close_reasons").at("stream_idle_timeout"), 0);
  EXPECT_EQ(snapshot.at("close_reasons").at("downstream_write_timeout"), 0);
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
  struct ContextDrainGuard {
    asio::io_context& io;
    asio::io_context& resume;
    asio::local::stream_protocol::socket& downstream;
    asio::local::stream_protocol::socket& client;
    PhaseTimer& timer;
    ~ContextDrainGuard() {
      timer.disarm();
      boost::system::error_code ignored;
      downstream.close(ignored);
      client.close(ignored);
      for (int i = 0; i < 32; ++i) {
        io.restart();
        resume.restart();
        if (io.poll() + resume.poll() == 0) {
          break;
        }
      }
    }
  } drain_guard{io, resume, downstream, client, timer};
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
