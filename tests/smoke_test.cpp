#include <gtest/gtest.h>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/beast/http.hpp>
#include <chrono>
#include <nlohmann/json.hpp>
#include <string>

#include "fluxgate/version.hpp"

namespace {

namespace asio = boost::asio;
namespace http = boost::beast::http;

TEST(ToolchainSmokeTest, VersionIsNonEmpty) {
  EXPECT_FALSE(fluxgate::version().empty());
}

TEST(ToolchainSmokeTest, AsioCoroutineRunsOnSingleThreadedIoContext) {
  asio::io_context ioc{1};
  bool completed = false;

  auto coro = [&]() -> asio::awaitable<void> {
    asio::steady_timer timer{co_await asio::this_coro::executor};
    timer.expires_after(std::chrono::milliseconds{1});
    co_await timer.async_wait(asio::use_awaitable);
    completed = true;
  };

  asio::co_spawn(ioc, coro(), asio::detached);
  ioc.run();

  EXPECT_TRUE(completed);
}

TEST(ToolchainSmokeTest, BeastHttpAndNlohmannJsonRoundTrip) {
  const nlohmann::json payload = {
      {"choices", {{{"delta", {{"content", "hello"}}}}}},
  };

  http::request<http::string_body> req{http::verb::post, "/v1/chat/completions", 11};
  req.set(http::field::content_type, "application/json");
  req.body() = payload.dump();
  req.prepare_payload();

  const auto parsed = nlohmann::json::parse(req.body());
  EXPECT_EQ(req.method(), http::verb::post);
  EXPECT_EQ(parsed.at("choices").at(0).at("delta").at("content"), std::string{"hello"});
}

}  // namespace
