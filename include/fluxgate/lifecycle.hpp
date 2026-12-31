#pragma once

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/steady_timer.hpp>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

namespace fluxgate {

// One pre-commit response owner across coroutine resumptions and timeout handlers.
class ResponseClaim {
 public:
  [[nodiscard]] bool try_claim() noexcept;
  [[nodiscard]] bool claimed() const noexcept;

 private:
  bool claimed_ = false;
};

enum class TimerPhase { None, RequestRead, FirstResponse, StreamIdle, DownstreamWrite };

class PhaseTimer {
 public:
  using Clock = std::chrono::steady_clock;
  using Callback = std::function<void()>;

  explicit PhaseTimer(boost::asio::any_io_executor executor);
  PhaseTimer(const PhaseTimer&) = delete;
  PhaseTimer& operator=(const PhaseTimer&) = delete;

  void arm(TimerPhase phase, Clock::duration timeout, Callback on_timeout);
  void arm_until(TimerPhase phase, Clock::time_point deadline, Callback on_timeout);
  void disarm() noexcept;
  // Successful expirations already queued at cancellation, excluding operation_aborted.
  [[nodiscard]] std::uint64_t stale_expirations() const noexcept;

 private:
  struct State {
    TimerPhase phase = TimerPhase::None;
    std::uint64_t generation = 0;
    std::uint64_t stale_expirations = 0;
  };

  boost::asio::steady_timer timer_;
  std::shared_ptr<State> state_ = std::make_shared<State>();
};

// Keep the resolver alive across co_await. cancel() cannot preempt getaddrinfo,
// so the timeout writer and slot release must run independently of this awaitable.
class EndpointResolver {
 public:
  using Results = boost::asio::ip::tcp::resolver::results_type;
  virtual ~EndpointResolver() = default;
  virtual boost::asio::awaitable<Results> async_resolve(std::string host, std::string service) = 0;
  virtual void cancel() noexcept = 0;
};

class AsioEndpointResolver final : public EndpointResolver {
 public:
  explicit AsioEndpointResolver(boost::asio::any_io_executor executor);
  boost::asio::awaitable<Results> async_resolve(std::string host, std::string service) override;
  void cancel() noexcept override;

 private:
  boost::asio::ip::tcp::resolver resolver_;
};

}  // namespace fluxgate
