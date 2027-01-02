#include "fluxgate/server.hpp"

#include <boost/asio/co_spawn.hpp>
#include <boost/system/errc.hpp>
#include <chrono>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <utility>

#include "fluxgate/ac_redactor.hpp"
#include "fluxgate/session.hpp"
#include "redaction_utf8.hpp"

namespace fluxgate {
namespace asio = boost::asio;
using asio::ip::tcp;

namespace {

std::shared_ptr<const AcAutomaton> compile_automaton(Config& config) {
  // Consume the startup-only dictionary before storing the runtime config.
  auto patterns = std::move(config.redact_patterns);
  if (config.redact_mode == RedactMode::Off) {
    return {};
  }
  if (!patterns || patterns->empty()) {
    throw std::invalid_argument("redaction requires a nonempty dictionary");
  }
  if (!redaction::valid_literal(config.redact_replacement, redaction::max_replacement_bytes)) {
    throw std::invalid_argument("invalid redaction replacement");
  }
  return std::make_shared<const AcAutomaton>(*patterns);
}

bool is_resource_exhaustion(const boost::system::error_code& ec) noexcept {
  return ec == asio::error::no_descriptors ||
         ec == boost::system::errc::too_many_files_open_in_system || ec == asio::error::no_memory ||
         ec == asio::error::no_buffer_space;
}

}  // namespace

Server::Server(asio::io_context& context, Config config)
    : automaton_(compile_automaton(config)),
      config_(std::move(config)),
      acceptor_(context),
      accept_backoff_(context),
      admission_(std::make_shared<AdmissionController>(config_)),
      stats_(std::make_shared<GatewayStats>()) {
  tcp::resolver resolver(context);
  const auto endpoints = resolver.resolve(config_.listen_host, std::to_string(config_.listen_port));
  const auto endpoint = endpoints.begin()->endpoint();
  acceptor_.open(endpoint.protocol());
  acceptor_.set_option(tcp::acceptor::reuse_address(true));
  acceptor_.bind(endpoint);
  acceptor_.listen();
}

void Server::start() {
  accept_next();
}

void Server::accept_next() {
  const auto weak = std::weak_ptr(sessions_);
  acceptor_.async_accept([this, weak](boost::system::error_code ec, tcp::socket socket) {
    if (weak.expired() || !acceptor_.is_open()) {
      return;
    }
    if (ec) {
      std::cerr << "fluxgate: accept failed: " << ec.message() << '\n';
      if (is_resource_exhaustion(ec)) {
        accept_backoff_.expires_after(std::chrono::milliseconds(50));
        accept_backoff_.async_wait([this, weak](boost::system::error_code timer_ec) {
          if (!timer_ec && !weak.expired() && acceptor_.is_open()) {
            accept_next();
          }
        });
        return;
      }
    } else {
      // A late DNS completion may outlive the open session and its registry.
      const auto erase = [weak](const std::shared_ptr<Session>& session) {
        if (const auto sessions = weak.lock()) {
          sessions->erase(session);
        }
      };
      auto resolver = std::make_shared<AsioEndpointResolver>(socket.get_executor());
      auto session = std::make_shared<Session>(std::move(socket), config_, admission_, stats_,
                                               std::move(resolver), erase, automaton_);
      sessions_->insert(session);
      asio::co_spawn(acceptor_.get_executor(), session->run(),
                     [erase, session](std::exception_ptr error) {
                       if (error && !session->closed()) {
                         session->stop();
                       }
                       // run() can also finish before the independent timeout writer.
                       if (session->closed() || error) {
                         erase(session);
                       }
                       if (error) {
                         std::cerr << "fluxgate: unexpected session failure\n";
                       }
                     });
    }
    accept_next();
  });
}

void Server::stop() noexcept {
  try {
    accept_backoff_.cancel();
  } catch (...) {
    // Closing the acceptor and stopping sessions must still progress.
  }
  boost::system::error_code ignored;
  acceptor_.close(ignored);
  while (!sessions_->empty()) {
    // close_once() also unregisters synchronously. Keep no iterator across stop().
    auto session = sessions_->extract(sessions_->begin());
    session.value()->stop();
  }
}

}  // namespace fluxgate
