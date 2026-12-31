// SPDX-License-Identifier: AGPL-3.0-or-later
#include <catch2/catch_test_macros.hpp>
#include <future>
#include <thread>
#include "../zapcache_yield_queue.h"

using namespace std::chrono_literals;

TEST_CASE("Speculative handoff is bounded and owned by dispatch")
{
	cZapYieldQueue queue;
	REQUIRE_FALSE(queue.Request(-1));
	REQUIRE_FALSE(queue.Request(2, 1ms));
	int calls = 0;
	queue.Dispatch([&](int) { ++calls; return true; });
	REQUIRE(calls == 0);

	auto request = std::async(std::launch::async, [&] { return queue.Request(2, 2s); });
	auto deadline = std::chrono::steady_clock::now() + 2s;
	int device = -1;
	while (!calls && std::chrono::steady_clock::now() < deadline) {
		queue.Dispatch([&](int index) {
			device = index;
			++calls;
			return true;
		});
		if (!calls) std::this_thread::sleep_for(1ms);
	}
	REQUIRE(request.get());
	REQUIRE(device == 2);
	REQUIRE(calls == 1);
	queue.Dispatch([&](int) { ++calls; return true; });
	REQUIRE(calls == 1);

	auto rejected = std::async(std::launch::async, [&] { return queue.Request(3, 2s); });
	deadline = std::chrono::steady_clock::now() + 2s;
	while (calls == 1 && std::chrono::steady_clock::now() < deadline) {
		queue.Dispatch([&](int) { ++calls; return false; });
		if (calls == 1) std::this_thread::sleep_for(1ms);
	}
	REQUIRE_FALSE(rejected.get());
	REQUIRE(calls == 2);

	queue.Stop();
	REQUIRE_FALSE(queue.Request(2));
	queue.Dispatch([&](int) { ++calls; return true; });
	REQUIRE(calls == 2);
}

TEST_CASE("Yield survives a normal idle main-loop gap")
{
	cZapYieldQueue queue;
	std::promise<void> started;
	auto request = std::async(std::launch::async, [&] {
		started.set_value();
		return queue.Request(2);
	});
	started.get_future().wait();
	REQUIRE(request.wait_for(700ms) == std::future_status::timeout);
	int calls = 0;
	auto deadline = std::chrono::steady_clock::now() + 1s;
	while (!calls && std::chrono::steady_clock::now() < deadline) {
		queue.Dispatch([&](int device) { ++calls; return device == 2; });
		if (!calls) std::this_thread::sleep_for(1ms);
	}
	REQUIRE(request.get());
	REQUIRE(calls == 1);
}

TEST_CASE("An in-flight yield reports its actual result even past its dispatch deadline")
{
	cZapYieldQueue queue;
	std::promise<void> entered, finish;
	auto finishFuture = finish.get_future();
	auto enteredFuture = entered.get_future();
	auto request = std::async(std::launch::async, [&] { return queue.Request(2, 500ms); });
	auto dispatcher = std::async(std::launch::async, [&] {
		auto deadline = std::chrono::steady_clock::now() + 1s;
		bool dispatched = false;
		while (!dispatched && std::chrono::steady_clock::now() < deadline) {
			queue.Dispatch([&](int) {
				dispatched = true;
				entered.set_value();
				finishFuture.wait();
				return true;
			});
			if (!dispatched) std::this_thread::sleep_for(1ms);
		}
		return dispatched;
	});
	const bool running = enteredFuture.wait_for(1s) == std::future_status::ready;
	const auto resultBeforeFinish = request.wait_for(600ms);
	// A second request may not replace an in-flight release.
	const bool competing = queue.Request(3, 10ms);
	auto stop = std::async(std::launch::async, [&] { queue.Stop(); });
	const auto stopBeforeFinish = stop.wait_for(30ms);
	finish.set_value();
	const bool dispatched = dispatcher.get();
	const bool released = request.get();
	stop.get();
	REQUIRE(running);
	REQUIRE(resultBeforeFinish == std::future_status::timeout);
	REQUIRE_FALSE(competing);
	REQUIRE(stopBeforeFinish == std::future_status::timeout);
	REQUIRE(dispatched);
	REQUIRE(released);
	REQUIRE_FALSE(queue.Request(4));
}

TEST_CASE("Stopping cancels a yield that has not been dispatched")
{
	cZapYieldQueue queue;
	std::promise<void> started;
	auto request = std::async(std::launch::async, [&] {
		started.set_value();
		return queue.Request(2);
	});
	started.get_future().wait();
	REQUIRE(request.wait_for(30ms) == std::future_status::timeout);
	queue.Stop();
	REQUIRE(request.wait_for(250ms) == std::future_status::ready);
	REQUIRE_FALSE(request.get());
	int calls = 0;
	queue.Dispatch([&](int) { ++calls; return true; });
	REQUIRE(calls == 0);
}
