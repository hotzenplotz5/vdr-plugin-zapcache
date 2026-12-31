// SPDX-License-Identifier: AGPL-3.0-or-later
#pragma once

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>

// A single request with a bounded dispatch window, owned by the VDR main thread.
// Never store a caller-owned pointer or hold the queue lock during detach.
// An expired request is removed before dispatch. Once claimed, wait for the
// real outcome: reporting failure before detach finishes would race admission.
class cZapYieldQueue {
	using Clock = std::chrono::steady_clock;
	struct State {
		int device;
		Clock::time_point deadline;
		bool running = false;
		bool done = false;
		bool released = false;
	};
	std::mutex mutex;
	std::condition_variable changed;
	std::shared_ptr<State> pending;
	bool stopped = false;
public:
	// VDR 2.8.4 may wait 1000 ms for input before its next main-thread hook.
	static constexpr std::chrono::milliseconds DispatchTimeout{2000};
	bool Request(int device, std::chrono::milliseconds timeout = DispatchTimeout)
	{
		std::unique_lock<std::mutex> lock(mutex);
		if (stopped || pending || device < 0 || timeout.count() <= 0)
			return false;
		auto state = std::make_shared<State>(State{device, Clock::now() + timeout});
		pending = state;
		if (!changed.wait_until(lock, state->deadline, [&] { return state->running || state->done; })) {
			if (pending == state)
				pending.reset();
			return false;
		}
		// A started release must not outlive the caller's observed result.
		changed.wait(lock, [&] { return state->done; });
		return state->released;
	}

	template<class Release>
	void Dispatch(Release release)
	{
		std::shared_ptr<State> state;
		{
			std::lock_guard<std::mutex> lock(mutex);
			if (stopped || !pending || pending->running)
				return;
			if (Clock::now() >= pending->deadline) {
				pending->done = true;
				pending.reset();
				changed.notify_all();
				return;
			}
			state = pending;
			state->running = true;
		}
		changed.notify_all();
		bool released = release(state->device);
		{
			std::lock_guard<std::mutex> lock(mutex);
			state->released = released;
			state->done = true;
			if (pending == state)
				pending.reset();
		}
		changed.notify_all();
	}

	void Stop()
	{
		std::unique_lock<std::mutex> lock(mutex);
		stopped = true;
		if (pending && !pending->running) {
			pending->done = true;
			pending.reset();
		}
		changed.notify_all();
		// Stop is called on the VDR main thread, outside Dispatch().
		changed.wait(lock, [&] { return !pending; });
	}
};
