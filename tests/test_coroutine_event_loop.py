import asyncio
import threading
import unittest

from bkitevsim.core import (
    BkSysCoEventLoop,
    BkSysCoLogicalProcess,
    BkSysCoLPStatus,
    CausalityError,
    CommunicationError,
    Event,
    TIMEOUT_ERROR,
)


class ModelLP(BkSysCoLogicalProcess):
    def __init__(self, lp_id, *, run=None, on_event=None, lookahead=0):
        super().__init__(lp_id, lookahead=lookahead)
        self.run_model = run
        self.on_event = on_event

    async def coroutine_run(self):
        if self.run_model is not None:
            await self.run_model(self)

    def handle_event(self, event):
        if self.on_event is None:
            super().handle_event(event)
        else:
            self.on_event(self, event)


class CoroutineEventLoopTests(unittest.TestCase):
    def test_rescheduling_an_event_keeps_both_timestamps(self):
        loop = BkSysCoEventLoop(end_time=2)
        received = []
        loop.register_lp(ModelLP(1, on_event=lambda lp, event: received.append(event.timestamp)))
        event = Event(1, 0, 1, "DATA")
        loop.schedule_event(event)
        loop.schedule_event_at(2, event)

        loop.run()

        self.assertEqual(received, [1, 2])

    def test_wait_any_consumes_one_event_in_queue_order(self):
        loop = BkSysCoEventLoop(end_time=2)
        received = []
        pushed = []

        async def receive(lp):
            for _ in range(3):
                received.append(await lp.wait_for_multiple(["A", "B", "B"]))
            with self.assertRaises(TIMEOUT_ERROR):
                await lp.wait_for("A", timeout=0)

        loop.register_lp(ModelLP(1, run=receive, on_event=lambda lp, event: pushed.append(event)))
        events = [
            Event(1, 0, 1, "A", "first A"),
            Event(1, 0, 1, "B", priority=-1),
            Event(1, 0, 1, "A", "second A"),
        ]
        for event in events:
            loop.schedule_event(event)

        loop.run()

        self.assertEqual([event.event_id for event in received], [events[i].event_id for i in (1, 0, 2)])
        self.assertEqual(pushed, [])

    def test_concurrent_waits_do_not_share_a_message(self):
        loop = BkSysCoEventLoop(end_time=3)
        received = []

        async def receive(lp):
            received.extend(await asyncio.gather(lp.wait_for("DATA"), lp.wait_for("DATA")))
            with self.assertRaises(TIMEOUT_ERROR):
                await lp.wait_for_multiple(["DATA"], timeout=0)

        loop.register_lp(ModelLP(1, run=receive))
        messages = [Event(time, 0, 1, "DATA") for time in (1, 2)]
        for event in messages:
            loop.schedule_event(event)

        loop.run()

        self.assertEqual([event.event_id for event in received], [event.event_id for event in messages])

    def test_virtual_timeout_and_inclusive_deadline(self):
        loop = BkSysCoEventLoop(end_time=5)
        steps = []

        async def receive(lp):
            steps.append((await lp.wait_for("BUFFERED")).payload)
            with self.assertRaises(TIMEOUT_ERROR):
                await lp.wait_for("MISSING", timeout=1)
            steps.append((loop.current_time, lp.local_virt_time))
            with self.assertRaises(TIMEOUT_ERROR):
                await lp.wait_for_multiple(["X", "Y"], timeout=1)
            steps.append((loop.current_time, lp.local_virt_time))
            steps.append((await lp.wait_for_multiple(["X", "Y"], timeout=1)).payload)

        async def start(lp):
            await lp.wait_until(1)
            await receive(lp)

        loop.register_lp(ModelLP(1, run=start))
        loop.schedule_event(Event(0, 0, 1, "BUFFERED", "buffered"))
        loop.schedule_event(Event(4, 0, 1, "Y", "at deadline"))

        loop.run()

        self.assertEqual(steps, ["buffered", (2, 2), (3, 3), "at deadline"])

    def test_cancellation_and_shutdown_clear_waiters(self):
        loop = BkSysCoEventLoop(end_time=2)
        cancelled = []

        async def receive(lp):
            try:
                await lp.wait_for_multiple(["X", "Y"], timeout=10)
            except asyncio.CancelledError:
                cancelled.append(lp.lp_id)
                raise

        async def cancel(lp):
            await lp.wait_until(1)
            self.assertTrue(loop.cancel_lp(1))

        for lp in (ModelLP(1, run=receive), ModelLP(2, run=cancel), ModelLP(3, run=receive)):
            loop.register_lp(lp)
        loop.schedule_event(Event(2, 0, 1, "X"))

        loop.run()

        self.assertEqual(cancelled, [1, 3])
        self.assertEqual(loop._event_waiters, {})
        self.assertTrue(all(status is BkSysCoLPStatus.TERMINATED for status in loop._lp_status.values()))

    def test_communication_failure_propagates_and_cancels_waiters(self):
        loop = BkSysCoEventLoop(end_time=3)
        cleaned_up = []

        async def receive(lp):
            try:
                await lp.wait_for("DATA")
            finally:
                cleaned_up.append(lp.lp_id)

        async def send(lp):
            await lp.wait_until(1)
            lp.send_event(Event(2, lp.lp_id, 99, "DATA"))

        loop.register_lp(ModelLP(1, run=receive))
        loop.register_lp(ModelLP(2, run=send))

        with self.assertRaisesRegex(CommunicationError, "99"):
            loop.run()
        self.assertEqual(cleaned_up, [1])

    def test_parallel_handlers_join_before_future_delivery(self):
        loop = BkSysCoEventLoop(end_time=2, workers=2)
        barrier = threading.Barrier(2, timeout=5)
        worker_ids = {}
        received = []

        def handle(lp, event):
            worker_ids[lp.lp_id] = threading.get_ident()
            barrier.wait()
            self.assertEqual(lp.local_virt_time, 1)
            self.assertEqual(loop.current_time, 1)
            lp.send_event(Event(2, lp.lp_id, 3, "RESULT"))

        async def receive(lp):
            for _ in range(2):
                event = await lp.wait_for("RESULT", timeout=2)
                received.append((event.sender_id, threading.get_ident(), lp.local_virt_time))

        loop.register_lp(ModelLP(1, on_event=handle, lookahead=1))
        loop.register_lp(ModelLP(2, on_event=handle, lookahead=1))
        loop.register_lp(ModelLP(3, run=receive))
        for receiver in (2, 1):
            loop.schedule_event(Event(1, 0, receiver, "START"))

        self.assertEqual(loop.run()["events_processed"], 4)

        self.assertEqual(len(set(worker_ids.values())), 2)
        self.assertEqual(received, [(2, threading.get_ident(), 2), (1, threading.get_ident(), 2)])

    def test_zero_lookahead_preserves_same_time_dependencies_and_priority(self):
        loop = BkSysCoEventLoop(end_time=1, workers=2)
        received = []

        def handle(lp, event):
            lp.send_event(Event(event.timestamp, lp.lp_id, 2, "DEPENDENCY", priority=-1))

        loop.register_lp(ModelLP(1, on_event=handle))
        loop.register_lp(ModelLP(2, on_event=lambda lp, event: received.append(event.event_type), lookahead=1))
        loop.schedule_event(Event(1, 0, 1, "START"))
        loop.schedule_event(Event(1, 0, 2, "ALREADY_QUEUED"))

        loop.run()

        self.assertEqual(received, ["DEPENDENCY", "ALREADY_QUEUED"])

    def test_parallel_worker_cannot_send_inside_its_lookahead(self):
        loop = BkSysCoEventLoop(end_time=2, workers=2)

        def handle(lp, event):
            lp.send_event(Event(1.5, lp.lp_id, 2, "TOO_EARLY"))

        loop.register_lp(ModelLP(1, on_event=handle, lookahead=1))
        loop.register_lp(ModelLP(2, lookahead=1))
        loop.schedule_event(Event(1, 0, 1, "START"))
        loop.schedule_event(Event(1, 0, 2, "START"))

        with self.assertRaises(CausalityError):
            loop.run()


if __name__ == "__main__":
    unittest.main()
