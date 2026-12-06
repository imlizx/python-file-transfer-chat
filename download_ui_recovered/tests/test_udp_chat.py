import errno
import queue
import socket
import sys
import threading
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import udp_chat


HOST = '127.0.0.1'
TIMEOUT = 5


class ClosedGateQueue(queue.Queue):
    def __init__(self):
        super().__init__()
        self.closed_entered = threading.Event()
        self.release_closed = threading.Event()

    def put(self, item, block=True, timeout=None):
        if item[1] == 'closed':
            self.closed_entered.set()
            if not self.release_closed.wait(20):
                raise TimeoutError('test did not release the closed-event gate')
        return super().put(item, block, timeout)


class InjectedSocket:
    def __init__(self, inner):
        self.inner = inner

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def sendto(self, data, peer):
        if data == b'injected-send-failure':
            raise OSError('simulated send failure')
        if data == b'injected-size-send-failure':
            error = OSError(errno.EMSGSIZE, 'simulated oversized send')
            error.winerror = 10040
            raise error
        return self.inner.sendto(data, peer)

    def recvfrom(self, size):
        data, source = self.inner.recvfrom(size)
        codes = {b'injected-reset': 10054, b'injected-message-size': 10040}
        if data in codes:
            code = codes[data]
            # Distinguish WinSock winerror from errno.
            error = OSError(errno.EINVAL, f'simulated Windows socket error {code}')
            error.winerror = code
            raise error
        return data, source


class GatedReceiveSocket:
    def __init__(self, inner, entered, release):
        self.inner = inner
        self.entered = entered
        self.release = release

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def recvfrom(self, size):
        self.entered.set()
        if not self.release.wait(20):
            raise TimeoutError('test did not release the receive gate')
        return self.inner.recvfrom(size)


class UdpChatTests(unittest.TestCase):
    def make_peer(self, *, exclusive=False):
        peer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(peer.close)
        if exclusive and hasattr(socket, 'SO_EXCLUSIVEADDRUSE'):
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        peer.bind((HOST, 0))
        peer.settimeout(TIMEOUT)
        return peer

    def make_session(self, events=None, *, port=0):
        if events is None:
            events = queue.Queue()
        session = udp_chat.UdpChatSession(events, HOST, port)
        session.start()
        self.addCleanup(self.cleanup_session, session)
        return session, events

    def cleanup_session(self, session):
        # Unblock a worker stuck on a full queue before cleanup.
        while True:
            try:
                session.messages.get_nowait()
            except queue.Empty:
                break
        result = queue.Queue()

        def stop():
            try:
                session.stop()
            except BaseException as exc:
                result.put(exc)
            else:
                result.put(None)

        thread = threading.Thread(target=stop, daemon=True)
        thread.start()
        try:
            error = result.get(timeout=TIMEOUT)
        except queue.Empty:
            self.fail('session.stop() did not return during cleanup')
        if error is not None:
            raise error
        self.assertTrue(session.done.wait(TIMEOUT), 'UDP worker did not finish')
        thread.join(timeout=TIMEOUT)
        self.assertFalse(thread.is_alive(), 'stop helper did not finish')

    def get_item(self, items, description):
        try:
            return items.get(timeout=TIMEOUT)
        except queue.Empty:
            self.fail(f'timed out waiting for {description}')

    def get_event(self, events, session, kind):
        source, actual_kind, value = self.get_item(events, f'{kind} event')
        self.assertIs(source, session)
        self.assertEqual(actual_kind, kind)
        return value

    def bind_session(self, events=None, *, port=0):
        session, events = self.make_session(events, port=port)
        address = self.get_event(events, session, 'bound')
        self.assertIsInstance(address, tuple)
        self.assertEqual(address[0], HOST)
        self.assertGreater(address[1], 0)
        if port:
            self.assertEqual(address[1], port)
        self.assertFalse(session.done.is_set())
        return session, events, address

    def stop_and_check(self, session, events):
        session.stop()
        session.stop()
        self.assertTrue(session.cancelled.is_set())
        self.assertIsNone(self.get_event(events, session, 'closed'))
        self.assertTrue(session.done.is_set(), 'closed must follow done')

    def test_constructor_validation_and_deferred_binding(self):
        self.assertEqual(udp_chat.MAX_MESSAGE_BYTES, 1024)
        for host in ('localhost', '::1', '256.1.1.1', '', '127.0.0', None):
            with self.subTest(host=host), self.assertRaises(ValueError):
                udp_chat.UdpChatSession(queue.Queue(), host, 0)
        for port in (-1, 65536, None, 'not a port', 3.5):
            with self.subTest(port=port), self.assertRaises(ValueError):
                udp_chat.UdpChatSession(queue.Queue(), HOST, port)

        peer = self.make_peer(exclusive=True)
        events = queue.Queue()
        session = udp_chat.UdpChatSession(events, HOST, peer.getsockname()[1])
        self.assertIsInstance(session.done, threading.Event)
        self.assertIsInstance(session.cancelled, threading.Event)
        self.assertFalse(session.done.is_set())
        self.assertFalse(session.cancelled.is_set())
        self.assertIsInstance(session.messages, queue.Queue)
        self.assertEqual(session.messages.maxsize, 256)
        self.assertEqual(session.take_notices(), {})
        self.assertTrue(events.empty())
        with self.assertRaises(RuntimeError):
            session.send('not started', peer.getsockname())

        for port in (0, 65535):
            with self.subTest(valid_port=port):
                unstarted = udp_chat.UdpChatSession(queue.Queue(), HOST, port)
                self.assertFalse(unstarted.done.is_set())

    def test_bind_conflict_reports_error_before_closed(self):
        peer = self.make_peer(exclusive=True)
        session, events = self.make_session(port=peer.getsockname()[1])
        error = self.get_event(events, session, 'error')
        self.assertIsInstance(error, str)
        self.assertTrue(error)
        self.assertIsNone(self.get_event(events, session, 'closed'))
        self.assertTrue(session.done.is_set())
        self.assertTrue(events.empty(), 'closed must be the final event')

    def test_raw_utf8_datagrams_work_in_both_directions(self):
        peer = self.make_peer()
        session, events, address = self.bind_session()
        outbound = '你好，旧工具！\nsecond line 🌏\n'
        peer_address = peer.getsockname()
        session.send(outbound, peer_address)
        data, source = peer.recvfrom(1024)
        self.assertEqual(data, outbound.encode('utf-8'))
        self.assertEqual(source, address)
        self.assertEqual(self.get_event(events, session, 'sent'), (outbound, peer_address))

        inbound = '旧工具发来中文\n原样保留\n'
        peer.sendto(inbound.encode('utf-8'), address)
        self.assertEqual(self.get_item(session.messages, 'inbound message'), (inbound, peer_address))
        self.assertEqual(session.take_notices(), {})
        self.stop_and_check(session, events)
        self.assertTrue(events.empty())

    def test_utf8_byte_limit_and_invalid_sends(self):
        peer = self.make_peer()
        session, events, address = self.bind_session()
        peer_address = peer.getsockname()
        valid = 'a' * 1021 + '中'
        invalid = 'a' * 1022 + '中'
        self.assertEqual(len(valid.encode('utf-8')), 1024)
        self.assertEqual(len(invalid.encode('utf-8')), 1025)
        for text in ('', '\ud800', invalid, None, b'bytes are not text'):
            with self.subTest(text=repr(text)[:40]), self.assertRaises(ValueError):
                session.send(text, peer_address)
        for bad_peer in (('localhost', 1), ('::1', 1), ('256.0.0.1', 1),
                         ('', 1), (HOST, -1), (HOST, 0), (HOST, 65536),
                         (HOST, 'not a port'), None, (HOST,), (HOST, 1, 2), [HOST, 1]):
            with self.subTest(peer=bad_peer), self.assertRaises(ValueError):
                session.send('valid', bad_peer)

        session.send(valid, peer_address)
        data, source = peer.recvfrom(1024)
        self.assertEqual((data, source), (valid.encode('utf-8'), address))
        self.assertEqual(self.get_event(events, session, 'sent'), (valid, peer_address))
        peer.sendto(valid.encode('utf-8'), address)
        self.assertEqual(self.get_item(session.messages, '1024-byte message'), (valid, peer_address))
        self.stop_and_check(session, events)
        self.assertTrue(events.empty())

    def test_invalid_datagrams_are_counted_then_valid_message_survives(self):
        peer = self.make_peer()
        session, events, address = self.bind_session()
        peer_address = peer.getsockname()
        peer.sendto(b'\xff', address)
        peer.sendto(b'\xe4\xb8', address)
        peer.sendto(('a' * 1022 + '中').encode('utf-8'), address)
        peer.sendto('barrier 一'.encode('utf-8'), address)
        self.assertEqual(self.get_item(session.messages, 'first barrier'), ('barrier 一', peer_address))
        self.assertEqual(session.take_notices(), {'invalid_utf8': 2, 'oversized': 1})
        self.assertEqual(session.take_notices(), {})
        self.assertFalse(session.done.is_set())

        peer.sendto(b'\xff', address)
        peer.sendto(b'barrier two', address)
        self.assertEqual(self.get_item(session.messages, 'second barrier'), ('barrier two', peer_address))
        self.assertEqual(session.take_notices(), {'invalid_utf8': 1})
        self.assertEqual(session.take_notices(), {})
        self.stop_and_check(session, events)
        self.assertTrue(events.empty())

    def test_take_notices_is_atomic_for_concurrent_readers(self):
        peer = self.make_peer()
        session, events, address = self.bind_session()
        peer.sendto(b'\xff', address)
        peer.sendto(b'\xfe', address)
        peer.sendto(b'notice barrier', address)
        self.assertEqual(self.get_item(session.messages, 'notice barrier'),
                         ('notice barrier', peer.getsockname()))

        ready = threading.Barrier(3)
        results = queue.Queue()
        readers = []

        def take_notices():
            try:
                ready.wait(timeout=TIMEOUT)
                results.put(session.take_notices())
            except BaseException as exc:
                results.put(exc)

        try:
            for _ in range(2):
                thread = threading.Thread(target=take_notices, daemon=True)
                readers.append(thread)
                thread.start()
            ready.wait(timeout=TIMEOUT)
            outcomes = [self.get_item(results, 'concurrent notices') for _ in readers]
        finally:
            ready.abort()
            for thread in readers:
                thread.join(timeout=TIMEOUT)
        self.assertTrue(all(not thread.is_alive() for thread in readers))
        self.assertEqual(outcomes.count({'invalid_utf8': 2}), 1)
        self.assertEqual(outcomes.count({}), 1)
        self.assertEqual(session.take_notices(), {})
        self.stop_and_check(session, events)
        self.assertTrue(events.empty())

    def test_empty_remote_datagram_does_not_close_session(self):
        peer = self.make_peer()
        session, events, address = self.bind_session()
        peer_address = peer.getsockname()
        peer.sendto(b'', address)
        peer.sendto(b'after empty', address)
        self.assertEqual(self.get_item(session.messages, 'empty datagram'), ('', peer_address))
        message = self.get_item(session.messages, 'message after empty datagram')
        self.assertEqual(message, ('after empty', peer_address))
        self.assertFalse(session.done.is_set())
        session.send('still alive', peer_address)
        self.assertEqual(peer.recvfrom(1024), (b'still alive', address))
        self.assertEqual(self.get_event(events, session, 'sent'), ('still alive', peer_address))
        self.stop_and_check(session, events)
        self.assertTrue(events.empty())

    def test_receive_queue_is_bounded_and_counts_dropped_messages(self):
        peer = self.make_peer()
        session, events, address = self.bind_session()
        peer_address = peer.getsockname()
        arrivals = queue.Queue()
        original_put = session.messages.put

        def observed_put(item, *args, **kwargs):
            try:
                result = original_put(item, *args, **kwargs)
            except queue.Full:
                arrivals.put(('full', item))
                raise
            arrivals.put(('queued', item))
            return result

        # Acknowledge each enqueue to avoid OS buffer timing.
        with mock.patch.object(session.messages, 'put', side_effect=observed_put):
            for index in range(256):
                text = f'message {index}'
                peer.sendto(text.encode('utf-8'), address)
                self.assertEqual(self.get_item(arrivals, 'queue arrival'),
                                 ('queued', (text, peer_address)))
            self.assertTrue(session.messages.full())
            peer.sendto(b'dropped', address)
            self.assertEqual(self.get_item(arrivals, 'full-queue attempt'),
                             ('full', ('dropped', peer_address)))

            # The barrier ensures the drop has been counted.
            self.assertEqual(session.messages.get_nowait(), ('message 0', peer_address))
            peer.sendto(b'barrier', address)
            self.assertEqual(self.get_item(arrivals, 'queue barrier'),
                             ('queued', ('barrier', peer_address)))
            self.assertEqual(session.take_notices(), {'dropped': 1})
            self.assertEqual(session.take_notices(), {})
            remaining = [session.messages.get_nowait() for _ in range(256)]
        self.assertEqual(remaining, [(f'message {i}', peer_address) for i in range(1, 256)]
                         + [('barrier', peer_address)])
        self.assertTrue(session.messages.empty())
        self.stop_and_check(session, events)
        self.assertTrue(events.empty())

    def test_send_queue_full_is_nonblocking_and_recovers(self):
        peer = self.make_peer()
        session, events, address = self.bind_session()
        calling_thread = threading.current_thread()
        original_put = queue.Queue.put
        attempts = []

        def fail_caller_put(target, item, block=True, timeout=None):
            if threading.current_thread() is calling_thread:
                attempts.append((block, timeout))
                raise queue.Full
            return original_put(target, item, block, timeout)

        # Limit the injected queue failure to the calling thread.
        with mock.patch.object(queue.Queue, 'put', new=fail_caller_put):
            for port in (1, 65535):
                with self.subTest(valid_peer_port=port), self.assertRaises(RuntimeError):
                    session.send('not enqueued', (HOST, port))
        self.assertEqual(len(attempts), 2)
        self.assertTrue(all(not block for block, _ in attempts), 'send must enqueue without blocking')

        session.send('after full', peer.getsockname())
        self.assertEqual(peer.recvfrom(1024), (b'after full', address))
        self.assertEqual(self.get_event(events, session, 'sent'), ('after full', peer.getsockname()))
        self.stop_and_check(session, events)
        self.assertTrue(events.empty())

    def test_injected_socket_errors_are_reported_without_worker_death(self):
        peer = self.make_peer()
        real_socket = socket.socket
        peer_address = peer.getsockname()
        with mock.patch.object(udp_chat.socket, 'socket',
                               side_effect=lambda *args, **kwargs: InjectedSocket(real_socket(*args, **kwargs))):
            session, events, address = self.bind_session()
            session.send('injected-send-failure', peer_address)
            text, destination, error = self.get_event(events, session, 'send_error')
            self.assertEqual((text, destination), ('injected-send-failure', peer_address))
            self.assertIn('simulated send failure', error)
            session.send('injected-size-send-failure', peer_address)
            text, destination, error = self.get_event(events, session, 'send_error')
            self.assertEqual((text, destination), ('injected-size-send-failure', peer_address))
            self.assertIn('simulated oversized send', error)
            self.assertEqual(session.take_notices(), {})

            # The barrier follows both injected Windows errors.
            peer.sendto(b'injected-reset', address)
            peer.sendto(b'injected-message-size', address)
            peer.sendto(b'after Windows errors', address)
            self.assertEqual(self.get_item(session.messages, 'Windows-error barrier'),
                             ('after Windows errors', peer_address))
            self.assertEqual(session.take_notices(), {'unreachable': 1, 'oversized': 1})
            self.assertEqual(session.take_notices(), {})
            self.assertFalse(session.done.is_set())

            session.send('after send failure', peer_address)
            self.assertEqual(peer.recvfrom(1024), (b'after send failure', address))
            self.assertEqual(self.get_event(events, session, 'sent'), ('after send failure', peer_address))
            self.stop_and_check(session, events)
            self.assertTrue(events.empty())

    def test_send_is_rejected_while_stop_is_pending(self):
        peer = self.make_peer()
        entered = threading.Event()
        release = threading.Event()
        returned = queue.Queue()
        real_socket = socket.socket
        helper = None
        with mock.patch.object(udp_chat.socket, 'socket',
                               side_effect=lambda *args, **kwargs: GatedReceiveSocket(
                                   real_socket(*args, **kwargs), entered, release)):
            session, events, _ = self.bind_session()

            def request_stop():
                try:
                    session.stop()
                except BaseException as exc:
                    returned.put(exc)
                else:
                    returned.put(None)

            try:
                self.assertTrue(entered.wait(TIMEOUT), 'worker did not enter receive')
                helper = threading.Thread(target=request_stop, daemon=True)
                helper.start()
                self.assertIsNone(self.get_item(returned, 'pending stop return'))
                self.assertTrue(session.cancelled.is_set())
                self.assertFalse(session.done.is_set(), 'worker must still be held in receive')
                with self.assertRaises(RuntimeError):
                    session.send('closing', peer.getsockname())
            finally:
                release.set()
                if helper is not None:
                    helper.join(timeout=TIMEOUT)
            self.assertFalse(helper.is_alive())
            self.assertIsNone(self.get_event(events, session, 'closed'))
            self.assertTrue(session.done.is_set())
            self.assertTrue(events.empty())

    def test_stop_is_async_idempotent_and_closes_before_event(self):
        events = ClosedGateQueue()
        session, events, address = self.bind_session(events)
        returned = queue.Queue()
        helpers = []

        def request_stop():
            try:
                session.stop()
            except BaseException as exc:
                returned.put(exc)
            else:
                returned.put(None)

        try:
            first = threading.Thread(target=request_stop, daemon=True)
            helpers.append(first)
            first.start()
            self.assertTrue(events.closed_entered.wait(TIMEOUT), 'worker did not reach closed event')
            self.assertTrue(session.cancelled.is_set())
            self.assertTrue(session.done.is_set(), 'done must be set before closed is emitted')
            self.assertIsNone(self.get_item(returned, 'first asynchronous stop return'))

            second = threading.Thread(target=request_stop, daemon=True)
            helpers.append(second)
            second.start()
            self.assertIsNone(self.get_item(returned, 'second asynchronous stop return'))
            with self.assertRaises(RuntimeError):
                session.send('after stop', (HOST, address[1]))

            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rebound:
                rebound.bind(address)
        finally:
            events.release_closed.set()
            for thread in helpers:
                thread.join(timeout=TIMEOUT)
        self.assertTrue(all(not thread.is_alive() for thread in helpers))
        self.assertIsNone(self.get_event(events, session, 'closed'))
        self.assertTrue(events.empty())

    def test_closed_session_cannot_receive_after_same_port_is_reused(self):
        peer = self.make_peer()
        events = queue.Queue()
        old, events, address = self.bind_session(events)
        self.stop_and_check(old, events)
        with self.assertRaises(RuntimeError):
            old.send('closed', peer.getsockname())
        self.assertTrue(events.empty())

        new, events, rebound = self.bind_session(events, port=address[1])
        self.assertEqual(rebound, address)
        peer.sendto(b'new session only', address)
        self.assertEqual(self.get_item(new.messages, 'new session message'),
                         ('new session only', peer.getsockname()))
        self.assertTrue(old.messages.empty())
        self.assertFalse(new.done.is_set())
        self.stop_and_check(new, events)
        self.assertTrue(events.empty(), 'old sessions must not leak late events')

    def test_stop_immediately_after_start_has_a_terminal_event(self):
        session, events = self.make_session()
        session.stop()
        session.stop()
        self.assertTrue(session.cancelled.is_set())
        kinds = []
        while True:
            source, kind, value = self.get_item(events, 'terminal event')
            self.assertIs(source, session)
            kinds.append(kind)
            if kind == 'bound':
                self.assertEqual(value[0], HOST)
            elif kind == 'closed':
                self.assertIsNone(value)
                self.assertTrue(session.done.is_set())
                break
            else:
                self.fail(f'unexpected event during immediate stop: {kind!r}, {value!r}')
        self.assertIn(kinds, (['closed'], ['bound', 'closed']))
        self.assertTrue(events.empty())


if __name__ == '__main__':
    unittest.main()
