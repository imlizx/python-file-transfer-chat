import hashlib
import io
import json
import os
import queue
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / 'download_client.py'
sys.path.insert(0, str(ROOT))
import download_client as module
import transfer_protocol as wire


DownloadClient = module.DownloadClient


class LoopbackTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.addCleanup(self.listener.close)
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen(1)
        self.listener.settimeout(5)
        self.client = DownloadClient(self.temp.name, local_host='127.0.0.1')
        self.addCleanup(self.client.close)
        self.peer = None
        errors = []

        def accept():
            try:
                self.peer, _ = self.listener.accept()
                self.peer.settimeout(5)
                wire.server_handshake(self.peer)
            except Exception as exc:
                errors.append(exc)

        thread = threading.Thread(target=accept, daemon=True)
        thread.start()
        self.client.connect('127.0.0.1', self.listener.getsockname()[1], timeout=5)
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive(), '服务端握手未结束')
        if errors:
            raise errors[0]
        self.addCleanup(self.peer.close)
        self.client._socket.settimeout(5)
        self.server = wire.FramedConnection(self.peer)

    def start_offer(self, filename='sample.bin', content=b'content', *, size=None, digest=None):
        info = {
            'name': filename,
            'size': len(content) if size is None else size,
            'sha256': hashlib.sha256(content).hexdigest() if digest is None else digest,
        }
        self.server.send(wire.OFFER, wire.encode_offer(info))
        events = self.client.events()
        self.assertEqual(next(events), ('upload', None))
        offer = next(events)
        self.assertEqual(offer[0], 'offer')
        self.assertEqual(offer[1][1], Path(self.temp.name) / filename)
        self.assertEqual(offer[1][2], info['size'])
        return events, offer

    def request_file(self):
        self.client.request_download()
        self.assertEqual(self.server.receive(), (wire.REQUEST, b''))

    def parts(self):
        return list(Path(self.temp.name).glob('*.part'))

    def assert_partial(self, filename, expected):
        self.assertFalse((Path(self.temp.name) / filename).exists())
        parts = self.parts()
        self.assertEqual(len(parts), 1)
        self.assertEqual(parts[0].read_bytes(), expected)

    def start_files(self, files):
        self.server.send(wire.FILE_LIST, wire.encode_file_list(files))
        events = self.client.events()
        self.assertEqual(next(events), ('files', files))
        return events

    def test_select_unicode_filename_and_download(self):
        name = '文档 一.bin'
        content = b'new content' * 1000
        files = [{'name': 'other.bin', 'size': 2}, {'name': name, 'size': 1}]
        events = self.start_files(files)
        self.client.select_file(name)
        self.assertEqual(self.server.receive(), (wire.SELECT, wire.encode_selection(name)))
        info = {'name': name, 'size': len(content), 'sha256': hashlib.sha256(content).hexdigest()}
        self.server.send(wire.OFFER, wire.encode_offer(info))
        self.assertEqual(next(events), ('upload', None))
        kind, offer = next(events)
        self.assertEqual(kind, 'offer')
        self.assertEqual(offer[1:], (Path(self.temp.name) / name, len(content)))
        self.request_file()
        for offset in range(0, len(content), 1024):
            self.server.send(wire.DATA, content[offset:offset + 1024])
        self.server.send(wire.FINISH)
        self.peer.shutdown(socket.SHUT_WR)
        result = list(events)
        self.assertEqual(result[-1], ('finished', (Path(self.temp.name) / name, len(content))))
        self.assertEqual((Path(self.temp.name) / name).read_bytes(), content)
        self.assertEqual(self.server.receive(), (wire.ACK, b''))

    def test_empty_directory_has_no_selectable_file(self):
        events = self.start_files([])
        with self.assertRaises((ValueError, RuntimeError)):
            self.client.select_file('missing.txt')
        self.peer.shutdown(socket.SHUT_WR)
        self.assertEqual(list(events), [])
        self.assertEqual(list(Path(self.temp.name).iterdir()), [])

    def test_select_rejects_unknown_or_unsafe_names(self):
        events = self.start_files([{'name': 'allowed.txt', 'size': 2}])
        for name in ('missing.txt', '../allowed.txt', '/allowed.txt', r'..\allowed.txt'):
            with self.subTest(name=name), self.assertRaises((ValueError, RuntimeError)):
                self.client.select_file(name)
        self.client.select_file('allowed.txt')
        self.assertEqual(self.server.receive(), (wire.SELECT, wire.encode_selection('allowed.txt')))
        events.close()

    def test_cannot_select_again_while_selection_pending(self):
        events = self.start_files([{'name': 'a.txt', 'size': 1}, {'name': 'b.txt', 'size': 1}])
        self.client.select_file('a.txt')
        self.assertEqual(self.server.receive(), (wire.SELECT, wire.encode_selection('a.txt')))
        with self.assertRaises(RuntimeError):
            self.client.select_file('b.txt')
        events.close()

    def test_selection_failure_allows_another_choice(self):
        files = [{'name': 'removed.txt', 'size': 1}, {'name': 'remaining.txt', 'size': 4}]
        events = self.start_files(files)
        self.client.select_file('removed.txt')
        self.assertEqual(self.server.receive(), (wire.SELECT, wire.encode_selection('removed.txt')))
        message = '文件不存在或不可读取'
        self.server.send(wire.SELECTION_ERROR, message.encode('utf-8'))
        self.assertEqual(next(events), ('selection_error', message))
        self.client.select_file('remaining.txt')
        self.assertEqual(self.server.receive(), (wire.SELECT, wire.encode_selection('remaining.txt')))
        content = b'data'
        self.server.send(wire.OFFER, wire.encode_offer({
            'name': 'remaining.txt', 'size': len(content), 'sha256': hashlib.sha256(content).hexdigest(),
        }))
        self.assertEqual(next(events), ('upload', None))
        self.assertFalse(self.client._download_done.is_set())
        self.assertEqual(next(events)[0], 'offer')
        self.request_file()
        self.server.send(wire.DATA, content)
        self.assertEqual(next(events), ('progress', (len(content), len(content))))
        self.assertFalse(self.client._download_done.is_set())
        self.server.send(wire.FINISH)
        self.peer.shutdown(socket.SHUT_WR)
        self.assertEqual(list(events)[-1], ('finished', (Path(self.temp.name) / 'remaining.txt', 4)))
        self.assertEqual((Path(self.temp.name) / 'remaining.txt').read_bytes(), content)
        self.assertEqual(self.server.receive(), (wire.ACK, b''))

    def test_directory_offer_requires_prior_selection(self):
        events = self.start_files([{'name': 'listed.txt', 'size': 1}])
        self.server.send(wire.OFFER, wire.encode_offer({
            'name': 'listed.txt', 'size': 1, 'sha256': hashlib.sha256(b'x').hexdigest(),
        }))
        with self.assertRaises(wire.ProtocolError):
            next(events)
        self.assertEqual(list(Path(self.temp.name).iterdir()), [])

    def test_directory_offer_must_match_selected_name(self):
        events = self.start_files([{'name': 'first.txt', 'size': 1}, {'name': 'second.txt', 'size': 1}])
        self.client.select_file('first.txt')
        self.assertEqual(self.server.receive(), (wire.SELECT, wire.encode_selection('first.txt')))
        self.server.send(wire.OFFER, wire.encode_offer({
            'name': 'second.txt', 'size': 1, 'sha256': hashlib.sha256(b'x').hexdigest(),
        }))
        with self.assertRaises(wire.ProtocolError):
            next(events)
        self.assertEqual(list(Path(self.temp.name).iterdir()), [])

    def test_selection_error_without_selection_is_rejected(self):
        events = self.start_files([{'name': 'item.txt', 'size': 1}])
        self.server.send(wire.SELECTION_ERROR, b'unexpected')
        with self.assertRaises(wire.ProtocolError):
            next(events)

    def test_connection_close_during_selection_is_not_success(self):
        events = self.start_files([{'name': 'item.txt', 'size': 1}])
        self.client.select_file('item.txt')
        self.assertEqual(self.server.receive(), (wire.SELECT, wire.encode_selection('item.txt')))
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaises((wire.ProtocolError, ConnectionError)):
            next(events)
        self.assertFalse((Path(self.temp.name) / 'item.txt').exists())

    def test_disconnect_before_initial_response_is_not_success(self):
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaises(wire.ProtocolError):
            next(self.client.events())

    def test_close_before_initial_response_is_local_cancellation(self):
        self.client.close()
        with self.assertRaises(RuntimeError):
            next(self.client.events())

    def test_invalid_file_list_is_rejected(self):
        self.server.send(wire.FILE_LIST, b'not JSON')
        with self.assertRaises(wire.ProtocolError):
            next(self.client.events())
        self.assertEqual(list(Path(self.temp.name).iterdir()), [])

    def test_text_messages_and_local_binding(self):
        self.assertEqual(self.client._socket.getsockname()[0], '127.0.0.1')
        self.server.send(wire.MESSAGE, '你好'.encode('utf-8'))
        events = self.client.events()
        self.assertEqual(next(events), ('message', '你好'))
        self.client.send_message('收到')
        self.assertEqual(self.server.receive(), (wire.MESSAGE, '收到'.encode('utf-8')))
        self.peer.shutdown(socket.SHUT_WR)
        self.assertEqual(list(events), [])

    def test_oversized_text_is_rejected_without_breaking_connection(self):
        with self.assertRaises(wire.ProtocolError):
            self.client.send_message('x' * (wire.MAX_FRAME_SIZE + 1))
        self.client.send_message('ok')
        self.assertEqual(self.server.receive(), (wire.MESSAGE, b'ok'))

    def test_download_protocol_and_binary_integrity(self):
        content = bytes(range(256)) * 20
        events, _ = self.start_offer(content=content)
        self.request_file()
        for start in range(0, len(content), 1000):
            self.server.send(wire.DATA, content[start:start + 1000])
        self.server.send(wire.FINISH)
        self.peer.shutdown(socket.SHUT_WR)
        result = list(events)
        target = Path(self.temp.name) / 'sample.bin'
        self.assertEqual(result[-2], ('progress', (len(content), len(content))))
        self.assertEqual(result[-1], ('finished', (target, len(content))))
        self.assertEqual(target.read_bytes(), content)
        self.assertEqual(self.server.receive(), (wire.ACK, b''))
        self.assertEqual(self.parts(), [])

    def test_empty_file(self):
        events, _ = self.start_offer('empty.bin', b'')
        self.request_file()
        self.server.send(wire.FINISH)
        self.peer.shutdown(socket.SHUT_WR)
        target = Path(self.temp.name) / 'empty.bin'
        self.assertEqual(list(events), [('finished', (target, 0))])
        self.assertEqual(target.read_bytes(), b'')
        self.assertEqual(self.server.receive(), (wire.ACK, b''))

    def test_download_with_long_filename_and_spaces(self):
        filename = 'x' * 230 + ' name.bin'
        target = Path(self.temp.name) / filename
        try:
            with target.open('xb'):
                pass
        except OSError:
            self.skipTest('当前文件系统或临时目录不支持此长度的路径')
        target.unlink()
        events, _ = self.start_offer(filename, b'content')
        self.request_file()
        self.server.send(wire.DATA, b'content')
        self.server.send(wire.FINISH)
        self.peer.shutdown(socket.SHUT_WR)
        self.assertEqual(list(events)[-1], ('finished', (target, 7)))
        self.assertEqual(target.read_bytes(), b'content')
        self.assertEqual(self.server.receive(), (wire.ACK, b''))

    def test_existing_file_is_not_overwritten(self):
        target = Path(self.temp.name) / 'existing.txt'
        target.write_bytes(b'keep me')
        events, _ = self.start_offer('existing.txt', b'new data')
        with self.assertRaises(FileExistsError):
            next(events)
        self.assertEqual(target.read_bytes(), b'keep me')
        self.assertEqual(self.parts(), [])

    def test_unsafe_filename_is_rejected(self):
        payload = json.dumps({'name': '../outside.txt', 'size': 1, 'sha256': 'a' * 64}).encode('utf-8')
        self.server.send(wire.OFFER, payload)
        events = self.client.events()
        with self.assertRaises(wire.ProtocolError):
            next(events)
        self.assertEqual(list(Path(self.temp.name).iterdir()), [])

    def test_disconnection_in_metadata_frame(self):
        self.peer.sendall(wire.HEADER.pack(wire.OFFER, 100) + b'{')
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaises(wire.ProtocolError):
            next(self.client.events())
        self.assertEqual(self.parts(), [])

    def test_local_cancel_before_file_creation(self):
        events, _ = self.start_offer('cancel.bin', b'content')
        self.client.close()
        with self.assertRaises(ConnectionAbortedError):
            next(events)
        self.assertFalse((Path(self.temp.name) / 'cancel.bin').exists())
        self.assertEqual(self.parts(), [])

    def test_interrupted_download_keeps_a_part_file(self):
        content = b'partial content and the rest'
        events, _ = self.start_offer('cancel.bin', content)
        self.request_file()
        self.server.send(wire.DATA, b'partial content')
        self.assertEqual(next(events), ('progress', (15, len(content))))
        self.client.close()
        with self.assertRaises((OSError, wire.ProtocolError)):
            next(events)
        self.assert_partial('cancel.bin', b'partial content')

    def test_file_created_during_transfer_is_not_overwritten(self):
        content = b'downloaded'
        events, _ = self.start_offer('race.bin', content)
        self.request_file()
        self.server.send(wire.DATA, content)
        self.assertEqual(next(events), ('progress', (len(content), len(content))))
        target = Path(self.temp.name) / 'race.bin'
        target.write_bytes(b'existing')
        self.server.send(wire.FINISH)
        with self.assertRaises((OSError, wire.ProtocolError)):
            next(events)
        self.assertEqual(target.read_bytes(), b'existing')
        self.assertEqual(len(self.parts()), 1)
        self.assertEqual(self.parts()[0].read_bytes(), content)

    def test_server_eof_before_data_is_not_success(self):
        events, _ = self.start_offer('early.bin', b'expected')
        self.request_file()
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaisesRegex(wire.ProtocolError, '尚未校验完成'):
            next(events)
        self.assertFalse((Path(self.temp.name) / 'early.bin').exists())
        self.assertEqual(self.parts(), [])

    def test_server_eof_after_partial_data_retains_part(self):
        events, _ = self.start_offer('early.bin', b'expected bytes')
        self.request_file()
        self.server.send(wire.DATA, b'expected')
        self.assertEqual(next(events), ('progress', (8, 14)))
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaisesRegex(wire.ProtocolError, '尚未校验完成'):
            next(events)
        self.assert_partial('early.bin', b'expected')

    def test_server_eof_in_first_data_frame_retains_received_bytes(self):
        content = b'partial payload expected'
        events, _ = self.start_offer('partial-frame.bin', content)
        self.request_file()
        self.peer.sendall(wire.HEADER.pack(wire.DATA, len(content)) + content[:7])
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaisesRegex(wire.ProtocolError, '数据帧不完整'):
            next(events)
        self.assert_partial('partial-frame.bin', content[:7])

    def test_full_data_without_finish_is_not_success(self):
        content = b'all bytes but no final marker'
        events, _ = self.start_offer('no-finish.bin', content)
        self.request_file()
        self.server.send(wire.DATA, content)
        self.assertEqual(next(events), ('progress', (len(content), len(content))))
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaisesRegex(wire.ProtocolError, '尚未校验完成'):
            next(events)
        self.assert_partial('no-finish.bin', content)

    def test_wrong_size_at_finish_retains_part(self):
        events, _ = self.start_offer('short.bin', b'expected')
        self.request_file()
        self.server.send(wire.DATA, b'part')
        self.server.send(wire.FINISH)
        self.assertEqual(next(events), ('progress', (4, 8)))
        with self.assertRaisesRegex(wire.ProtocolError, '文件大小不匹配'):
            next(events)
        self.assert_partial('short.bin', b'part')

    def test_wrong_hash_at_finish_retains_part(self):
        content = b'file data'
        events, _ = self.start_offer('bad-hash.bin', content, digest='0' * 64)
        self.request_file()
        self.server.send(wire.DATA, content)
        self.server.send(wire.FINISH)
        self.assertEqual(next(events), ('progress', (len(content), len(content))))
        with self.assertRaisesRegex(wire.ProtocolError, 'SHA-256'):
            next(events)
        self.assert_partial('bad-hash.bin', content)

    def test_data_exceeding_declared_size_is_rejected(self):
        events, _ = self.start_offer('overflow.bin', b'abc')
        self.request_file()
        self.server.send(wire.DATA, b'abcd')
        with self.assertRaisesRegex(wire.ProtocolError, '超过声明'):
            next(events)
        self.assertFalse((Path(self.temp.name) / 'overflow.bin').exists())
        self.assertEqual(self.parts(), [])

    def test_server_error_after_partial_data_retains_part(self):
        events, _ = self.start_offer('changed.bin', b'expected bytes')
        self.request_file()
        self.server.send(wire.DATA, b'expected')
        self.server.send(wire.ERROR, '源文件已改变'.encode('utf-8'))
        self.assertEqual(next(events), ('progress', (8, 14)))
        with self.assertRaisesRegex(wire.ProtocolError, '源文件已改变'):
            next(events)
        self.assert_partial('changed.bin', b'expected')

    def test_unexpected_finish_before_offer_is_rejected(self):
        self.server.send(wire.FINISH)
        with self.assertRaises(wire.ProtocolError):
            next(self.client.events())
        self.assertEqual(self.parts(), [])

    def test_data_before_request_is_rejected(self):
        events, _ = self.start_offer('unsolicited.bin', b'x')
        self.server.send(wire.DATA, b'x')
        with self.assertRaisesRegex(wire.ProtocolError, '尚未请求下载'):
            next(events)
        self.assertFalse((Path(self.temp.name) / 'unsolicited.bin').exists())
        self.assertEqual(self.parts(), [])

    def test_duplicate_request_is_rejected(self):
        events, _ = self.start_offer()
        self.request_file()
        with self.assertRaises(RuntimeError):
            self.client.request_download()
        events.close()

    def test_write_failure_keeps_part_and_does_not_publish(self):
        content = b'write fails'
        events, _ = self.start_offer('write-error.bin', content)
        self.request_file()
        self.server.send(wire.DATA, content)
        real_factory = module.tempfile.NamedTemporaryFile

        class FailingWriter:
            def __init__(self, *args, **kwargs):
                self.inner = real_factory(*args, **kwargs)
                self.name = self.inner.name

            def write(self, data):
                raise OSError('simulated write failure')

            def close(self):
                self.inner.close()

        with mock.patch.object(module.tempfile, 'NamedTemporaryFile', side_effect=FailingWriter):
            with self.assertRaisesRegex(wire.ProtocolError, 'simulated write failure'):
                next(events)
        self.assert_partial('write-error.bin', b'')

    def test_fsync_failure_keeps_part_and_does_not_publish(self):
        content = b'sync fails'
        events, _ = self.start_offer('sync-error.bin', content)
        self.request_file()
        self.server.send(wire.DATA, content)
        self.server.send(wire.FINISH)
        self.assertEqual(next(events), ('progress', (len(content), len(content))))
        with mock.patch.object(module.os, 'fsync', side_effect=OSError('simulated fsync failure')):
            with self.assertRaisesRegex(wire.ProtocolError, 'simulated fsync failure'):
                next(events)
        self.assert_partial('sync-error.bin', content)

    def test_cancel_during_fsync_does_not_publish(self):
        content = b'cancel during fsync'
        events, _ = self.start_offer('sync-cancel.bin', content)
        self.request_file()
        self.server.send(wire.DATA, content)
        self.server.send(wire.FINISH)
        self.assertEqual(next(events), ('progress', (len(content), len(content))))
        with mock.patch.object(module.os, 'fsync', side_effect=lambda _: self.client.close()):
            with self.assertRaisesRegex(wire.ProtocolError, '下载被本地中止'):
                next(events)
        self.assert_partial('sync-cancel.bin', content)

    def test_ack_failure_keeps_verified_final_file(self):
        content = b'confirmed locally'
        events, _ = self.start_offer('ack.bin', content)
        self.request_file()
        self.server.send(wire.DATA, content)
        self.server.send(wire.FINISH)
        real_send = self.client._framed.send

        def send(kind, payload=b''):
            if kind == wire.ACK:
                raise OSError('ack unavailable')
            return real_send(kind, payload)

        with mock.patch.object(self.client._framed, 'send', side_effect=send):
            self.assertEqual(next(events), ('progress', (len(content), len(content))))
            target = Path(self.temp.name) / 'ack.bin'
            self.assertEqual(next(events), ('finished', (target, len(content))))
            kind, warning = next(events)
            self.assertEqual(kind, 'warning')
            self.assertIn('无法向服务端确认', warning)
            with self.assertRaises(StopIteration):
                next(events)
        self.assertEqual(target.read_bytes(), content)
        self.assertEqual(self.parts(), [])

    def test_message_during_and_after_transfer(self):
        content = b'xyz'
        events, _ = self.start_offer('message.bin', content)
        self.request_file()
        self.server.send(wire.MESSAGE, '开始'.encode('utf-8'))
        self.server.send(wire.DATA, content)
        self.server.send(wire.FINISH)
        self.server.send(wire.MESSAGE, '结束'.encode('utf-8'))
        self.peer.shutdown(socket.SHUT_WR)
        result = list(events)
        self.assertEqual(result[0], ('message', '开始'))
        self.assertEqual(result[-1], ('message', '结束'))
        self.assertEqual(result[-2], ('finished', (Path(self.temp.name) / 'message.bin', 3)))
        self.assertEqual(self.server.receive(), (wire.ACK, b''))

    def test_concurrent_receivers_are_rejected(self):
        self.server.send(wire.MESSAGE, b'hello')
        events = self.client.events()
        self.assertEqual(next(events), ('message', 'hello'))
        with self.assertRaises(RuntimeError):
            next(self.client.events())
        events.close()

    def test_close_unblocks_waiting_receiver(self):
        self.server.send(wire.MESSAGE, b'start')
        events = self.client.events()
        self.assertEqual(next(events), ('message', 'start'))
        ready = threading.Event()
        done = threading.Event()

        def receive():
            ready.set()
            try:
                list(events)
            except (OSError, ValueError):
                pass
            finally:
                done.set()

        thread = threading.Thread(target=receive, daemon=True)
        thread.start()
        self.assertTrue(ready.wait(5))
        self.client.close()
        self.assertTrue(done.wait(5))
        thread.join(timeout=1)
        self.assertFalse(thread.is_alive())


class CommandLineTests(unittest.TestCase):
    def test_help(self):
        result = subprocess.run([sys.executable, str(SOURCE), '--help'],
                                capture_output=True, text=True, encoding='utf-8', timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('--output-dir', result.stdout)

    def test_quit_while_peer_disconnects_is_not_failure(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            main_closing = threading.Event()
            release_main = threading.Event()
            receiver_closed = threading.Event()
            outcome = queue.Queue()
            original_close = module.DownloadClient.close
            stdout = io.StringIO()
            stderr = io.StringIO()

            def gated_close(client):
                if threading.current_thread().name == 'quit-test-main':
                    main_closing.set()
                    if not release_main.wait(5):
                        raise TimeoutError('测试未恢复主线程')
                    original_close(client)
                else:
                    original_close(client)
                    receiver_closed.set()

            def run_main():
                try:
                    outcome.put(('result', module.main(['127.0.0.1', str(listener.getsockname()[1]),
                                                        '--output-dir', directory])))
                except BaseException as exc:
                    outcome.put(('error', exc))

            with mock.patch.object(module.DownloadClient, 'close', gated_close), \
                    mock.patch('builtins.input', return_value='/quit'), \
                    mock.patch.object(sys, 'stdout', stdout), mock.patch.object(sys, 'stderr', stderr):
                thread = threading.Thread(target=run_main, name='quit-test-main', daemon=True)
                thread.start()
                try:
                    peer, _ = listener.accept()
                    with peer:
                        peer.settimeout(5)
                        wire.server_handshake(peer)
                        self.assertTrue(main_closing.wait(5))
                        peer.shutdown(socket.SHUT_WR)
                        self.assertTrue(receiver_closed.wait(5))
                        release_main.set()
                        kind, result = outcome.get(timeout=5)
                        if kind == 'error':
                            raise result
                        self.assertEqual(result, 0)
                        self.assertNotIn('接收失败', stderr.getvalue())
                finally:
                    release_main.set()
                    thread.join(timeout=5)
                self.assertFalse(thread.is_alive())

    def test_quit_before_receiver_starts_has_no_thread_exception(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            entered = threading.Event()
            release_receiver = threading.Event()
            outcome = queue.Queue()
            thread_errors = []
            original_events = module.DownloadClient.events
            original_close = module.DownloadClient.close
            stdout = io.StringIO()
            stderr = io.StringIO()

            def gated_events(client):
                entered.set()
                if not release_receiver.wait(5):
                    raise TimeoutError('测试未恢复接收线程')
                yield from original_events(client)

            def gated_close(client):
                original_close(client)
                if threading.current_thread().name == 'quit-test-main':
                    release_receiver.set()

            def quit_after_receiver_enters(_prompt):
                if not entered.wait(5):
                    raise TimeoutError('测试未启动接收线程')
                return '/quit'

            def run_main():
                try:
                    outcome.put(('result', module.main(['127.0.0.1', str(listener.getsockname()[1]),
                                                        '--output-dir', directory])))
                except BaseException as exc:
                    outcome.put(('error', exc))

            with mock.patch.object(module.DownloadClient, 'events', gated_events), \
                    mock.patch.object(module.DownloadClient, 'close', gated_close), \
                    mock.patch('builtins.input', side_effect=quit_after_receiver_enters), \
                    mock.patch.object(threading, 'excepthook', side_effect=thread_errors.append), \
                    mock.patch.object(sys, 'stdout', stdout), mock.patch.object(sys, 'stderr', stderr):
                thread = threading.Thread(target=run_main, name='quit-test-main', daemon=True)
                thread.start()
                try:
                    peer, _ = listener.accept()
                    with peer:
                        peer.settimeout(5)
                        wire.server_handshake(peer)
                        kind, result = outcome.get(timeout=5)
                        if kind == 'error':
                            raise result
                        self.assertEqual(result, 0)
                        self.assertEqual(thread_errors, [])
                        self.assertNotIn('接收失败', stderr.getvalue())
                finally:
                    release_receiver.set()
                    thread.join(timeout=5)
                self.assertFalse(thread.is_alive())

    def test_send_message_and_quit(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    server = wire.FramedConnection(peer)
                    stdout, stderr = process.communicate('hello\n/quit\n', timeout=10)
                    self.assertEqual(process.returncode, 0, stderr)
                    self.assertIn('已连接', stdout)
                    self.assertEqual(server.receive(), (wire.MESSAGE, b'hello'))
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)

    def test_piped_text_uses_stdin_encoding(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            entry = ('import pathlib,runpy,sys; sys.stdin.reconfigure(encoding="gbk"); '
                     'sys.argv=sys.argv[1:]; sys.path.insert(0,str(pathlib.Path(sys.argv[0]).parent)); '
                     'runpy.run_path(sys.argv[0],run_name="__main__")')
            process = subprocess.Popen(
                [sys.executable, '-c', entry, str(SOURCE), '127.0.0.1',
                 str(listener.getsockname()[1]), '--output-dir', directory],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    server = wire.FramedConnection(peer)
                    _, stderr = process.communicate('你好\n/quit\n'.encode('gbk'), timeout=10)
                    self.assertEqual(process.returncode, 0, stderr.decode('utf-8', 'replace'))
                    self.assertEqual(server.receive(), (wire.MESSAGE, '你好'.encode('utf-8')))
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)

    def test_stdin_eof_waits_for_active_download(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            lines = queue.Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            def wait_for(text):
                deadline = time.monotonic() + 5
                while True:
                    line = lines.get(timeout=max(0, deadline - time.monotonic()))
                    if line is None:
                        self.fail(f'进程提前退出：{text}')
                    if text in line:
                        return

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    framed = wire.FramedConnection(peer)
                    content = b'complete after stdin closes'
                    offer = {'name': 'pipe.bin', 'size': len(content),
                             'sha256': hashlib.sha256(content).hexdigest()}
                    framed.send(wire.OFFER, wire.encode_offer(offer))
                    wait_for('输入 download')
                    process.stdin.write('download\n')
                    process.stdin.close()
                    self.assertEqual(framed.receive(), (wire.REQUEST, b''))
                    wait_for('等待当前下载完成')
                    self.assertIsNone(process.poll())
                    framed.send(wire.DATA, content)
                    framed.send(wire.FINISH)
                    self.assertEqual(framed.receive(), (wire.ACK, b''))
                    process.wait(timeout=5)
                    self.assertEqual(process.returncode, 0, process.stderr.read())
                    self.assertEqual((Path(directory) / 'pipe.bin').read_bytes(), content)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                if not process.stdin.closed:
                    process.stdin.close()
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()

    def test_stdin_eof_during_download_reports_hash_failure(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            lines = queue.Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            def wait_for(text):
                deadline = time.monotonic() + 5
                while True:
                    line = lines.get(timeout=max(0, deadline - time.monotonic()))
                    if line is None:
                        self.fail(f'进程提前退出：{text}')
                    if text in line:
                        return

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    framed = wire.FramedConnection(peer)
                    content = b'bad hash'
                    offer = {'name': 'bad-pipe.bin', 'size': len(content), 'sha256': '0' * 64}
                    framed.send(wire.OFFER, wire.encode_offer(offer))
                    wait_for('输入 download')
                    process.stdin.write('download\n')
                    process.stdin.close()
                    self.assertEqual(framed.receive(), (wire.REQUEST, b''))
                    wait_for('等待当前下载完成')
                    framed.send(wire.DATA, content)
                    framed.send(wire.FINISH)
                    process.wait(timeout=5)
                    self.assertEqual(process.returncode, 1)
                    self.assertIn('SHA-256', process.stderr.read())
                    self.assertFalse((Path(directory) / 'bad-pipe.bin').exists())
                    self.assertEqual(len(list(Path(directory).glob('*.part'))), 1)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                if not process.stdin.closed:
                    process.stdin.close()
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()

    def assert_stdin_eof_waits_for_error_reporting(self, delayed_method):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            entry = '''import os, runpy, sys, threading
from unittest import mock
sys.path.insert(0, sys.argv[1])
import download_client
for stream in (sys.stdout, sys.stderr):
    stream.reconfigure(encoding="utf-8")
original = getattr(download_client.DownloadClient, sys.argv[4])

def delayed_failure(self, *args):
    try:
        yield from original(self, *args)
    except Exception:
        marker = os.environ["TEST_FAILURE_MARKER"]
        with open(marker, "wb"):
            pass
        threading.Event().wait(1)
        raise

with mock.patch.object(download_client.DownloadClient, sys.argv[4], delayed_failure):
    raise SystemExit(download_client.main(["127.0.0.1", sys.argv[2], "--output-dir", sys.argv[3]]))
'''
            marker = Path(directory) / 'failure-marked'
            environment = os.environ.copy()
            environment['TEST_FAILURE_MARKER'] = str(marker)
            process = subprocess.Popen(
                [sys.executable, '-c', entry, str(ROOT), str(listener.getsockname()[1]), directory, delayed_method],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, encoding='utf-8', env=environment,
            )
            lines = queue.Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            def wait_for(text):
                deadline = time.monotonic() + 5
                while True:
                    line = lines.get(timeout=max(0, deadline - time.monotonic()))
                    if line is None:
                        self.fail(f'进程提前退出：{text}')
                    if text in line:
                        return

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    framed = wire.FramedConnection(peer)
                    offer = {'name': 'failed.bin', 'size': 1, 'sha256': '0' * 64}
                    framed.send(wire.OFFER, wire.encode_offer(offer))
                    wait_for('输入 download')
                    process.stdin.write('download\n')
                    process.stdin.flush()
                    self.assertEqual(framed.receive(), (wire.REQUEST, b''))
                    framed.send(wire.FINISH)
                    deadline = time.monotonic() + 5
                    while not marker.exists() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertTrue(marker.exists(), '未进入延迟错误报告阶段')
                    process.stdin.close()
                    process.wait(timeout=5)
                    self.assertEqual(process.returncode, 1)
                    self.assertIn('文件大小不匹配', process.stderr.read())
                    self.assertFalse((Path(directory) / 'failed.bin').exists())
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                if not process.stdin.closed:
                    process.stdin.close()
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()

    def test_stdin_eof_waits_for_receive_file_error(self):
        self.assert_stdin_eof_waits_for_error_reporting('_receive_file')

    def test_stdin_eof_waits_for_events_error(self):
        self.assert_stdin_eof_waits_for_error_reporting('events')

    def assert_stdin_eof_reports_protocol_failure(self, *, after_list):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            receiver_closing = threading.Event()
            release_receiver = threading.Event()
            input_closed = threading.Event()
            main_closing = threading.Event()
            outcome = queue.Queue()
            receiver_threads = []
            original_close = module.DownloadClient.close
            stdout = io.StringIO()
            stderr = io.StringIO()

            def paused_close(client):
                if threading.current_thread().name == 'directory-test-main':
                    main_closing.set()
                elif not receiver_closing.is_set():
                    receiver_threads.append(threading.current_thread())
                    receiver_closing.set()
                    if not release_receiver.wait(5):
                        raise TimeoutError('测试未恢复接收线程')
                original_close(client)

            def input_eof(_prompt):
                if not receiver_closing.wait(5):
                    raise TimeoutError('测试未进入接收线程关闭阶段')
                input_closed.set()
                raise EOFError

            def run_main():
                try:
                    outcome.put(('result', module.main(['127.0.0.1', str(listener.getsockname()[1]),
                                                        '--output-dir', directory])))
                except BaseException as exc:
                    outcome.put(('error', exc))

            with mock.patch.object(module.DownloadClient, 'close', paused_close), \
                    mock.patch('builtins.input', side_effect=input_eof), \
                    mock.patch.object(sys, 'stdout', stdout), mock.patch.object(sys, 'stderr', stderr):
                thread = threading.Thread(target=run_main, name='directory-test-main', daemon=True)
                thread.start()
                try:
                    peer, _ = listener.accept()
                    with peer:
                        peer.settimeout(5)
                        wire.server_handshake(peer)
                        server = wire.FramedConnection(peer)
                        if after_list:
                            server.send(wire.FILE_LIST, wire.encode_file_list([]))
                            server.send(wire.OFFER, b'{')
                        else:
                            server.send(wire.FILE_LIST, b'{')
                        self.assertTrue(input_closed.wait(5))
                        if after_list:
                            self.assertTrue(main_closing.wait(5))
                        else:
                            self.assertFalse(main_closing.wait(0.5), '输入结束时不应抢先抑制接收错误')
                            release_receiver.set()
                        kind, result = outcome.get(timeout=5)
                        if kind == 'error':
                            raise result
                        self.assertEqual(result, 1)
                        self.assertIn('接收失败', stderr.getvalue())
                finally:
                    release_receiver.set()
                    thread.join(timeout=5)
                    for receiver_thread in receiver_threads:
                        receiver_thread.join(timeout=5)
                self.assertFalse(thread.is_alive())
                self.assertTrue(all(not receiver_thread.is_alive() for receiver_thread in receiver_threads))
                self.assertEqual(stderr.getvalue().count('接收失败'), 1)

    def test_stdin_eof_waits_for_initial_protocol_failure(self):
        self.assert_stdin_eof_reports_protocol_failure(after_list=False)

    def test_stdin_eof_reports_failure_after_file_list(self):
        self.assert_stdin_eof_reports_protocol_failure(after_list=True)

    def test_disconnect_before_initial_response_reports_failure(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, '-X', 'utf8', str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    peer.shutdown(socket.SHUT_WR)
                    _, stderr = process.communicate('', timeout=10)
                    self.assertEqual(process.returncode, 1)
                    self.assertIn('初始响应', stderr)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)

    def test_stdin_eof_times_out_when_server_sends_nothing(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, '-X', 'utf8', str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(15)
                    wire.server_handshake(peer)
                    _, stderr = process.communicate('', timeout=15)
                    self.assertEqual(process.returncode, 1)
                    self.assertIn('初始响应超时', stderr)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)

    def test_deeply_nested_file_list_reports_failure(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, '-X', 'utf8', str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            reported = threading.Event()

            def read_errors():
                for line in process.stderr:
                    if '接收失败' in line:
                        reported.set()

            reader = threading.Thread(target=read_errors, daemon=True)
            reader.start()
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    framed = wire.FramedConnection(peer)
                    framed.send(wire.FILE_LIST, b'[' * 4000 + b']' * 4000)
                    self.assertTrue(reported.wait(5), '客户端未报告无效文件列表')
                    process.stdin.write('\n')
                    process.stdin.flush()
                    process.wait(timeout=5)
                    self.assertEqual(process.returncode, 1)
                    self.assertEqual(list(Path(directory).iterdir()), [])
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                process.stdin.close()
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()

    def test_stdin_eof_while_selecting_reports_unfinished(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, '-X', 'utf8', str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            lines = queue.Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            def wait_for(text):
                deadline = time.monotonic() + 5
                while True:
                    line = lines.get(timeout=max(0, deadline - time.monotonic()))
                    if line is None:
                        self.fail(f'进程提前退出：{text}')
                    if text in line:
                        return

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    framed = wire.FramedConnection(peer)
                    name = '待确认.txt'
                    framed.send(wire.FILE_LIST, wire.encode_file_list([{'name': name, 'size': 1}]))
                    wait_for(name)
                    process.stdin.write(f'/select {name}\n')
                    process.stdin.close()
                    self.assertEqual(framed.receive(), (wire.SELECT, wire.encode_selection(name)))
                    framed.send(wire.OFFER, wire.encode_offer({
                        'name': name, 'size': 1, 'sha256': hashlib.sha256(b'x').hexdigest(),
                    }))
                    process.wait(timeout=5)
                    self.assertEqual(process.returncode, 1)
                    self.assertIn('尚未完成下载', process.stderr.read())
                    self.assertFalse((Path(directory) / name).exists())
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                if not process.stdin.closed:
                    process.stdin.close()
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()

    def test_select_file_from_command_line(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, '-X', 'utf8', str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            lines = queue.Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            def wait_for(text):
                deadline = time.monotonic() + 5
                while True:
                    try:
                        line = lines.get(timeout=max(0, deadline - time.monotonic()))
                    except queue.Empty:
                        self.fail(f'命令行输出中未出现 {text!r}')
                    if line is None:
                        self.fail(f'进程提前退出：{text}')
                    if text in line:
                        return

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    framed = wire.FramedConnection(peer)
                    name = '测试 文件.bin'
                    content = b'file selected from directory'
                    files = [{'name': 'other.bin', 'size': 3}, {'name': name, 'size': len(content)}]
                    framed.send(wire.FILE_LIST, wire.encode_file_list(files))
                    wait_for(name)
                    process.stdin.write(f'/select {name}\n')
                    process.stdin.flush()
                    self.assertEqual(framed.receive(), (wire.SELECT, wire.encode_selection(name)))
                    framed.send(wire.OFFER, wire.encode_offer({
                        'name': name, 'size': len(content), 'sha256': hashlib.sha256(content).hexdigest(),
                    }))
                    wait_for('输入 download')
                    process.stdin.write('download\n')
                    process.stdin.flush()
                    self.assertEqual(framed.receive(), (wire.REQUEST, b''))
                    framed.send(wire.DATA, content)
                    framed.send(wire.FINISH)
                    self.assertEqual(framed.receive(), (wire.ACK, b''))
                    peer.shutdown(socket.SHUT_WR)
                    wait_for('连接已关闭')
                    process.stdin.write('\n')
                    process.stdin.flush()
                    process.wait(timeout=5)
                    self.assertEqual(process.returncode, 0, process.stderr.read())
                    self.assertEqual((Path(directory) / name).read_bytes(), content)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                if not process.stdin.closed:
                    process.stdin.close()
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()

    def test_download_from_command_line(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.settimeout(5)
            process = subprocess.Popen(
                [sys.executable, str(SOURCE), '127.0.0.1', str(listener.getsockname()[1]),
                 '--output-dir', directory], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            output = queue.Queue()

            def read_output():
                for line in process.stdout:
                    output.put(line)
                output.put(None)

            def wait_for(text):
                deadline = time.monotonic() + 5
                while True:
                    try:
                        line = output.get(timeout=max(0, deadline - time.monotonic()))
                    except queue.Empty:
                        self.fail(f'命令行输出中未出现 {text!r}')
                    if line is None:
                        self.fail(f'命令行提前退出，未输出 {text!r}')
                    if text in line:
                        return

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                peer, _ = listener.accept()
                with peer:
                    peer.settimeout(5)
                    wire.server_handshake(peer)
                    server = wire.FramedConnection(peer)
                    wait_for('已连接')
                    content = b'file content'
                    info = {'name': 'cli.bin', 'size': len(content),
                            'sha256': hashlib.sha256(content).hexdigest()}
                    server.send(wire.OFFER, wire.encode_offer(info))
                    wait_for('输入 download')
                    process.stdin.write('download\n')
                    process.stdin.flush()
                    self.assertEqual(server.receive(), (wire.REQUEST, b''))
                    server.send(wire.DATA, content)
                    server.send(wire.FINISH)
                    self.assertEqual(server.receive(), (wire.ACK, b''))
                    peer.shutdown(socket.SHUT_WR)
                    wait_for('连接已关闭')
                    process.stdin.write('\n')
                    process.stdin.flush()
                    process.wait(timeout=5)
                    self.assertEqual(process.returncode, 0, process.stderr.read())
                    self.assertEqual((Path(directory) / 'cli.bin').read_bytes(), content)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                process.stdin.close()
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()


if __name__ == '__main__':
    unittest.main()
