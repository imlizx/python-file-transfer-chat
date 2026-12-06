import hashlib
import os
import queue
import re
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import download_server as server
import transfer_protocol as protocol


class GatedSocket:
    def __init__(self, conn, paused, resume):
        self.conn = conn
        self.paused = paused
        self.resume = resume
        self.gated = False

    def settimeout(self, timeout):
        self.conn.settimeout(timeout)

    def recv(self, size):
        return self.conn.recv(size)

    def sendall(self, data):
        if not self.gated and len(data) >= protocol.HEADER.size:
            kind, length = protocol.HEADER.unpack_from(data)
            if kind == protocol.DATA and length == len(data) - protocol.HEADER.size:
                self.gated = True
                self.paused.set()
                if not self.resume.wait(5):
                    raise TimeoutError('测试未恢复数据发送')
        self.conn.sendall(data)


class ServerConnectionTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.source = Path(self.directory.name) / 'sample file.bin'
        self.peer, self.server_conn = socket.socketpair()
        self.peer.settimeout(5)
        self.results = queue.Queue()
        self.messages = []
        self.worker = None

    def tearDown(self):
        self.peer.close()
        try:
            self.server_conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.server_conn.close()
        if self.worker is not None:
            self.worker.join(timeout=5)
        self.directory.cleanup()

    def start_server(self, transport=None):
        def run():
            try:
                with self.server_conn:
                    result = server.serve_connection(transport or self.server_conn, self.source,
                                                     report=self.messages.append, timeout=5)
                self.results.put(('result', result))
            except Exception as exc:
                self.results.put(('error', exc))

        self.worker = threading.Thread(target=run, daemon=True)
        self.worker.start()
        protocol.client_handshake(self.peer)
        self.framed = protocol.FramedConnection(self.peer)
        kind, payload = self.framed.receive()
        self.assertEqual(kind, protocol.OFFER)
        return protocol.decode_offer(payload)

    def assert_server_result(self, expected):
        try:
            kind, value = self.results.get(timeout=5)
        except queue.Empty:
            self.fail('服务端没有及时结束')
        if kind == 'error':
            raise value
        self.assertEqual(value, expected)
        self.worker.join(timeout=5)
        self.assertFalse(self.worker.is_alive())

    def read_transfer(self):
        blocks = []
        while True:
            frame = self.framed.receive()
            self.assertIsNotNone(frame, '服务端未发送结束消息')
            kind, payload = frame
            if kind == protocol.DATA:
                self.assertGreater(len(payload), 0)
                self.assertLessEqual(len(payload), protocol.CHUNK_SIZE)
                blocks.append(payload)
            else:
                return blocks, kind, payload

    def test_offer_echo_multichunk_and_acknowledgement(self):
        content = bytes(range(256)) * 1024 + b'end'
        self.source.write_bytes(content)
        offer = self.start_server()
        self.assertEqual(offer, {'name': self.source.name, 'size': len(content),
                                 'sha256': hashlib.sha256(content).hexdigest()})
        text = '你好，服务端'.encode('utf-8')
        self.framed.send(protocol.MESSAGE, text)
        self.assertEqual(self.framed.receive(), (protocol.MESSAGE, text))
        self.assertEqual(self.messages, ['你好，服务端'])
        self.framed.send(protocol.REQUEST)
        blocks, kind, payload = self.read_transfer()
        self.assertGreater(len(blocks), 1)
        self.assertEqual((kind, payload), (protocol.FINISH, b''))
        self.assertEqual(b''.join(blocks), content)
        self.framed.send(protocol.ACK)
        self.assert_server_result(True)

    def test_empty_file(self):
        self.source.write_bytes(b'')
        offer = self.start_server()
        self.assertEqual(offer['size'], 0)
        self.assertEqual(offer['sha256'], hashlib.sha256(b'').hexdigest())
        self.framed.send(protocol.REQUEST)
        blocks, kind, payload = self.read_transfer()
        self.assertEqual(blocks, [])
        self.assertEqual((kind, payload), (protocol.FINISH, b''))
        self.framed.send(protocol.ACK)
        self.assert_server_result(True)

    def test_disconnect_before_request_is_not_success(self):
        self.source.write_bytes(b'content')
        self.start_server()
        self.peer.shutdown(socket.SHUT_WR)
        self.assert_server_result(False)

    def test_finish_without_ack_is_not_success(self):
        self.source.write_bytes(b'content')
        self.start_server()
        self.framed.send(protocol.REQUEST)
        blocks, kind, payload = self.read_transfer()
        self.assertEqual((kind, payload), (protocol.FINISH, b''))
        self.assertEqual(b''.join(blocks), b'content')
        self.peer.shutdown(socket.SHUT_WR)
        self.assert_server_result(False)

    def assert_changed_file_is_rejected(self, original, changed):
        self.source.write_bytes(original)
        self.start_server()
        try:
            self.source.write_bytes(changed)
        except PermissionError:
            self.skipTest('文件系统不允许在读取时修改源文件')
        self.framed.send(protocol.REQUEST)
        _, kind, payload = self.read_transfer()
        self.assertEqual(kind, protocol.ERROR, '源文件变化后不能发送 FINISH')
        self.assertIn('发生变化', payload.decode('utf-8'))
        self.assert_server_result(False)
        self.assertIsNone(self.framed.receive())

    def test_changed_content_is_rejected(self):
        self.assert_changed_file_is_rejected(b'a' * 200, b'b' * 200)

    def test_extended_file_is_rejected(self):
        self.assert_changed_file_is_rejected(b'a' * 200, b'a' * 201)

    def test_truncated_file_is_rejected(self):
        self.assert_changed_file_is_rejected(b'a' * 200, b'a' * 199)

    def test_changed_path_identity_is_detected(self):
        self.source.write_bytes(b'original')
        with self.source.open('rb') as source:
            initial = os.fstat(source.fileno())
            replacement = SimpleNamespace(st_dev=initial.st_dev, st_ino=initial.st_ino + 1,
                                          st_mode=initial.st_mode)
            with mock.patch.object(type(self.source), 'stat', return_value=replacement):
                self.assertFalse(server._source_unchanged(self.source, source, initial))

    def test_replaced_source_path_is_rejected(self):
        self.source.write_bytes(b'original')
        self.start_server()
        try:
            self.source.rename(self.source.with_name('moved.bin'))
            self.source.write_bytes(b'new-file')
        except PermissionError:
            self.skipTest('文件系统不允许在读取时替换源文件')
        self.framed.send(protocol.REQUEST)
        _, kind, payload = self.read_transfer()
        self.assertEqual(kind, protocol.ERROR)
        self.assertIn('发生变化', payload.decode('utf-8'))
        self.assert_server_result(False)

    def test_file_modified_during_stream_is_rejected(self):
        original = b'a' * (protocol.CHUNK_SIZE * 4)
        self.source.write_bytes(original)
        paused = threading.Event()
        resume = threading.Event()
        self.start_server(GatedSocket(self.server_conn, paused, resume))
        self.framed.send(protocol.REQUEST)
        self.assertTrue(paused.wait(5), '服务端没有开始发送文件')
        try:
            with self.source.open('r+b') as source:
                source.seek(protocol.CHUNK_SIZE * 2)
                source.write(b'changed')
        except PermissionError:
            self.skipTest('文件系统不允许在读取时修改源文件')
        finally:
            resume.set()
        _, kind, payload = self.read_transfer()
        self.assertEqual(kind, protocol.ERROR, '源文件变化后不能发送 FINISH')
        self.assertIn('发生变化', payload.decode('utf-8'))
        self.assert_server_result(False)

    def test_request_with_payload_is_rejected(self):
        self.source.write_bytes(b'content')
        self.start_server()
        self.framed.send(protocol.REQUEST, b'unexpected')
        try:
            kind, value = self.results.get(timeout=5)
        except queue.Empty:
            self.fail('服务端没有及时拒绝错误请求')
        self.assertEqual(kind, 'error')
        self.assertIsInstance(value, protocol.ProtocolError)


class DirectoryConnectionTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.shared = self.root / 'shared'
        self.shared.mkdir()
        self.peer, self.server_conn = socket.socketpair()
        self.peer.settimeout(5)
        self.results = queue.Queue()
        self.messages = []
        self.worker = None

    def tearDown(self):
        self.peer.close()
        try:
            self.server_conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.server_conn.close()
        if self.worker is not None:
            self.worker.join(timeout=5)
        self.directory.cleanup()

    def start_server(self):
        def run():
            try:
                with self.server_conn:
                    result = server.serve_connection(self.server_conn, self.shared,
                                                     report=self.messages.append, timeout=5)
                self.results.put(('result', result))
            except Exception as exc:
                self.results.put(('error', exc))

        self.worker = threading.Thread(target=run, daemon=True)
        self.worker.start()
        protocol.client_handshake(self.peer)
        self.framed = protocol.FramedConnection(self.peer)
        kind, payload = self.framed.receive()
        self.assertEqual(kind, protocol.FILE_LIST)
        return protocol.decode_file_list(payload)

    def assert_server_result(self, expected):
        try:
            kind, value = self.results.get(timeout=5)
        except queue.Empty:
            self.fail('服务端没有及时结束')
        if kind == 'error':
            raise value
        self.assertEqual(value, expected)
        self.worker.join(timeout=5)
        self.assertFalse(self.worker.is_alive())

    def select_and_download(self, name, expected):
        self.framed.send(protocol.SELECT, protocol.encode_selection(name))
        kind, payload = self.framed.receive()
        self.assertEqual(kind, protocol.OFFER)
        self.assertEqual(protocol.decode_offer(payload), {
            'name': name, 'size': len(expected), 'sha256': hashlib.sha256(expected).hexdigest(),
        })
        self.framed.send(protocol.REQUEST)
        chunks = []
        while True:
            frame = self.framed.receive()
            self.assertIsNotNone(frame, '服务端未发送完整文件')
            kind, payload = frame
            if kind == protocol.FINISH:
                self.assertEqual(payload, b'')
                break
            self.assertEqual(kind, protocol.DATA)
            self.assertGreater(len(payload), 0)
            self.assertLessEqual(len(payload), protocol.CHUNK_SIZE)
            chunks.append(payload)
        self.assertEqual(b''.join(chunks), expected)
        self.framed.send(protocol.ACK)
        self.assert_server_result(True)

    def assert_selection_error(self, name):
        self.framed.send(protocol.SELECT, protocol.encode_selection(name))
        kind, payload = self.framed.receive()
        self.assertEqual(kind, protocol.SELECTION_ERROR)
        self.assertTrue(payload.decode('utf-8'))

    def test_lists_files_and_downloads_selected_unicode_name(self):
        first = b'other file'
        content = bytes(range(256)) * 600 + b'end'
        (self.shared / 'a.bin').write_bytes(first)
        (self.shared / '中文 文件.bin').write_bytes(content)
        (self.shared / 'empty.txt').write_bytes(b'')
        (self.shared / 'subdir').mkdir()
        listing = self.start_server()
        self.assertEqual(listing, sorted([
            {'name': 'a.bin', 'size': len(first)},
            {'name': '中文 文件.bin', 'size': len(content)},
            {'name': 'empty.txt', 'size': 0},
        ], key=lambda item: item['name']))
        text = '你好'.encode('utf-8')
        self.framed.send(protocol.MESSAGE, text)
        self.assertEqual(self.framed.receive(), (protocol.MESSAGE, text))
        self.assertEqual(self.messages, ['你好'])
        self.select_and_download('中文 文件.bin', content)

    def test_empty_directory_and_missing_selection(self):
        self.assertEqual(self.start_server(), [])
        self.assert_selection_error('missing.bin')
        self.peer.shutdown(socket.SHUT_WR)
        self.assert_server_result(False)

    def test_deleted_file_can_be_rejected_then_select_another(self):
        (self.shared / 'gone.bin').write_bytes(b'gone')
        kept = b'still available'
        (self.shared / 'kept.bin').write_bytes(kept)
        names = [entry['name'] for entry in self.start_server()]
        self.assertEqual(names, ['gone.bin', 'kept.bin'])
        (self.shared / 'gone.bin').unlink()
        self.assert_selection_error('gone.bin')
        self.select_and_download('kept.bin', kept)

    def test_file_added_after_listing_cannot_be_selected(self):
        (self.shared / 'listed.bin').write_bytes(b'listed')
        self.assertEqual(self.start_server(), [{'name': 'listed.bin', 'size': 6}])
        (self.shared / 'unlisted.bin').write_bytes(b'not advertised')
        self.assert_selection_error('unlisted.bin')
        self.select_and_download('listed.bin', b'listed')

    def assert_unsafe_selection_does_not_disclose(self, selection):
        (self.shared / 'listed.bin').write_bytes(b'listed')
        (self.root / 'outside.bin').write_bytes(b'outside secret')
        self.start_server()
        self.framed.send(protocol.SELECT, selection.encode('utf-8'))
        try:
            response = self.framed.receive()
        except ConnectionError:
            response = None
        self.assertTrue(response is None or response[0] == protocol.SELECTION_ERROR, response)
        if response is not None:
            self.select_and_download('listed.bin', b'listed')

    def test_relative_path_traversal_is_rejected(self):
        self.assert_unsafe_selection_does_not_disclose('../outside.bin')

    def test_absolute_path_is_rejected(self):
        self.assert_unsafe_selection_does_not_disclose(str(self.root / 'outside.bin'))

    def test_symbolic_links_are_not_listed(self):
        (self.shared / 'regular.bin').write_bytes(b'safe')
        outside = self.root / 'outside.bin'
        outside.write_bytes(b'outside secret')
        try:
            (self.shared / 'link.bin').symlink_to(outside)
        except (OSError, NotImplementedError):
            self.skipTest('当前系统不允许创建符号链接')
        self.assertEqual(self.start_server(), [{'name': 'regular.bin', 'size': 4}])
        self.assert_selection_error('link.bin')
        self.select_and_download('regular.bin', b'safe')

    def test_symbolic_link_metadata_is_rejected_without_following(self):
        candidate = self.shared / 'candidate.bin'
        candidate.write_bytes(b'candidate')
        (self.shared / 'safe.bin').write_bytes(b'safe')
        self.start_server()
        original_lstat = type(candidate).lstat

        def lstat(path, *args, **kwargs):
            if path == candidate:
                return SimpleNamespace(st_mode=stat.S_IFLNK | 0o777)
            return original_lstat(path, *args, **kwargs)

        with mock.patch.object(type(candidate), 'lstat', autospec=True, side_effect=lstat):
            self.assert_selection_error('candidate.bin')
        self.select_and_download('safe.bin', b'safe')

    def test_identity_mismatch_after_selection_is_rejected(self):
        candidate = self.shared / 'candidate.bin'
        candidate.write_bytes(b'candidate')
        (self.shared / 'safe.bin').write_bytes(b'safe')
        self.start_server()
        original_lstat = type(candidate).lstat

        def lstat(path, *args, **kwargs):
            info = original_lstat(path, *args, **kwargs)
            if path == candidate:
                return SimpleNamespace(st_mode=info.st_mode, st_dev=info.st_dev, st_ino=info.st_ino + 1)
            return info

        with mock.patch.object(type(candidate), 'lstat', autospec=True, side_effect=lstat):
            self.assert_selection_error('candidate.bin')
        self.select_and_download('safe.bin', b'safe')

    def test_updated_file_after_listing_uses_current_content(self):
        candidate = self.shared / 'candidate.bin'
        candidate.write_bytes(b'old')
        self.assertEqual(self.start_server(), [{'name': 'candidate.bin', 'size': 3}])
        candidate.write_bytes(b'updated content')
        self.select_and_download('candidate.bin', b'updated content')

    def test_regular_file_replaced_after_listing_is_rejected(self):
        candidate = self.shared / 'candidate.bin'
        candidate.write_bytes(b'old')
        (self.shared / 'safe.bin').write_bytes(b'safe')
        self.start_server()
        original_identity = candidate.stat().st_ino
        replacement = self.root / 'replacement.bin'
        replacement.write_bytes(b'replacement')
        os.replace(replacement, candidate)
        if candidate.stat().st_ino == original_identity:
            self.skipTest('当前文件系统未区分替换后的文件身份')
        self.assert_selection_error('candidate.bin')
        self.select_and_download('safe.bin', b'safe')

    def test_replaced_shared_directory_is_rejected(self):
        (self.shared / 'candidate.bin').write_bytes(b'original')
        self.start_server()
        self.shared.rename(self.root / 'previous-shared')
        self.shared.mkdir()
        (self.shared / 'candidate.bin').write_bytes(b'replacement')
        self.assert_selection_error('candidate.bin')
        self.peer.shutdown(socket.SHUT_WR)
        self.assert_server_result(False)

    def test_reparse_point_metadata_is_rejected(self):
        candidate = self.shared / 'candidate.bin'
        candidate.write_bytes(b'candidate')
        (self.shared / 'safe.bin').write_bytes(b'safe')
        self.start_server()
        original_lstat = type(candidate).lstat

        def lstat(path, *args, **kwargs):
            info = original_lstat(path, *args, **kwargs)
            if path == candidate:
                return SimpleNamespace(st_mode=info.st_mode, st_dev=info.st_dev, st_ino=info.st_ino,
                                       st_file_attributes=0x400)
            return info

        with mock.patch.object(type(candidate), 'lstat', autospec=True, side_effect=lstat):
            self.assert_selection_error('candidate.bin')
        self.select_and_download('safe.bin', b'safe')

    def test_file_replaced_by_symlink_is_rejected(self):
        (self.shared / 'candidate.bin').write_bytes(b'initial')
        (self.shared / 'safe.bin').write_bytes(b'safe')
        outside = self.root / 'outside.bin'
        outside.write_bytes(b'outside secret')
        probe = self.root / 'link-probe'
        try:
            probe.symlink_to(outside)
            probe.unlink()
        except (OSError, NotImplementedError):
            self.skipTest('当前系统不允许创建符号链接')
        self.start_server()
        (self.shared / 'candidate.bin').unlink()
        (self.shared / 'candidate.bin').symlink_to(outside)
        self.assert_selection_error('candidate.bin')
        self.select_and_download('safe.bin', b'safe')


class ServerCommandLineTests(unittest.TestCase):
    def assert_directory_cli(self, explicit_directory):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shared = root / 'shared'
            shared.mkdir()
            source = shared / '服务端 文件.bin'
            content = b'directory command line' * 5000
            source.write_bytes(content)
            command = [sys.executable, str(ROOT / 'download_server.py')]
            if explicit_directory:
                command.append(str(shared))
            command.extend(['--host', '127.0.0.1', '--port', '0'])
            process = subprocess.Popen(command, cwd=shared, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                       text=True, encoding='utf-8')
            lines = queue.Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                listening = lines.get(timeout=10)
                self.assertIsNotNone(listening, '服务端在监听前退出')
                match = re.search(r'127\.0\.0\.1:(\d+)', listening)
                self.assertIsNotNone(match, listening)
                with socket.create_connection(('127.0.0.1', int(match.group(1))), timeout=5) as peer:
                    protocol.client_handshake(peer)
                    framed = protocol.FramedConnection(peer)
                    kind, payload = framed.receive()
                    self.assertEqual(kind, protocol.FILE_LIST)
                    self.assertEqual(protocol.decode_file_list(payload), [{'name': source.name, 'size': len(content)}])
                    framed.send(protocol.SELECT, protocol.encode_selection(source.name))
                    kind, payload = framed.receive()
                    self.assertEqual(kind, protocol.OFFER)
                    self.assertEqual(protocol.decode_offer(payload), {
                        'name': source.name, 'size': len(content), 'sha256': hashlib.sha256(content).hexdigest(),
                    })
                    framed.send(protocol.REQUEST)
                    chunks = []
                    while True:
                        kind, payload = framed.receive()
                        if kind == protocol.FINISH:
                            self.assertEqual(payload, b'')
                            break
                        self.assertEqual(kind, protocol.DATA)
                        chunks.append(payload)
                    self.assertEqual(b''.join(chunks), content)
                    framed.send(protocol.ACK)
                    process.wait(timeout=10)
                self.assertEqual(process.returncode, 0, process.stderr.read())
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()

    def test_default_cli_serves_current_directory(self):
        self.assert_directory_cli(explicit_directory=False)

    def test_cli_serves_explicit_directory(self):
        self.assert_directory_cli(explicit_directory=True)

    def test_localhost_cli_transfer(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'cli.bin'
            content = b'local file' * 10000
            source.write_bytes(content)
            process = subprocess.Popen(
                [sys.executable, str(ROOT / 'download_server.py'), str(source),
                 '--host', '127.0.0.1', '--port', '0'],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8',
            )
            lines = queue.Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            reader = threading.Thread(target=read_output, daemon=True)
            reader.start()
            try:
                try:
                    listening = lines.get(timeout=10)
                except queue.Empty:
                    self.fail('服务端未报告监听地址')
                self.assertIsNotNone(listening, '服务端在监听前退出')
                match = re.search(r'127\.0\.0\.1:(\d+)', listening)
                self.assertIsNotNone(match, listening)
                with socket.create_connection(('127.0.0.1', int(match.group(1))), timeout=5) as peer:
                    protocol.client_handshake(peer)
                    framed = protocol.FramedConnection(peer)
                    kind, payload = framed.receive()
                    self.assertEqual(kind, protocol.OFFER)
                    offer = protocol.decode_offer(payload)
                    self.assertEqual(offer['size'], len(content))
                    self.assertEqual(offer['sha256'], hashlib.sha256(content).hexdigest())
                    framed.send(protocol.REQUEST)
                    chunks = []
                    while True:
                        kind, payload = framed.receive()
                        if kind == protocol.FINISH:
                            self.assertEqual(payload, b'')
                            break
                        self.assertEqual(kind, protocol.DATA)
                        chunks.append(payload)
                    self.assertEqual(b''.join(chunks), content)
                    framed.send(protocol.ACK)
                    process.wait(timeout=10)
                reader.join(timeout=5)
                stdout = ''.join(iter(lines.get_nowait, None))
                stderr = process.stderr.read()
                self.assertEqual(process.returncode, 0, stderr)
                self.assertIn('客户端已确认文件校验成功', stdout)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                reader.join(timeout=5)
                process.stdout.close()
                process.stderr.close()
    def test_client_and_server_command_lines_together(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'source file.bin'
            output = root / 'downloads'
            output.mkdir()
            content = bytes(range(256)) * 600
            source.write_bytes(content)
            processes = []
            readers = []

            def launch(command, *, stdin=None):
                process = subprocess.Popen(command, stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                           text=True, encoding='utf-8')
                processes.append(process)
                lines = queue.Queue()

                def read_output():
                    for line in process.stdout:
                        lines.put(line)
                    lines.put(None)

                reader = threading.Thread(target=read_output, daemon=True)
                reader.start()
                readers.append(reader)
                return process, lines

            def wait_for(lines, text):
                deadline = time.monotonic() + 10
                while True:
                    try:
                        line = lines.get(timeout=max(0, deadline - time.monotonic()))
                    except queue.Empty:
                        self.fail(f'命令行输出中未出现 {text!r}')
                    if line is None:
                        self.fail(f'进程提前结束，未输出 {text!r}')
                    if text in line:
                        return line

            try:
                server_process, server_lines = launch(
                    [sys.executable, str(ROOT / 'download_server.py'), str(source), '--port', '0'])
                listening = wait_for(server_lines, '正在监听')
                match = re.search(r'127\.0\.0\.1:(\d+)', listening)
                self.assertIsNotNone(match, listening)
                client_process, client_lines = launch(
                    [sys.executable, str(ROOT / 'download_client.py'), '127.0.0.1', match.group(1),
                     '--output-dir', str(output)], stdin=subprocess.PIPE)
                wait_for(client_lines, '输入 download')
                client_process.stdin.write('hello\n')
                client_process.stdin.flush()
                wait_for(client_lines, '对方：hello')
                client_process.stdin.write('download\n')
                client_process.stdin.flush()
                wait_for(client_lines, '下载并校验成功')
                wait_for(client_lines, '连接已关闭')
                client_process.stdin.write('\n')
                client_process.stdin.flush()
                client_process.wait(timeout=10)
                server_process.wait(timeout=10)
                self.assertEqual(client_process.returncode, 0, client_process.stderr.read())
                self.assertEqual(server_process.returncode, 0, server_process.stderr.read())
                self.assertEqual((output / source.name).read_bytes(), content)
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=5)
                for reader in readers:
                    reader.join(timeout=5)
                for process in processes:
                    if process.stdin is not None:
                        process.stdin.close()
                    process.stdout.close()
                    process.stderr.close()
    def test_directory_client_and_server_command_lines_together(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shared = root / 'shared'
            shared.mkdir()
            output = root / 'downloads'
            output.mkdir()
            source = shared / '中文 文件.bin'
            content = bytes(range(256)) * 600 + b'end'
            source.write_bytes(content)
            (shared / 'other.txt').write_bytes(b'other')
            processes = []
            readers = []

            def launch(command, *, cwd=None, stdin=None):
                process = subprocess.Popen(command, cwd=cwd, stdin=stdin, stdout=subprocess.PIPE,
                                           stderr=subprocess.PIPE, text=True, encoding='utf-8')
                processes.append(process)
                lines = queue.Queue()

                def read_output():
                    for line in process.stdout:
                        lines.put(line)
                    lines.put(None)

                reader = threading.Thread(target=read_output, daemon=True)
                reader.start()
                readers.append(reader)
                return process, lines

            def wait_for(lines, text):
                deadline = time.monotonic() + 10
                while True:
                    try:
                        line = lines.get(timeout=max(0, deadline - time.monotonic()))
                    except queue.Empty:
                        self.fail(f'命令行输出中未出现 {text!r}')
                    if line is None:
                        self.fail(f'进程提前结束，未输出 {text!r}')
                    if text in line:
                        return line

            try:
                server_process, server_lines = launch(
                    [sys.executable, str(ROOT / 'download_server.py'), '--port', '0'], cwd=shared)
                listening = wait_for(server_lines, '正在监听')
                match = re.search(r'127\.0\.0\.1:(\d+)', listening)
                self.assertIsNotNone(match, listening)
                client_process, client_lines = launch(
                    [sys.executable, '-X', 'utf8', str(ROOT / 'download_client.py'), '127.0.0.1', match.group(1),
                     '--output-dir', str(output)], stdin=subprocess.PIPE)
                wait_for(client_lines, source.name)
                client_process.stdin.write(f'/select {source.name}\n')
                client_process.stdin.flush()
                wait_for(client_lines, '输入 download')
                client_process.stdin.write('download\n')
                client_process.stdin.flush()
                wait_for(client_lines, '下载并校验成功')
                wait_for(client_lines, '连接已关闭')
                client_process.stdin.write('\n')
                client_process.stdin.flush()
                client_process.wait(timeout=10)
                server_process.wait(timeout=10)
                self.assertEqual(client_process.returncode, 0, client_process.stderr.read())
                self.assertEqual(server_process.returncode, 0, server_process.stderr.read())
                self.assertEqual((output / source.name).read_bytes(), content)
                self.assertEqual((shared / 'other.txt').read_bytes(), b'other')
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=5)
                for reader in readers:
                    reader.join(timeout=5)
                for process in processes:
                    if process.stdin is not None:
                        process.stdin.close()
                    process.stdout.close()
                    process.stderr.close()


if __name__ == '__main__':
    unittest.main()
