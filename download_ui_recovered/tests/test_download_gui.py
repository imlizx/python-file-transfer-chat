import gc
import hashlib
import queue
import re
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
sys.path.insert(0, str(ROOT))

try:
    import tkinter as tk
    import download_gui as gui
except ImportError as exc:
    raise unittest.SkipTest(f'Tkinter 不可用：{exc}') from exc

import transfer_protocol as wire


class ServerProcess:
    def __init__(self, source):
        self.process = subprocess.Popen(
            [sys.executable, '-X', 'utf8', str(ROOT / 'download_server.py'), str(source), '--port', '0'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8',
        )
        self.lines = queue.Queue()

        def read_output():
            for line in self.process.stdout:
                self.lines.put(line)
            self.lines.put(None)

        self.reader = threading.Thread(target=read_output, daemon=True)
        self.reader.start()
        try:
            line = self.lines.get(timeout=5)
            match = re.search(r'127\.0\.0\.1:(\d+)', line or '')
            if match is None:
                raise AssertionError(f'服务端未正常监听：{line!r}')
            self.port = int(match.group(1))
        except BaseException:
            self.close()
            raise

    def wait(self):
        self.process.wait(timeout=5)
        return self.process.returncode

    def close(self):
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.reader.join(timeout=5)
        self.process.stdout.close()
        self.process.stderr.close()


class GuiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            root = tk.Tk()
            root.destroy()
        except tk.TclError as exc:
            raise unittest.SkipTest(f'没有可用的图形显示环境：{exc}') from exc

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        self.shared = self.base / 'shared'
        self.output = self.base / 'output'
        self.shared.mkdir()
        self.output.mkdir()
        self.root = tk.Tk()
        self.root.withdraw()
        self.app = gui.DownloadApp(self.root)
        self.app.output_var.set(str(self.output))
        self.servers = []

    def tearDown(self):
        if not self.app._closing:
            if self.app.session is not None:
                self.app.disconnect()
                self.wait_for(lambda: self.app.session is None, timeout=5)
            self.app.close()
        for server in self.servers:
            server.close()
        self.temp.cleanup()
        self.app = None
        self.root = None
        gc.collect()

    def wait_for(self, predicate, *, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.root.update()
            if predicate():
                return
            threading.Event().wait(0.01)
        self.fail(f'等待界面状态超时：state={self.app.state!r}, status={self.app.status_var.get()!r}')

    def start_server(self, source):
        server = ServerProcess(source)
        self.servers.append(server)
        self.app.port_var.set(str(server.port))
        self.app.connect_button.invoke()
        return server

    def select(self, filename):
        row = next(row for row, name in self.app.file_rows.items() if name == filename)
        self.app.file_tree.selection_set(row)
        self.app._selection_changed()
        self.assertEqual(str(self.app.download_button.cget('state')), 'normal')

    def log_text(self):
        return self.app.log.get('1.0', 'end-1c')

    def test_directory_download_and_text_messages(self):
        name = '中文 文件.bin'
        content = bytes(range(256)) * 600 + b'end'
        (self.shared / name).write_bytes(content)
        (self.shared / 'other.txt').write_bytes(b'other')
        server = self.start_server(self.shared)
        self.wait_for(lambda: self.app.state == 'directory')
        self.assertEqual(set(self.app.file_rows.values()), {name, 'other.txt'})

        self.app.message_var.set('你好，服务端')
        self.app.send_button.invoke()
        self.wait_for(lambda: '对方：你好，服务端' in self.log_text())
        self.select(name)
        self.app.download_button.invoke()
        self.wait_for(lambda: self.app.session is None, timeout=10)
        self.assertEqual(server.wait(), 0)
        self.assertEqual((self.output / name).read_bytes(), content)
        self.assertEqual(self.app.progress_var.get(), 100)
        self.assertIn('下载并校验成功', self.app.status_var.get())
        self.assertIn('SHA-256', self.log_text())
        self.assertFalse((self.output / 'other.txt').exists())

    def test_single_file_offer_and_empty_download(self):
        source = self.shared / '空文件.txt'
        source.write_bytes(b'')
        server = self.start_server(source)
        self.wait_for(lambda: self.app.state == 'single')
        self.assertEqual(list(self.app.file_rows.values()), ['空文件.txt'])
        self.assertEqual(str(self.app.download_button.cget('state')), 'normal')
        self.assertFalse((self.output / source.name).exists())
        self.app.download_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertEqual(server.wait(), 0)
        self.assertEqual((self.output / source.name).read_bytes(), b'')
        self.assertEqual(self.app.progress_var.get(), 100)
        self.assertIn('0 / 0 字节', self.app.progress_text.get())

    def test_empty_directory_and_disconnect(self):
        server = self.start_server(self.shared)
        self.wait_for(lambda: self.app.state == 'directory')
        self.assertEqual(self.app.file_tree.get_children(), ())
        self.assertEqual(str(self.app.download_button.cget('state')), 'disabled')
        self.assertIn('没有可下载的文件', self.app.status_var.get())
        self.app.disconnect_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertEqual(server.wait(), 1)
        self.assertIn('已断开', self.app.status_var.get())

    def test_deleted_file_can_be_reselected(self):
        removed = self.shared / 'removed.txt'
        removed.write_bytes(b'gone')
        (self.shared / 'remaining.txt').write_bytes(b'kept')
        server = self.start_server(self.shared)
        self.wait_for(lambda: self.app.state == 'directory')
        removed.unlink()
        self.select('removed.txt')
        self.app.download_button.invoke()
        self.wait_for(lambda: self.app.state == 'directory' and '选择失败' in self.log_text())
        self.select('remaining.txt')
        self.app.download_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertEqual(server.wait(), 0)
        self.assertEqual((self.output / 'remaining.txt').read_bytes(), b'kept')
        self.assertFalse((self.output / 'removed.txt').exists())

    def test_offer_updates_requested_file_even_if_selection_changes(self):
        first = self.shared / 'first.txt'
        first.write_bytes(b'a')
        (self.shared / 'second.txt').write_bytes(b'b')
        server = self.start_server(self.shared)
        self.wait_for(lambda: self.app.state == 'directory')
        first.write_bytes(b'updated')
        self.select('first.txt')
        first_row = next(row for row, name in self.app.file_rows.items() if name == 'first.txt')
        second_row = next(row for row, name in self.app.file_rows.items() if name == 'second.txt')
        self.app.download_button.invoke()
        self.app.file_tree.selection_set(second_row)
        self.wait_for(lambda: self.app.session is None)
        self.assertEqual(server.wait(), 0)
        self.assertEqual((self.output / 'first.txt').read_bytes(), b'updated')
        self.assertEqual(self.app.file_tree.set(first_row, 'size'), '7')

    def test_existing_file_is_not_overwritten(self):
        (self.shared / 'same.txt').write_bytes(b'new')
        destination = self.output / 'same.txt'
        destination.write_bytes(b'original')
        server = self.start_server(self.shared)
        self.wait_for(lambda: self.app.state == 'directory')
        self.select('same.txt')
        self.app.download_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertEqual(server.wait(), 1)
        self.assertEqual(destination.read_bytes(), b'original')
        self.assertIn('已存在', self.log_text())
        self.assertNotIn('下载并校验成功', self.app.status_var.get())

    def test_security_warning_is_visible(self):
        self.assertIn('未加密', self.app.security_label.cget('text'))
        self.assertIn('无身份认证', self.app.security_label.cget('text'))

    def test_browse_sets_download_directory(self):
        with mock.patch.object(gui.filedialog, 'askdirectory', return_value=str(self.output)):
            self.app.output_var.set(str(self.base))
            self.app.browse_button.invoke()
        self.assertEqual(self.app.output_var.get(), str(self.output))

    def test_invalid_port_and_output_directory(self):
        self.app.port_var.set('0')
        self.app.connect_button.invoke()
        self.assertIsNone(self.app.session)
        self.assertIn('有效端口', self.app.status_var.get())
        self.app.port_var.set('9081')
        self.app.output_var.set(str(self.base / 'missing'))
        self.app.connect_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertIn('下载目录不存在', self.app.status_var.get())

    def test_invalid_host_reports_connection_error(self):
        self.app.host_var.set('127.0.0.1')
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        self.app.port_var.set(str(port))
        self.app.connect_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertIn('连接或下载失败', self.app.status_var.get())
        self.assertEqual(str(self.app.connect_button.cget('state')), 'normal')

    def test_cancel_during_partial_transfer_keeps_part(self):
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(5)
        peer_errors = queue.Queue()
        data = b'partial bytes'
        complete = data + b' remaining'

        def serve():
            try:
                with listener:
                    peer, _ = listener.accept()
                    with peer:
                        peer.settimeout(5)
                        wire.server_handshake(peer)
                        framed = wire.FramedConnection(peer)
                        framed.send(wire.OFFER, wire.encode_offer({
                            'name': 'partial.bin', 'size': len(complete),
                            'sha256': hashlib.sha256(complete).hexdigest(),
                        }))
                        self.assertEqual(framed.receive(), (wire.REQUEST, b''))
                        framed.send(wire.DATA, data)
                        framed.receive()
            except (OSError, wire.ProtocolError):
                pass
            except BaseException as exc:
                peer_errors.put(exc)

        worker = threading.Thread(target=serve, daemon=True)
        worker.start()
        self.app.port_var.set(str(listener.getsockname()[1]))
        self.app.connect_button.invoke()
        try:
            self.wait_for(lambda: self.app.state == 'single')
            self.app.download_button.invoke()
            self.wait_for(lambda: self.app.progress_var.get() > 0)
            self.app.disconnect_button.invoke()
            self.wait_for(lambda: self.app.session is None)
            parts = list(self.output.glob('*.part'))
            self.assertEqual(len(parts), 1)
            self.assertEqual(parts[0].read_bytes(), data)
            self.assertFalse((self.output / 'partial.bin').exists())
            self.assertIn('.part', self.log_text())
            self.assertNotIn('下载并校验成功', self.app.status_var.get())
        finally:
            listener.close()
            worker.join(timeout=5)
        self.assertFalse(worker.is_alive())
        if not peer_errors.empty():
            raise peer_errors.get_nowait()

    def test_cancel_pending_connection_closes_late_success(self):
        entered = threading.Event()
        release = threading.Event()
        closes = []
        clients = []

        class DelayedClient:
            def __init__(self, _output_dir):
                clients.append(self)

            def connect(self, _host, _port):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('测试未恢复连接线程')

            def events(self):
                raise AssertionError('取消后的连接不应启动事件接收')
                yield

            def close(self):
                closes.append(self)

        self.app.client_factory = DelayedClient
        try:
            self.app.connect_button.invoke()
            self.assertTrue(entered.wait(5))
            heartbeat = threading.Event()
            self.root.after(0, heartbeat.set)
            self.root.update()
            self.assertTrue(heartbeat.is_set())
            self.app.disconnect_button.invoke()
            self.assertEqual(self.app.state, 'cancelling')
            self.assertEqual(str(self.app.connect_button.cget('state')), 'disabled')
            release.set()
            self.wait_for(lambda: self.app.session is None)
            self.assertGreaterEqual(len(closes), 1)
            self.assertEqual(clients, [closes[-1]])
            self.assertIn('已断开', self.app.status_var.get())
        finally:
            release.set()

    def test_window_close_during_connect_closes_late_connection(self):
        entered = threading.Event()
        release = threading.Event()
        returned = threading.Event()
        closed_after_return = threading.Event()

        class DelayedClient:
            def __init__(self, _output_dir):
                pass

            def connect(self, _host, _port):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('测试未恢复连接线程')
                returned.set()

            def close(self):
                if returned.is_set():
                    closed_after_return.set()

        self.app.client_factory = DelayedClient
        try:
            self.app.connect_button.invoke()
            self.assertTrue(entered.wait(5))
            self.app.close()
            release.set()
            self.assertTrue(closed_after_return.wait(5), '迟到的连接未关闭')
        finally:
            release.set()

    def test_old_session_event_does_not_affect_reconnection(self):
        class HoldingClient:
            def __init__(self, _output_dir):
                self.closed = threading.Event()

            def connect(self, _host, _port):
                pass

            def events(self):
                self.closed.wait(5)
                if False:
                    yield None

            def close(self):
                self.closed.set()

        self.app.client_factory = HoldingClient
        self.app.connect_button.invoke()
        self.wait_for(lambda: self.app.state == 'waiting')
        old_session = self.app.session
        self.app.disconnect_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.app.connect_button.invoke()
        self.wait_for(lambda: self.app.state == 'waiting')
        self.app.events.put((old_session, 'files', [{'name': 'stale.txt', 'size': 1}]))
        self.wait_for(lambda: self.app.events.empty())
        self.assertEqual(self.app.state, 'waiting')
        self.assertEqual(self.app.file_tree.get_children(), ())

    def test_cancel_while_populating_large_list(self):
        class HoldingClient:
            def __init__(self, _output_dir):
                self.closed = threading.Event()

            def connect(self, _host, _port):
                pass

            def events(self):
                self.closed.wait(5)
                if False:
                    yield None

            def close(self):
                self.closed.set()

        self.app.client_factory = HoldingClient
        self.app.connect_button.invoke()
        self.wait_for(lambda: self.app.state == 'waiting')
        entries = [{'name': f'file-{number}.txt', 'size': number} for number in range(1000)]
        self.app._populate(self.app.session, entries, 'directory')
        self.assertEqual(len(self.app.file_tree.get_children()), 200)
        self.assertEqual(self.app.state, 'populating')
        self.app.disconnect_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertEqual(len(self.app.file_tree.get_children()), 200)
        self.assertEqual(str(self.app.download_button.cget('state')), 'disabled')

    def test_cancel_after_commit_reports_saved_file_and_warning(self):
        requested = threading.Event()
        committed = threading.Event()
        release = threading.Event()
        target = self.output / 'committed.txt'

        class CommittingClient:
            def __init__(self, _output_dir):
                pass

            def connect(self, _host, _port):
                pass

            def events(self):
                yield 'offer', ('文件信息', target, 4)
                if not requested.wait(5):
                    raise TimeoutError('测试未请求下载')
                target.write_bytes(b'data')
                committed.set()
                if not release.wait(5):
                    raise TimeoutError('测试未恢复文件完成事件')
                yield 'finished', (target, 4)
                yield 'warning', '文件已保存，但无法向服务端确认'

            def request_download(self):
                requested.set()

            def close(self):
                release.set()

        self.app.client_factory = CommittingClient
        try:
            self.app.connect_button.invoke()
            self.wait_for(lambda: self.app.state == 'single')
            self.app.download_button.invoke()
            self.assertTrue(committed.wait(5))
            self.app.disconnect_button.invoke()
            self.wait_for(lambda: self.app.session is None)
            self.assertEqual(target.read_bytes(), b'data')
            self.assertIn('已在断开前校验并保存', self.app.status_var.get())
            self.assertIn('无法向服务端确认', self.log_text())
            self.assertEqual(self.app.progress_var.get(), 100)
        finally:
            release.set()

    def test_warning_after_finished_keeps_success(self):
        target = self.output / 'confirmed.txt'
        requested = threading.Event()

        class WarningClient:
            def __init__(self, _output_dir):
                pass

            def connect(self, _host, _port):
                pass

            def events(self):
                yield 'offer', ('文件信息', target, 4)
                if not requested.wait(5):
                    raise TimeoutError('测试未请求下载')
                target.write_bytes(b'data')
                yield 'finished', (target, 4)
                yield 'warning', '文件已保存，但无法向服务端确认'

            def request_download(self):
                requested.set()

            def close(self):
                pass

        self.app.client_factory = WarningClient
        self.app.connect_button.invoke()
        self.wait_for(lambda: self.app.state == 'single')
        self.app.download_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertEqual(target.read_bytes(), b'data')
        self.assertIn('下载并校验成功', self.app.status_var.get())
        self.assertIn('无法向服务端确认', self.log_text())


if __name__ == '__main__':
    unittest.main()
