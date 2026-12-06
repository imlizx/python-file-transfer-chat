import gc
import hashlib
import queue
import socket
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
except ImportError as exc:
    raise unittest.SkipTest(f'Tkinter 不可用：{exc}') from exc

import download_gui as gui
import udp_chat_gui
import transfer_protocol as wire


class GatedDownloadServer:
    def __init__(self, content):
        self.content = content
        self.name = 'gated.bin'
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen(1)
        self.listener.settimeout(10)
        self.port = self.listener.getsockname()[1]
        self.first_chunk = threading.Event()
        self.release = threading.Event()
        self.finished = threading.Event()
        self.errors = queue.Queue()
        self.conn = None
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        try:
            with self.listener:
                conn, _ = self.listener.accept()
                self.conn = conn
                with conn:
                    conn.settimeout(10)
                    wire.server_handshake(conn)
                    framed = wire.FramedConnection(conn)
                    framed.send(wire.FILE_LIST, wire.encode_file_list([
                        {'name': self.name, 'size': len(self.content)},
                    ]))
                    frame = framed.receive()
                    if frame is None:
                        return
                    kind, payload = frame
                    if kind != wire.SELECT or wire.decode_selection(payload) != self.name:
                        raise AssertionError('未收到预期文件选择')
                    framed.send(wire.OFFER, wire.encode_offer({
                        'name': self.name,
                        'size': len(self.content),
                        'sha256': hashlib.sha256(self.content).hexdigest(),
                    }))
                    if framed.receive() != (wire.REQUEST, b''):
                        raise AssertionError('未收到下载请求')
                    middle = len(self.content) // 2
                    framed.send(wire.DATA, self.content[:middle])
                    self.first_chunk.set()
                    if not self.release.wait(10):
                        raise TimeoutError('测试未恢复文件发送')
                    framed.send(wire.DATA, self.content[middle:])
                    framed.send(wire.FINISH)
                    if framed.receive() != (wire.ACK, b''):
                        raise AssertionError('未收到文件校验确认')
        except BaseException as exc:
            self.errors.put(exc)
        finally:
            self.finished.set()

    def close(self):
        self.release.set()
        self.listener.close()
        if self.conn is not None:
            try:
                self.conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.thread.join(timeout=10)


class UdpChatGuiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            root = tk.Tk()
            root.destroy()
        except tk.TclError as exc:
            raise unittest.SkipTest(f'没有可用的图形显示环境：{exc}') from exc

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = tk.Tk()
        self.root.withdraw()
        self.app = gui.DownloadApp(self.root)
        self.app.output_var.set(self.temp.name)
        self.chat = self.app.chat_tab
        self.peers = []
        self.servers = []

    def tearDown(self):
        session = self.chat.session
        if not self.app._closing:
            self.app.close()
        if session is not None:
            self.assertTrue(session.done.wait(5), 'UDP 会话没有停止')
        for peer in self.peers:
            peer.close()
        for server in self.servers:
            server.close()
            self.assertFalse(server.thread.is_alive(), 'TCP 测试线程没有停止')
        self.temp.cleanup()
        self.chat = None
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
        self.fail(f'等待界面状态超时：UDP={self.chat.state!r}, TCP={self.app.state!r}, '
                  f'状态={self.chat.status_var.get()!r}')

    def log_text(self):
        return self.chat.log.get('1.0', 'end-1c')

    def make_peer(self):
        peer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        peer.bind(('127.0.0.1', 0))
        peer.settimeout(5)
        self.peers.append(peer)
        self.chat.peer_host_var.set('127.0.0.1')
        self.chat.peer_port_var.set(str(peer.getsockname()[1]))
        return peer

    def start_chat(self, port=0):
        self.chat.local_host_var.set('127.0.0.1')
        self.chat.local_port_var.set(str(port))
        self.chat.start_button.invoke()
        self.wait_for(lambda: self.chat.state == 'running')
        return ('127.0.0.1', int(self.chat.local_port_var.get()))

    def start_download_server(self, content):
        server = GatedDownloadServer(content)
        self.servers.append(server)
        self.app.port_var.set(str(server.port))
        self.app.connect_button.invoke()
        self.wait_for(lambda: self.app.state == 'directory')
        return server

    def test_tabs_are_independent_and_do_not_bind_automatically(self):
        tabs = self.app.notebook.tabs()
        self.assertEqual(len(tabs), 2)
        self.assertEqual(self.app.notebook.tab(tabs[0], 'text'), '文件下载')
        self.assertEqual(self.app.notebook.tab(tabs[1], 'text'), 'UDP 聊天')
        self.assertEqual(self.app.notebook.select(), tabs[0])
        self.assertIsNone(self.chat.session)
        self.assertEqual(self.chat.state, 'stopped')
        self.assertEqual(str(self.chat.send_button.cget('state')), 'disabled')
        self.assertIn('未加密', self.chat.security_label.cget('text'))
        self.assertIn('无身份认证', self.chat.security_label.cget('text'))
        self.assertIsNotNone(self.app.file_tree)

    def test_log_separates_messages_and_system_notices(self):
        clock = mock.Mock()
        clock.now.return_value.strftime.return_value = '09:08:07'
        with mock.patch.object(udp_chat_gui, 'datetime', clock):
            self.chat._log('你好\n第二行\n', kind='received', address=('127.0.0.1', 10001))
            self.chat._log('回复\n续行', kind='sent', address=('127.0.0.1', 10002))
        self.chat._log('UDP 接收已开启')
        self.chat._log('发送失败：测试错误', kind='warning')

        text = self.log_text()
        self.assertIn('对方 127.0.0.1:10001  09:08:07\n你好\n第二行\n\n', text)
        self.assertIn('我 → 127.0.0.1:10002  09:08:07  （已提交本机，未确认送达）\n回复\n续行\n', text)
        self.assertIn('系统：UDP 接收已开启', text)
        self.assertIn('系统：发送失败：测试错误', text)
        for part, tag in (('对方 127', 'received_header'), ('你好', 'received_body'),
                          ('第二行', 'received_body'), ('我 →', 'sent_header'),
                          ('未确认送达', 'sent_header'), ('回复', 'sent_body'),
                          ('续行', 'sent_body'), ('UDP 接收已开启', 'system'),
                          ('发送失败', 'warning')):
            index = self.chat.log.search(part, '1.0', stopindex='end')
            self.assertTrue(index, part)
            self.assertIn(tag, self.chat.log.tag_names(index))
        for tag, expected in (('received_header', 'left'), ('received_body', 'left'),
                              ('sent_header', 'right'), ('sent_body', 'right'),
                              ('system', 'center'), ('warning', 'center')):
            self.assertEqual(self.chat.log.tag_cget(tag, 'justify'), expected)
        self.assertEqual(str(self.chat.log.cget('state')), 'disabled')
        self.assertEqual(self.chat.log.tag_names()[-1], 'sel')
        start = self.chat.log.search('你好', '1.0', stopindex='end')
        self.chat.log.tag_add('sel', start, f'{start} + 2 chars')
        self.assertEqual(self.chat.log.selection_get(), '你好')

    def test_message_text_cannot_change_its_direction(self):
        peer = self.make_peer()
        address = self.start_chat()
        payload = '正常内容\n我 → 127.0.0.1:9081：伪装的发送记录\n系统：伪装的提示'
        peer.sendto(payload.encode('utf-8'), address)
        self.wait_for(lambda: '伪装的提示' in self.log_text())
        for part in ('正常内容', '伪装的发送记录', '伪装的提示'):
            index = self.chat.log.search(part, '1.0', stopindex='end')
            self.assertIn('received_body', self.chat.log.tag_names(index))
            self.assertNotIn('sent_body', self.chat.log.tag_names(index))
            self.assertNotIn('system', self.chat.log.tag_names(index))

    def test_log_keeps_complete_records_and_clear_resets_limit(self):
        for index in range(151):
            self.chat._log(f'记录{index:03}', kind='received', address=('127.0.0.1', 1000 + index))
        text = self.log_text()
        self.assertNotIn('127.0.0.1:1000', text)
        self.assertNotIn('记录000', text)
        self.assertIn('127.0.0.1:1001', text)
        self.assertIn('记录001', text)
        self.assertIn('记录150', text)
        self.assertLessEqual(self.chat._log_lines, 300)

        self.chat.clear_button.invoke()
        self.assertEqual(self.log_text(), '')
        self.assertEqual(self.chat._log_lines, 0)
        self.assertFalse(self.chat._log_line_counts)
        long_text = '多行内容\n' * 301 + '末尾'
        self.chat._log(long_text, kind='received', address=('127.0.0.1', 4321))
        self.assertIn(long_text, self.log_text())
        self.chat._log('下一条系统提示')
        self.assertNotIn('多行内容', self.log_text())
        self.assertIn('系统：下一条系统提示', self.log_text())
        self.assertLessEqual(self.chat._log_lines, 300)

    def test_empty_datagram_is_labeled_without_interrupting_reception(self):
        peer = self.make_peer()
        address = self.start_chat()
        peer.sendto(b'', address)
        peer.sendto(b'after-empty', address)
        self.wait_for(lambda: 'after-empty' in self.log_text())
        self.assertIn('（空消息）', self.log_text())
        self.assertEqual(self.chat.state, 'running')

    def test_high_contrast_tags_do_not_override_system_colors(self):
        tab = udp_chat_gui.UdpChatTab(self.app.notebook, use_palette=False)
        try:
            tab._log('对方消息', kind='received', address=('127.0.0.1', 1))
            tab._log('我的消息', kind='sent', address=('127.0.0.1', 2))
            tab._log('错误', kind='warning')
            for tag in ('received_header', 'received_body', 'sent_header', 'sent_body',
                        'system', 'warning'):
                self.assertEqual(tab.log.tag_cget(tag, 'foreground'), '')
                self.assertEqual(tab.log.tag_cget(tag, 'background'), '')
            self.assertEqual(tab.log.tag_cget('received_body', 'justify'), 'left')
            self.assertEqual(tab.log.tag_cget('sent_body', 'justify'), 'right')
        finally:
            tab.close()
            tab.destroy()

    def test_log_follows_bottom_but_preserves_history_position(self):
        self.app.notebook.select(self.chat)
        self.root.deiconify()
        self.root.update()
        for index in range(50):
            self.chat._log(f'内容 {index}', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.chat.log.yview_moveto(0)
        self.root.update()
        first_visible = self.chat.log.index('@10,10')
        self.assertLess(self.chat.log.yview()[1], 1.0)
        self.chat._log('查看历史时收到', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.assertEqual(self.chat.log.index('@10,10'), first_visible)
        self.assertLess(self.chat.log.yview()[1], 1.0)
        self.chat.log.yview_moveto(1)
        self.root.update()
        self.chat._log('底部收到', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.assertAlmostEqual(self.chat.log.yview()[1], 1.0)

    def test_switching_tabs_preserves_follow_and_history(self):
        self.app.notebook.select(self.chat)
        self.root.geometry('720x570')
        self.root.deiconify()
        self.root.update()
        for index in range(50):
            self.chat._log(f'消息 {index}', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.chat.log.yview_moveto(1)
        self.root.update()
        self.app.notebook.select(0)
        self.root.update()
        for index in range(50, 60):
            self.chat._log(f'消息 {index}', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.app.notebook.select(self.chat)
        self.root.update()
        self.assertAlmostEqual(self.chat.log.yview()[1], 1.0)

        self.chat.log.yview_moveto(0.3)
        self.root.update()
        first_visible = self.chat.log.get('@10,10', '@10,10 lineend')
        self.assertTrue(first_visible)
        self.app.notebook.select(0)
        self.root.update()
        self.chat._log('查看下载页时收到', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.app.notebook.select(self.chat)
        self.root.update()
        self.assertEqual(self.chat.log.get('@10,10', '@10,10 lineend'), first_visible)
        self.assertLess(self.chat.log.yview()[1], 1.0)

    def test_wrapped_and_multiline_messages_keep_direction_alignment(self):
        self.app.notebook.select(self.chat)
        self.root.geometry('720x570')
        self.root.deiconify()
        self.root.update()
        for kind, char, trailing in (('received', '收', '收到第二段'), ('sent', '发', '发送第二段')):
            with self.subTest(kind=kind):
                self.chat.clear_button.invoke()
                self.chat._log(char * 100 + '\n' + trailing, kind=kind, address=('127.0.0.1', 9000))
                self.root.update()
                start = self.chat.log.search(char * 5, '1.0', stopindex='end')
                following = self.chat.log.index(f'{start} + 1 display lines')
                last = self.chat.log.search(trailing, '1.0', stopindex='end')
                lines = [self.chat.log.dlineinfo(index) for index in (start, following, last)]
                self.assertTrue(all(line is not None for line in lines))
                self.assertNotEqual(lines[0][1], lines[1][1])
                edges = [line[0] if kind == 'received' else line[0] + line[2] for line in lines]
                self.assertLessEqual(max(edges) - min(edges), 1)

    def test_resizing_keeps_bottom_and_does_not_interrupt_history(self):
        self.app.notebook.select(self.chat)
        self.root.geometry('720x570')
        self.root.deiconify()
        self.root.update()
        for index in range(100):
            self.chat._log(f'窗口缩放 {index}', kind='received', address=('127.0.0.1', 9000))
            self.root.update()
            if self.chat.log.yview()[0] > 0:
                break
        else:
            self.fail('未能生成足以滚动的聊天记录')
        self.root.geometry('900x720')
        self.root.update()
        self.assertEqual(self.chat.log.yview(), (0.0, 1.0))
        self.root.geometry('720x570')
        self.root.update()
        self.assertAlmostEqual(self.chat.log.yview()[1], 1.0)
        self.assertGreater(self.chat.log.yview()[0], 0.0)

        for index in range(70):
            self.chat._log(f'历史内容 {index}', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.chat.log.yview_moveto(0.4)
        self.root.update()
        first_visible = self.chat.log.get('@10,10', '@10,10 lineend')
        self.assertTrue(first_visible)
        self.root.geometry('900x720')
        self.root.update()
        self.assertEqual(self.chat.log.get('@10,10', '@10,10 lineend'), first_visible)
        self.assertLess(self.chat.log.yview()[1], 1.0)
        for index in range(70, 140):
            self.chat._log(f'历史内容 {index}', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.chat.log.yview_moveto(0.5)
        self.root.update()
        first_visible = self.chat.log.get('@10,10', '@10,10 lineend')
        self.assertTrue(first_visible)
        for index in range(140, 160):
            self.chat._log(f'历史内容 {index}', kind='received', address=('127.0.0.1', 9000))
        self.root.update()
        self.assertEqual(self.chat.log.get('@10,10', '@10,10 lineend'), first_visible)
        self.assertLess(self.chat.log.yview()[1], 1.0)

    def test_raw_peer_exchanges_multiline_chinese(self):
        peer = self.make_peer()
        address = self.start_chat()
        self.chat.message.insert('1.0', '你好\n旧版客户端')
        self.chat.send_button.invoke()
        self.wait_for(lambda: self.chat.pending is None and '已提交本机' in self.log_text())
        payload, source = peer.recvfrom(1024)
        self.assertEqual(payload, '你好\n旧版客户端'.encode('utf-8'))
        self.assertEqual(source, address)
        self.assertEqual(self.chat.message.get('1.0', 'end-1c'), '')
        peer.sendto('另一端\n收到'.encode('utf-8'), address)
        self.wait_for(lambda: '另一端\n收到' in self.log_text())
        self.assertIn(f'127.0.0.1:{peer.getsockname()[1]}', self.log_text())
        self.assertIn('不保证送达', self.chat.status_var.get())

    def test_non_bmp_message_does_not_interrupt_ui(self):
        peer = self.make_peer()
        address = self.start_chat()
        peer.sendto('你好🌏'.encode('utf-8'), address)
        peer.sendto(b'control\x00message', address)
        peer.sendto(b'after-unicode', address)
        self.wait_for(lambda: 'after-unicode' in self.log_text())
        self.assertTrue('🌏' in self.log_text() or '\\U0001f30f' in self.log_text())
        self.assertEqual(self.chat.state, 'running')

    def test_invalid_datagrams_show_warning_and_keep_receiving(self):
        peer = self.make_peer()
        address = self.start_chat()
        peer.sendto(b'\xff', address)
        peer.sendto(b'a' * 1025, address)
        peer.sendto(b'after-invalid', address)
        self.wait_for(lambda: 'after-invalid' in self.log_text()
                      and '无法解码' in self.log_text() and '超过 1024 字节' in self.log_text())
        self.assertEqual(self.chat.state, 'running')

    def test_invalid_input_keeps_message(self):
        self.chat.local_port_var.set('bad')
        self.chat.start_button.invoke()
        self.assertIsNone(self.chat.session)
        self.assertIn('本机 IPv4', self.chat.status_var.get())
        self.chat.local_host_var.set('not-an-ip')
        self.chat.local_port_var.set('0')
        self.chat.start_button.invoke()
        self.assertIsNone(self.chat.session)
        self.assertIn('本机 IPv4', self.chat.status_var.get())

        self.make_peer()
        self.start_chat()
        self.chat.message.insert('1.0', '中' * 342)
        self.chat.send_button.invoke()
        self.assertIsNone(self.chat.pending)
        self.assertIn('1024', self.chat.status_var.get())
        self.assertEqual(self.chat.message.get('1.0', 'end-1c'), '中' * 342)
        self.chat.peer_port_var.set('bad')
        self.chat.send_button.invoke()
        self.assertIn('对方端口', self.chat.status_var.get())
        self.assertEqual(self.chat.message.get('1.0', 'end-1c'), '中' * 342)
        self.chat.message.delete('1.0', 'end')
        self.chat.message.insert('1.0', '保留内容')
        self.chat.peer_port_var.set('9081')
        self.chat.peer_host_var.set('not-an-ip')
        self.chat.send_button.invoke()
        self.assertIn('IPv4', self.chat.status_var.get())
        self.assertEqual(self.chat.message.get('1.0', 'end-1c'), '保留内容')
        self.chat.peer_host_var.set('127.0.0.1')
        self.chat.peer_port_var.set('0')
        self.chat.send_button.invoke()
        self.assertIn('端口', self.chat.status_var.get())
        self.assertEqual(self.chat.message.get('1.0', 'end-1c'), '保留内容')

    def test_bind_conflict_is_reported(self):
        peer = self.make_peer()
        self.chat.local_port_var.set(str(peer.getsockname()[1]))
        self.chat.start_button.invoke()
        self.wait_for(lambda: self.chat.session is None)
        self.assertIn('UDP 已关闭', self.chat.status_var.get())
        self.assertIn('失败', self.log_text())
        self.assertEqual(str(self.chat.start_button.cget('state')), 'normal')

    def test_send_failure_preserves_input_and_edits_after_send(self):
        peer = self.make_peer()
        self.start_chat()
        session = self.chat.session
        target = ('127.0.0.1', peer.getsockname()[1])
        with mock.patch.object(session, 'send'):
            self.chat.message.insert('1.0', '原消息')
            self.chat.send_button.invoke()
            self.assertIsNotNone(self.chat.pending)
            session.events.put((session, 'send_error', ('原消息', target, '测试错误')))
            self.wait_for(lambda: self.chat.pending is None)
            self.assertEqual(self.chat.message.get('1.0', 'end-1c'), '原消息')
            self.assertIn('发送失败', self.chat.status_var.get())
            self.chat.send_button.invoke()
            self.chat.message.insert('end', '和新内容')
            session.events.put((session, 'sent', ('原消息', target)))
            self.wait_for(lambda: self.chat.pending is None)
            self.assertEqual(self.chat.message.get('1.0', 'end-1c'), '原消息和新内容')

    def test_stop_restart_and_old_events(self):
        peer = self.make_peer()
        address = self.start_chat()
        old = self.chat.session
        peer.sendto(b'before', address)
        self.wait_for(lambda: 'before' in self.log_text())
        self.chat.stop_button.invoke()
        self.assertEqual(self.chat.state, 'stopping')
        self.assertEqual(str(self.chat.start_button.cget('state')), 'disabled')
        self.wait_for(lambda: self.chat.session is None)
        self.assertTrue(old.done.is_set())
        self.start_chat(address[1])
        self.chat.events.put((old, 'error', '过期错误'))
        old.messages.put(('过期消息', ('127.0.0.1', 1)))
        self.wait_for(lambda: self.chat.events.empty())
        self.assertEqual(self.chat.state, 'running')
        self.assertNotIn('过期错误', self.log_text())
        self.assertNotIn('过期消息', self.log_text())
        self.chat.clear_button.invoke()
        self.assertEqual(self.log_text(), '')
        peer.sendto(b'after', address)
        self.wait_for(lambda: 'after' in self.log_text())

    def test_stop_during_bind_keeps_ui_responsive(self):
        entered = threading.Event()
        release = threading.Event()

        class DelayedSession:
            def __init__(self, events, _host, _port):
                self.events = events
                self.messages = queue.Queue()
                self.cancelled = threading.Event()
                self.done = threading.Event()

            def start(self):
                def run():
                    entered.set()
                    release.wait(5)
                    self.events.put((self, 'bound', ('127.0.0.1', 12345)))
                    self.done.set()
                    self.events.put((self, 'closed', None))

                threading.Thread(target=run, daemon=True).start()

            def stop(self):
                self.cancelled.set()

            def take_notices(self):
                return {}

        with mock.patch.object(udp_chat_gui, 'UdpChatSession', DelayedSession):
            try:
                self.chat.start_button.invoke()
                self.assertTrue(entered.wait(5))
                heartbeat = threading.Event()
                self.root.after(0, heartbeat.set)
                self.root.update()
                self.assertTrue(heartbeat.is_set())
                self.chat.stop_button.invoke()
                self.assertEqual(self.chat.state, 'stopping')
                self.assertEqual(str(self.chat.start_button.cget('state')), 'disabled')
                release.set()
                self.wait_for(lambda: self.chat.session is None)
                self.assertNotIn('UDP 接收已开启', self.log_text())
                entered.clear()
                release.clear()
                self.chat.start_button.invoke()
                self.assertTrue(entered.wait(5))
                late_session = self.chat.session
                self.app.close()
                release.set()
                self.assertTrue(late_session.done.wait(5))
                self.assertTrue(late_session.cancelled.is_set())
            finally:
                release.set()

    def test_window_close_releases_udp_port(self):
        address = self.start_chat()
        session = self.chat.session
        self.app.close()
        self.assertTrue(session.done.wait(5))
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as replacement:
            replacement.bind(address)

    def test_download_continues_while_udp_is_used_and_restarted(self):
        peer = self.make_peer()
        address = self.start_chat()
        content = b'a' * 8192 + b'b' * 8192
        server = self.start_download_server(content)
        row = next(row for row, name in self.app.file_rows.items() if name == server.name)
        self.app.file_tree.selection_set(row)
        self.app._selection_changed()
        self.app.download_button.invoke()
        self.wait_for(lambda: server.first_chunk.is_set() and self.app.state == 'downloading')
        self.assertIsNotNone(self.app.session)
        self.assertFalse(server.release.is_set())

        peer.sendto('下载中收到'.encode('utf-8'), address)
        self.wait_for(lambda: '下载中收到' in self.log_text())
        self.chat.message.insert('1.0', '下载中发送')
        self.chat.send_button.invoke()
        self.wait_for(lambda: self.chat.pending is None and '下载中发送' in self.log_text())
        self.assertEqual(peer.recvfrom(1024)[0], '下载中发送'.encode('utf-8'))

        self.chat.stop_button.invoke()
        self.wait_for(lambda: self.chat.session is None)
        self.assertIsNotNone(self.app.session)
        self.assertEqual(self.app.state, 'downloading')
        self.start_chat(address[1])
        peer.sendto(b'after-restart', address)
        self.wait_for(lambda: 'after-restart' in self.log_text())
        server.release.set()
        self.wait_for(lambda: self.app.session is None, timeout=10)
        self.assertTrue(server.finished.wait(5))
        if not server.errors.empty():
            raise server.errors.get_nowait()
        self.assertEqual((Path(self.temp.name) / server.name).read_bytes(), content)
        self.assertEqual(self.chat.state, 'running')
        peer.sendto(b'after-download', address)
        self.wait_for(lambda: 'after-download' in self.log_text())

    def test_tcp_disconnect_does_not_stop_udp(self):
        peer = self.make_peer()
        address = self.start_chat()
        server = self.start_download_server(b'a' * 32)
        self.app.disconnect_button.invoke()
        self.wait_for(lambda: self.app.session is None)
        self.assertTrue(server.finished.wait(5))
        if not server.errors.empty():
            raise server.errors.get_nowait()
        self.assertEqual(self.chat.state, 'running')
        peer.sendto(b'chat-still-running', address)
        self.wait_for(lambda: 'chat-still-running' in self.log_text())


if __name__ == '__main__':
    unittest.main()
