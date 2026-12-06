import queue
import sys
import tkinter as tk
from collections import deque
from datetime import datetime
from tkinter import ttk

from udp_chat import UdpChatSession


class UdpChatTab(ttk.Frame):
    def __init__(self, master, *, use_palette):
        super().__init__(master, padding=(20, 16), style='App.TFrame')
        self.use_palette = use_palette
        self.events = queue.Queue()
        self.session = None
        self.state = 'stopped'
        self.pending = None
        self.failure = None
        self._closing = False
        self._event_job = None
        self._log_line_counts = deque()
        self._log_lines = 0
        self._log_at_bottom = True
        self._log_resize_job = None

        self.local_host_var = tk.StringVar(master=self, value='127.0.0.1')
        self.local_port_var = tk.StringVar(master=self, value='9080')
        self.peer_host_var = tk.StringVar(master=self, value='127.0.0.1')
        self.peer_port_var = tk.StringVar(master=self, value='9081')
        self.status_var = tk.StringVar(master=self, value='填写本机地址和端口，开启 UDP 接收。')

        self._build()
        self._refresh_controls()
        self._event_job = self.after(40, self._process_events)

    def _build(self):
        self.columnconfigure(0, weight=1)
        self.rowconfigure(3, weight=1)

        heading = ttk.Frame(self, style='App.TFrame')
        heading.grid(row=0, column=0, sticky='ew', pady=(0, 14))
        ttk.Label(heading, text='UDP 点对点聊天', style='Heading.App.TLabel').grid(row=0, column=0, sticky='w')
        self.security_label = ttk.Label(
            heading, text='消息可能丢失或乱序，未加密且无身份认证；仅在可信网络使用。',
            style='Warning.App.TLabel', wraplength=640,
        )
        self.security_label.grid(row=1, column=0, sticky='w', pady=(3, 0))

        endpoints = ttk.Frame(self, style='App.TFrame')
        endpoints.grid(row=1, column=0, sticky='ew')
        endpoints.columnconfigure(1, weight=1)
        ttk.Label(endpoints, text='本机 IPv4', style='App.TLabel').grid(row=0, column=0, sticky='w', padx=(0, 8))
        self.local_host_entry = ttk.Entry(endpoints, textvariable=self.local_host_var)
        self.local_host_entry.grid(row=0, column=1, sticky='ew')
        ttk.Label(endpoints, text='端口', style='App.TLabel').grid(row=0, column=2, padx=(14, 8))
        self.local_port_entry = ttk.Entry(endpoints, textvariable=self.local_port_var, width=7)
        self.local_port_entry.grid(row=0, column=3, sticky='ew')
        self.start_button = ttk.Button(endpoints, text='开启接收', command=self.start)
        self.start_button.grid(row=0, column=4, padx=(12, 6))
        self.stop_button = ttk.Button(endpoints, text='关闭', command=self.stop)
        self.stop_button.grid(row=0, column=5)

        ttk.Label(endpoints, text='对方 IPv4', style='App.TLabel').grid(
            row=1, column=0, sticky='w', padx=(0, 8), pady=(10, 0))
        self.peer_host_entry = ttk.Entry(endpoints, textvariable=self.peer_host_var)
        self.peer_host_entry.grid(row=1, column=1, sticky='ew', pady=(10, 0))
        ttk.Label(endpoints, text='端口', style='App.TLabel').grid(row=1, column=2, padx=(14, 8), pady=(10, 0))
        self.peer_port_entry = ttk.Entry(endpoints, textvariable=self.peer_port_var, width=7)
        self.peer_port_entry.grid(row=1, column=3, sticky='ew', pady=(10, 0))

        log_heading = ttk.Frame(self, style='App.TFrame')
        log_heading.grid(row=2, column=0, sticky='ew', pady=(20, 7))
        log_heading.columnconfigure(0, weight=1)
        ttk.Label(log_heading, text='聊天记录（本机显示时间）', style='Section.App.TLabel').grid(
            row=0, column=0, sticky='w')
        self.clear_button = ttk.Button(log_heading, text='清空记录', command=self.clear)
        self.clear_button.grid(row=0, column=1, sticky='e')

        log_frame = ttk.Frame(self, style='App.TFrame')
        log_frame.grid(row=3, column=0, sticky='nsew')
        log_frame.columnconfigure(0, weight=1)
        log_frame.rowconfigure(0, weight=1)
        self.log = tk.Text(log_frame, height=8, wrap='word', state='disabled', font='TkDefaultFont',
                           padx=12, pady=8)
        self._style_text(self.log)
        for direction, justify, left, right in (
            ('received', 'left', 4, 96), ('sent', 'right', 96, 4),
        ):
            margins = {'justify': justify, 'lmargin1': left, 'lmargin2': left, 'rmargin': right}
            self.log.tag_configure(f'{direction}_header', spacing1=10, spacing3=2, **margins)
            self.log.tag_configure(f'{direction}_body', **margins)
        for tag in ('system', 'warning'):
            self.log.tag_configure(tag, justify='center', lmargin1=12, lmargin2=12,
                                   rmargin=12, spacing1=4, spacing3=4)
        if self.use_palette:
            self.log.tag_configure('received_header', foreground='#536C78')
            self.log.tag_configure('sent_header', foreground='#126F84')
            self.log.tag_configure('system', foreground='#536C78')
            self.log.tag_configure('warning', foreground='#A24A22')
        self.log.tag_raise('sel')
        self.log.grid(row=0, column=0, sticky='nsew')
        self.log_scrollbar = ttk.Scrollbar(log_frame, orient='vertical', command=self.log.yview)
        self.log_scrollbar.grid(row=0, column=1, sticky='ns')
        self.log.configure(yscrollcommand=self._update_log_scrollbar)
        self.log.bind('<Configure>', self._resize_log)

        ttk.Label(self, text='输入消息（Ctrl+Enter 发送）', style='Section.App.TLabel').grid(
            row=4, column=0, sticky='w', pady=(16, 6))
        message_frame = ttk.Frame(self, style='App.TFrame')
        message_frame.grid(row=5, column=0, sticky='ew')
        message_frame.columnconfigure(0, weight=1)
        self.message = tk.Text(message_frame, height=3, wrap='word', font='TkDefaultFont')
        self._style_text(self.message)
        self.message.grid(row=0, column=0, sticky='ew')
        self.message.bind('<Control-Return>', self.send)
        self.send_button = ttk.Button(message_frame, text='发送', command=self.send)
        self.send_button.grid(row=0, column=1, sticky='ne', padx=(8, 0))

        ttk.Label(self, textvariable=self.status_var, style='App.TLabel', wraplength=640).grid(
            row=6, column=0, sticky='w', pady=(10, 0))
        ttk.Label(self, text='双方需要互填可到达的地址和端口；单条消息最多 1024 个 UTF-8 字节。',
                  style='Muted.App.TLabel', wraplength=640).grid(row=7, column=0, sticky='w', pady=(4, 0))

    def _style_text(self, widget):
        if self.use_palette:
            widget.configure(background='#FFFFFF', foreground='#20303B', insertbackground='#20303B')
        elif sys.platform == 'win32':
            widget.configure(background='SystemWindow', foreground='SystemWindowText',
                             insertbackground='SystemWindowText')

    def _update_log_scrollbar(self, first, last):
        self.log_scrollbar.set(first, last)
        self._log_at_bottom = float(last) >= 0.999

    def _resize_log(self, _event):
        if self._log_at_bottom:
            if self._log_resize_job is not None:
                self.after_cancel(self._log_resize_job)
            self._log_resize_job = self.after_idle(self._follow_log_end)

    def _follow_log_end(self):
        self._log_resize_job = None
        self.log.see('end')

    def _log(self, text, *, kind='system', address=None):
        follow = self.log.yview()[1] >= 0.999
        if kind in ('received', 'sent'):
            timestamp = datetime.now().strftime('%H:%M:%S')
            endpoint = f'{address[0]}:{address[1]}'
            if kind == 'received':
                header = f'对方 {endpoint}  {timestamp}'
            else:
                header = f'我 → {endpoint}  {timestamp}  （已提交本机，未确认送达）'
            parts = [(f'{header}\n', f'{kind}_header'),
                     (f'{text if text else "（空消息）"}\n', f'{kind}_body')]
        else:
            parts = [(f'系统：{text}\n', kind)]

        self.log.configure(state='normal')
        try:
            for content, tag in parts:
                try:
                    self.log.insert('end', content, tag)
                except tk.TclError:
                    escaped = ''.join(char if ord(char) <= 0xFFFF else f'\\U{ord(char):08x}'
                                      for char in content)
                    self.log.insert('end', escaped, tag)
            lines = sum(content.count('\n') for content, _ in parts)
            self._log_line_counts.append(lines)
            self._log_lines += lines
            while self._log_lines > 300 and len(self._log_line_counts) > 1:
                removed = self._log_line_counts.popleft()
                self.log.delete('1.0', f'{removed + 1}.0')
                self._log_lines -= removed
            if follow:
                self.log.see('end')
        finally:
            self.log.configure(state='disabled')

    def clear(self):
        self.log.configure(state='normal')
        self.log.delete('1.0', 'end')
        self.log.configure(state='disabled')
        self._log_line_counts.clear()
        self._log_lines = 0

    def _refresh_controls(self):
        stopped = self.session is None
        running = self.state == 'running'
        for widget in (self.local_host_entry, self.local_port_entry):
            widget.configure(state='normal' if stopped else 'disabled')
        self.start_button.configure(state='normal' if stopped else 'disabled')
        self.stop_button.configure(state='normal' if self.state in ('starting', 'running') else 'disabled')
        self.send_button.configure(state='normal' if running and self.pending is None else 'disabled')

    def start(self):
        if self.session is not None:
            return
        try:
            host = self.local_host_var.get().strip()
            port = int(self.local_port_var.get().strip())
            session = UdpChatSession(self.events, host, port)
        except ValueError:
            self.status_var.set('请输入有效的本机 IPv4 地址和端口（0–65535）。')
            return
        self.failure = None
        self.pending = None
        self.session = session
        self.state = 'starting'
        self.status_var.set('正在开启 UDP 接收…')
        self._refresh_controls()
        session.start()

    def stop(self):
        if self.session is None or self.state == 'stopping':
            return
        if self.pending is not None:
            self._log('关闭时有消息正在发送；该消息可能已发出，请勿假定对方未收到。', kind='warning')
        self.state = 'stopping'
        self.status_var.set('正在关闭 UDP 接收…')
        self._refresh_controls()
        self.session.stop()

    def send(self, _event=None):
        if self.session is None or self.state != 'running' or self.pending is not None:
            return 'break'
        text = self.message.get('1.0', 'end-1c')
        try:
            port = int(self.peer_port_var.get().strip())
        except ValueError:
            self.status_var.set('请输入有效的对方端口（1–65535）。')
            return 'break'
        peer = (self.peer_host_var.get().strip(), port)
        try:
            self.session.send(text, peer)
        except (ValueError, RuntimeError) as exc:
            self.status_var.set(f'未发送：{exc}')
            return 'break'
        self.pending = (text, peer)
        self.status_var.set('正在提交 UDP 消息…')
        self._refresh_controls()
        return 'break'

    def _process_events(self):
        self._event_job = None
        if self._closing:
            return
        session = self.session
        if session is not None and self.state == 'running':
            for _ in range(100):
                try:
                    text, address = session.messages.get_nowait()
                except queue.Empty:
                    break
                self._log(text, kind='received', address=address)
            labels = {
                'invalid_utf8': '无法解码的消息',
                'oversized': '超过 1024 字节的消息',
                'dropped': '因接收队列已满而丢弃的消息',
                'unreachable': '网络报告对方可能不可达',
            }
            for kind, count in session.take_notices().items():
                if kind in labels:
                    self._log(f'提示：{labels[kind]}（{count} 次）。', kind='warning')
        for _ in range(100):
            try:
                source, kind, value = self.events.get_nowait()
            except queue.Empty:
                break
            if source is self.session:
                self._handle_event(kind, value)
        self._event_job = self.after(40, self._process_events)

    def _handle_event(self, kind, value):
        if kind == 'bound':
            if self.state != 'starting':
                return
            host, port = value
            self.local_port_var.set(str(port))
            self.state = 'running'
            suffix = '（所有网卡；请向对方提供实际 IP）' if host == '0.0.0.0' else ''
            self.status_var.set(f'UDP 接收已开启：{host}:{port}{suffix}')
            self._log(f'本机 UDP 地址：{host}:{port}{suffix}')
        elif kind == 'sent':
            text, peer = value
            self._log(text, kind='sent', address=peer)
            if self.pending == (text, peer):
                if self.message.get('1.0', 'end-1c') == text:
                    self.message.delete('1.0', 'end')
                self.pending = None
            if self.state == 'running':
                self.status_var.set('消息已提交给本机系统；UDP 不保证送达。')
        elif kind == 'send_error':
            text, peer, message = value
            self._log(f'发送失败 {peer[0]}:{peer[1]}：{message}', kind='warning')
            if self.pending == (text, peer):
                self.pending = None
            if self.state == 'running':
                self.status_var.set(f'发送失败：{message}')
        elif kind == 'error':
            self.failure = value
            self.state = 'error'
            self.status_var.set(f'UDP 失败：{value}')
            self._log(f'UDP 失败：{value}', kind='warning')
        elif kind == 'closed':
            if self.failure is not None:
                self.status_var.set(f'UDP 已关闭：{self.failure}')
            else:
                self.status_var.set('UDP 接收已关闭。')
            self._log('UDP 接收已关闭。')
            self.session = None
            self.pending = None
            self.state = 'stopped'
        self._refresh_controls()

    def close(self):
        self._closing = True
        if self._log_resize_job is not None:
            self.after_cancel(self._log_resize_job)
            self._log_resize_job = None
        if self._event_job is not None:
            self.after_cancel(self._event_job)
            self._event_job = None
        if self.session is not None:
            self.session.stop()
