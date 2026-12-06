import os
import queue
import sys
import threading
import time
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, font, ttk

from download_client import DownloadClient
from udp_chat_gui import UdpChatTab


class _Session:
    def __init__(self, events, host, port, output_dir, client_factory):
        self.events = events
        self.host = host
        self.port = port
        self.output_dir = output_dir
        self.client_factory = client_factory
        self.commands = queue.Queue()
        self.cancelled = threading.Event()
        self.done = threading.Event()
        self._client = None
        self._lock = threading.Lock()

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def send(self, command, value=None):
        self.commands.put((command, value))

    def stop(self):
        self.cancelled.set()
        self.commands.put(None)
        with self._lock:
            client = self._client
        if client is not None:
            threading.Thread(target=client.close, daemon=True).start()

    def _post(self, kind, value=None):
        self.events.put((self, kind, value))

    def _send_commands(self, client):
        while True:
            command = self.commands.get()
            if command is None or self.cancelled.is_set() or self.done.is_set():
                return
            action, value = command
            try:
                if action == 'select':
                    client.select_file(value)
                elif action == 'request':
                    client.request_download()
                elif action == 'message':
                    client.send_message(value)
            except (OSError, ValueError, RuntimeError) as exc:
                if not self.cancelled.is_set() and not self.done.is_set():
                    self._post('command_error', (action, str(exc)))
                if isinstance(exc, OSError):
                    client.close()
                    return

    def _run(self):
        client = None
        sender = None
        finished = None
        warnings = []
        failure = None
        last_progress = 0.0
        try:
            client = self.client_factory(self.output_dir)
            with self._lock:
                self._client = client
            if self.cancelled.is_set():
                return
            client.connect(self.host, self.port)
            if self.cancelled.is_set():
                return
            sender = threading.Thread(target=self._send_commands, args=(client,), daemon=True)
            sender.start()
            self._post('connected')
            for kind, value in client.events():
                if kind == 'finished':
                    finished = value
                elif kind == 'warning':
                    warnings.append(value)
                if self.cancelled.is_set():
                    continue
                if kind == 'progress':
                    now = time.monotonic()
                    if now - last_progress < 0.1:
                        continue
                    last_progress = now
                self._post(kind, value)
        except (OSError, ValueError, RuntimeError) as exc:
            failure = str(exc)
            if not self.cancelled.is_set():
                self._post('error', failure)
        finally:
            self.done.set()
            if client is not None:
                client.close()
            self.commands.put(None)
            if sender is not None:
                sender.join(timeout=1)
            self._post('closed', (finished, warnings, failure))


def _high_contrast_enabled():
    if sys.platform != 'win32':
        return True
    try:
        import ctypes

        class HighContrast(ctypes.Structure):
            _fields_ = [('size', ctypes.c_uint), ('flags', ctypes.c_uint),
                        ('scheme', ctypes.c_wchar_p)]

        settings = HighContrast()
        settings.size = ctypes.sizeof(settings)
        result = ctypes.windll.user32.SystemParametersInfoW(0x0042, settings.size,
                                                           ctypes.byref(settings), 0)
        return not result or bool(settings.flags & 1)
    except (AttributeError, OSError):
        return True


class DownloadApp:
    def __init__(self, root, *, client_factory=DownloadClient):
        self.root = root
        self.client_factory = client_factory
        self.events = queue.Queue()
        self.session = None
        self.state = 'disconnected'
        self.mode = None
        self.file_rows = {}
        self.offer = None
        self._closing = False
        self._event_job = None
        self._list_job = None

        self.host_var = tk.StringVar(master=root, value='127.0.0.1')
        self.port_var = tk.StringVar(master=root, value='9081')
        self.output_var = tk.StringVar(master=root, value=str(Path.cwd()))
        self.message_var = tk.StringVar(master=root)
        self.status_var = tk.StringVar(master=root, value='输入服务端地址并连接。')
        self.progress_var = tk.DoubleVar(master=root, value=0)
        self.progress_text = tk.StringVar(master=root, value='尚未开始')

        self._build()
        self._refresh_controls()
        self.root.protocol('WM_DELETE_WINDOW', self.close)
        self._event_job = self.root.after(40, self._process_events)

    def _build(self):
        self.root.title('文件下载与 UDP 聊天')
        self.root.geometry('900x720')
        self.root.minsize(720, 570)
        self.root.columnconfigure(0, weight=1)
        self.root.rowconfigure(0, weight=1)

        style = ttk.Style(self.root)
        self.title_font = font.nametofont('TkDefaultFont', root=self.root).copy()
        self.title_font.configure(size=16, weight='bold')
        self.section_font = font.nametofont('TkDefaultFont', root=self.root).copy()
        self.section_font.configure(size=11, weight='bold')
        style.configure('Heading.App.TLabel', font=self.title_font)
        style.configure('Section.App.TLabel', font=self.section_font)
        self.use_palette = not _high_contrast_enabled()
        if self.use_palette:
            self.root.configure(background='#F2F5F7')
            style.configure('App.TFrame', background='#F2F5F7')
            style.configure('App.TLabel', background='#F2F5F7', foreground='#20303B')
            style.configure('Heading.App.TLabel', background='#F2F5F7', foreground='#20303B')
            style.configure('Section.App.TLabel', background='#F2F5F7', foreground='#126F84')
            style.configure('Muted.App.TLabel', background='#F2F5F7', foreground='#536C78')
            style.configure('Warning.App.TLabel', background='#F2F5F7', foreground='#A24A22')

        self.notebook = ttk.Notebook(self.root)
        self.notebook.grid(row=0, column=0, sticky='nsew')
        download_tab = ttk.Frame(self.notebook, style='App.TFrame')
        download_tab.columnconfigure(0, weight=1)
        download_tab.rowconfigure(0, weight=1)
        self.notebook.add(download_tab, text='文件下载')

        outer = ttk.Frame(download_tab, padding=(20, 16), style='App.TFrame')
        outer.grid(row=0, column=0, sticky='nsew')
        outer.columnconfigure(0, weight=1)
        outer.rowconfigure(3, weight=1)
        outer.rowconfigure(6, weight=0)

        header = ttk.Frame(outer, style='App.TFrame')
        header.grid(row=0, column=0, sticky='ew', pady=(0, 14))
        header.columnconfigure(0, weight=1)
        ttk.Label(header, text='文件下载', style='Heading.App.TLabel').grid(row=0, column=0, sticky='w')
        self.security_label = ttk.Label(header, text='连接未加密且无身份认证，仅在可信网络使用',
                                        style='Warning.App.TLabel')
        self.security_label.grid(row=1, column=0, sticky='w', pady=(3, 0))

        connection = ttk.Frame(outer, style='App.TFrame')
        connection.grid(row=1, column=0, sticky='ew')
        connection.columnconfigure(1, weight=1)
        ttk.Label(connection, text='服务器地址', style='App.TLabel').grid(row=0, column=0, sticky='w', padx=(0, 8))
        self.host_entry = ttk.Entry(connection, textvariable=self.host_var)
        self.host_entry.grid(row=0, column=1, sticky='ew')
        ttk.Label(connection, text='端口', style='App.TLabel').grid(row=0, column=2, padx=(14, 8))
        self.port_entry = ttk.Entry(connection, textvariable=self.port_var, width=7)
        self.port_entry.grid(row=0, column=3, sticky='ew')
        self.connect_button = ttk.Button(connection, text='连接', command=self.connect)
        self.connect_button.grid(row=0, column=4, padx=(12, 6))
        self.disconnect_button = ttk.Button(connection, text='断开', command=self.disconnect)
        self.disconnect_button.grid(row=0, column=5)
        ttk.Label(connection, text='保存到', style='App.TLabel').grid(row=1, column=0, sticky='w',
                                                                    padx=(0, 8), pady=(10, 0))
        self.output_entry = ttk.Entry(connection, textvariable=self.output_var)
        self.output_entry.grid(row=1, column=1, columnspan=4, sticky='ew', pady=(10, 0))
        self.browse_button = ttk.Button(connection, text='浏览', command=self.browse)
        self.browse_button.grid(row=1, column=5, sticky='ew', pady=(10, 0))

        files_heading = ttk.Frame(outer, style='App.TFrame')
        files_heading.grid(row=2, column=0, sticky='ew', pady=(20, 7))
        files_heading.columnconfigure(0, weight=1)
        ttk.Label(files_heading, text='可下载文件', style='Section.App.TLabel').grid(row=0, column=0, sticky='w')
        self.download_button = ttk.Button(files_heading, text='下载所选文件', command=self.download)
        self.download_button.grid(row=0, column=1, sticky='e')

        table = ttk.Frame(outer, style='App.TFrame')
        table.grid(row=3, column=0, sticky='nsew')
        table.columnconfigure(0, weight=1)
        table.rowconfigure(0, weight=1)
        self.file_tree = ttk.Treeview(table, columns=('name', 'size'), show='headings', selectmode='browse', height=8)
        self.file_tree.heading('name', text='文件名')
        self.file_tree.heading('size', text='大小（字节）')
        self.file_tree.column('name', width=530, minwidth=220, stretch=True)
        self.file_tree.column('size', width=140, minwidth=100, stretch=False, anchor='e')
        self.file_tree.grid(row=0, column=0, sticky='nsew')
        self.file_tree.bind('<<TreeviewSelect>>', self._selection_changed)
        table_scroll = ttk.Scrollbar(table, orient='vertical', command=self.file_tree.yview)
        table_scroll.grid(row=0, column=1, sticky='ns')
        self.file_tree.configure(yscrollcommand=table_scroll.set)

        transfer = ttk.Frame(outer, style='App.TFrame')
        transfer.grid(row=4, column=0, sticky='ew', pady=(16, 0))
        transfer.columnconfigure(0, weight=1)
        ttk.Label(transfer, text='下载进度', style='Section.App.TLabel').grid(row=0, column=0, sticky='w')
        ttk.Label(transfer, textvariable=self.progress_text, style='Muted.App.TLabel').grid(row=0, column=1, sticky='e')
        self.progress = ttk.Progressbar(transfer, variable=self.progress_var, maximum=100)
        self.progress.grid(row=1, column=0, columnspan=2, sticky='ew', pady=(6, 5))
        ttk.Label(transfer, textvariable=self.status_var, style='App.TLabel', wraplength=760).grid(
            row=2, column=0, columnspan=2, sticky='w')
        ttk.Label(outer, text='状态与消息', style='Section.App.TLabel').grid(row=5, column=0, sticky='w', pady=(16, 6))

        log_frame = ttk.Frame(outer, style='App.TFrame')
        log_frame.grid(row=6, column=0, sticky='ew')
        log_frame.columnconfigure(0, weight=1)
        self.log = tk.Text(log_frame, height=5, wrap='word', state='disabled', font='TkDefaultFont')
        if self.use_palette:
            self.log.configure(background='#FFFFFF', foreground='#20303B')
        elif sys.platform == 'win32':
            self.log.configure(background='SystemWindow', foreground='SystemWindowText')
        self.log.grid(row=0, column=0, sticky='ew')
        log_scroll = ttk.Scrollbar(log_frame, orient='vertical', command=self.log.yview)
        log_scroll.grid(row=0, column=1, sticky='ns')
        self.log.configure(yscrollcommand=log_scroll.set)

        message = ttk.Frame(outer, style='App.TFrame')
        message.grid(row=7, column=0, sticky='ew', pady=(8, 0))
        message.columnconfigure(0, weight=1)
        self.message_entry = ttk.Entry(message, textvariable=self.message_var)
        self.message_entry.grid(row=0, column=0, sticky='ew')
        self.message_entry.bind('<Return>', self.send_message)
        self.send_button = ttk.Button(message, text='发送消息', command=self.send_message)
        self.send_button.grid(row=0, column=1, padx=(8, 0))
        ttk.Label(outer, text='每次连接下载一个文件；完成或断开后需重新启动服务端。',
                  style='Muted.App.TLabel').grid(row=8, column=0, sticky='w', pady=(10, 0))

        self.chat_tab = UdpChatTab(self.notebook, use_palette=self.use_palette)
        self.notebook.add(self.chat_tab, text='UDP 聊天')

    def _log(self, text):
        self.log.configure(state='normal')
        self.log.insert('end', f'{text}\n')
        lines = int(self.log.index('end-1c').split('.')[0])
        if lines > 300:
            self.log.delete('1.0', f'{lines - 300}.0')
        self.log.see('end')
        self.log.configure(state='disabled')

    def _refresh_controls(self):
        disconnected = self.session is None
        connected = not disconnected and self.state not in ('connecting', 'cancelling', 'error')
        can_download = (connected and self.state in ('directory', 'single')
                        and bool(self.file_tree.selection()))
        for widget in (self.host_entry, self.port_entry, self.output_entry, self.browse_button):
            widget.configure(state='normal' if disconnected else 'disabled')
        self.connect_button.configure(state='normal' if disconnected else 'disabled')
        self.disconnect_button.configure(state='normal' if not disconnected and self.state != 'cancelling' else 'disabled')
        self.download_button.configure(state='normal' if can_download else 'disabled')
        self.message_entry.configure(state='normal' if connected else 'disabled')
        self.send_button.configure(state='normal' if connected else 'disabled')

    def _selection_changed(self, _event=None):
        self._refresh_controls()

    def browse(self):
        directory = filedialog.askdirectory(parent=self.root, initialdir=self.output_var.get() or os.curdir)
        if directory:
            self.output_var.set(directory)

    def connect(self):
        if self.session is not None:
            return
        host = self.host_var.get().strip()
        output_dir = self.output_var.get().strip()
        try:
            port = int(self.port_var.get().strip())
            if not host or not output_dir or not 1 <= port <= 65535:
                raise ValueError
        except ValueError:
            self.status_var.set('请输入服务器地址、有效端口（1–65535）和保存目录。')
            return
        self.file_tree.delete(*self.file_tree.get_children())
        self.file_rows.clear()
        self.offer = None
        self.mode = None
        self.progress_var.set(0)
        self.progress_text.set('尚未开始')
        self.state = 'connecting'
        self.status_var.set(f'正在连接 {host}:{port}…')
        self.session = _Session(self.events, host, port, output_dir, self.client_factory)
        self._refresh_controls()
        self.session.start()

    def disconnect(self):
        if self.session is None or self.state == 'cancelling':
            return
        self.state = 'cancelling'
        self.status_var.set('正在断开连接；未完成的文件可能保留为 .part。')
        self._refresh_controls()
        self.session.stop()

    def download(self):
        if self.session is None or self.state not in ('directory', 'single'):
            return
        selected = self.file_tree.selection()
        if not selected:
            self.status_var.set('请先选择要下载的文件。')
            return
        name = self.file_rows.get(selected[0])
        if name is None:
            return
        self.progress_var.set(0)
        self.progress_text.set('准备中')
        if self.state == 'directory':
            self.state = 'preparing'
            self.status_var.set(f'正在准备文件：{name}')
            self.session.send('select', name)
        else:
            self.state = 'downloading'
            self.status_var.set(f'正在下载：{name}')
            self.session.send('request')
        self._refresh_controls()

    def send_message(self, _event=None):
        if self.session is None or self.state in ('connecting', 'cancelling', 'error'):
            return
        text = self.message_var.get()
        if not text:
            return
        self.message_var.set('')
        self._log(f'我：{text}')
        self.session.send('message', text)

    def _populate(self, session, entries, mode):
        if self._list_job is not None:
            self.root.after_cancel(self._list_job)
            self._list_job = None
        self.file_tree.delete(*self.file_tree.get_children())
        self.file_rows.clear()
        self.mode = mode
        self.state = 'populating'
        self._refresh_controls()

        def add_batch(offset):
            self._list_job = None
            if self._closing or session is not self.session or session.cancelled.is_set():
                return
            for item in entries[offset:offset + 200]:
                row = self.file_tree.insert('', 'end', values=(item['name'], f"{item['size']:,}"))
                self.file_rows[row] = item['name']
            offset += 200
            if offset < len(entries):
                self._list_job = self.root.after_idle(add_batch, offset)
                return
            self.state = mode
            if mode == 'single':
                rows = self.file_tree.get_children()
                if rows:
                    self.file_tree.selection_set(rows[0])
                self.status_var.set('服务端已提供文件，请点击“下载所选文件”。')
            elif entries:
                self.status_var.set('请选择一个文件并开始下载。')
            else:
                self.status_var.set('服务端目录中没有可下载的文件。')
            self._refresh_controls()

        add_batch(0)

    def _process_events(self):
        self._event_job = None
        if self._closing:
            return
        for _ in range(100):
            try:
                session, kind, value = self.events.get_nowait()
            except queue.Empty:
                break
            if session is self.session:
                self._handle_event(session, kind, value)
        self._event_job = self.root.after(40, self._process_events)

    def _handle_event(self, session, kind, value):
        if self.state == 'cancelling' and kind != 'closed':
            return
        if kind == 'connected':
            self.state = 'waiting'
            self.status_var.set('已连接，正在等待服务端文件信息。')
            self._log('已连接到服务端。')
        elif kind == 'files':
            self._populate(session, value, 'directory')
        elif kind == 'selection_error':
            self.state = 'directory'
            self.status_var.set('文件不可用，请重新选择。')
            self._log(f'选择失败：{value}')
        elif kind == 'offer':
            description, path, size = value
            self.offer = (description, path, size)
            self._log(description)
            if self.mode == 'directory':
                row = next((row for row, name in self.file_rows.items() if name == path.name), None)
                if row is not None:
                    self.file_tree.set(row, 'size', f'{size:,}')
                self.state = 'downloading'
                self.status_var.set(f'正在下载：{path.name}')
                session.send('request')
            else:
                self._populate(session, [{'name': path.name, 'size': size}], 'single')
        elif kind == 'message':
            self._log(f'对方：{value}')
        elif kind == 'progress':
            received, total = value
            self.progress_var.set(received * 100 / total if total else 0)
            self.progress_text.set(f'{received:,} / {total:,} 字节')
            if received == total:
                self.status_var.set('文件已接收，正在校验和保存。')
        elif kind == 'finished':
            path, size = value
            self.state = 'finished'
            self.progress_var.set(100)
            self.progress_text.set(f'{size:,} / {size:,} 字节')
            self.status_var.set(f'下载并校验成功：{path}')
            self._log(f'已保存：{path}')
        elif kind == 'warning':
            self._log(f'提示：{value}')
        elif kind == 'command_error':
            action, message = value
            self._log(f'操作失败：{message}')
            self.status_var.set(f'操作失败：{message}')
            if action == 'select' and self.state == 'preparing':
                self.state = 'directory'
            elif action == 'request' and self.state == 'downloading':
                self.state = 'error'
        elif kind == 'error':
            self.state = 'error'
            self.status_var.set(f'连接或下载失败：{value}')
            self._log(f'失败：{value}')
        elif kind == 'closed':
            finished, warnings, failure = value
            if self.state == 'cancelling':
                if finished is not None:
                    path, size = finished
                    self.progress_var.set(100)
                    self.progress_text.set(f'{size:,} / {size:,} 字节')
                    self.status_var.set(f'文件已在断开前校验并保存：{path}')
                    self._log(f'已保存：{path}')
                else:
                    self.status_var.set('已断开连接，未完成的文件可能保留为 .part。')
                    if failure and '.part' in failure:
                        self._log(f'未完成的文件：{failure}')
                for warning in warnings:
                    self._log(f'提示：{warning}')
            elif self.state not in ('finished', 'error'):
                self.status_var.set('连接已关闭。')
            self.session = None
            self.state = 'disconnected'
            self._log('连接已关闭。')
        self._refresh_controls()

    def close(self):
        self._closing = True
        for job in (self._event_job, self._list_job):
            if job is not None:
                self.root.after_cancel(job)
        if self.session is not None:
            self.session.stop()
        self.chat_tab.close()
        self.root.destroy()


def main():
    root = tk.Tk()
    DownloadApp(root)
    root.mainloop()


if __name__ == '__main__':
    main()
