import argparse
import hashlib
import os
import socket
import sys
import tempfile
import threading
from pathlib import Path

import transfer_protocol as wire


class DownloadClient:
    def __init__(self, output_dir='.', *, local_host='', local_port=0):
        self.output_dir = Path(output_dir)
        if not self.output_dir.is_dir():
            raise ValueError('下载目录不存在或不是目录')
        self.local_address = (local_host, local_port)
        self._socket = None
        self._framed = None
        self._closed = threading.Event()
        self._receiving = threading.Lock()
        self._state_lock = threading.Lock()
        self._commit_lock = threading.Lock()
        self._initial_done = threading.Event()
        self._failure = None
        self._files = None
        self._selected_filename = None
        self._selection_pending = False
        self._offer_received = False
        self._offer_pending = False
        self._download_requested = False
        self._download_done = threading.Event()
        self._download_done.set()

    def connect(self, host, port, *, timeout=10):
        if self._socket is not None or self._receiving.locked():
            raise RuntimeError('已有连接或接收任务尚未结束')
        with self._state_lock:
            self._files = None
            self._selected_filename = None
            self._selection_pending = False
            self._offer_received = False
            self._offer_pending = False
            self._download_requested = False
            self._download_done.set()
        with self._commit_lock:
            self._closed.clear()
            self._failure = None
        self._initial_done.clear()
        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            conn.settimeout(timeout)
            conn.bind(self.local_address)
            conn.connect((host, port))
            wire.client_handshake(conn)
            conn.settimeout(None)
        except BaseException:
            conn.close()
            raise
        self._socket = conn
        self._framed = wire.FramedConnection(conn)

    def send_message(self, text):
        framed = self._framed
        if framed is None:
            raise RuntimeError('尚未连接或连接已关闭')
        framed.send(wire.MESSAGE, text.encode('utf-8'))

    def select_file(self, name):
        framed = self._framed
        if framed is None:
            raise RuntimeError('尚未连接或连接已关闭')
        payload = wire.encode_selection(name)
        with self._state_lock:
            if self._files is None:
                raise RuntimeError('尚未收到服务端文件列表')
            if self._selection_pending or self._offer_pending or self._offer_received:
                raise RuntimeError('已有文件正在选择或下载')
            if name not in self._files:
                raise ValueError('文件不在服务端提供的列表中')
            self._selection_pending = True
            self._selected_filename = name
            self._download_done.clear()
            try:
                framed.send(wire.SELECT, payload)
            except BaseException:
                self._selection_pending = False
                self._selected_filename = None
                self._download_done.set()
                raise

    def request_download(self):
        framed = self._framed
        if framed is None:
            raise RuntimeError('尚未连接或连接已关闭')
        with self._state_lock:
            if not self._offer_pending or self._download_requested:
                raise RuntimeError('当前没有可请求的文件')
            self._download_requested = True
            self._download_done.clear()
            try:
                framed.send(wire.REQUEST)
            except BaseException:
                self._download_requested = False
                self._download_done.set()
                raise

    def events(self):
        framed = self._framed
        if framed is None:
            raise RuntimeError('尚未连接或连接已关闭')
        if not self._receiving.acquire(blocking=False):
            raise RuntimeError('已有接收任务正在运行')
        try:
            while not self._closed.is_set():
                frame = framed.receive()
                if frame is None:
                    with self._state_lock:
                        selecting = self._selection_pending
                    if not self._closed.is_set():
                        if selecting:
                            raise wire.ProtocolError('选择文件期间连接已关闭')
                        if not self._initial_done.is_set():
                            raise wire.ProtocolError('收到服务端初始响应前连接已关闭')
                    return
                kind, payload = frame
                if kind == wire.MESSAGE:
                    message = payload.decode('utf-8')
                    self._initial_done.set()
                    yield 'message', message
                elif kind == wire.FILE_LIST:
                    files = wire.decode_file_list(payload)
                    with self._state_lock:
                        if self._files is not None or self._offer_received:
                            raise wire.ProtocolError('收到不符合当前状态的文件列表')
                        self._files = {item['name']: item['size'] for item in files}
                    self._initial_done.set()
                    yield 'files', files
                elif kind == wire.SELECTION_ERROR:
                    message = payload.decode('utf-8')
                    with self._state_lock:
                        if not self._selection_pending:
                            raise wire.ProtocolError('未选择文件却收到选择失败消息')
                        self._selection_pending = False
                        self._selected_filename = None
                    yield 'selection_error', message
                    with self._state_lock:
                        if not self._selection_pending and not self._download_requested:
                            self._download_done.set()
                elif kind == wire.OFFER:
                    info = wire.decode_offer(payload)
                    path = self.output_dir / info['name']
                    with self._state_lock:
                        if self._offer_received:
                            raise wire.ProtocolError('重复收到文件信息')
                        if self._files is not None and (
                            not self._selection_pending or self._selected_filename != info['name']
                        ):
                            raise wire.ProtocolError('服务端提供的文件与选择不一致')
                        self._selection_pending = False
                        self._offer_received = True
                        self._offer_pending = True
                        self._download_requested = False
                    self._initial_done.set()
                    description = (f"文件名：{info['name']} 大小：{info['size']} 字节 "
                                   f"SHA-256：{info['sha256']}")
                    yield 'upload', None
                    yield 'offer', (description, path, info['size'])
                    with self._state_lock:
                        if not self._download_requested:
                            self._download_done.set()
                    if not (yield from self._receive_file(framed, info, path)):
                        return
                    self._download_done.set()
                elif kind == wire.ERROR:
                    raise wire.ProtocolError(payload.decode('utf-8'))
                else:
                    raise wire.ProtocolError('收到不符合当前状态的消息')
        except (OSError, ValueError, RuntimeError) as exc:
            with self._commit_lock:
                if not self._closed.is_set():
                    self._failure = exc
            raise
        finally:
            with self._state_lock:
                self._selection_pending = False
                self._selected_filename = None
                self._offer_pending = False
                self._download_requested = False
            self.close()
            self._receiving.release()
            self._download_done.set()
            self._initial_done.set()

    def _receive_file(self, framed, info, path):
        if self._closed.is_set():
            raise ConnectionAbortedError('下载被本地中止')
        if os.path.lexists(path):
            raise FileExistsError(f'目标文件已存在：{path}')
        received = 0
        digest = hashlib.sha256()
        target = None
        part_path = None

        def save_partial(data):
            nonlocal target, part_path
            if target is None:
                target = tempfile.NamedTemporaryFile(mode='wb', prefix='.download-', suffix='.part',
                                                     dir=self.output_dir, delete=False)
                part_path = Path(target.name)
            target.write(data)

        try:
            while True:
                try:
                    frame = framed.receive()
                except wire.IncompleteFrame as exc:
                    with self._state_lock:
                        requested = self._download_requested
                    if (requested and exc.kind == wire.DATA and len(exc.partial) <= wire.CHUNK_SIZE
                            and received + len(exc.partial) <= info['size']):
                        save_partial(exc.partial)
                    raise
                if self._closed.is_set():
                    raise ConnectionAbortedError('下载被本地中止')
                if frame is None:
                    raise wire.ProtocolError('文件尚未校验完成，对方已断开连接')
                kind, payload = frame
                if kind == wire.MESSAGE:
                    yield 'message', payload.decode('utf-8')
                    continue
                if kind == wire.ERROR:
                    raise wire.ProtocolError(payload.decode('utf-8'))
                if kind not in (wire.DATA, wire.FINISH):
                    raise wire.ProtocolError('文件传输期间收到不符合状态的消息')
                with self._state_lock:
                    requested = self._download_requested
                if not requested:
                    raise wire.ProtocolError('尚未请求下载，对方已发送文件')
                if kind == wire.DATA:
                    if not payload or len(payload) > wire.CHUNK_SIZE:
                        raise wire.ProtocolError('文件数据块长度无效')
                    if received + len(payload) > info['size']:
                        raise wire.ProtocolError('接收字节数超过声明的文件大小')
                    save_partial(payload)
                    digest.update(payload)
                    received += len(payload)
                    yield 'progress', (received, info['size'])
                    continue
                if payload:
                    raise wire.ProtocolError('文件结束消息格式无效')
                if received != info['size']:
                    raise wire.ProtocolError(f"文件大小不匹配：声明 {info['size']} 字节，收到 {received} 字节")
                if digest.hexdigest() != info['sha256']:
                    raise wire.ProtocolError('文件 SHA-256 校验失败')
                if target is None:
                    target = tempfile.NamedTemporaryFile(mode='wb', prefix='.download-', suffix='.part',
                                                         dir=self.output_dir, delete=False)
                    part_path = Path(target.name)
                target.flush()
                os.fsync(target.fileno())
                target.close()
                target = None
                try:
                    with self._commit_lock:
                        if self._closed.is_set():
                            raise ConnectionAbortedError('下载被本地中止')
                        # POSIX rename can overwrite an existing destination; Windows rename cannot.
                        if os.name == 'nt':
                            os.rename(part_path, path)
                        else:
                            os.link(part_path, path)
                except OSError as exc:
                    raise OSError(f'文件保存操作未完成；临时文件保留在 {part_path}：{exc}') from exc
                cleanup_warning = None
                if os.name != 'nt':
                    try:
                        part_path.unlink()
                    except OSError as exc:
                        cleanup_warning = f'文件已保存，但临时文件未能删除：{part_path}：{exc}'
                part_path = None
                ack_error = None
                try:
                    framed.send(wire.ACK)
                except OSError as exc:
                    ack_error = exc
                with self._state_lock:
                    self._offer_pending = False
                    self._download_requested = False
                yield 'finished', (path, received)
                if cleanup_warning is not None:
                    yield 'warning', cleanup_warning
                if ack_error is not None:
                    yield 'warning', f'文件已校验保存，但无法向服务端确认：{ack_error}'
                    return False
                return True
        except (OSError, ValueError) as exc:
            if part_path is not None and os.path.lexists(part_path):
                raise wire.ProtocolError(f'{exc}；未完成的文件保留在 {part_path}') from exc
            raise
        finally:
            if target is not None:
                target.close()
            with self._state_lock:
                self._offer_pending = False
                self._download_requested = False

    def close(self):
        with self._commit_lock:
            self._closed.set()
            conn, self._socket = self._socket, None
            self._framed = None
        if conn is not None:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            conn.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description='使用可靠传输协议连接配套服务端，发送文本并接收文件。')
    parser.add_argument('host', help='配套服务端 IPv4 地址或主机名')
    parser.add_argument('port', type=int, help='配套服务端 TCP 端口')
    parser.add_argument('--local-host', default='', help='本地绑定地址，默认由系统选择')
    parser.add_argument('--local-port', type=int, default=0, help='本地绑定端口，默认由系统分配')
    parser.add_argument('--output-dir', default='.', help='下载目录，默认是当前目录')
    args = parser.parse_args(argv)

    try:
        client = DownloadClient(args.output_dir, local_host=args.local_host, local_port=args.local_port)
        client.connect(args.host, args.port)
    except (OSError, ValueError) as exc:
        print(f'连接失败：{exc}', file=sys.stderr)
        return 1

    finished = threading.Event()
    download_succeeded = threading.Event()
    stopping = threading.Event()
    errors = []
    errors_lock = threading.Lock()
    selected_from_input = False

    def report_receive_failure(exc):
        with errors_lock:
            if any(error is exc for error in errors):
                return
            errors.append(exc)
            print(f'\n接收失败：{exc}', file=sys.stderr, flush=True)

    def receive():
        last_reported = 0
        try:
            for kind, value in client.events():
                if kind == 'message':
                    print(f'\n对方：{value}', flush=True)
                elif kind == 'files':
                    print('\n服务端文件列表：', flush=True)
                    if value:
                        for item in value:
                            print(f"  {item['name']}  ({item['size']} 字节)", flush=True)
                        print('输入 /select 文件名 选择文件。', flush=True)
                    else:
                        print('  没有可下载的文件。', flush=True)
                elif kind == 'selection_error':
                    print(f'\n选择失败：{value}', flush=True)
                elif kind == 'upload':
                    print('\n对方准备发送文件。', flush=True)
                elif kind == 'offer':
                    info, _, _ = value
                    print(f'\n{info}\n输入 download 并按回车开始下载。', flush=True)
                elif kind == 'progress':
                    count, total = value
                    if count - last_reported >= 1024 * 1024:
                        print(f'已接收 {count}/{total} 字节。', flush=True)
                        last_reported = count
                elif kind == 'finished':
                    path, count = value
                    print(f'\n下载并校验成功：{path}，共 {count} 字节。', flush=True)
                    download_succeeded.set()
                elif kind == 'warning':
                    print(f'\n{value}', file=sys.stderr, flush=True)
        except (OSError, ValueError, RuntimeError) as exc:
            with client._commit_lock:
                failure = client._failure
            if failure is not None:
                report_receive_failure(failure)
            elif not stopping.is_set():
                report_receive_failure(exc)
        finally:
            finished.set()
            if not stopping.is_set():
                print('连接已关闭，按回车退出。', flush=True)

    receiver = threading.Thread(target=receive, daemon=True)
    print('已连接。输入文本后按回车发送；输入 /quit 退出。', flush=True)
    receiver.start()
    try:
        while not finished.is_set():
            text = input('> ')
            if finished.is_set() or text == '/quit':
                break
            if text.startswith('/select '):
                try:
                    client.select_file(text[len('/select '):])
                    selected_from_input = True
                except (RuntimeError, ValueError) as exc:
                    print(exc, flush=True)
            elif text == '/select':
                print('请输入 /select 文件名。', flush=True)
            elif text == 'download':
                try:
                    client.request_download()
                except RuntimeError as exc:
                    print(exc, flush=True)
            else:
                client.send_message(text)
    except EOFError:
        if not client._initial_done.wait(timeout=10):
            exc = TimeoutError('等待服务端初始响应超时')
            with errors_lock:
                errors.append(exc)
            print(f'接收失败：{exc}', file=sys.stderr, flush=True)
        if not client._download_done.is_set():
            print('输入已结束，等待当前下载完成；可按 Ctrl+C 中止。', flush=True)
            client._download_done.wait()
        if client._closed.is_set():
            finished.wait()
        with errors_lock:
            if selected_from_input and not download_succeeded.is_set() and not errors:
                errors.append(RuntimeError('输入已结束，所选文件尚未完成下载'))
                print('输入已结束，所选文件尚未完成下载。', file=sys.stderr)
    except KeyboardInterrupt:
        pass
    except (OSError, RuntimeError, ValueError) as exc:
        if not finished.is_set():
            with errors_lock:
                errors.append(exc)
            print(f'发送失败：{exc}', file=sys.stderr)
    finally:
        with client._commit_lock:
            stopping.set()
            client._closed.set()
        client.close()
        receiver.join(timeout=1)
        with client._commit_lock:
            failure = client._failure
        if failure is not None:
            report_receive_failure(failure)
    return 1 if errors else 0


if __name__ == '__main__':
    if sys.platform == 'win32':
        for stream in (sys.stdout, sys.stderr):
            if hasattr(stream, 'reconfigure'):
                try:
                    '发送下载'.encode(stream.encoding or 'utf-8')
                except UnicodeEncodeError:
                    stream.reconfigure(encoding='utf-8')
                else:
                    stream.reconfigure(errors='backslashreplace')
    raise SystemExit(main())
