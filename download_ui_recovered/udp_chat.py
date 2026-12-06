import ipaddress
import queue
import socket
import sys
import threading


MAX_MESSAGE_BYTES = 1024


def _validate_address(host, port, *, allow_zero):
    if not isinstance(host, str):
        raise ValueError('IP 地址必须是数字 IPv4 地址')
    try:
        ipaddress.IPv4Address(host)
    except ValueError as exc:
        raise ValueError('IP 地址必须是数字 IPv4 地址') from exc
    if (not isinstance(port, int) or isinstance(port, bool)
            or not (0 if allow_zero else 1) <= port <= 65535):
        raise ValueError('端口超出有效范围')


class UdpChatSession:
    def __init__(self, events, host, port):
        _validate_address(host, port, allow_zero=True)
        self.events = events
        self.host = host
        self.port = port
        self.messages = queue.Queue(maxsize=256)
        self.cancelled = threading.Event()
        self.done = threading.Event()
        self._commands = queue.Queue(maxsize=32)
        self._state_lock = threading.Lock()
        self._notice_lock = threading.Lock()
        self._notices = {}
        self._started = False
        self._bound = False
        self._thread = None

    def start(self):
        with self._state_lock:
            if self._started:
                raise RuntimeError('UDP 会话已经启动')
            self._thread = threading.Thread(target=self._run, daemon=True)
            self._started = True
            try:
                self._thread.start()
            except Exception:
                self._started = False
                self._thread = None
                raise

    def send(self, text, peer):
        if not isinstance(text, str) or not text:
            raise ValueError('消息不能为空')
        try:
            data = text.encode('utf-8')
        except UnicodeEncodeError as exc:
            raise ValueError('消息必须是有效的 UTF-8 文本') from exc
        if len(data) > MAX_MESSAGE_BYTES:
            raise ValueError('消息超过 1024 字节')
        if not isinstance(peer, tuple) or len(peer) != 2:
            raise ValueError('目标地址必须包含 IPv4 地址和端口')
        _validate_address(peer[0], peer[1], allow_zero=False)
        with self._state_lock:
            if not self._bound or self.cancelled.is_set() or self.done.is_set():
                raise RuntimeError('UDP 会话尚未就绪或已经停止')
            try:
                self._commands.put_nowait((data, text, peer))
            except queue.Full as exc:
                raise RuntimeError('UDP 发送队列已满') from exc

    def stop(self):
        with self._state_lock:
            self.cancelled.set()

    def take_notices(self):
        with self._notice_lock:
            notices = self._notices
            self._notices = {}
        return notices

    def _notice(self, kind):
        with self._notice_lock:
            self._notices[kind] = self._notices.get(kind, 0) + 1

    def _notice_socket_error(self, exc):
        error_code = getattr(exc, 'winerror', None)
        if error_code == 10040 or exc.errno == 10040:
            self._notice('oversized')
            return True
        if (isinstance(exc, ConnectionResetError)
                or error_code == 10054 or exc.errno == 10054):
            self._notice('unreachable')
            return True
        return False

    def _run(self):
        sock = None
        try:
            if self.cancelled.is_set():
                return
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            if sys.platform == 'win32' and hasattr(socket, 'SO_EXCLUSIVEADDRUSE'):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            if self.cancelled.is_set():
                return
            sock.bind((self.host, self.port))
            if self.cancelled.is_set():
                return
            sock.settimeout(0.1)
            address = sock.getsockname()
            with self._state_lock:
                if self.cancelled.is_set():
                    return
                self._bound = True
                self.events.put_nowait((self, 'bound', address))

            while not self.cancelled.is_set():
                for _ in range(32):
                    if self.cancelled.is_set():
                        break
                    try:
                        data, text, peer = self._commands.get_nowait()
                    except queue.Empty:
                        break
                    try:
                        if sock.sendto(data, peer) != len(data):
                            raise OSError('发送的数据长度不完整')
                    except OSError as exc:
                        self.events.put_nowait((
                            self, 'send_error', (text, peer, str(exc) or type(exc).__name__)))
                    else:
                        self.events.put_nowait((self, 'sent', (text, peer)))

                if self.cancelled.is_set():
                    break
                try:
                    data, source = sock.recvfrom(65535)
                except socket.timeout:
                    continue
                except OSError as exc:
                    if self.cancelled.is_set():
                        break
                    if self._notice_socket_error(exc):
                        # Repeated socket errors must not spin the worker.
                        self.cancelled.wait(0.01)
                        continue
                    raise

                if len(data) > MAX_MESSAGE_BYTES:
                    self._notice('oversized')
                    continue
                try:
                    text = data.decode('utf-8')
                except UnicodeDecodeError:
                    self._notice('invalid_utf8')
                    continue
                try:
                    self.messages.put_nowait((text, source))
                except queue.Full:
                    self._notice('dropped')
        except Exception as exc:
            with self._state_lock:
                self._bound = False
                if not self.cancelled.is_set():
                    self.events.put_nowait((self, 'error', str(exc) or type(exc).__name__))
        finally:
            with self._state_lock:
                self._bound = False
            try:
                if sock is not None:
                    sock.close()
            finally:
                self.done.set()
                self.events.put_nowait((self, 'closed', None))
