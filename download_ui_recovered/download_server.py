import argparse
import hashlib
import os
import socket
import stat
import sys
from pathlib import Path

import transfer_protocol as wire


def fingerprint(source):
    digest = hashlib.sha256()
    size = 0
    while block := source.read(wire.CHUNK_SIZE):
        digest.update(block)
        size += len(block)
    source.seek(0)
    return size, digest.hexdigest()


def _has_reparse_point(metadata):
    return bool(getattr(metadata, 'st_file_attributes', 0) & 0x400)


def _source_unchanged(path, source, initial, *, reject_links=False):
    try:
        current = os.fstat(source.fileno())
        visible = path.lstat() if reject_links else path.stat()
    except OSError:
        return False
    fields = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns', 'st_ctime_ns')
    return ((not reject_links or (stat.S_ISREG(visible.st_mode) and not _has_reparse_point(visible)
                                 and initial.st_ino != 0))
            and all(getattr(current, field) == getattr(initial, field) for field in fields)
            and (visible.st_dev, visible.st_ino) == (initial.st_dev, initial.st_ino))


def _directory_unchanged(directory, initial):
    try:
        current = directory.lstat()
    except OSError:
        return False
    return (stat.S_ISDIR(current.st_mode) and not _has_reparse_point(current) and initial.st_ino != 0
            and (current.st_dev, current.st_ino) == (initial.st_dev, initial.st_ino))


def list_files(directory):
    entries = []
    identities = {}
    with os.scandir(directory) as items:
        for item in items:
            try:
                metadata = os.stat(item.path, follow_symlinks=False)
                if not stat.S_ISREG(metadata.st_mode) or _has_reparse_point(metadata):
                    continue
                wire.encode_selection(item.name)
                wire.validate_size(metadata.st_size)
            except (OSError, ValueError):
                continue
            if metadata.st_ino == 0:
                raise OSError('无法安全验证共享文件的身份')
            entries.append({'name': item.name, 'size': metadata.st_size})
            identities[item.name] = (metadata.st_dev, metadata.st_ino)
            if len(entries) > wire.MAX_FILE_LIST_ENTRIES:
                raise wire.ProtocolError('文件列表超过允许的条目数')
    return sorted(entries, key=lambda item: item['name']), identities


def _prepare_source(path, *, directory=None, directory_stat=None, expected_identity=None):
    if directory is None:
        source = path.open('rb')
    else:
        before = path.lstat()
        if (not stat.S_ISREG(before.st_mode) or _has_reparse_point(before) or before.st_ino == 0
                or (before.st_dev, before.st_ino) != expected_identity
                or not _directory_unchanged(directory, directory_stat)):
            raise OSError('文件不可用或不是普通文件')
        flags = (os.O_RDONLY | getattr(os, 'O_BINARY', 0) | getattr(os, 'O_NOFOLLOW', 0)
                 | getattr(os, 'O_NONBLOCK', 0))
        fd = os.open(path, flags)
        try:
            source = os.fdopen(fd, 'rb')
        except BaseException:
            os.close(fd)
            raise
    try:
        initial = os.fstat(source.fileno())
        if not stat.S_ISREG(initial.st_mode):
            raise ValueError('源文件不是普通文件')
        if directory is not None and (
            (before.st_dev, before.st_ino) != (initial.st_dev, initial.st_ino)
            or not _directory_unchanged(directory, directory_stat)
            or not _source_unchanged(path, source, initial, reject_links=True)
        ):
            raise OSError('文件或共享目录已被替换')
        size, expected_hash = fingerprint(source)
        if (size != initial.st_size
                or not _source_unchanged(path, source, initial, reject_links=directory is not None)
                or (directory is not None and not _directory_unchanged(directory, directory_stat))):
            raise OSError('源文件在读取期间发生变化')
        return source, initial, size, expected_hash
    except BaseException:
        source.close()
        raise


def _text(frame, report):
    text = frame.decode('utf-8')
    if report is not None:
        report(text)
    return text


def _choose_source(framed, directory, directory_stat, report):
    entries, available = list_files(directory)
    if not _directory_unchanged(directory, directory_stat):
        raise OSError('共享目录已被替换')
    framed.send(wire.FILE_LIST, wire.encode_file_list(entries))
    while True:
        frame = framed.receive()
        if frame is None:
            return None
        kind, payload = frame
        if kind == wire.MESSAGE:
            _text(payload, report)
            framed.send(wire.MESSAGE, payload)
        elif kind == wire.SELECT:
            try:
                name = wire.decode_selection(payload)
                if name not in available:
                    raise ValueError('文件不在已提供的列表中')
                path = directory / name
                source, initial, size, digest = _prepare_source(
                    path, directory=directory, directory_stat=directory_stat, expected_identity=available[name])
            except (OSError, ValueError):
                framed.send(wire.SELECTION_ERROR, '文件不可用，请重新选择列表中的文件'.encode('utf-8'))
                continue
            return path, source, initial, size, digest
        else:
            raise wire.ProtocolError('等待选择文件时收到不符合状态的消息')


def serve_connection(conn, source_path, *, report=None, timeout=10):
    conn.settimeout(timeout)
    wire.server_handshake(conn)
    conn.settimeout(None)
    framed = wire.FramedConnection(conn)
    source_path = Path(source_path)
    directory = None
    directory_stat = None
    if source_path.is_dir():
        try:
            directory = source_path.resolve(strict=True)
            directory_stat = directory.lstat()
            selected = _choose_source(framed, directory, directory_stat, report)
        except (OSError, ValueError) as exc:
            framed.send(wire.ERROR, f'无法读取文件列表：{exc}'.encode('utf-8'))
            return False
        if selected is None:
            return False
        source_path, source, initial, size, expected_hash = selected
    else:
        try:
            source, initial, size, expected_hash = _prepare_source(source_path)
        except (OSError, ValueError) as exc:
            framed.send(wire.ERROR, f'无法读取源文件：{exc}'.encode('utf-8'))
            return False
    with source:
        offer = {'name': source_path.name, 'size': size, 'sha256': expected_hash}
        framed.send(wire.OFFER, wire.encode_offer(offer))

        while True:
            frame = framed.receive()
            if frame is None:
                return False
            kind, payload = frame
            if kind == wire.MESSAGE:
                _text(payload, report)
                framed.send(wire.MESSAGE, payload)
            elif kind == wire.REQUEST and not payload:
                break
            else:
                raise wire.ProtocolError('等待下载请求时收到不符合状态的消息')

        if (not _source_unchanged(source_path, source, initial, reject_links=directory is not None)
                or (directory is not None and not _directory_unchanged(directory, directory_stat))):
            framed.send(wire.ERROR, '源文件在传输过程中发生变化'.encode('utf-8'))
            return False
        sent = 0
        digest = hashlib.sha256()
        while block := source.read(wire.CHUNK_SIZE):
            if sent + len(block) > size:
                framed.send(wire.ERROR, '源文件在传输过程中发生变化'.encode('utf-8'))
                return False
            framed.send(wire.DATA, block)
            digest.update(block)
            sent += len(block)
        if (sent != size or digest.hexdigest() != expected_hash
                or not _source_unchanged(source_path, source, initial, reject_links=directory is not None)
                or (directory is not None and not _directory_unchanged(directory, directory_stat))):
            framed.send(wire.ERROR, '源文件在传输过程中发生变化'.encode('utf-8'))
            return False
        framed.send(wire.FINISH)

        while True:
            frame = framed.receive()
            if frame is None:
                return False
            kind, payload = frame
            if kind == wire.ACK and not payload:
                return True
            if kind == wire.MESSAGE:
                _text(payload, report)
                framed.send(wire.MESSAGE, payload)
            else:
                raise wire.ProtocolError('等待客户端确认时收到不符合状态的消息')


def main(argv=None):
    parser = argparse.ArgumentParser(description='提供单个文件或目录，供可靠传输客户端选择下载。')
    parser.add_argument('path', nargs='?', default='.', help='共享文件或目录，默认是当前目录')
    parser.add_argument('--host', default='127.0.0.1', help='监听地址，默认为本机')
    parser.add_argument('--port', type=int, default=9081, help='监听端口，默认 9081')
    args = parser.parse_args(argv)
    source = Path(args.path)
    if not source.is_file() and not source.is_dir():
        print('共享路径不存在或不是普通文件、目录。', file=sys.stderr)
        return 1

    if args.host != '127.0.0.1':
        print('注意：协议未加密且没有身份认证，请仅在可信网络使用。', file=sys.stderr, flush=True)

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind((args.host, args.port))
            listener.listen(1)
            host, port = listener.getsockname()
            print(f'正在监听 {host}:{port}，等待一个客户端。', flush=True)
            conn, address = listener.accept()
            with conn:
                print(f'客户端已连接：{address[0]}:{address[1]}', flush=True)
                success = serve_connection(conn, source, report=lambda text: print(f'客户端：{text}', flush=True))
        if success:
            print('客户端已确认文件校验成功。', flush=True)
            return 0
        print('未收到成功确认，客户端可能未完成下载。', file=sys.stderr, flush=True)
        return 1
    except (OSError, ValueError) as exc:
        print(f'传输失败：{exc}', file=sys.stderr, flush=True)
        return 1
    except KeyboardInterrupt:
        return 130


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
