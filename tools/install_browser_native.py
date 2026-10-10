#!/usr/bin/env python3
"""Register only Trove's per-user Chrome Native Messaging manifest."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import uuid


HOST = "com.everglow.trove.browser"
DESCRIPTION = "Trove browser capture native messaging host"
MANIFEST_NAME = HOST + ".json"
MAX_MANIFEST_BYTES = 16384


class RegistrationError(ValueError):
    """A fixed, non-secret diagnostic for a rejected registration."""


def absolute_path(value):
    text = os.fspath(value)
    path = Path(text)
    if not path.is_absolute() or ".." in path.parts or "\0" in text:
        raise RegistrationError("路径必须为不含上级跳转的绝对路径")
    if "target" in path.parts:
        raise RegistrationError("请使用已固定的 runtime 路径，不能使用构建 target 路径")
    return path


def default_registration_directory():
    if sys.platform == "darwin":
        return Path.home() / "Library/Application Support/Google/Chrome/NativeMessagingHosts"
    # Enable the Linux default only after its official location has been verified.
    # An explicit directory remains available for isolated filesystem contracts.
    raise RegistrationError("此平台的默认注册目录尚未启用，请明确指定 --registration-directory")


def checked_directory(path, *, create=False):
    for current in [*reversed(path.parents), path]:
        try:
            info = current.lstat()
        except FileNotFoundError:
            if not create:
                raise RegistrationError("路径的父目录不存在") from None
            current.mkdir(mode=0o700)
            info = current.lstat()
        trusted_sticky = info.st_uid == 0 and info.st_mode & stat.S_ISVTX
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.getuid())
                or info.st_mode & 0o022 and not trusted_sticky):
            raise RegistrationError("目录必须为安全的非符号链接目录")
    if create and (info.st_uid != os.getuid() or info.st_mode & 0o022):
        raise RegistrationError("注册目录必须属于当前用户且不可由其他用户写入")


def stamp(info):
    return (info.st_dev, info.st_ino, info.st_uid, info.st_gid, info.st_mode,
            info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def checked_file(info, *, binary=False):
    owners = (0, os.getuid()) if binary else (os.getuid(),)
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid not in owners
            or info.st_mode & (0o022 | stat.S_ISUID | stat.S_ISGID)):
        raise RegistrationError("文件必须为归属明确、不可由其他用户写入的普通单链接文件")


def receipt(path, data):
    return dict(path=str(path), bytes=len(data), sha256=hashlib.sha256(data).hexdigest())


def binary_receipt(path):
    checked_directory(path.parent)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        checked_file(before, binary=True)
        if not before.st_mode & 0o111 or not os.access(path, os.X_OK):
            raise RegistrationError("native binary 必须可执行")
        digest = hashlib.sha256()
        size = 0
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
        if size != before.st_size or stamp(before) != stamp(os.fstat(stream.fileno())):
            raise RegistrationError("native binary 在读取期间发生变化")
    if stamp(before) != stamp(path.lstat()):
        raise RegistrationError("native binary 路径发生变化")
    return dict(path=str(path), bytes=size, sha256=digest.hexdigest()), stamp(before)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise RegistrationError("已有 manifest 包含重复字段")
        result[key] = value
    return result


def read_manifest(path):
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        checked_file(before)
        if before.st_size > MAX_MANIFEST_BYTES:
            raise RegistrationError("已有 manifest 超出大小边界")
        raw = stream.read(MAX_MANIFEST_BYTES + 1)
        if len(raw) != before.st_size or stamp(before) != stamp(os.fstat(stream.fileno())):
            raise RegistrationError("已有 manifest 在读取期间发生变化")
    if stamp(before) != stamp(path.lstat()):
        raise RegistrationError("已有 manifest 路径发生变化")
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise RegistrationError("已有 manifest 不是有效 JSON") from None
    if (type(value) is not dict or set(value) != {"name", "description", "path", "type", "allowed_origins"}
            or value["name"] != HOST or value["description"] != DESCRIPTION or value["type"] != "stdio"
            or type(value["path"]) is not str or type(value["allowed_origins"]) is not list
            or len(value["allowed_origins"]) != 1 or type(value["allowed_origins"][0]) is not str
            or re.fullmatch(r"chrome-extension://[a-p]{32}/", value["allowed_origins"][0]) is None):
        raise RegistrationError("拒绝覆盖未知应用或格式不符的 manifest")
    absolute_path(value["path"])
    return value, raw, stamp(before)


def publish(path, raw, *, previous=None):
    """Publish complete 0600 bytes; create-new never replaces another directory entry."""
    descriptor, temporary = tempfile.mkstemp(prefix="." + HOST + "-", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        if previous is None:
            os.link(temporary, path, follow_symlinks=False)
        else:
            if read_manifest(path) != previous:
                raise RegistrationError("已有 manifest 在更新前发生变化")
            os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def install(binary, extension_id, registration_directory=None):
    if not isinstance(extension_id, str) or re.fullmatch(r"[a-p]{32}", extension_id) is None:
        raise RegistrationError("extension-id 必须精确为 32 位 a-p 小写字母")
    binary = absolute_path(binary)
    binary_ref, binary_stamp = binary_receipt(binary)
    directory = absolute_path(registration_directory if registration_directory is not None
                              else default_registration_directory())
    checked_directory(directory, create=True)
    path = directory / MANIFEST_NAME
    value = dict(name=HOST, description=DESCRIPTION, path=str(binary), type="stdio",
                 allowed_origins=["chrome-extension://" + extension_id + "/"])
    raw = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    previous = read_manifest(path)
    if stamp(binary.lstat()) != binary_stamp:
        raise RegistrationError("native binary 在注册前发生变化")
    if previous is not None and previous[0] == value and stat.S_IMODE(previous[2][4]) == 0o600:
        return dict(binary=binary_ref, manifest=receipt(path, previous[1]), preimage=None, same=True, updated=False)
    preimage = None
    if previous is not None:
        backup = directory / ("." + MANIFEST_NAME + ".preimage-" + uuid.uuid4().hex + ".bak")
        publish(backup, previous[1])
        preimage = receipt(backup, previous[1])
    publish(path, raw, previous=previous)
    return dict(binary=binary_ref, manifest=receipt(path, raw), preimage=preimage, same=False, updated=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description="为当前用户注册 Trove Chrome Native Messaging host", allow_abbrev=False)
    parser.add_argument("--binary", required=True, help="主方已固定的可执行 native binary 绝对路径（不能使用 target）")
    parser.add_argument("--extension-id", required=True, help="扩展的精确 32 位 a-p ID")
    parser.add_argument("--registration-directory", help="显式注册目录绝对路径；本地合同请使用临时目录")
    args = parser.parse_args(argv)
    try:
        report = install(args.binary, args.extension_id, args.registration_directory)
    except RegistrationError as error:
        print("注册失败：" + str(error), file=sys.stderr)
        return 1
    except OSError:
        print("注册失败：文件系统操作被拒绝或输入已变化", file=sys.stderr)
        return 1
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
