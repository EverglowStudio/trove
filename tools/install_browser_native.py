#!/usr/bin/env python3
"""Register Trove's Chrome host and bind its Catalog to a selected Mac mount."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import plistlib
import re
import stat
import sys
import tempfile
from uuid_v7 import uuidv7


HOST = "com.everglow.trove.browser"
DESCRIPTION = "Trove browser capture native messaging host"
MANIFEST_NAME = HOST + ".json"
MAX_MANIFEST_BYTES = 16384
MAX_CONFIG_BYTES = 32 * 1024
MOUNT_LABEL = "com.everglowstudio.trove.filestore-mount"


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


def checked_directory(path, *, create=False, optional=False, trusted=False):
    for current in [*reversed(path.parents), path]:
        try:
            info = current.lstat()
        except FileNotFoundError:
            if optional:
                return False
            if not create:
                raise RegistrationError("路径的父目录不存在") from None
            current.mkdir(mode=0o700)
            info = current.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.getuid()):
            raise RegistrationError("目录必须为归属明确的非符号链接目录")
        if trusted and info.st_mode & 0o022 and not (info.st_uid == 0 and info.st_mode & stat.S_ISVTX):
            raise RegistrationError("绑定配置的目录不能允许其他用户写入")
    if create and info.st_uid != os.getuid():
        raise RegistrationError("注册目录必须属于当前用户")
    return True


def stamp(info):
    return (info.st_dev, info.st_ino, info.st_uid, info.st_gid, info.st_mode,
            info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def checked_file(info, *, binary=False):
    owners = (0, os.getuid()) if binary else (os.getuid(),)
    # Numeric access modes are not publication identity. Retain ownership,
    # file/link identity and reject execution with set-user/group-ID semantics.
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid not in owners
            or info.st_mode & (stat.S_ISUID | stat.S_ISGID)):
        raise RegistrationError("文件必须为归属明确、无set-ID语义的普通单链接文件")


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


class UniqueFields(dict):
    """Reject ambiguous keys in both plist and JSON input."""

    def __init__(self, pairs=()):
        super().__init__()
        for key, value in pairs:
            self[key] = value

    def __setitem__(self, key, value):
        if key in self:
            raise RegistrationError("配置文件包含重复字段")
        super().__setitem__(key, value)


def read_file(path, limit, *, optional=False, forbidden=0):
    if not checked_directory(path.parent, optional=optional, trusted=bool(forbidden)):
        return None
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        if optional:
            return None
        raise RegistrationError("缺少绑定所需的配置文件") from None
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        checked_file(before)
        if before.st_size > limit or before.st_mode & forbidden:
            raise RegistrationError("配置文件权限或大小不符合要求")
        raw = stream.read(limit + 1)
        if len(raw) != before.st_size or stamp(before) != stamp(os.fstat(stream.fileno())):
            raise RegistrationError("配置文件在读取期间发生变化")
    if stamp(before) != stamp(path.lstat()):
        raise RegistrationError("配置文件路径发生变化")
    return raw, stamp(before)


def json_object(raw):
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=UniqueFields)
    except (ValueError, RecursionError):
        raise RegistrationError("配置文件不是有效 JSON") from None
    if not isinstance(value, dict):
        raise RegistrationError("配置文件必须是 JSON 对象")
    return value


def read_manifest(path):
    previous = read_file(path, MAX_MANIFEST_BYTES, optional=True)
    if previous is None:
        return None
    raw, identity = previous
    value = json_object(raw)
    if (set(value) != {"name", "description", "path", "type", "allowed_origins"}
            or value["name"] != HOST or value["description"] != DESCRIPTION or value["type"] != "stdio"
            or type(value["path"]) is not str or type(value["allowed_origins"]) is not list
            or len(value["allowed_origins"]) != 1 or type(value["allowed_origins"][0]) is not str
            or re.fullmatch(r"chrome-extension://[a-p]{32}/", value["allowed_origins"][0]) is None):
        raise RegistrationError("拒绝覆盖未知应用或格式不符的 manifest")
    absolute_path(value["path"])
    return value, raw, identity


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


def mount_arguments(path, native, *, optional):
    source = read_file(path, 128 * 1024, optional=optional, forbidden=0o022)
    if source is None:
        return None
    try:
        agent = plistlib.loads(source[0], dict_type=UniqueFields)
    except Exception:
        raise RegistrationError("无法解析 LaunchAgent") from None
    argv = agent.get("ProgramArguments") if isinstance(agent, dict) else None
    if (not isinstance(argv, list) or not argv or not all(isinstance(s, str) and s for s in argv)
            or agent.get("Label") != MOUNT_LABEL or "Program" in agent
            or absolute_path(argv[0]).name != "trove-daemon"):
        raise RegistrationError("需要标准 Trove 挂载 LaunchAgent")
    env = agent.get("EnvironmentVariables", {})
    if (not isinstance(env, dict) or env.get("HOME", str(Path.home())) != str(Path.home())
            or env.get("TROVE_BROWSER_NATIVE_DIR", str(native)) != str(native)):
        raise RegistrationError("LaunchAgent 的 native 目录与默认安装不匹配")
    flags = {}
    args = iter(argv[1:])
    for arg in args:
        key, equals, value = arg.partition("=")
        if key in ("mount", "--sync-metadata"):
            if equals:
                raise RegistrationError("挂载参数无效")
            value = True
        elif key.startswith("--") and key != "--":
            if not equals:
                value = next(args, None)
            if not value or value.startswith("--"):
                raise RegistrationError("挂载参数缺少值")
        else:
            raise RegistrationError("挂载参数无效")
        if key in flags and key not in ("--view", "--legacy-import-shell"):
            raise RegistrationError("挂载参数重复")
        flags[key] = value
    if "mount" not in flags or "--data-root" not in flags or "--workspace-id" not in flags:
        raise RegistrationError("LaunchAgent 缺少挂载参数")
    if "--browser-bridge" not in flags:
        if optional:
            return None
        raise RegistrationError("LaunchAgent 未配置 --browser-bridge")
    return flags


def node_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,128}", value):
        raise RegistrationError("节点 ID 无效")
    return value


def private_json(path):
    raw, _ = read_file(absolute_path(path), MAX_CONFIG_BYTES, forbidden=0o077)
    return json_object(raw)


def catalog_binding(flags, origin, native):
    bridge = private_json(flags["--browser-bridge"])
    workspace = flags["--workspace-id"]
    if (bridge.get("extension_origin") != origin or bridge.get("local_workspace_id") != workspace
            or bridge.get("native_dir") not in (None, str(native))
            or len(workspace.encode()) > 128 or not workspace.isprintable()):
        raise RegistrationError("浏览器桥的扩展、工作区或 native 目录与安装不匹配")
    root = absolute_path(flags["--data-root"])
    # Writeback verifies this marker against Store::identity() on every mount.
    raw, _ = read_file(root / "mount-dirty/owner.json", 1024, forbidden=0o022)
    owner = json_object(raw)
    if (set(owner) != {"node", "format", "root_id"} or type(owner["format"]) is not int or owner["format"] != 2
            or not isinstance(owner["root_id"], str)
            or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", owner["root_id"])):
        raise RegistrationError("挂载节点标记无效")
    local = node_id(owner["node"])
    socket = root / "platform.sock"
    try:
        info = socket.lstat()
    except FileNotFoundError:
        pass  # The native host rechecks the socket before each query.
    else:
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise RegistrationError("平台 socket 无效")
    remotes = bridge.get("remotes", [])
    if not isinstance(remotes, list) or len(remotes) > 16:
        raise RegistrationError("浏览器桥的远端列表无效")
    nodes = {}
    for remote in remotes:
        if not isinstance(remote, dict) or not isinstance(remote.get("workspace_id"), str):
            raise RegistrationError("浏览器桥的远端节点无效")
        key = node_id(remote.get("node_id"))
        if key == local or key in nodes:
            raise RegistrationError("浏览器桥存在冲突节点")
        nodes[key] = remote
    allowed = []
    if "--sync-metadata" in flags:
        if "--remote-read-config" not in flags:
            raise RegistrationError("元数据同步缺少远端映射")
        mapping = private_json(flags["--remote-read-config"])
        peer = node_id(mapping.get("expected_node_id"))
        if (peer == local or mapping.get("local_workspace_id") != workspace
                or mapping.get("remote_workspace_id") != workspace):
            raise RegistrationError("元数据同步映射与挂载不匹配")
        if peer in nodes:
            if nodes[peer]["workspace_id"] != workspace:
                raise RegistrationError("元数据同步节点与浏览器桥工作区冲突")
            allowed.append(peer)
    return dict(extension_origin=origin, local_node_id=local, remote_node_ids=allowed,
                socket=str(socket), workspace_id=workspace)


def install_catalog(origin, launch_agent):
    default = launch_agent is None
    home = absolute_path(Path.home())
    path = home / "Library/LaunchAgents" / (MOUNT_LABEL + ".plist") if default else absolute_path(launch_agent)
    native = home / ".trove/browser-native"
    flags = mount_arguments(path, native, optional=default)
    catalog = native.with_suffix(".catalog.json")
    existing = read_file(catalog, MAX_CONFIG_BYTES, optional=True, forbidden=0o077)
    if flags is None:
        if existing is not None:
            raise RegistrationError("缺少可核验已有 Catalog 绑定的 LaunchAgent")
        return None, False
    if os.environ.get("TROVE_BROWSER_NATIVE_DIR", str(native)) != str(native):
        raise RegistrationError("仅支持默认 native 目录")
    checked_directory(native, optional=True, trusted=True)
    value = catalog_binding(flags, origin, native)
    if existing is not None:
        if json_object(existing[0]) != value or stat.S_IMODE(catalog.lstat().st_mode) != 0o600:
            raise RegistrationError("已有 Catalog 绑定冲突，拒绝覆盖")
        return receipt(catalog, existing[0]), False
    checked_directory(catalog.parent, create=True, trusted=True)
    raw = (json.dumps(value, indent=2) + "\n").encode()
    publish(catalog, raw)
    return receipt(catalog, raw), True


def install(binary, extension_id, registration_directory=None, *, launch_agent=None):
    if not isinstance(extension_id, str) or re.fullmatch(r"[a-p]{32}", extension_id) is None:
        raise RegistrationError("extension-id 必须精确为 32 位 a-p 小写字母")
    binary = absolute_path(binary)
    binary_ref, binary_stamp = binary_receipt(binary)
    directory = absolute_path(registration_directory if registration_directory is not None
                              else default_registration_directory())
    checked_directory(directory, create=True)
    path = directory / MANIFEST_NAME
    origin = "chrome-extension://" + extension_id
    value = dict(name=HOST, description=DESCRIPTION, path=str(binary), type="stdio",
                 allowed_origins=[origin + "/"])
    raw = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    previous = read_manifest(path)
    report = dict(binary=binary_ref, preimage=None)
    changed = False
    if registration_directory is None or launch_agent is not None:
        catalog, changed = install_catalog(origin, launch_agent)
        if catalog:
            report["catalog"] = catalog
    if stamp(binary.lstat()) != binary_stamp:
        raise RegistrationError("native binary 在注册前发生变化")
    if previous is not None and previous[0] == value:
        return dict(report, manifest=receipt(path, previous[1]), same=not changed, updated=changed)
    preimage = None
    if previous is not None:
        backup = directory / ("." + MANIFEST_NAME + ".preimage-" + uuidv7().hex + ".bak")
        publish(backup, previous[1])
        preimage = receipt(backup, previous[1])
    publish(path, raw, previous=previous)
    return dict(report, manifest=receipt(path, raw), preimage=preimage, same=False, updated=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description="为当前用户注册 Trove Chrome Native Messaging host", allow_abbrev=False)
    parser.add_argument("--binary", required=True, help="主方已固定的可执行 native binary 绝对路径（不能使用 target）")
    parser.add_argument("--extension-id", required=True, help="扩展的精确 32 位 a-p ID")
    parser.add_argument("--registration-directory", help="显式注册目录绝对路径；本地合同请使用临时目录")
    parser.add_argument("--launch-agent", help="指定 Trove 挂载 plist 绝对路径。默认 Mac 安装自动检查标准挂载，"
                        "自定义注册目录需显式指定。匹配后写入 ~/.trove/browser-native.catalog.json，"
                        "仅 --sync-metadata 对应的同工作区节点可查远端历史")
    args = parser.parse_args(argv)
    try:
        report = install(args.binary, args.extension_id, args.registration_directory, launch_agent=args.launch_agent)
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
