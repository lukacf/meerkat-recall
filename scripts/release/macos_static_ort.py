#!/usr/bin/env python3
"""Select a verified, already retained Mac static ORT input for an offline build.

No download, cache mutation, repair or Cargo execution. The repository lock pins
the decompressed archive separately from ort-sys's compressed distribution hash.
Completed-build dependency and link provenance still require static_ort_receipt.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tomllib

TARGET = 'aarch64-apple-darwin'
LOCK = Path(__file__).with_name('macos-static-ort.lock.json')
ROOT = Path(__file__).resolve().parents[2]
SHA256 = re.compile(r'[a-f0-9]{64}')
MAX_ARCHIVE = 128 * 1024**2


def require(condition, message):
    if not condition:
        raise ValueError(message)


def identity(value):
    # Reading may update atime; it is not part of immutable content custody.
    return (value.st_dev, value.st_ino, value.st_mode, value.st_uid,
            value.st_nlink, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def read_regular(path, maximum, *, capture=False):
    path = Path(path)
    require(path.is_absolute() and path == path.resolve(strict=True), 'aliased input')
    before = path.lstat()
    require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1
            and before.st_uid in {0, os.getuid()} and not before.st_mode & 0o022
            and 0 < before.st_size <= maximum, 'invalid regular input')
    digest = hashlib.sha256()
    pieces, header, total = [], b'', 0
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        require(identity(os.fstat(descriptor)) == identity(before), 'input changed')
        while True:
            block = os.read(descriptor, min(65536, maximum + 1 - total))
            if not block:
                break
            total += len(block)
            require(total <= maximum, 'input size limit')
            header = (header + block)[:8]
            digest.update(block)
            if capture:
                pieces.append(block)
        require(total == before.st_size
                and identity(os.fstat(descriptor)) == identity(before)
                and identity(path.lstat()) == identity(before), 'input changed')
    finally:
        os.close(descriptor)
    return ({'sha256': digest.hexdigest(), 'bytes': total},
            b''.join(pieces), header, identity(before))


def verify(cache_root, *, lock_path=LOCK, root=ROOT):
    lock_path, root, cache_root = Path(lock_path), Path(root), Path(cache_root)
    lock_pin, raw, _, _ = read_regular(lock_path, 65536, capture=True)
    lock = json.loads(raw)
    require(set(lock) == {'format', 'target', 'architecture', 'ort_sys',
                          'distribution_sha256', 'static_library'}
            and lock['format'] == 'meerkat-recall-macos-static-ort/v1'
            and lock['target'] == TARGET and lock['architecture'] == 'arm64',
            'unsupported Mac ORT lock')
    require(SHA256.fullmatch(lock['distribution_sha256']) is not None
            and set(lock['static_library']) == {'sha256', 'bytes'}
            and SHA256.fullmatch(lock['static_library']['sha256']) is not None
            and type(lock['static_library']['bytes']) is int
            and 0 < lock['static_library']['bytes'] <= MAX_ARCHIVE, 'invalid archive pin')
    require(set(lock['ort_sys']) == {'version', 'source', 'checksum'}
            and lock['ort_sys']['version'] == '2.0.0-rc.12'
            and lock['ort_sys']['source'] == 'registry+https://github.com/rust-lang/crates.io-index'
            and SHA256.fullmatch(lock['ort_sys']['checksum']) is not None,
            'unsupported ort-sys lock')
    cargo_pin, raw, _, _ = read_regular(root / 'Cargo.lock', 2 * 1024**2, capture=True)
    packages = [item for item in tomllib.loads(raw.decode())['package']
                if item['name'] == 'ort-sys']
    require(len(packages) == 1 and
            {key: packages[0].get(key) for key in lock['ort_sys']} == lock['ort_sys'],
            'ort-sys package differs from pinned runtime')
    require(cache_root.is_absolute() and cache_root == cache_root.resolve(strict=True),
            'missing or aliased ORT cache')
    directory = cache_root / 'dfbin' / TARGET / lock['distribution_sha256']
    directories = []
    for path in (cache_root, cache_root / 'dfbin', directory.parent, directory):
        info = path.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid in {0, os.getuid()}
                and not info.st_mode & 0o022 and path == path.resolve(strict=True),
                'invalid cache directory')
        directories.append((path, identity(info)))
    library = directory / 'libonnxruntime.a'
    observed, _, header, before = read_regular(library, MAX_ARCHIVE)
    require(observed == lock['static_library'], 'archive checksum or size differs')
    require(header == b'!<arch>\n', 'not a static archive')
    architecture = subprocess.check_output(
        ['/usr/bin/lipo', '-archs', str(library)], text=True,
        stdin=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=5).strip()
    require(architecture == 'arm64', 'archive architecture differs')
    require(identity(library.lstat()) == before, 'archive changed during architecture check')
    require(read_regular(lock_path, 65536)[0] == lock_pin
            and read_regular(root / 'Cargo.lock', 2 * 1024**2)[0] == cargo_pin,
            'selection inputs changed')
    for path, before_directory in directories:
        require(identity(path.lstat()) == before_directory
                and path == path.resolve(strict=True), 'cache directory changed')
    return directory


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cache-root', type=Path, required=True)
    args = parser.parse_args()
    print(verify(args.cache_root))


if __name__ == '__main__':
    main()
