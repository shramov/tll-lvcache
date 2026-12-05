#!/usr/bin/env python3
# vim: sts=4 sw=4 et

import pytest

import os

import tll.logger
tll.logger.init()

from tll import asynctll
from tll.channel import Context
from tll.channel.mock import Mock
from tll.config import Config

@pytest.fixture
def context():
    ctx = Context(Config.from_dict({}))
    ctx.load(os.path.join(os.environ.get("BUILD_DIR", "target/debug"), "tll_lvcache"))
    return ctx

@pytest.fixture
def asyncloop(context):
    loop = asynctll.Loop(context)
    yield loop
    loop.destroy()
    loop = None

@pytest.fixture
def mock():
    m = Mock(None, None)
    yield m
    m.destroy()

SCHEME = '''yamls://
- name: Header
  fields:
    - { name: h0, type: int64 }
- name: First
  id: 10
  fields:
    - { name: f0, type: int32 }
    - { name: f1, type: byte8, options.type: string }
    - { name: f2, type: byte4 }
    - { name: data, type: string }
- name: Second
  id: 20
  fields:
    - { name: f0, type: int64 }
    - { name: header, type: Header }
    - { name: data, type: '*string' }
- name: Third
  id: 30
  fields:
    - { name: f0, type: int32 }
    - { name: data, type: string }
'''

SCHEME_CONTROL = '''yamls://
- name: Header
  fields:
    - { name: header, type: string }
    - { name: value, type: string }

- name: Connect
  id: 1
  fields:
    - { name: method, type: int8 }
    - { name: code, type: int16 }
    - { name: size, type: int64 }
    - { name: path, type: string }
    - { name: headers, type: '*Header' }

- name: Disconnect
  id: 2
  fields:
    - { name: code, type: int16 }
    - { name: error, type: string }

- name: WriteFull
  id: 3

- name: WriteReady
  id: 4
'''

@pytest.fixture
def scheme_data():
    return SCHEME

@pytest.fixture
def scheme_control():
    return SCHEME_CONTROL
