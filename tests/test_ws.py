#!/usr/bin/env python3
# vim: sts=4 sw=4 et

import decorator
import json
import pytest

from tll.config import Config


@decorator.decorator
def asyncloop_run(f, asyncloop, *a, **kw):
    asyncloop.run(f(asyncloop, *a, **kw))


async def recv_json(r):
    return json.loads((await r.recv()).data.tobytes())


@asyncloop_run
async def test_filter(asyncloop, mock, scheme_data, scheme_control):
    cfg = Config.load(f'''yamls://
mock:
  input:
    url: direct://
  output:
    url: direct://
channel:
  tll.proto: lvws
  tll.channel:
    input: input
    output: output
  message:
    First: f0,f1,f2
    Second: header.h0
  filter:
    First: First.f0
    Second: Second.header.h0
  name: mock
''')
    cfg['channel.scheme'] = scheme_data
    cfg['mock.input.scheme'] = scheme_data
    cfg['mock.output.scheme-control'] = scheme_control
    mock = mock.init(asyncloop, cfg)

    mock.open()
    r, w = mock.io('output', 'input')

    assert mock.channel.config['info.open.seq'] == '-1'
    assert mock.channel.config['info.open.mode'] == 'initial'


    for i in range(3):
        w.post({'f0': i, 'f1': 'k0', 'f2': 'b0', 'data': f'f-{i}'}, name='First', seq=i * 2)
        w.post({'f0': i, 'header': {'h0': i}, 'data': [f's-{i}']}, name='Second', seq=i * 2 + 1)

        assert mock.channel.config['info.open.seq'] == str(2 * i + 1)
        assert mock.channel.config['info.open.mode'] == 'seq-data'

    r.post({'path': '/'}, name='Connect', type=r.Type.Control, addr=10)
    assert sorted([(await recv_json(r))['data'] for _ in range(6)], key=str) == [['s-0'], ['s-1'], ['s-2'], 'f-0', 'f-1', 'f-2']

    r.post({'path': '/?Second=2'}, name='Connect', type=w.Type.Control, addr=11)
    assert await recv_json(r) == {'header': {'h0': 2}, 'f0': 2, 'data': ['s-2']}

    w.post({'f0': 2, 'f1': 'k0', 'f2': 'b0', 'data': f'f-10'}, name='First', seq=6)
    w.post({'f0': 2, 'header': {'h0': 2}, 'data': [f's-10']}, name='Second', seq=6 + 1)

    mall, mflt = [], []
    for _ in range(3):
        m = await r.recv()
        (mall if m.addr == 10 else mflt).append(json.loads(m.data.tobytes()))
    with pytest.raises(TimeoutError): await r.recv(0.001)
    assert [i['data'] for i in mall] == ['f-10', ['s-10']]
    assert [i['data'] for i in mflt] == [['s-10']]

@asyncloop_run
async def test_write_full(asyncloop, mock, scheme_data, scheme_control):
    cfg = Config.load('''yamls://
mock:
  input:
    url: direct://
  output:
    url: direct://
channel:
  tll.proto: lvws
  tll.channel:
    input: input
    output: output
  message:
    First: f0
  name: mock
''')
    cfg['channel.scheme'] = scheme_data
    cfg['mock.input.scheme'] = scheme_data
    cfg['mock.output.scheme-control'] = scheme_control

    mock = mock.init(asyncloop, cfg)

    mock.open()
    r, w = mock.io('output', 'input')

    w.post({'f0': 1, 'data': 'cached'}, name='First', seq=1)
    r.post({'path': '/path/'}, name='Connect', type=w.Type.Control, addr=10)
    assert (await recv_json(r))['data'] == 'cached'

    r.post({}, name='WriteFull', type=w.Type.Control, addr=10)
    w.post({'f0': 2, 'data': 'live'}, name='First', seq=2)
    r.post({}, name='WriteReady', type=w.Type.Control, addr=10)
    assert (await recv_json(r))['data'] == 'live'
