from partd.dict import Dict
from partd.file import File
from partd.buffer import Buffer, keys_to_flush
import pickle

import shutil
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event


def test_partd():
    a = Dict()
    b = Dict()
    with Buffer(a, b, available_memory=10) as p:
        p.append({'x': b'Hello', 'y': b'abc'})
        assert a.get(['x', 'y']) == [b'Hello', b'abc']

        p.append({'x': b'World!', 'y': b'def'})
        assert a.get(['x', 'y']) == [b'', b'abcdef']
        assert b.get(['x', 'y']) == [b'HelloWorld!', b'']

        result = p.get(['y', 'x'])
        assert result == [b'abcdef', b'HelloWorld!']

        assert p.get('z') == b''

        with p.lock:  # uh oh, possible deadlock
            result = p.get(['x'], lock=False)


def test_keys_to_flush():
    lengths = {'a': 20, 'b': 10, 'c': 15, 'd': 15, 'e': 10, 'f': 25, 'g': 5}
    assert keys_to_flush(lengths, 0.5) == ['f', 'a']


def test_pickle():
    with Dict() as a:
        with File() as b:
            c = Buffer(a, b)

            c.append({'x': b'123'})

            d = pickle.loads(pickle.dumps(c))

            assert d.get('x') == c.get('x')

            pickled_attrs = ('memory_usage', 'lengths', 'available_memory')
            for attr in pickled_attrs:
                assert hasattr(d, attr)
                assert getattr(d, attr) == getattr(c, attr)
            # special case Dict and File -- some attrs do not pickle
            assert hasattr(d, 'fast')
            assert d.fast.data == c.fast.data
            assert hasattr(d, 'slow')
            assert d.slow.path == c.slow.path


def test_manual_flush_does_not_discard_concurrent_append():
    spilling = Event()
    finish_spill = Event()

    class PausingStore(Dict):
        def append(self, data, **kwargs):
            spilling.set()
            if not finish_spill.wait(timeout=5):
                raise TimeoutError("test did not release the spill")
            super().append(data, **kwargs)

    buffer = Buffer(Dict(), PausingStore())
    buffer.append({'x': b'first'})
    with ThreadPoolExecutor(max_workers=2) as executor:
        flush = executor.submit(buffer.flush)
        try:
            assert spilling.wait(timeout=5)
            spill_locked = buffer.lock.locked()
            append = executor.submit(buffer.append, {'x': b'second'})
            # Keep the spill paused until a second append has completed if
            # flush did not claim the lock. This exposes the lost update.
            if not spill_locked:
                append.result(timeout=5)
        finally:
            finish_spill.set()
        flush.result(timeout=5)
        append.result(timeout=5)

    buffer.flush()
    assert buffer.get('x') == b'firstsecond'
    assert buffer.memory_usage == 0
