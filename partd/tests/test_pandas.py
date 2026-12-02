import pytest
pytest.importorskip('pandas')  # noqa

import numpy as np
import pandas as pd
import pandas.testing as tm
import os
import sys
from threading import Lock

try:
    import pyarrow as pa
except ImportError:
    pa = None

from partd.pandas import PandasColumns, PandasBlocks, serialize, deserialize


class LabeledFrame(pd.DataFrame):
    _metadata = ['label']

    @property
    def _constructor(self):
        return LabeledFrame


def test_pandas_blocks_subclass():
    frame = LabeledFrame({'value': [2, 3]}, index=['a', 'b'])
    frame.label = 'stations'

    restored = deserialize(serialize(frame))
    tm.assert_frame_equal(restored, frame)
    assert restored.label == 'stations'

    with PandasBlocks() as store:
        store.append({'single': frame, 'parts': frame.iloc[:1]})
        store.append({'parts': frame.iloc[1:]})
        single, parts = store.get(['single', 'parts'])
        tm.assert_frame_equal(single, frame)
        assert single.label == 'stations'
        tm.assert_frame_equal(parts, pd.concat([frame.iloc[:1], frame.iloc[1:]]))


def test_pandas_blocks_subclass_with_unpickleable_state():
    class LocalFrame(pd.DataFrame):
        pass

    labeled = LabeledFrame({'value': [2, 3]})
    labeled.label = Lock()
    with PandasBlocks() as store:
        store.append({'local': LocalFrame(labeled), 'lock': labeled})
        for restored in store.get(['local', 'lock']):
            tm.assert_frame_equal(restored, pd.DataFrame(labeled))


def test_pandas_blocks_subclass_missing_on_read(monkeypatch):
    frame = LabeledFrame({'value': [2, 3]})
    with PandasBlocks() as store:
        store.append({'frame': frame})
        monkeypatch.delattr(sys.modules[__name__], 'LabeledFrame')
        tm.assert_frame_equal(store.get('frame'), pd.DataFrame(frame))


df1 = pd.DataFrame({'a': [1, 2, 3],
                    'b': [1., 2., 3.],
                    'c': ['x', 'y', 'x']}, columns=['a', 'b', 'c'],
                    index=pd.Index([1, 2, 3], name='myindex'))

df2 = pd.DataFrame({'a': [10, 20, 30],
                    'b': [10., 20., 30.],
                    'c': ['X', 'Y', 'X']}, columns=['a', 'b', 'c'],
                    index=pd.Index([10, 20, 30], name='myindex'))


def test_PandasColumns():
    with PandasColumns() as p:
        assert os.path.exists(p.partd.partd.path)

        p.append({'x': df1, 'y': df2})
        p.append({'x': df2, 'y': df1})
        assert os.path.exists(p.partd.partd.filename('x'))
        assert os.path.exists(p.partd.partd.filename(('x', 'a')))
        assert os.path.exists(p.partd.partd.filename(('x', '.index')))
        assert os.path.exists(p.partd.partd.filename('y'))

        result = p.get(['y', 'x'])
        tm.assert_frame_equal(result[0], pd.concat([df2, df1]))
        tm.assert_frame_equal(result[1], pd.concat([df1, df2]))

        with p.lock:  # uh oh, possible deadlock
            result = p.get(['x'], lock=False)

    assert not os.path.exists(p.partd.partd.path)


def test_column_selection():
    with PandasColumns('foo') as p:
        p.append({'x': df1, 'y': df2})
        p.append({'x': df2, 'y': df1})
        result = p.get('x', columns=['c', 'b'])
        tm.assert_frame_equal(result, pd.concat([df1, df2])[['c', 'b']])


def test_PandasBlocks():
    with PandasBlocks() as p:
        assert os.path.exists(p.partd.path)

        p.append({'x': df1, 'y': df2})
        p.append({'x': df2, 'y': df1})
        assert os.path.exists(p.partd.filename('x'))
        assert os.path.exists(p.partd.filename('y'))

        result = p.get(['y', 'x'])
        tm.assert_frame_equal(result[0], pd.concat([df2, df1]))
        tm.assert_frame_equal(result[1], pd.concat([df1, df2]))

        with p.lock:  # uh oh, possible deadlock
            result = p.get(['x'], lock=False)

    assert not os.path.exists(p.partd.path)


@pytest.mark.parametrize('ordered', [False, True])
def test_serialize_categoricals(ordered):
    frame = pd.DataFrame({'x': [1, 2, 3, 4],
                          'y': pd.Categorical(['c', 'a', 'b', 'a'],
                                              ordered=ordered)},
                          index=pd.Categorical(['x', 'y', 'z', 'x'],
                                                ordered=ordered))
    frame.index.name = 'foo'
    frame.columns.name = 'bar'

    for ind, df in [(0, frame), (1, frame.T)]:
        df2 = deserialize(serialize(df))
        tm.assert_frame_equal(df, df2)


def test_serialize_multi_index():
    df = pd.DataFrame({'x': ['a', 'b', 'c', 'a', 'b', 'c'],
                       'y': [1, 2, 3, 4, 5, 6],
                       'z': [7., 8, 9, 10, 11, 12]})
    df = df.groupby([df.x, df.y]).sum()
    df.index.name = 'foo'
    df.columns.name = 'bar'

    df2 = deserialize(serialize(df))
    tm.assert_frame_equal(df, df2)


@pytest.mark.parametrize('base', [
    pd.Timestamp('1987-03-3T01:01:01+0001'),
    pd.Timestamp('1987-03-03 01:01:01-0600', tz='US/Central'),
])
def test_serialize(base):
    df = pd.DataFrame({'x': [
        base + pd.Timedelta(seconds=i)
        for i in np.random.randint(0, 1000, size=10)],
                       'y': list(range(10)),
                       'z': pd.date_range('2017', periods=10)})
    df2 = deserialize(serialize(df))
    tm.assert_frame_equal(df, df2)


def test_other_extension_types():
    pytest.importorskip("pandas", minversion="0.25.0")
    a = pd.array([pd.Period("2000"), pd.Period("2001")])
    df = pd.DataFrame({"A": a})
    df2 = deserialize(serialize(df))
    tm.assert_frame_equal(df, df2)

@pytest.mark.parametrize("dtype", ["Int64", "Int32", "Float64", "Float32"])
def test_index_numeric_extension_types(dtype):
    pytest.importorskip("pandas", minversion="1.4.0")

    df = pd.DataFrame({"x": [1, 2, 3]}, index=[4, 5, 6])
    df.index = df.index.astype(dtype)
    df2 = deserialize(serialize(df))
    tm.assert_frame_equal(df, df2)
    
@pytest.mark.parametrize(
    "dtype",
    [
        "string[python]",
        pytest.param(
            "string[pyarrow]",
            marks=pytest.mark.skipif(pa is None, reason="Requires pyarrow"),
        ),
    ],
)
def test_index_non_numeric_extension_types(dtype):
    pytest.importorskip("pandas", minversion="1.4.0")
    df = pd.DataFrame({"x": [1, 2, 3]}, index=["a", "b", "c"])
    df.index = df.index.astype(dtype)
    df2 = deserialize(serialize(df))
    tm.assert_frame_equal(df, df2)


def test_categorical_concat():
    pytest.importorskip("pandas", minversion="2")

    df1 = pd.DataFrame({"a": ["x", "y"]}, dtype="category")
    df2 = pd.DataFrame({"a": ["y", "z"]}, dtype="category")

    with PandasBlocks() as p:
        p.append({'x': df1})
        p.append({'x': df2})

        result = p.get(["x"])
        pd.testing.assert_frame_equal(result[0], pd.concat([df1, df2]).astype("category"))
