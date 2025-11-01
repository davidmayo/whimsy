from __future__ import annotations

from pathlib import Path
import threading
from typing import TYPE_CHECKING, Any, Callable, Protocol, Iterable, overload

import pandas as pd

from whimsy import file_watcher

if TYPE_CHECKING:
    import numpy as np


class XYDataSource(Protocol):
    """
    A data source that contains x and y values for plotting.
    """

    def xs(self) -> np.ndarray:
        """Returns the x values as a numpy array."""
        raise NotImplementedError(
            f"Subclass {self.__class__.__name__} must implement this method."
        )

    def ys(self) -> np.ndarray:
        """Returns the y values as a numpy array."""
        raise NotImplementedError(
            f"Subclass {self.__class__.__name__} must implement this method."
        )

    def update(self, *args, **kwargs) -> None:
        """
        Updates the data source with new values.

        Should be implemented by subclasses.
        """
        raise NotImplementedError(
            f"Subclass {self.__class__.__name__} must implement this method."
        )


# class XYDataSourcePandas(XYDataSource):
#     """
#     A data source that uses a pandas DataFrame to store x and y values.
#     """

#     def __init__(
#         self,
#         *,
#         data: pd.DataFrame,
#         x_column: str,
#         y_column: str,
#     ) -> None:
#         self._data = data
#         self.x_column = x_column
#         self.y_column = y_column

#     def xs(self) -> np.ndarray:
#         return self._data[self.x_column].to_numpy()

#     def ys(self) -> np.ndarray:
#         return self._data[self.y_column].to_numpy()

#     def update(self, data: pd.DataFrame) -> None:
#         self._data = data[[self.x_column, self.y_column]]


# TODO: Probabaly an abstract `DataSourceTabularFile` class
class DataSourceCsv:
    """A data source that reads values from a CSV file."""

    def __init__(
        self,
        path: Path | str | bytes,
        columns: Iterable[str],
        timestamp_columns: Iterable[str] | None = None,
        *,
        read_csv_kwargs: dict[str, Any] | None = None,
        poll_interval: float = 1.0,
        callbacks: Iterable[Callable[[None], None]] | None = None,
    ):
        self._path = Path(path)

        # A string is an iterable, and that's a common thing a user
        # could do here, though it's not supported.
        if isinstance(columns, str):
            raise ValueError(
                "columns must be an iterable of strings, not a single string"
            )
        self._columns: set[str] = set()
        for column in columns:
            self._register_column(column, _reload=False)

        self._read_csv_kwargs = read_csv_kwargs or {}

        self._data: pd.DataFrame
        self._callbacks: set[Callable[[DataSourceCsv], None]] = set()
        if callbacks:
            for callback in callbacks:
                self._register_callback(callback)
        self._load_data()

        self._watcher = file_watcher.FileWatcher(
            path=self._path,
            callback=self._file_watcher_callback,
            poll_interval=poll_interval,
        )
        self._watcher.start()

    def _register_callback(self, callback: Callable[[None], None]) -> None:
        """Register a callback to be called when the data changes."""
        self._callbacks.add(callback)

    def _unregister_callback(self, callback: Callable[[DataSourceCsv], None]) -> None:
        self._callbacks.discard(callback)

    def _register_column(self, column: str, *, _reload: bool = True) -> None:
        self._columns.add(column)
        if _reload:
            self._load_data()

    def _unregister_column(self, column: str, *, _reload: bool = False) -> None:
        self._columns.discard(column)
        if _reload:
            self._load_data()

    def _file_watcher_callback(self, path: Path) -> None:
        print(f"DEBUG: File change detected for {path} at {path.stat().st_mtime}")
        print(f"DEBUG: {len(self._data)} rows before reload")
        self._load_data()
        print(f"DEBUG: {len(self._data)} rows after reload")

    def _load_data(self) -> None:
        try:
            self._data = pd.read_csv(
                self._path,
                usecols=self._columns,
                **self._read_csv_kwargs,
            )
        except pd.errors.EmptyDataError:
            # File is empty; create an empty DataFrame with the correct columns
            self._data = pd.DataFrame(columns=list(self._columns))

        for callback in self._callbacks:
            try:
                callback(self)
            except Exception as exc:
                print(f"ERROR: Exception in data source callback: {exc!r}. Ignoring.")

    def numpy_array(self, column: str) -> np.ndarray:
        """Returns the values of the specified column as a 1D numpy array."""
        return self._data[column].to_numpy()

    # DatraFrames allow many different types of indexing.
    # We will be much more strict.
    @overload
    def __getitem__(self, key: str) -> pd.Series: ...
    @overload
    def __getitem__(self, key: list[str] | tuple[str]) -> pd.DataFrame: ...
    def __getitem__(self, key):
        if isinstance(key, str):
            return self._data[key]
        elif isinstance(key, (list, tuple)):
            return self._data[list(key)]
        else:
            raise TypeError("Key must be a string or a list/tuple of strings.")


if __name__ == "__main__":
    import time
    import tempfile

    def _generate_fake_csv(*, path: Path, delay: float = 1.0) -> None:
        import datetime
        import random

        now = datetime.datetime.now(datetime.timezone.utc)

        if not path.exists():
            with path.open("w", encoding="utf-8") as f:
                print(
                    f"DEBUG [create data]: Creating new CSV file with header at {path}."
                )
                f.write('"timestamp_utc","x","y","z"\n')

        timestamp = now
        x = random.gauss(10, 2)
        y = random.gauss(20, 2)
        z = random.gauss(30, 2)
        with path.open("a", encoding="utf-8") as f:
            # print("DEBUG [create data]: Creating new CSV line.")
            f.write(f'"{timestamp.isoformat()}","{x}","{y}","{z}"\n')

    class _FakeDataThread(threading.Thread):
        def __init__(self, *, path: Path, delay: float = 1.0) -> None:
            super().__init__(daemon=True)
            self._path = path
            self._delay = delay
            self._stop_event = threading.Event()

        def stop(self) -> None:
            self._stop_event.set()

        def run(self) -> None:
            while not self._stop_event.is_set():
                _generate_fake_csv(path=self._path)
                time.sleep(self._delay)

    with tempfile.TemporaryDirectory() as temp_dir:
        temp_dir_path = Path(temp_dir)
        csv_path = temp_dir_path / "time_series.csv"
        print(f"Using temporary directory: {temp_dir}")

        # data_thread = threading.Thread(
        #     target=_generate_fake_csv,
        #     kwargs={"path": csv_path, "delay": 1.0},
        #     daemon=True,
        # )
        data_thread = _FakeDataThread(path=csv_path, delay=0.1)
        import os

        for root, dirs, files in os.walk(temp_dir):
            print(root, dirs, files)
        data_thread.start()

        # with tempfile.TemporaryFile(encoding="utf-8", mode="w+") as temp_file:
        #     tempfile.__path__
        #     temp_file.write(
        #         """timestamp_utc,x,y,z""")

        data_source = DataSourceCsv(
            path=csv_path,
            columns=["timestamp_utc", "x"],
            read_csv_kwargs={"parse_dates": ["timestamp_utc"]},
            poll_interval=0.2,
            callbacks=[],
        )
        print(data_source[["timestamp_utc", "x"]])
        print(f"{data_source._columns=}")
        print(f"{data_source._path=}")

        print("Starting file watcher...")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("Keyboard interrupt received, stopping...")
            data_thread.stop()
            data_thread.join()
            print("Exiting")
